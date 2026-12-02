package output

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/colabbio/medvfs/internal/config"
	"github.com/colabbio/medvfs/internal/secrets"
	"github.com/fsnotify/fsnotify"
	"go.uber.org/zap"
)

// SinkEngine executes declarative transactional sinks defined in vfs.yaml (CB-SPEC-MEDVFS-SINKS-045).
type SinkEngine struct {
	sinks   []config.SinkConfig
	proxies *config.ProxyManifest
	runID   string
	grantID string
	log     *zap.Logger
	synced  map[string]time.Time
}

// SetProxies attaches Layer-L1 proxies.yaml so clinical sinks enforce Deny-by-Default write_policy.
func (e *SinkEngine) SetProxies(pm *config.ProxyManifest) {
	e.proxies = pm
}

// NewSinkEngine constructs a SinkEngine for the given declarative sinks.
func NewSinkEngine(sinks []config.SinkConfig, runID string, grantID string, log *zap.Logger) *SinkEngine {
	if log == nil {
		log = zap.NewNop()
	}
	return &SinkEngine{
		sinks:   sinks,
		runID:   runID,
		grantID: grantID,
		log:     log,
		synced:  make(map[string]time.Time),
	}
}

// Run watches sink directories via fsnotify + fallback polling until ctx is cancelled,
// performing a final commit flush on exit.
func (e *SinkEngine) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		interval = 15 * time.Second
	}

	watcher, err := fsnotify.NewWatcher()
	if err == nil {
		defer watcher.Close()
		for _, sk := range e.sinks {
			root := globWatchRoot(sk.WatchGlob)
			if root != "" {
				_ = os.MkdirAll(root, 0o755)
				_ = watcher.Add(root)
			}
		}
	}

	// Initial pass
	if err := e.CommitOnce(ctx); err != nil {
		e.log.Warn("initial sink commit pass reported errors", zap.Error(err))
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	var events <-chan fsnotify.Event
	if watcher != nil {
		events = watcher.Events
	}

	for {
		select {
		case <-ctx.Done():
			_ = e.CommitOnce(context.Background())
			return nil
		case ev, ok := <-events:
			if ok && (ev.Has(fsnotify.Write) || ev.Has(fsnotify.Create) || ev.Has(fsnotify.Rename)) {
				_ = e.CommitOnce(ctx)
			}
		case <-ticker.C:
			_ = e.CommitOnce(ctx)
		}
	}
}

// CommitOnce scans all configured sinks, validates staged artifacts, and commits new/modified files.
func (e *SinkEngine) CommitOnce(ctx context.Context) error {
	var firstErr error
	for _, sk := range e.sinks {
		if err := e.commitSink(ctx, sk); err != nil {
			e.log.Warn("sink commit failed", zap.String("sink_id", sk.ID), zap.Error(err))
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (e *SinkEngine) commitSink(ctx context.Context, sk config.SinkConfig) error {
	files, err := matchWatchGlob(sk.WatchGlob)
	if err != nil {
		return err
	}

	for _, path := range files {
		info, err := os.Stat(path)
		if err != nil || info.IsDir() {
			continue
		}
		key := sk.ID + "::" + path
		if last, ok := e.synced[key]; ok && !info.ModTime().After(last) {
			continue
		}

		if err := e.commitArtifact(ctx, sk, path); err != nil {
			return fmt.Errorf("sink %q artifact %q: %w", sk.ID, path, err)
		}
		e.synced[key] = time.Now()
	}
	return nil
}

func (e *SinkEngine) commitArtifact(ctx context.Context, sk config.SinkConfig, localPath string) error {
	if err := ValidateSinkWritePolicy(&sk, e.proxies); err != nil {
		return err
	}

	baseName := filepath.Base(localPath)
	sinkType := strings.ToLower(strings.TrimSpace(sk.Type))

	// Clinical transactional sink drivers (Phase 2)
	switch sinkType {
	case "omero-annotations":
		return e.commitOmeroAnnotations(ctx, sk, localPath)
	case "dicom-stow":
		return e.commitDicomStow(ctx, sk, localPath)
	case "fhir-inbox":
		return e.commitFhirInbox(ctx, sk, localPath)
	case "omop-derived":
		return e.commitOmopDerived(ctx, sk, localPath, e.proxies)
	}

	// Format-specific validation before any commit
	var stampedPayload []byte
	switch sinkType {
	case "fhir-bundle":
		raw, err := os.ReadFile(localPath)
		if err != nil {
			return err
		}
		stamped, err := ValidateAndStampFHIRBundle(raw, LineageMetadata{
			RunID:              e.runID,
			CohortGrantID:      e.grantID,
			VerificationStatus: "RUO_PRELIMINARY",
		}, sk.EnforceStatus)
		if err != nil {
			return err
		}
		stampedPayload = stamped
	case "parquet":
		if err := ValidateParquetFile(localPath); err != nil {
			return err
		}
	default:
		if strings.HasSuffix(strings.ToLower(baseName), ".parquet") {
			if err := ValidateParquetFile(localPath); err != nil {
				return err
			}
		}
	}

	targetURI := expandSinkTemplate(sk.TargetURI, e.runID)
	switch {
	case sinkType == "s3" || sinkType == "minio" || strings.HasPrefix(targetURI, "s3://"):
		if targetURI == "" && sk.Bucket != "" {
			prefix := strings.Trim(expandSinkTemplate(sk.Prefix, e.runID), "/")
			if prefix != "" {
				targetURI = fmt.Sprintf("s3://%s/%s/%s", sk.Bucket, prefix, baseName)
			} else {
				targetURI = fmt.Sprintf("s3://%s/%s", sk.Bucket, baseName)
			}
		} else if strings.HasSuffix(targetURI, "/") {
			targetURI += baseName
		}
		if stampedPayload != nil {
			return uploadS3Bytes(ctx, stampedPayload, targetURI, sk.Endpoint, sk.Region, sk.Auth)
		}
		return uploadS3File(ctx, localPath, targetURI, sk.Endpoint, sk.Region, sk.Auth)

	case sinkType == "posix" || strings.HasPrefix(targetURI, "file://"):
		dstPath := strings.TrimPrefix(targetURI, "file://")
		if strings.HasSuffix(dstPath, "/") || isDirPath(dstPath) {
			dstPath = filepath.Join(dstPath, baseName)
		}
		if stampedPayload != nil {
			return writeBytesAtomic(stampedPayload, dstPath)
		}
		return writeFileAtomic(localPath, dstPath)

	case sinkType == "gcs" || strings.HasPrefix(targetURI, "gs://"):
		s := &Syncer{log: e.log, runID: e.runID}
		if strings.HasSuffix(targetURI, "/") {
			targetURI += baseName
		}
		if stampedPayload != nil {
			tmp, err := os.CreateTemp("", "medvfs-fhir-*.json")
			if err != nil {
				return err
			}
			tmpPath := tmp.Name()
			defer os.Remove(tmpPath)
			_, _ = tmp.Write(stampedPayload)
			_ = tmp.Close()
			return s.uploadGCS(ctx, tmpPath, targetURI)
		}
		return s.uploadGCS(ctx, localPath, targetURI)

	default:
		return fmt.Errorf("sink type %q (target=%q) not supported in Phase 1", sk.Type, sk.TargetURI)
	}
}

func writeFileAtomic(srcPath, dstPath string) error {
	if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
		return fmt.Errorf("mkdir %q: %w", filepath.Dir(dstPath), err)
	}
	in, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	defer in.Close()

	tmp, err := os.CreateTemp(filepath.Dir(dstPath), ".medvfs-sink-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := io.Copy(tmp, in); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func writeBytesAtomic(data []byte, dstPath string) error {
	if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
		return fmt.Errorf("mkdir %q: %w", filepath.Dir(dstPath), err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(dstPath), ".medvfs-sink-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func uploadS3File(ctx context.Context, localPath, s3URI, endpoint, region string, auth *config.AuthConfig) error {
	f, err := os.Open(localPath)
	if err != nil {
		return err
	}
	defer f.Close()
	return putS3Object(ctx, f, s3URI, endpoint, region, auth)
}

func uploadS3Bytes(ctx context.Context, data []byte, s3URI, endpoint, region string, auth *config.AuthConfig) error {
	return putS3Object(ctx, bytes.NewReader(data), s3URI, endpoint, region, auth)
}

func putS3Object(ctx context.Context, body io.Reader, s3URI, endpoint, region string, auth *config.AuthConfig) error {
	trimmed := strings.TrimPrefix(s3URI, "s3://")
	idx := strings.Index(trimmed, "/")
	if idx <= 0 || idx == len(trimmed)-1 {
		return fmt.Errorf("invalid S3 URI: %s", s3URI)
	}
	bucket := trimmed[:idx]
	key := trimmed[idx+1:]

	if region == "" {
		region = "us-east-1"
	}

	loadOpts := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithRegion(region),
	}

	if auth != nil && strings.TrimSpace(auth.SecretRef) != "" {
		bundle, err := secrets.ResolveBundle(ctx, auth.SecretRef)
		if err != nil {
			return fmt.Errorf("resolve S3 sink credentials: %w", err)
		}
		ak := bundle.FirstString("access_key_id", "aws_access_key_id", "username")
		sk := bundle.FirstString("secret_access_key", "aws_secret_access_key", "password")
		tok := bundle.FirstString("session_token", "aws_session_token")
		if ak != "" && sk != "" {
			loadOpts = append(loadOpts, awsconfig.WithCredentialsProvider(
				credentials.NewStaticCredentialsProvider(ak, sk, tok),
			))
		}
	} else if endpoint != "" && os.Getenv("AWS_ACCESS_KEY_ID") == "" {
		loadOpts = append(loadOpts, awsconfig.WithCredentialsProvider(aws.AnonymousCredentials{}))
	}

	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, loadOpts...)
	if err != nil {
		return fmt.Errorf("load AWS config: %w", err)
	}

	var clientOpts []func(*s3.Options)
	if endpoint != "" {
		clientOpts = append(clientOpts, func(o *s3.Options) {
			o.BaseEndpoint = aws.String(endpoint)
			o.UsePathStyle = true
		})
	}

	client := s3.NewFromConfig(awsCfg, clientOpts...)
	_, err = client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
		Body:   body,
	})
	if err != nil {
		return fmt.Errorf("s3 PutObject %s: %w", s3URI, err)
	}
	return nil
}

func expandSinkTemplate(s, runID string) string {
	now := time.Now().UTC().Format("20060102T150405")
	s = strings.ReplaceAll(s, "{{ .RunID }}", runID)
	s = strings.ReplaceAll(s, "{{.RunID}}", runID)
	s = strings.ReplaceAll(s, "{{ .Timestamp }}", now)
	s = strings.ReplaceAll(s, "{{.Timestamp}}", now)
	return s
}

func globWatchRoot(pattern string) string {
	idx := strings.IndexAny(pattern, "*?[")
	if idx < 0 {
		return filepath.Dir(pattern)
	}
	return filepath.Clean(filepath.Dir(pattern[:idx+1]))
}

func matchWatchGlob(pattern string) ([]string, error) {
	if !strings.Contains(pattern, "**") {
		return filepath.Glob(pattern)
	}
	root := globWatchRoot(pattern)
	suffix := ""
	if parts := strings.SplitN(pattern, "**", 2); len(parts) == 2 {
		suffix = strings.TrimPrefix(parts[1], "/")
	}
	var matches []string
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if suffix == "" {
			matches = append(matches, p)
			return nil
		}
		ok, _ := filepath.Match(suffix, filepath.Base(p))
		if ok {
			matches = append(matches, p)
		}
		return nil
	})
	return matches, err
}

func isDirPath(p string) bool {
	st, err := os.Stat(p)
	return err == nil && st.IsDir()
}

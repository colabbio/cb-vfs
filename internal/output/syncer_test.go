package output

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/colabbio/medvfs/internal/config"
	"go.uber.org/zap"
)

func TestSyncer_DisabledAndResolveTarget(t *testing.T) {
	// Disabled syncer returns nil immediately
	sDisabled := NewSyncer(&config.OutputConfig{Sync: &config.SyncConfig{Enabled: false}}, "run-1", zap.NewNop())
	if err := sDisabled.Start(context.Background()); err != nil {
		t.Fatalf("disabled Start returned error: %v", err)
	}

	// resolveTarget expands RunID and trims trailing slash
	s := NewSyncer(&config.OutputConfig{
		LocalDir: t.TempDir(),
		Sync: &config.SyncConfig{
			Enabled: true,
			Target:  "gs://bucket/runs/{{ .RunID }}/{{.RunID}}/",
		},
	}, "run-42", zap.NewNop())

	got := s.resolveTarget()
	if got != "gs://bucket/runs/run-42/run-42" {
		t.Errorf("resolveTarget() = %q", got)
	}

	// uploadFile rejects unsupported schemes
	if err := s.uploadFile(context.Background(), "a", "ftp://bucket/a"); err == nil || !strings.Contains(err.Error(), "unsupported sync target scheme") {
		t.Errorf("expected unsupported scheme error, got %v", err)
	}

	// syncOnce walks local files without aborting on upload errors
	dir := s.cfg.LocalDir
	if err := os.WriteFile(filepath.Join(dir, "metrics.json"), []byte(`{}`), 0o644); err != nil {
		t.Fatalf("write file: %v", err)
	}
	s.cfg.Sync.Target = "unsupported://bucket/out"
	if err := s.syncOnce(context.Background()); err != nil {
		t.Fatalf("syncOnce returned unexpected error: %v", err)
	}
}

func TestSinkEngine_AtomicPOSIXAndFHIRBundle(t *testing.T) {
	tmp := t.TempDir()
	stageDir := filepath.Join(tmp, "stage", "fhir")
	exportDir := filepath.Join(tmp, "exports", "fhir")
	if err := os.MkdirAll(stageDir, 0o755); err != nil {
		t.Fatal(err)
	}

	validBundle := `{
  "resourceType": "Bundle",
  "type": "collection",
  "entry": [
    {
      "resource": {
        "resourceType": "DiagnosticReport",
        "status": "final"
      }
    }
  ]
}`
	if err := os.WriteFile(filepath.Join(stageDir, "case1.bundle.json"), []byte(validBundle), 0o644); err != nil {
		t.Fatal(err)
	}

	engine := NewSinkEngine([]config.SinkConfig{
		{
			ID:            "ehds_fhir_bundle_export",
			Type:          "fhir-bundle",
			WatchGlob:     filepath.Join(stageDir, "*.bundle.json"),
			TargetURI:     "file://" + exportDir + "/{{.RunID}}/",
			EnforceStatus: "preliminary",
		},
	}, "run-77", "GRANT-PRAD-01", zap.NewNop())

	if err := engine.CommitOnce(context.Background()); err != nil {
		t.Fatalf("CommitOnce failed: %v", err)
	}

	outPath := filepath.Join(exportDir, "run-77", "case1.bundle.json")
	rawOut, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("expected exported FHIR bundle at %q: %v", outPath, err)
	}
	outStr := string(rawOut)
	if !strings.Contains(outStr, `"RUO_PRELIMINARY"`) || !strings.Contains(outStr, `"preliminary"`) {
		t.Fatalf("expected RUO_PRELIMINARY and status=preliminary in stamped bundle:\n%s", outStr)
	}

	// Non-Bundle JSON must be rejected.
	if err := os.WriteFile(filepath.Join(stageDir, "bad.bundle.json"), []byte(`{"resourceType":"Patient"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := engine.CommitOnce(context.Background()); err == nil {
		t.Fatalf("expected error for non-Bundle FHIR JSON")
	}
}

func TestSinkEngine_ParquetValidation(t *testing.T) {
	tmp := t.TempDir()
	good := filepath.Join(tmp, "good.parquet")
	bad := filepath.Join(tmp, "bad.parquet")

	validBytes := append([]byte("PAR1"), make([]byte, 8)...)
	validBytes = append(validBytes, []byte("PAR1")...)
	if err := os.WriteFile(good, validBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := ValidateParquetFile(good); err != nil {
		t.Fatalf("expected valid parquet to pass, got %v", err)
	}

	if err := os.WriteFile(bad, []byte("PAR1truncated"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := ValidateParquetFile(bad); err == nil {
		t.Fatalf("expected truncated parquet to fail validation")
	}
}

func TestSinkEngine_S3UploadMock(t *testing.T) {
	var gotPath string
	var gotBody string
	s3Mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			gotPath = r.URL.Path
			b, _ := io.ReadAll(r.Body)
			gotBody = string(b)
			w.Header().Set("ETag", `"mock-etag"`)
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer s3Mock.Close()

	tmp := t.TempDir()
	secretDir := t.TempDir()
	secretFile := filepath.Join(secretDir, "minio-secret.json")
	if err := os.WriteFile(secretFile, []byte(`{"access_key_id":"minioadmin","secret_access_key":"minioadmin"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	stageFile := filepath.Join(tmp, "metrics.json")
	if err := os.WriteFile(stageFile, []byte(`{"auc":0.91}`), 0o644); err != nil {
		t.Fatal(err)
	}

	engine := NewSinkEngine([]config.SinkConfig{
		{
			ID:        "minio_store",
			Type:      "s3",
			WatchGlob: filepath.Join(tmp, "*.json"),
			Endpoint:  s3Mock.URL,
			Bucket:    "study-artifacts",
			Prefix:    "runs/{{.RunID}}/",
			Region:    "us-east-1",
			Auth: &config.AuthConfig{
				Type:      "aws_sigv4",
				SecretRef: "file://" + secretFile,
			},
		},
	}, "run-99", "", zap.NewNop())

	if err := engine.CommitOnce(context.Background()); err != nil {
		t.Fatalf("S3 CommitOnce failed: %v", err)
	}
	if gotPath != "/study-artifacts/runs/run-99/metrics.json" {
		t.Fatalf("unexpected S3 PUT path: %q", gotPath)
	}
	if gotBody != `{"auc":0.91}` {
		t.Fatalf("unexpected S3 PUT body: %q", gotBody)
	}
}

func TestSinkEngine_FsnotifyCommit(t *testing.T) {
	tmp := t.TempDir()
	stageDir := filepath.Join(tmp, "stage")
	dstDir := filepath.Join(tmp, "dst")
	if err := os.MkdirAll(stageDir, 0o755); err != nil {
		t.Fatal(err)
	}

	engine := NewSinkEngine([]config.SinkConfig{
		{
			ID:        "posix_watch",
			Type:      "posix",
			WatchGlob: filepath.Join(stageDir, "*.txt"),
			TargetURI: "file://" + dstDir + "/",
		},
	}, "run-1", "", zap.NewNop())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- engine.Run(ctx, 10*time.Second)
	}()

	time.Sleep(50 * time.Millisecond)
	if err := os.WriteFile(filepath.Join(stageDir, "hello.txt"), []byte("committed-via-fsnotify"), 0o644); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(2 * time.Second)
	dstFile := filepath.Join(dstDir, "hello.txt")
	for time.Now().Before(deadline) {
		if b, err := os.ReadFile(dstFile); err == nil && string(b) == "committed-via-fsnotify" {
			cancel()
			<-done
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	cancel()
	<-done
	t.Fatalf("expected fsnotify to commit %q within 2s", dstFile)
}

package vfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"go.uber.org/zap"
)

// S3Fetcher implements RemoteFetcher for AWS S3 (and S3-compatible) objects
// with a high-concurrency HTTP transport and bounded per-attempt timeouts.
type S3Fetcher struct {
	client       *s3.Client
	region       string
	endpoint     string
	anonymous    bool
	log          *zap.Logger
	mu           sync.Mutex
	blockTimeout time.Duration
	maxAttempts  int
	fetchCount   int64
	bytesRead    int64
}

// NewS3Fetcher creates an S3Fetcher using default AWS credential resolution.
func NewS3Fetcher(client *s3.Client, log *zap.Logger) *S3Fetcher {
	if log == nil {
		log = zap.NewNop()
	}
	return &S3Fetcher{
		client:       client,
		region:       "us-east-1",
		log:          log,
		blockTimeout: DefaultBlockFetchTimeout,
		maxAttempts:  defaultBlockMaxAttempts,
	}
}

// NewConfigurableS3Fetcher creates an S3Fetcher with explicit region, custom endpoint,
// and optional anonymous unsigned request mode (for AWS Open Data public buckets).
func NewConfigurableS3Fetcher(region, endpoint string, anonymous bool, log *zap.Logger) *S3Fetcher {
	if log == nil {
		log = zap.NewNop()
	}
	if region == "" {
		region = "us-east-1"
	}
	return &S3Fetcher{
		region:       region,
		endpoint:     endpoint,
		anonymous:    anonymous,
		log:          log,
		blockTimeout: DefaultBlockFetchTimeout,
		maxAttempts:  defaultBlockMaxAttempts,
	}
}

// Init lazily initialises the S3 client with a high-concurrency HTTP connection pool
// (MaxIdleConnsPerHost=64 instead of Go's default 2) to prevent WAN Range head-of-line blocking.
func (f *S3Fetcher) Init(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.client != nil {
		return nil
	}

	httpClient := &http.Client{
		Transport: NewTunedHTTPTransport(),
	}

	region := f.region
	if region == "" {
		region = "us-east-1"
	}
	loadOpts := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithHTTPClient(httpClient),
		awsconfig.WithRegion(region),
		awsconfig.WithRetryMaxAttempts(5),
	}
	if f.anonymous {
		loadOpts = append(loadOpts, awsconfig.WithCredentialsProvider(aws.AnonymousCredentials{}))
	}

	cfg, err := awsconfig.LoadDefaultConfig(ctx, loadOpts...)
	if err != nil {
		return fmt.Errorf("s3 fetcher: load AWS config: %w", err)
	}

	var clientOpts []func(*s3.Options)
	if f.endpoint != "" {
		clientOpts = append(clientOpts, func(o *s3.Options) {
			o.BaseEndpoint = aws.String(f.endpoint)
			o.UsePathStyle = true
		})
	}

	f.client = s3.NewFromConfig(cfg, clientOpts...)
	f.log.Info("S3 fetcher initialized with tuned connection pool",
		zap.String("region", region),
		zap.Bool("anonymous", f.anonymous),
	)
	return nil
}

// FetchBlock reads a byte range from an S3 object with bounded per-attempt timeout and retry backoff.
func (f *S3Fetcher) FetchBlock(ctx context.Context, remoteRef string, offset, length int64) ([]byte, error) {
	if err := f.Init(ctx); err != nil {
		return nil, err
	}

	bucket, key, err := parseS3URI(remoteRef)
	if err != nil {
		return nil, err
	}

	rangeHeader := fmt.Sprintf("bytes=%d-%d", offset, offset+length-1)
	timeout := f.blockTimeout
	if timeout <= 0 {
		timeout = DefaultBlockFetchTimeout
	}
	attempts := f.maxAttempts
	if attempts < 1 {
		attempts = 1
	}

	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		attemptCtx, cancel := context.WithTimeout(ctx, timeout)
		data, err := f.fetchRangeOnce(attemptCtx, bucket, key, rangeHeader, length)
		cancel()
		if err == nil {
			return data, nil
		}
		lastErr = err
		if errors.Is(err, context.Canceled) || attempt == attempts {
			break
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(attempt*400) * time.Millisecond):
		}
	}
	return nil, lastErr
}

func (f *S3Fetcher) fetchRangeOnce(ctx context.Context, bucket, key, rangeHeader string, length int64) ([]byte, error) {
	out, err := f.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
		Range:  aws.String(rangeHeader),
	})
	if err != nil {
		return nil, fmt.Errorf("s3 fetcher: get s3://%s/%s range=%s: %w",
			bucket, key, rangeHeader, err)
	}
	defer out.Body.Close()

	var buf bytes.Buffer
	buf.Grow(int(length))
	n, err := io.Copy(&buf, out.Body)
	if err != nil {
		return nil, fmt.Errorf("s3 fetcher: read body: %w", err)
	}

	atomic.AddInt64(&f.fetchCount, 1)
	atomic.AddInt64(&f.bytesRead, n)

	return buf.Bytes(), nil
}

// FileSize returns the size of an S3 object via HeadObject.
func (f *S3Fetcher) FileSize(ctx context.Context, remoteRef string) (int64, error) {
	if err := f.Init(ctx); err != nil {
		return 0, err
	}

	bucket, key, err := parseS3URI(remoteRef)
	if err != nil {
		return 0, err
	}

	headCtx, cancel := context.WithTimeout(ctx, DefaultBlockFetchTimeout)
	defer cancel()

	head, err := f.client.HeadObject(headCtx, &s3.HeadObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return 0, fmt.Errorf("s3 fetcher: head s3://%s/%s: %w", bucket, key, err)
	}

	if head.ContentLength != nil {
		return *head.ContentLength, nil
	}
	return 0, nil
}

func (f *S3Fetcher) FetchCount() int64 {
	return atomic.LoadInt64(&f.fetchCount)
}

func (f *S3Fetcher) BytesRead() int64 {
	return atomic.LoadInt64(&f.bytesRead)
}

func parseS3URI(uri string) (bucket, key string, err error) {
	const prefix = "s3://"
	if len(uri) <= len(prefix) || uri[:len(prefix)] != prefix {
		return "", "", fmt.Errorf("s3 fetcher: invalid URI (not s3://): %q", uri)
	}
	rest := uri[len(prefix):]
	for i := 0; i < len(rest); i++ {
		if rest[i] == '/' {
			bucket = rest[:i]
			key = rest[i+1:]
			if bucket == "" || key == "" {
				return "", "", fmt.Errorf("s3 fetcher: empty bucket or key in URI: %q", uri)
			}
			return bucket, key, nil
		}
	}
	return "", "", fmt.Errorf("s3 fetcher: no key path in URI: %q", uri)
}

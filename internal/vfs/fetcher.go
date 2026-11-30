package vfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const (
	// DefaultBlockFetchTimeout bounds single HTTP/S3 block transfers so stalled WAN sockets
	// fail fast and retry instead of hanging on the kernel TCP RTO (~15.2 min).
	DefaultBlockFetchTimeout = 30 * time.Second

	defaultBlockMaxAttempts = 3
)

// NewTunedHTTPTransport constructs a high-concurrency HTTP/1.1 + HTTP/2 transport
// eliminating Go's default MaxIdleConnsPerHost=2 bottleneck during multi-block Range streaming.
func NewTunedHTTPTransport() *http.Transport {
	return &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          256,
		MaxIdleConnsPerHost:   64,
		MaxConnsPerHost:       64,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 15 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
}

// RemoteFetcher abstracts byte-range retrieval from a remote source.
type RemoteFetcher interface {
	FetchBlock(ctx context.Context, remoteRef string, offset int64, length int64) ([]byte, error)
	FileSize(ctx context.Context, remoteRef string) (int64, error)
}

// HTTPFetcher implements RemoteFetcher using HTTP Range requests (RFC 7233)
// with connection-pooled transport, bounded per-attempt timeouts, and retry backoff.
type HTTPFetcher struct {
	client       *http.Client
	attemptLimit int
	blockTimeout time.Duration
	bytesFetched atomic.Int64
	fetchCount   atomic.Int64
}

// NewHTTPFetcher creates a new HTTP-based remote fetcher.
func NewHTTPFetcher(client *http.Client) *HTTPFetcher {
	if client == nil {
		client = &http.Client{
			Transport: NewTunedHTTPTransport(),
		}
	}
	return &HTTPFetcher{
		client:       client,
		attemptLimit: defaultBlockMaxAttempts,
		blockTimeout: DefaultBlockFetchTimeout,
	}
}

// FetchBlock downloads bytes [offset, offset+length) from remoteRef using HTTP Range.
func (f *HTTPFetcher) FetchBlock(ctx context.Context, remoteRef string, offset int64, length int64) ([]byte, error) {
	maxAttempts := f.attemptLimit
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	timeout := f.blockTimeout
	if timeout <= 0 {
		timeout = DefaultBlockFetchTimeout
	}

	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		attemptCtx, cancel := context.WithTimeout(ctx, timeout)
		data, retryable, err := f.fetchBlockOnce(attemptCtx, remoteRef, offset, length)
		cancel()
		if err == nil {
			return data, nil
		}
		lastErr = err
		if !retryable || attempt == maxAttempts {
			break
		}
		backoff := time.Duration(attempt*150) * time.Millisecond
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(backoff):
		}
	}
	return nil, lastErr
}

func (f *HTTPFetcher) fetchBlockOnce(ctx context.Context, remoteRef string, offset int64, length int64) ([]byte, bool, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", remoteRef, nil)
	if err != nil {
		return nil, false, fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, offset+length-1))

	resp, err := f.client.Do(req)
	if err != nil {
		retryable := !errors.Is(err, context.Canceled)
		return nil, retryable, fmt.Errorf("fetch block at offset %d: %w", offset, err)
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusPartialContent: // 206
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			return nil, true, fmt.Errorf("read block body: %w", err)
		}
		f.bytesFetched.Add(int64(len(data)))
		f.fetchCount.Add(1)
		return data, false, nil

	case http.StatusOK: // 200
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			return nil, true, fmt.Errorf("read full body: %w", err)
		}
		end := offset + length
		if end > int64(len(data)) {
			end = int64(len(data))
		}
		if offset >= int64(len(data)) {
			return nil, false, fmt.Errorf("offset %d beyond file size %d", offset, len(data))
		}
		block := data[offset:end]
		f.bytesFetched.Add(int64(len(block)))
		f.fetchCount.Add(1)
		return block, false, nil

	case http.StatusRequestedRangeNotSatisfiable: // 416
		return nil, false, fmt.Errorf("range not satisfiable: offset=%d length=%d", offset, length)

	case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout, http.StatusInternalServerError:
		return nil, true, fmt.Errorf("transient HTTP status %d for %s", resp.StatusCode, remoteRef)

	default:
		return nil, false, fmt.Errorf("unexpected HTTP status %d for %s", resp.StatusCode, remoteRef)
	}
}

// FileSize returns the total size of the remote file via a HEAD request.
func (f *HTTPFetcher) FileSize(ctx context.Context, remoteRef string) (int64, error) {
	reqCtx, cancel := context.WithTimeout(ctx, DefaultBlockFetchTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, "HEAD", remoteRef, nil)
	if err != nil {
		return 0, fmt.Errorf("create HEAD request: %w", err)
	}

	resp, err := f.client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("HEAD request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("HEAD returned status %d", resp.StatusCode)
	}

	if cl := resp.Header.Get("Content-Length"); cl != "" {
		size, err := strconv.ParseInt(cl, 10, 64)
		if err == nil && size > 0 {
			return size, nil
		}
	}

	return 0, fmt.Errorf("unable to determine file size for %s", remoteRef)
}

func (f *HTTPFetcher) BytesFetched() int64 {
	return f.bytesFetched.Load()
}

func (f *HTTPFetcher) FetchCount() int64 {
	return f.fetchCount.Load()
}

// ResolveRemoteURL converts a scheme-qualified RemoteRef to a fetchable HTTP URL.
func ResolveRemoteURL(remoteRef string, baseEndpoints map[string]string) (string, error) {
	switch {
	case strings.HasPrefix(remoteRef, "http://"), strings.HasPrefix(remoteRef, "https://"):
		return remoteRef, nil

	case strings.HasPrefix(remoteRef, "omero://image/"):
		imageID := strings.TrimPrefix(remoteRef, "omero://image/")
		base, ok := baseEndpoints["omero"]
		if !ok {
			return "", fmt.Errorf("no OMERO endpoint configured for ref %s", remoteRef)
		}
		return fmt.Sprintf("%s/webclient/annotation/%s", base, imageID), nil

	case strings.HasPrefix(remoteRef, "wado-rs://"):
		path := strings.TrimPrefix(remoteRef, "wado-rs://")
		base, ok := baseEndpoints["orthanc"]
		if !ok {
			return "", fmt.Errorf("no Orthanc endpoint configured for ref %s", remoteRef)
		}
		return fmt.Sprintf("%s/wado-rs/%s", base, path), nil

	default:
		return "", fmt.Errorf("unsupported remote ref scheme: %s", remoteRef)
	}
}

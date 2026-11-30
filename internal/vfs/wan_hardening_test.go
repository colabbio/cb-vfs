package vfs

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"
)

// TestSingleflightCoalescesConcurrentBlockMisses verifies that 32 concurrent goroutines
// reading the same uncached 1 MB block trigger exactly 1 remote HTTP Range request
// and pass `-race` cleanly.
func TestSingleflightCoalescesConcurrentBlockMisses(t *testing.T) {
	const blockSize = 1 * 1024 * 1024
	fileData := make([]byte, 2*blockSize)
	for i := range fileData {
		fileData[i] = byte((i * 7) % 251)
	}

	var remoteCalls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		remoteCalls.Add(1)
		time.Sleep(40 * time.Millisecond) // Hold in-flight so all goroutines overlap
		var start, end int64
		fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end)
		if end >= int64(len(fileData)) {
			end = int64(len(fileData)) - 1
		}
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(fileData[start : end+1])
	}))
	defer server.Close()

	bm, err := NewBlockManager(blockSize, filepath.Join(t.TempDir(), "cache"), 32*blockSize, NewHTTPFetcher(server.Client()), zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	bm.RegisterFile("coalesce.svs", server.URL, int64(len(fileData)))

	const readers = 32
	var wg sync.WaitGroup
	errs := make(chan error, readers)
	for g := 0; g < readers; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, 4096)
			n, rerr := bm.ReadAt(context.Background(), "coalesce.svs", buf, 128)
			if rerr != nil {
				errs <- rerr
				return
			}
			if n != len(buf) || buf[0] != fileData[128] {
				errs <- fmt.Errorf("unexpected bytes read: n=%d", n)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatalf("concurrent ReadAt failed: %v", e)
	}

	if got := remoteCalls.Load(); got != 1 {
		t.Fatalf("expected singleflight to issue exactly 1 remote request, got %d", got)
	}
	stats := bm.GetStats()
	if stats.MissCount != 1 {
		t.Fatalf("expected MissCount=1, got %d", stats.MissCount)
	}
}

// TestL2FormatAwarePrefetchWiredEndToEnd verifies that reading block 0 of a .svs file
// automatically triggers L2 TIFFPrefetcher.OnFileOpen to pre-warm the distant IFD block,
// and that worker concurrency remains strictly bounded.
func TestL2FormatAwarePrefetchWiredEndToEnd(t *testing.T) {
	// Use DefaultBlockSize (4 MB) because TIFFPrefetcher computes IFD block index against DefaultBlockSize.
	fileData := make([]byte, 4*DefaultBlockSize)
	// Write little-endian TIFF header pointing IFD to block 2 (offset = 2 * DefaultBlockSize + 64)
	ifdOffset := uint32(2*DefaultBlockSize + 64)
	fileData[0] = 'I'
	fileData[1] = 'I'
	fileData[2] = 42
	fileData[3] = 0
	fileData[4] = byte(ifdOffset)
	fileData[5] = byte(ifdOffset >> 8)
	fileData[6] = byte(ifdOffset >> 16)
	fileData[7] = byte(ifdOffset >> 24)

	var inFlight, maxObserved atomic.Int64
	block2Fetched := make(chan struct{}, 1)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cur := inFlight.Add(1)
		for {
			prev := maxObserved.Load()
			if cur <= prev || maxObserved.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer inFlight.Add(-1)

		time.Sleep(15 * time.Millisecond)
		var start, end int64
		fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end)
		if end >= int64(len(fileData)) {
			end = int64(len(fileData)) - 1
		}
		if start == 2*DefaultBlockSize {
			select {
			case block2Fetched <- struct{}{}:
			default:
			}
		}
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(fileData[start : end+1])
	}))
	defer server.Close()

	bm, err := NewBlockManager(DefaultBlockSize, filepath.Join(t.TempDir(), "cache"), 10*DefaultBlockSize, NewHTTPFetcher(server.Client()), zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	// Configure readAhead=0 so ONLY L2 OnFileOpen can request block 2, and concurrency=2
	pf := NewPrefetcher(bm, 1, 2, zap.NewNop())
	pf.readAheadBlocks = 0
	defer pf.Stop()
	bm.SetPrefetcher(pf)
	pf.RegisterFileExtension("slide.svs", ".svs")
	bm.RegisterFile("slide.svs", server.URL, int64(len(fileData)))

	buf := make([]byte, 64)
	if _, err := bm.ReadAt(context.Background(), "slide.svs", buf, 0); err != nil {
		t.Fatalf("ReadAt block 0: %v", err)
	}

	select {
	case <-block2Fetched:
		// Success: L2 OnFileOpen automatically prefetched IFD block 2!
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for L2 TIFFPrefetcher.OnFileOpen to prefetch IFD block 2")
	}

	if peak := maxObserved.Load(); peak > 3 {
		t.Fatalf("worker pool exceeded concurrency bound: peak in-flight=%d", peak)
	}
}

// TestHTTPFetcherRetriesTransient503 verifies fast retry recovery on transient WAN errors.
func TestHTTPFetcherRetriesTransient503(t *testing.T) {
	var attempts atomic.Int32
	payload := []byte("hello-medvfs-retry")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if attempts.Add(1) < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload)
	}))
	defer server.Close()

	f := NewHTTPFetcher(server.Client())
	f.blockTimeout = 2 * time.Second
	data, err := f.FetchBlock(context.Background(), server.URL, 0, int64(len(payload)))
	if err != nil {
		t.Fatalf("expected retry recovery on 3rd attempt, got error: %v", err)
	}
	if string(data) != string(payload) {
		t.Fatalf("unexpected payload %q", string(data))
	}
	if attempts.Load() != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts.Load())
	}
}

package vfs

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/colabbio/medvfs/internal/config"
	"go.uber.org/zap"
	"gopkg.in/yaml.v3"
)

func TestTieredCacheConfigAndPerSourceBlockRouting(t *testing.T) {
	defaultDir := filepath.Join(t.TempDir(), "default")
	nvmeDir := filepath.Join(t.TempDir(), "hot_nvme")
	ssdDir := filepath.Join(t.TempDir(), "warm_ssd")

	yamlCfg := `
version: "1"
serve:
  fuse:
    mount_point: /data/vfs
    cache_dir: ` + defaultDir + `
    cache_tiers:
      hot_nvme:
        path: ` + nvmeDir + `
        max_gb: 150
      warm_ssd:
        path: ` + ssdDir + `
        max_gb: 500
sources:
  - id: wsi_raw
    type: files
    cache_tier: hot_nvme
    materialize:
      output: images/manifest.csv
  - id: genomics_bam
    type: genomics
    cache_tier: warm_ssd
    materialize:
      output: genomics/manifest.csv
  - id: misc_aux
    type: files
    materialize:
      output: misc/manifest.csv
`
	var parsed config.VFSConfig
	if err := yaml.Unmarshal([]byte(yamlCfg), &parsed); err != nil {
		t.Fatalf("yaml.Unmarshal: %v", err)
	}
	if parsed.Serve == nil || parsed.Serve.FUSE == nil || len(parsed.Serve.FUSE.CacheTiers) != 2 {
		t.Fatalf("expected 2 cache_tiers parsed, got %+v", parsed.Serve)
	}

	fvfs, err := NewFUSEVFS(parsed.Serve.FUSE)
	if err != nil {
		t.Fatalf("NewFUSEVFS: %v", err)
	}
	fvfs.ConfigureSourceTiers(parsed.Sources)

	// Swap fetcher with an in-memory mock for deterministic block reads
	payload := []byte("TIERED-BLOCK-DATA-0123456789ABCDEF")
	fvfs.bm.fetcher = &mockFetcher{data: payload}

	fvfs.bm.RegisterFileWithSource("wsi_raw", "slide1.svs", "gs://bucket/slide1.svs", int64(len(payload)))
	fvfs.bm.RegisterFileWithSource("genomics_bam", "sample1.bam", "gs://bucket/sample1.bam", int64(len(payload)))
	fvfs.bm.RegisterFileWithSource("misc_aux", "notes.txt", "gs://bucket/notes.txt", int64(len(payload)))

	ctx := context.Background()
	buf := make([]byte, len(payload))
	for _, fid := range []string{"slide1.svs", "sample1.bam", "notes.txt"} {
		if _, err := fvfs.bm.ReadAt(ctx, fid, buf, 0); err != nil {
			t.Fatalf("ReadAt(%s): %v", fid, err)
		}
	}

	assertBlockInDir := func(dir, fileID string) {
		t.Helper()
		p := fvfs.bm.blockPathInDir(dir, fileID, 0)
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("expected block for %s in %s (%s): %v", fileID, dir, p, err)
		}
	}

	assertBlockInDir(nvmeDir, "slide1.svs")
	assertBlockInDir(ssdDir, "sample1.bam")
	assertBlockInDir(defaultDir, "notes.txt")

	// Ensure slide1.svs was NOT written to defaultDir
	if _, err := os.Stat(fvfs.bm.blockPathInDir(defaultDir, "slide1.svs", 0)); !os.IsNotExist(err) {
		t.Fatalf("did not expect slide1.svs in defaultDir")
	}
	_ = zap.NewNop()
}

type mockFetcher struct {
	data []byte
}

func (m *mockFetcher) FetchBlock(_ context.Context, _ string, offset, length int64) ([]byte, error) {
	end := offset + length
	if end > int64(len(m.data)) {
		end = int64(len(m.data))
	}
	out := make([]byte, end-offset)
	copy(out, m.data[offset:end])
	return out, nil
}

func (m *mockFetcher) FileSize(_ context.Context, _ string) (int64, error) {
	return int64(len(m.data)), nil
}

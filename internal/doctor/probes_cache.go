package doctor

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/colabbio/medvfs/internal/config"
	"golang.org/x/sys/unix"
)

const (
	fsMagicNFS   = 0x6969
	fsMagicFUSE  = 0x65735546
	fsMagicLustre = 0x0bd00bd0
)

func resolveCacheDir(opts Options, cfg *config.VFSConfig) string {
	if opts.CacheDir != "" {
		return opts.CacheDir
	}
	if cfg != nil && cfg.Serve != nil && cfg.Serve.FUSE != nil && cfg.Serve.FUSE.CacheDir != "" {
		return cfg.Serve.FUSE.CacheDir
	}
	return filepath.Join(os.TempDir(), "medvfs-cache")
}

func nearestExistingPath(p string) string {
	cur := filepath.Clean(p)
	for {
		if _, err := os.Stat(cur); err == nil {
			return cur
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return cur
		}
		cur = parent
	}
}

func runCacheSuite(ctx context.Context, opts Options, cfg *config.VFSConfig) []CheckResult {
	cacheDir := resolveCacheDir(opts, cfg)
	checks := []CheckResult{
		probeCacheCapacity(cacheDir, cfg),
		probeCacheFilesystem(cacheDir),
	}
	if opts.ProbeIO {
		checks = append(checks, probeCacheIOBenchmark(ctx, cacheDir))
	} else {
		checks = append(checks, CheckResult{
			ID:      "CACHE-03",
			Suite:   "CACHE",
			Title:   "NVMe 4 MB Block I/O & Kill-Switch Unlink Benchmark",
			Status:  StatusSkip,
			Summary: "Skipped (pass --probe-io to run 64 MiB write/read/unlink microbenchmark)",
		})
	}
	return checks
}

func probeCacheCapacity(cacheDir string, cfg *config.VFSConfig) CheckResult {
	start := time.Now()
	res := CheckResult{
		ID:    "CACHE-01",
		Suite: "CACHE",
		Title: "Cache Directory Writability & Free Capacity",
	}

	probeTarget := nearestExistingPath(cacheDir)
	var st unix.Statfs_t
	if err := unix.Statfs(probeTarget, &st); err != nil {
		res.DurationMs = time.Since(start).Milliseconds()
		res.Status = StatusFail
		res.Summary = fmt.Sprintf("statfs(%q) failed: %v", probeTarget, err)
		res.Remediation = "Verify `serve.fuse.cache_dir` or `--cache-dir` points to an existing, accessible directory."
		return res
	}

	freeBytes := st.Bavail * uint64(st.Bsize)
	freeGB := float64(freeBytes) / (1024 * 1024 * 1024)

	requiredGB := 1.0
	if cfg != nil && cfg.Serve != nil && cfg.Serve.FUSE != nil && cfg.Serve.FUSE.CacheMaxGB > 0 {
		requiredGB = float64(cfg.Serve.FUSE.CacheMaxGB)
	}

	// Verify write permission by creating/removing a tiny probe file if cacheDir exists,
	// or checking parent writeability if cacheDir does not exist yet.
	writeErr := testDirWritable(probeTarget)
	res.DurationMs = time.Since(start).Milliseconds()
	if writeErr != nil {
		res.Status = StatusFail
		res.Summary = fmt.Sprintf("Cache path %q is not writable: %v", cacheDir, writeErr)
		res.Remediation = fmt.Sprintf("Grant write permissions or point `--cache-dir` to a writable local NVMe path (e.g. `$TMPDIR`).")
		return res
	}

	if freeGB < requiredGB {
		res.Status = StatusFail
		res.Summary = fmt.Sprintf("Insufficient free disk at %q: %.2f GiB free < %.2f GiB required", cacheDir, freeGB, requiredGB)
		res.Remediation = "Reduce `serve.fuse.cache_max_gb` or move `cache_dir` to a larger NVMe volume."
		return res
	}
	if freeGB < requiredGB*1.2 {
		res.Status = StatusWarn
		res.Summary = fmt.Sprintf("Low disk headroom at %q: %.2f GiB free (<20%% above %.2f GiB max)", cacheDir, freeGB, requiredGB)
		res.Remediation = "Keep >=20% free space headroom for `.parquet` snapshots and LRU block churn."
		return res
	}

	res.Status = StatusPass
	res.Summary = fmt.Sprintf("%q writable · %.2f GiB free (inodes free: %d)", cacheDir, freeGB, st.Ffree)
	res.Details = map[string]any{"cache_dir": cacheDir, "free_gib": freeGB, "free_inodes": st.Ffree}
	return res
}

func probeCacheFilesystem(cacheDir string) CheckResult {
	start := time.Now()
	res := CheckResult{
		ID:    "CACHE-02",
		Suite: "CACHE",
		Title: "Cache Filesystem Type (Local NVMe vs Network/FUSE)",
	}

	probeTarget := nearestExistingPath(cacheDir)
	var st unix.Statfs_t
	if err := unix.Statfs(probeTarget, &st); err != nil {
		res.DurationMs = time.Since(start).Milliseconds()
		res.Status = StatusWarn
		res.Summary = fmt.Sprintf("Unable to inspect filesystem type for %q: %v", probeTarget, err)
		return res
	}

	res.DurationMs = time.Since(start).Milliseconds()
	switch uint64(st.Type) {
	case fsMagicNFS, fsMagicLustre, fsMagicFUSE:
		res.Status = StatusWarn
		res.Summary = fmt.Sprintf("Cache dir %q resides on network/FUSE filesystem (magic=0x%x)", cacheDir, uint64(st.Type))
		res.Remediation = "Point `serve.fuse.cache_dir` to local NVMe (`$TMPDIR` or `/scratch`) for low-latency epoch hits and fast Kill-Switch eviction."
	default:
		res.Status = StatusPass
		res.Summary = fmt.Sprintf("Local filesystem detected for %q (magic=0x%x)", cacheDir, uint64(st.Type))
	}
	return res
}

func probeCacheIOBenchmark(ctx context.Context, cacheDir string) CheckResult {
	start := time.Now()
	res := CheckResult{
		ID:    "CACHE-03",
		Suite: "CACHE",
		Title: "NVMe 4 MB Block I/O & Kill-Switch Unlink Benchmark",
	}

	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		res.DurationMs = time.Since(start).Milliseconds()
		res.Status = StatusFail
		res.Summary = fmt.Sprintf("Cannot create cache dir %q: %v", cacheDir, err)
		return res
	}

	const (
		numBlocks = 16
		blockSize = 4 * 1024 * 1024 // 4 MiB
	)

	payload := make([]byte, blockSize)
	_, _ = rand.Read(payload[:4096])

	paths := make([]string, 0, numBlocks)
	defer func() {
		for _, p := range paths {
			_ = os.Remove(p)
		}
	}()

	writeStart := time.Now()
	for i := 0; i < numBlocks; i++ {
		if ctx.Err() != nil {
			res.DurationMs = time.Since(start).Milliseconds()
			res.Status = StatusFail
			res.Summary = fmt.Sprintf("Benchmark aborted: %v", ctx.Err())
			return res
		}
		p := filepath.Join(cacheDir, fmt.Sprintf(".medvfs-doctor-%d-%d.blk", os.Getpid(), i))
		if err := os.WriteFile(p, payload, 0o600); err != nil {
			res.DurationMs = time.Since(start).Milliseconds()
			res.Status = StatusFail
			res.Summary = fmt.Sprintf("Write failed at block %d: %v", i, err)
			return res
		}
		paths = append(paths, p)
	}
	writeDur := time.Since(writeStart)

	readBuf := make([]byte, 4096)
	readStart := time.Now()
	for _, p := range paths {
		f, err := os.Open(p)
		if err == nil {
			_, _ = f.ReadAt(readBuf, 4096)
			_ = f.Close()
		}
	}
	readDur := time.Since(readStart)

	unlinkStart := time.Now()
	for _, p := range paths {
		_ = os.Remove(p)
	}
	unlinkDur := time.Since(unlinkStart)
	paths = nil

	totalMB := float64(numBlocks*blockSize) / (1024 * 1024)
	writeMBps := totalMB / writeDur.Seconds()
	unlinkMs := float64(unlinkDur.Microseconds()) / 1000.0
	extrapolated1024Ms := unlinkMs * (1024.0 / float64(numBlocks))

	res.DurationMs = time.Since(start).Milliseconds()
	res.Details = map[string]any{
		"write_mb_s":                   writeMBps,
		"random_read_ms":               readDur.Milliseconds(),
		"unlink_16_ms":                 unlinkDur.Milliseconds(),
		"extrapolated_1024_unlink_ms":  extrapolated1024Ms,
	}

	if extrapolated1024Ms > 100.0 {
		res.Status = StatusWarn
		res.Summary = fmt.Sprintf("64 MiB write=%.1f MB/s · extrapolated 1024-blk Kill-Switch unlink=%.1f ms (>100 ms)", writeMBps, extrapolated1024Ms)
		res.Remediation = "Use faster local NVMe storage for `cache_dir` to keep DPO Hot Kill-Switch eviction under 100 ms."
		return res
	}

	res.Status = StatusPass
	res.Summary = fmt.Sprintf("64 MiB write=%.1f MB/s · random 4KB read=%dms · 1024-blk Kill-Switch est.=%.1f ms",
		writeMBps, readDur.Milliseconds(), extrapolated1024Ms)
	return res
}

func testDirWritable(dir string) error {
	f, err := os.CreateTemp(dir, ".medvfs-doctor-write-*")
	if err != nil {
		return err
	}
	name := f.Name()
	_ = f.Close()
	return os.Remove(name)
}

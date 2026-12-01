package vfs

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"
)

func TestBigTIFFAndClassicPyramidPrefetcher(t *testing.T) {
	tp := &TIFFPrefetcher{}

	// 1. BigTIFF (magic == 43 / 0x002B, little-endian 'II') with first IFD at 12 MB (block 3)
	bigHdr := make([]byte, 16)
	bigHdr[0], bigHdr[1] = 'I', 'I'
	binary.LittleEndian.PutUint16(bigHdr[2:4], 43) // BigTIFF magic
	binary.LittleEndian.PutUint16(bigHdr[4:6], 8)  // offsetByteSize = 8
	binary.LittleEndian.PutUint16(bigHdr[6:8], 0)  // reserved = 0
	binary.LittleEndian.PutUint64(bigHdr[8:16], uint64(3*DefaultBlockSize+256))

	openReqs := tp.OnFileOpen("slide_big.svs", bigHdr)
	if len(openReqs) != 1 || openReqs[0].Block != 3 || openReqs[0].Priority != PriorityHigh {
		t.Fatalf("expected BigTIFF OnFileOpen to enqueue PriorityHigh block 3, got %+v", openReqs)
	}

	// 2. BigTIFF IFD block (block 3): 4 monotonic entries including TileOffsets (324) array at block 7
	// and TileByteCounts (325) array at block 8, plus nextIFDOffset pointing to pyramid level 1 at block 12.
	ifdBuf := make([]byte, 256)
	pos := 16
	binary.LittleEndian.PutUint64(ifdBuf[pos:pos+8], 4) // 4 entries * 20 bytes = 80 bytes
	writeBigEntry := func(idx int, tag, fieldType uint16, count, valOrOff uint64) {
		off := pos + 8 + idx*20
		binary.LittleEndian.PutUint16(ifdBuf[off:off+2], tag)
		binary.LittleEndian.PutUint16(ifdBuf[off+2:off+4], fieldType)
		binary.LittleEndian.PutUint64(ifdBuf[off+4:off+12], count)
		binary.LittleEndian.PutUint64(ifdBuf[off+12:off+20], valOrOff)
	}
	writeBigEntry(0, 256, 4, 1, 50000)                           // ImageWidth
	writeBigEntry(1, 257, 4, 1, 40000)                           // ImageLength
	writeBigEntry(2, 324, 16, 1200, uint64(7*DefaultBlockSize))  // TileOffsets (LONG8 external table at block 7)
	writeBigEntry(3, 325, 16, 1200, uint64(8*DefaultBlockSize))  // TileByteCounts (LONG8 external table at block 8)
	nextOffPos := pos + 8 + 4*20
	binary.LittleEndian.PutUint64(ifdBuf[nextOffPos:nextOffPos+8], uint64(12*DefaultBlockSize+64)) // nextIFD at block 12

	loadedReqs := tp.OnBlockLoaded("slide_big.svs", 3, ifdBuf)
	gotBlocks := make(map[int]bool)
	for _, r := range loadedReqs {
		gotBlocks[r.Block] = true
	}
	for _, want := range []int{7, 8, 12} {
		if !gotBlocks[want] {
			t.Fatalf("expected BigTIFF OnBlockLoaded to prefetch structural block %d, got %+v", want, loadedReqs)
		}
	}

	// 3. Classic TIFF (magic == 42) multi-tile IFD with external TileOffsets array + nextIFD chain
	classicIFD := make([]byte, 128)
	cpos := 8
	binary.LittleEndian.PutUint16(classicIFD[cpos:cpos+2], 3) // 3 entries * 12 bytes
	writeClassic := func(idx int, tag, fieldType uint16, count, valOrOff uint32) {
		off := cpos + 2 + idx*12
		binary.LittleEndian.PutUint16(classicIFD[off:off+2], tag)
		binary.LittleEndian.PutUint16(classicIFD[off+2:off+4], fieldType)
		binary.LittleEndian.PutUint32(classicIFD[off+4:off+8], count)
		binary.LittleEndian.PutUint32(classicIFD[off+8:off+12], valOrOff)
	}
	writeClassic(0, 256, 4, 1, 30000)
	writeClassic(1, 257, 4, 1, 25000)
	writeClassic(2, 324, 4, 500, uint32(5*DefaultBlockSize)) // external TileOffsets array at block 5
	cNext := cpos + 2 + 3*12
	binary.LittleEndian.PutUint32(classicIFD[cNext:cNext+4], uint32(9*DefaultBlockSize)) // nextIFD at block 9

	cReqs := tp.OnBlockLoaded("slide_classic.svs", 0, classicIFD)
	cBlocks := make(map[int]bool)
	for _, r := range cReqs {
		cBlocks[r.Block] = true
	}
	if !cBlocks[5] || !cBlocks[9] {
		t.Fatalf("expected Classic TIFF OnBlockLoaded to prefetch blocks 5 and 9, got %+v", cReqs)
	}
}

type countingBlockFetcher struct {
	payload []byte
	fetches atomic.Int64
}

func (f *countingBlockFetcher) FetchBlock(_ context.Context, _ string, offset, length int64) ([]byte, error) {
	f.fetches.Add(1)
	if offset >= int64(len(f.payload)) {
		return nil, nil
	}
	end := offset + length
	if end > int64(len(f.payload)) {
		end = int64(len(f.payload))
	}
	out := make([]byte, end-offset)
	copy(out, f.payload[offset:end])
	return out, nil
}

func (f *countingBlockFetcher) FileSize(_ context.Context, _ string) (int64, error) {
	return int64(len(f.payload)), nil
}

func TestPrefetchAblationStrategies(t *testing.T) {
	const blkSize = DefaultBlockSize
	raw := make([]byte, 6*blkSize)
	// Write BigTIFF header pointing to block 4
	raw[0], raw[1] = 'I', 'I'
	binary.LittleEndian.PutUint16(raw[2:4], 43)
	binary.LittleEndian.PutUint16(raw[4:6], 8)
	binary.LittleEndian.PutUint64(raw[8:16], uint64(4*blkSize))

	runMode := func(strategy string) int64 {
		fetcher := &countingBlockFetcher{payload: raw}
		bm, err := NewBlockManager(blkSize, t.TempDir(), 64*blkSize, fetcher, zap.NewNop())
		if err != nil {
			t.Fatal(err)
		}
		pf := NewPrefetcherWithStrategy(bm, 1, 2, strategy, zap.NewNop())
		defer pf.Stop()
		bm.SetPrefetcher(pf)
		bm.RegisterFile("cohort/sample.svs", "s3://mock/sample.svs", int64(len(raw)))
		pf.RegisterFileExtension("cohort/sample.svs", ".svs")

		buf := make([]byte, 64)
		if _, err := bm.ReadAt(context.Background(), "cohort/sample.svs", buf, 0); err != nil {
			t.Fatal(err)
		}
		time.Sleep(80 * time.Millisecond)
		return fetcher.fetches.Load()
	}

	noneFetches := runMode(PrefetchStrategyNone)
	seqFetches := runMode(PrefetchStrategySequential)
	fmtFetches := runMode(PrefetchStrategyFormatAware)

	if noneFetches != 1 {
		t.Fatalf("strategy=none expected exactly 1 demand block fetch, got %d", noneFetches)
	}
	if seqFetches != 2 {
		t.Fatalf("strategy=sequential (readAhead=1) expected 2 fetches (block 0 + L1 block 1), got %d", seqFetches)
	}
	if fmtFetches != 3 {
		t.Fatalf("strategy=format_aware expected 3 fetches (block 0 + L1 block 1 + L2 IFD block 4), got %d", fmtFetches)
	}
}

type killSwitchBenchReport struct {
	Trials               int     `json:"trials"`
	CachedBlocksPerTrial int     `json:"cached_blocks_per_trial"`
	FilesPerTrial        int     `json:"files_per_trial"`
	BlockSizeBytes       int     `json:"block_size_bytes"`
	ConcurrentReaders    int     `json:"concurrent_readers"`
	P50LatencyMs         float64 `json:"p50_latency_ms"`
	P95LatencyMs         float64 `json:"p95_latency_ms"`
	P99LatencyMs         float64 `json:"p99_latency_ms"`
	MaxLatencyMs         float64 `json:"max_latency_ms"`
	MeanLatencyMs        float64 `json:"mean_latency_ms"`
	PostRevokeEACCESPct  float64 `json:"post_revoke_eacces_pct"`
	ResidualDiskFiles    int     `json:"residual_disk_files"`
}

func TestHotKillSwitchLatencyMicrobenchmark(t *testing.T) {
	const (
		trials       = 25
		filesCount   = 32
		blocksPerF   = 32 // 32 * 32 = 1,024 cached blocks on disk per trial
		blkSize      = 64 * 1024
		numReaders   = 16
	)

	payload := make([]byte, blocksPerF*blkSize)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	fetcher := &staticMemFetcher{payload: payload}

	latenciesMs := make([]float64, 0, trials)
	totalPostChecks := 0
	revokedConfirmed := 0
	residualDisk := 0

	for tr := 0; tr < trials; tr++ {
		cacheDir := t.TempDir()
		bm, err := NewBlockManager(blkSize, cacheDir, 512*1024*1024, fetcher, zap.NewNop())
		if err != nil {
			t.Fatalf("NewBlockManager: %v", err)
		}

		fileIDs := make([]string, filesCount)
		for f := 0; f < filesCount; f++ {
			fid := filepath.Join("cohorts/oncology/GRANT-EU-01", "PT-"+string(rune('A'+f%26)), "slide_"+strconvItoa(f)+".svs")
			fileIDs[f] = fid
			bm.RegisterFile(fid, "s3://hospital/slide.svs", int64(len(payload)))
			// Populate all 32 blocks onto disk cache (32 * 32 = 1,024 blocks)
			buf := make([]byte, len(payload))
			if _, err := bm.ReadAt(context.Background(), fid, buf, 0); err != nil {
				t.Fatalf("warm ReadAt: %v", err)
			}
		}

		// Launch 16 concurrent reader goroutines hammering cached blocks during revocation
		stopReaders := make(chan struct{})
		var rwg sync.WaitGroup
		for r := 0; r < numReaders; r++ {
			rwg.Add(1)
			go func(worker int) {
				defer rwg.Done()
				rbuf := make([]byte, 4096)
				idx := worker
				for {
					select {
					case <-stopReaders:
						return
					default:
						fid := fileIDs[idx%len(fileIDs)]
						off := int64((idx % blocksPerF) * blkSize)
						_, _ = bm.ReadAt(context.Background(), fid, rbuf, off)
						idx++
					}
				}
			}(r)
		}

		rule := CohortGrantRule{
			GrantID:      "GRANT-EU-01",
			AllowedPaths: []string{"cohorts/oncology/GRANT-EU-01"},
		}
		t0 := time.Now()
		evFiles, evBlocks := bm.RevokeAndEvictByGrant(rule)
		elapsedMs := float64(time.Since(t0).Nanoseconds()) / 1e6

		close(stopReaders)
		rwg.Wait()

		if evFiles != filesCount || evBlocks != filesCount*blocksPerF {
			t.Fatalf("trial %d: expected %d files & %d blocks evicted, got files=%d blocks=%d",
				tr, filesCount, filesCount*blocksPerF, evFiles, evBlocks)
		}
		latenciesMs = append(latenciesMs, elapsedMs)

		// Verify 100% EACCES / ErrAccessRevoked post-revocation and 0 residual block files
		vbuf := make([]byte, 128)
		for _, fid := range fileIDs {
			totalPostChecks++
			_, rerr := bm.ReadAt(context.Background(), fid, vbuf, 0)
			if errors.Is(rerr, ErrAccessRevoked) {
				revokedConfirmed++
			}
		}
		_ = filepath.WalkDir(cacheDir, func(_ string, d os.DirEntry, werr error) error {
			if werr == nil && !d.IsDir() {
				residualDisk++
			}
			return nil
		})
	}

	sort.Float64s(latenciesMs)
	pct := func(p float64) float64 {
		idx := int(math.Ceil(p*float64(len(latenciesMs)))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(latenciesMs) {
			idx = len(latenciesMs) - 1
		}
		return math.Round(latenciesMs[idx]*1000) / 1000
	}
	sum := 0.0
	for _, v := range latenciesMs {
		sum += v
	}
	report := killSwitchBenchReport{
		Trials:               trials,
		CachedBlocksPerTrial: filesCount * blocksPerF,
		FilesPerTrial:        filesCount,
		BlockSizeBytes:       blkSize,
		ConcurrentReaders:    numReaders,
		P50LatencyMs:         pct(0.50),
		P95LatencyMs:         pct(0.95),
		P99LatencyMs:         pct(0.99),
		MaxLatencyMs:         math.Round(latenciesMs[len(latenciesMs)-1]*1000) / 1000,
		MeanLatencyMs:        math.Round((sum/float64(len(latenciesMs)))*1000) / 1000,
		PostRevokeEACCESPct:  float64(revokedConfirmed) / float64(totalPostChecks) * 100.0,
		ResidualDiskFiles:    residualDisk,
	}

	if report.PostRevokeEACCESPct != 100.0 || report.ResidualDiskFiles != 0 {
		t.Fatalf("expected 100%% EACCES and 0 residual files, got %+v", report)
	}

	if outPath := os.Getenv("MEDVFS_KILLSWITCH_JSON"); outPath != "" {
		rawJSON, _ := json.MarshalIndent(report, "", "  ")
		_ = os.WriteFile(outPath, append(rawJSON, '\n'), 0o644)
	}
	t.Logf("DPO Hot Kill-Switch (1,024 blocks, 16 concurrent readers): p50=%.3f ms, p95=%.3f ms, p99=%.3f ms, max=%.3f ms",
		report.P50LatencyMs, report.P95LatencyMs, report.P99LatencyMs, report.MaxLatencyMs)
}

func strconvItoa(n int) string {
	if n == 0 {
		return "0"
	}
	var digits [20]byte
	i := len(digits)
	for n > 0 {
		i--
		digits[i] = byte('0' + n%10)
		n /= 10
	}
	return string(digits[i:])
}

package vfs

import (
	"context"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/colabbio/medvfs/internal/adapters"
	"go.uber.org/zap"
)

// FetchPriority controls the urgency of a prefetch request.
type FetchPriority int

const (
	// PriorityLow is for speculative prefetch (sequential read-ahead, warmup).
	PriorityLow FetchPriority = iota
	// PriorityHigh is for format-aware structural prefetch (TIFF/BigTIFF IFD, DICOM PixelData, BAM header).
	PriorityHigh
)

// Prefetch strategy identifiers for controlled ablation and production profiles.
const (
	PrefetchStrategyNone        = "none"
	PrefetchStrategySequential  = "sequential"
	PrefetchStrategyFormatAware = "format_aware"
	PrefetchStrategyManifest    = "manifest"
)

// FetchRequest represents a block to be prefetched in the background.
type FetchRequest struct {
	FileID   string
	Block    int
	Priority FetchPriority
}

// FormatPrefetcher provides format-specific prefetch hints.
type FormatPrefetcher interface {
	// OnFileOpen is called when a file's header block is opened/loaded.
	OnFileOpen(fileID string, header []byte) []FetchRequest

	// OnBlockLoaded is called when a block is loaded. Returns additional
	// structural blocks to prefetch based on parsed content (e.g., IFD -> tile offsets).
	OnBlockLoaded(fileID string, blockIdx int, data []byte) []FetchRequest
}

// Prefetcher is the bounded multi-level priority prefetch engine.
// Level 1: Sequential read-ahead (PriorityLow).
// Level 2: Format-aware structural prefetch (PriorityHigh — drained strictly before PriorityLow).
// Level 3: Manifest-driven warmup (PriorityLow).
type Prefetcher struct {
	mu sync.RWMutex

	bm  *BlockManager
	log *zap.Logger

	strategy        string
	readAheadBlocks int
	formatProfiles  map[string]FormatPrefetcher

	highPrioQueue chan FetchRequest
	lowPrioQueue  chan FetchRequest

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	fileExtensions map[string]string
}

// NewPrefetcher creates a bounded priority prefetch engine defaulting to format_aware strategy.
func NewPrefetcher(bm *BlockManager, readAheadBlocks int, concurrency int, log *zap.Logger) *Prefetcher {
	return NewPrefetcherWithStrategy(bm, readAheadBlocks, concurrency, PrefetchStrategyFormatAware, log)
}

// NewPrefetcherWithStrategy creates a bounded priority prefetch engine with an explicit strategy:
// "none" (disabled), "sequential" (L1 only), "format_aware" (L1+L2), or "manifest" (L1+L2+L3).
func NewPrefetcherWithStrategy(bm *BlockManager, readAheadBlocks int, concurrency int, strategy string, log *zap.Logger) *Prefetcher {
	if readAheadBlocks <= 0 {
		readAheadBlocks = 3
	}
	if concurrency <= 0 {
		concurrency = 4
	}
	if log == nil {
		log = zap.NewNop()
	}
	normStrategy := normalizePrefetchStrategy(strategy)

	ctx, cancel := context.WithCancel(context.Background())

	p := &Prefetcher{
		bm:              bm,
		log:             log,
		strategy:        normStrategy,
		readAheadBlocks: readAheadBlocks,
		formatProfiles:  make(map[string]FormatPrefetcher),
		highPrioQueue:   make(chan FetchRequest, 256),
		lowPrioQueue:    make(chan FetchRequest, 256),
		ctx:             ctx,
		cancel:          cancel,
		fileExtensions:  make(map[string]string),
	}

	tiffPrefetcher := &TIFFPrefetcher{}
	p.formatProfiles[".svs"] = tiffPrefetcher
	p.formatProfiles[".ndpi"] = tiffPrefetcher
	p.formatProfiles[".tiff"] = tiffPrefetcher
	p.formatProfiles[".tif"] = tiffPrefetcher
	p.formatProfiles[".btf"] = tiffPrefetcher

	dicomPrefetcher := &DICOMPrefetcher{}
	p.formatProfiles[".dcm"] = dicomPrefetcher
	p.formatProfiles[".dicom"] = dicomPrefetcher

	bamPrefetcher := &BAMPrefetcher{}
	p.formatProfiles[".bam"] = bamPrefetcher
	p.formatProfiles[".cram"] = bamPrefetcher

	if normStrategy != PrefetchStrategyNone {
		for i := 0; i < concurrency; i++ {
			p.wg.Add(1)
			go p.fetchWorker(i)
		}
	}

	return p
}

func normalizePrefetchStrategy(s string) string {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case PrefetchStrategyNone:
		return PrefetchStrategyNone
	case PrefetchStrategySequential:
		return PrefetchStrategySequential
	case PrefetchStrategyManifest:
		return PrefetchStrategyManifest
	default:
		return PrefetchStrategyFormatAware
	}
}

// Strategy returns the active prefetch strategy.
func (p *Prefetcher) Strategy() string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.strategy
}

// RegisterFileExtension records the normalized lowercase file extension for format-aware prefetch.
func (p *Prefetcher) RegisterFileExtension(fileID string, ext string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.fileExtensions[fileID] = strings.ToLower(ext)
}

// Enqueue submits a prefetch request to the priority-appropriate bounded channel without blocking.
func (p *Prefetcher) Enqueue(req FetchRequest) {
	if p.Strategy() == PrefetchStrategyNone || req.Block < 0 {
		return
	}
	target := p.lowPrioQueue
	if req.Priority >= PriorityHigh {
		target = p.highPrioQueue
	}
	select {
	case target <- req:
	default:
		// Bounded queue full: drop speculative request rather than causing WAN congestion.
	}
}

// lookupFormatProfile resolves the FormatPrefetcher for fileID (falling back to filepath.Ext).
func (p *Prefetcher) lookupFormatProfile(fileID string) (FormatPrefetcher, bool) {
	p.mu.RLock()
	ext, ok := p.fileExtensions[fileID]
	if !ok {
		ext = strings.ToLower(filepath.Ext(fileID))
	}
	fp, found := p.formatProfiles[ext]
	p.mu.RUnlock()
	return fp, found
}

// OnBlockAccess triggers L1 sequential read-ahead (PriorityLow) unless strategy is "none".
func (p *Prefetcher) OnBlockAccess(fileID string, blockIdx int) {
	if p.Strategy() == PrefetchStrategyNone {
		return
	}
	for i := 1; i <= p.readAheadBlocks; i++ {
		p.Enqueue(FetchRequest{
			FileID:   fileID,
			Block:    blockIdx + i,
			Priority: PriorityLow,
		})
	}
}

// OnFileOpen triggers L2 format-aware header prefetch (PriorityHigh) when strategy is format_aware or manifest.
func (p *Prefetcher) OnFileOpen(fileID string, header []byte) {
	strat := p.Strategy()
	if strat == PrefetchStrategyNone || strat == PrefetchStrategySequential {
		return
	}
	fp, ok := p.lookupFormatProfile(fileID)
	if !ok {
		return
	}
	for _, req := range fp.OnFileOpen(fileID, header) {
		p.Enqueue(req)
	}
}

// OnBlockLoaded triggers L2 format-aware structural block prediction (PriorityHigh) when strategy is format_aware or manifest.
func (p *Prefetcher) OnBlockLoaded(fileID string, blockIdx int, data []byte) {
	strat := p.Strategy()
	if strat == PrefetchStrategyNone || strat == PrefetchStrategySequential {
		return
	}
	fp, ok := p.lookupFormatProfile(fileID)
	if !ok {
		return
	}
	for _, req := range fp.OnBlockLoaded(fileID, blockIdx, data) {
		p.Enqueue(req)
	}
}

// WarmUp implements L3 manifest-driven prefetch of header block 0 for the smallest files.
func (p *Prefetcher) WarmUp(mappings []adapters.FileMapping, warmupPercent int) {
	if p.Strategy() == PrefetchStrategyNone || warmupPercent <= 0 || len(mappings) == 0 {
		return
	}

	sorted := make([]adapters.FileMapping, len(mappings))
	copy(sorted, mappings)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].SizeBytes < sorted[j].SizeBytes
	})

	count := len(sorted) * warmupPercent / 100
	if count < 1 {
		count = 1
	}

	p.log.Info("manifest warmup starting",
		zap.Int("total_files", len(sorted)),
		zap.Int("warmup_files", count),
	)

	for _, m := range sorted[:count] {
		select {
		case <-p.ctx.Done():
			return
		default:
			p.Enqueue(FetchRequest{
				FileID:   m.LogicalPath,
				Block:    0,
				Priority: PriorityLow,
			})
		}
	}
}

// fetchWorker processes queued requests synchronously on this bounded worker goroutine,
// strictly draining PriorityHigh structural requests before PriorityLow speculative read-ahead.
func (p *Prefetcher) fetchWorker(_ int) {
	defer p.wg.Done()
	for {
		// Non-blocking priority check: always service PriorityHigh first.
		select {
		case <-p.ctx.Done():
			return
		case req := <-p.highPrioQueue:
			p.bm.PrefetchSync(p.ctx, req.FileID, req.Block)
			continue
		default:
		}

		select {
		case <-p.ctx.Done():
			return
		case req := <-p.highPrioQueue:
			p.bm.PrefetchSync(p.ctx, req.FileID, req.Block)
		case req := <-p.lowPrioQueue:
			p.bm.PrefetchSync(p.ctx, req.FileID, req.Block)
		}
	}
}

// Stop shuts down the prefetch worker pool cleanly.
func (p *Prefetcher) Stop() {
	p.cancel()
	p.wg.Wait()
}

// ─── Classic TIFF (42) & BigTIFF (43) Format-Aware Prefetcher ────────────────

// TIFFPrefetcher parses both Classic TIFF (version 42 / 0x002A, 32-bit offsets)
// and BigTIFF (version 43 / 0x002B, 64-bit offsets) headers and IFD pyramids,
// prefetching multi-resolution nextIFDOffset chains as well as external
// StripOffsets/StripByteCounts (273/279) and TileOffsets/TileByteCounts (324/325) tables.
type TIFFPrefetcher struct{}

func (t *TIFFPrefetcher) OnFileOpen(fileID string, header []byte) []FetchRequest {
	if len(header) < 8 {
		return nil
	}

	var littleEndian bool
	switch {
	case header[0] == 'I' && header[1] == 'I':
		littleEndian = true
	case header[0] == 'M' && header[1] == 'M':
		littleEndian = false
	default:
		return nil
	}

	magic := readU16(header[2:4], littleEndian)
	var ifdOffset int64
	switch magic {
	case 42: // Classic TIFF (32-bit offsets)
		ifdOffset = int64(readU32(header[4:8], littleEndian))
	case 43: // BigTIFF (64-bit offsets, offsetByteSize == 8, reserved == 0)
		if len(header) < 16 {
			return nil
		}
		offsetSize := readU16(header[4:6], littleEndian)
		reserved := readU16(header[6:8], littleEndian)
		if offsetSize != 8 || reserved != 0 {
			return nil
		}
		raw := readU64(header[8:16], littleEndian)
		if raw > (1<<62)-1 {
			return nil
		}
		ifdOffset = int64(raw)
	default:
		return nil
	}

	if ifdOffset <= 0 {
		return nil
	}

	ifdBlock := int(ifdOffset / DefaultBlockSize)
	if ifdBlock > 0 {
		return []FetchRequest{{
			FileID:   fileID,
			Block:    ifdBlock,
			Priority: PriorityHigh,
		}}
	}
	return nil
}

func (t *TIFFPrefetcher) OnBlockLoaded(fileID string, blockIdx int, data []byte) []FetchRequest {
	if len(data) < 12 {
		return nil
	}

	offsets := extractTileOffsets(data)
	if len(offsets) == 0 {
		return nil
	}

	seen := make(map[int]struct{})
	var blocks []int
	for _, offset := range offsets {
		if offset <= 0 {
			continue
		}
		block := int(offset / DefaultBlockSize)
		if block != blockIdx && block >= 0 {
			if _, exists := seen[block]; !exists {
				seen[block] = struct{}{}
				blocks = append(blocks, block)
			}
		}
	}
	sort.Ints(blocks)

	var requests []FetchRequest
	for i, block := range blocks {
		if i >= 16 {
			break
		}
		requests = append(requests, FetchRequest{
			FileID:   fileID,
			Block:    block,
			Priority: PriorityHigh,
		})
	}
	return requests
}

func extractTileOffsets(data []byte) []int64 {
	if len(data) < 6 {
		return nil
	}
	for _, le := range []bool{true, false} {
		if offsets := tryParseBigTIFFIFDOffsets(data, le); len(offsets) > 0 {
			return offsets
		}
		if offsets := tryParseClassicIFDOffsets(data, le); len(offsets) > 0 {
			return offsets
		}
	}
	return nil
}

func tiffTypeByteSize(fieldType uint16) int64 {
	switch fieldType {
	case 1, 2, 6, 7: // BYTE, ASCII, SBYTE, UNDEFINED
		return 1
	case 3, 8: // SHORT, SSHORT
		return 2
	case 4, 9, 11, 13: // LONG, SLONG, FLOAT, IFD
		return 4
	case 5, 10, 12, 16, 17, 18: // RATIONAL, SRATIONAL, DOUBLE, LONG8, SLONG8, IFD8
		return 8
	default:
		return 0
	}
}

func isStructuralOffsetTag(tag uint16) bool {
	// 273=StripOffsets, 279=StripByteCounts, 324=TileOffsets, 325=TileByteCounts, 330=SubIFDs
	return tag == 273 || tag == 279 || tag == 324 || tag == 325 || tag == 330
}

func tryParseClassicIFDOffsets(data []byte, littleEndian bool) []int64 {
	var allOffsets []int64
	for pos := 0; pos+18 <= len(data); pos++ {
		count := int(readU16(data[pos:pos+2], littleEndian))
		if count < 3 || count > 256 {
			continue
		}
		endPos := pos + 2 + count*12
		if endPos+4 > len(data) {
			continue
		}

		validEntries := 0
		prevTag := uint16(0)
		monotonic := true
		var ifdOffsets []int64

		for i := 0; i < count; i++ {
			entry := data[pos+2+i*12 : pos+2+(i+1)*12]
			tag := readU16(entry[0:2], littleEndian)
			fieldType := readU16(entry[2:4], littleEndian)
			valCount := readU32(entry[4:8], littleEndian)
			elemSize := tiffTypeByteSize(fieldType)

			if tag == 0 || tag == 65535 || elemSize == 0 || fieldType > 13 {
				monotonic = false
				break
			}
			if i > 0 && tag <= prevTag {
				monotonic = false
				break
			}
			prevTag = tag
			validEntries++

			if isStructuralOffsetTag(tag) && valCount > 0 {
				rawOffset := int64(readU32(entry[8:12], littleEndian))
				// Either valCount == 1 (direct tile/strip offset) OR valCount*elemSize > 4
				// (pointer to external TileOffsets/TileByteCounts array needed by OpenSlide on open).
				if (valCount == 1 || int64(valCount)*elemSize > 4) && rawOffset > 0 {
					ifdOffsets = append(ifdOffsets, rawOffset)
				}
			}
		}

		if monotonic && validEntries == count {
			nextIFD := int64(readU32(data[endPos:endPos+4], littleEndian))
			if nextIFD > 0 {
				ifdOffsets = append(ifdOffsets, nextIFD)
			}
			if len(ifdOffsets) > 0 {
				allOffsets = append(allOffsets, ifdOffsets...)
				pos = endPos + 3 // advance past parsed IFD
			}
		}
	}
	return allOffsets
}

func tryParseBigTIFFIFDOffsets(data []byte, littleEndian bool) []int64 {
	var allOffsets []int64
	for pos := 0; pos+76 <= len(data); pos++ {
		rawCount := readU64(data[pos:pos+8], littleEndian)
		if rawCount < 3 || rawCount > 256 {
			continue
		}
		count := int(rawCount)
		endPos := pos + 8 + count*20
		if endPos+8 > len(data) {
			continue
		}

		validEntries := 0
		prevTag := uint16(0)
		monotonic := true
		var ifdOffsets []int64

		for i := 0; i < count; i++ {
			entry := data[pos+8+i*20 : pos+8+(i+1)*20]
			tag := readU16(entry[0:2], littleEndian)
			fieldType := readU16(entry[2:4], littleEndian)
			valCount := readU64(entry[4:12], littleEndian)
			elemSize := tiffTypeByteSize(fieldType)

			if tag == 0 || tag == 65535 || elemSize == 0 || valCount > (1<<32) {
				monotonic = false
				break
			}
			if i > 0 && tag <= prevTag {
				monotonic = false
				break
			}
			prevTag = tag
			validEntries++

			if isStructuralOffsetTag(tag) && valCount > 0 {
				rawVal := readU64(entry[12:20], littleEndian)
				if rawVal > 0 && rawVal < (1<<62) {
					if valCount == 1 || valCount*uint64(elemSize) > 8 {
						ifdOffsets = append(ifdOffsets, int64(rawVal))
					}
				}
			}
		}

		if monotonic && validEntries == count {
			nextIFD := readU64(data[endPos:endPos+8], littleEndian)
			if nextIFD > 0 && nextIFD < (1<<62) {
				ifdOffsets = append(ifdOffsets, int64(nextIFD))
			}
			if len(ifdOffsets) > 0 {
				allOffsets = append(allOffsets, ifdOffsets...)
				pos = endPos + 7 // advance past parsed BigTIFF IFD
			}
		}
	}
	return allOffsets
}

func readU16(b []byte, littleEndian bool) uint16 {
	if littleEndian {
		return uint16(b[0]) | uint16(b[1])<<8
	}
	return uint16(b[1]) | uint16(b[0])<<8
}

func readU32(b []byte, littleEndian bool) uint32 {
	if littleEndian {
		return uint32(b[0]) | uint32(b[1])<<8 | uint32(b[2])<<16 | uint32(b[3])<<24
	}
	return uint32(b[3]) | uint32(b[2])<<8 | uint32(b[1])<<16 | uint32(b[0])<<24
}

func readU64(b []byte, littleEndian bool) uint64 {
	if littleEndian {
		return uint64(b[0]) | uint64(b[1])<<8 | uint64(b[2])<<16 | uint64(b[3])<<24 |
			uint64(b[4])<<32 | uint64(b[5])<<40 | uint64(b[6])<<48 | uint64(b[7])<<56
	}
	return uint64(b[7]) | uint64(b[6])<<8 | uint64(b[5])<<16 | uint64(b[4])<<24 |
		uint64(b[3])<<32 | uint64(b[2])<<40 | uint64(b[1])<<48 | uint64(b[0])<<56
}

// ─── DICOM Format-Aware Prefetcher ──────────────────────────────────────────

type DICOMPrefetcher struct{}

func (d *DICOMPrefetcher) OnFileOpen(_ string, _ []byte) []FetchRequest {
	return nil
}

func (d *DICOMPrefetcher) OnBlockLoaded(fileID string, blockIdx int, data []byte) []FetchRequest {
	if len(data) < 8 {
		return nil
	}
	for i := 0; i+8 <= len(data); i += 2 {
		if data[i] == 0xE0 && data[i+1] == 0x7F &&
			data[i+2] == 0x10 && data[i+3] == 0x00 {
			var requests []FetchRequest
			for j := 1; j <= 4; j++ {
				requests = append(requests, FetchRequest{
					FileID:   fileID,
					Block:    blockIdx + j,
					Priority: PriorityHigh,
				})
			}
			return requests
		}
	}
	return nil
}

// ─── BAM/CRAM Format-Aware Prefetcher ───────────────────────────────────────

type BAMPrefetcher struct{}

func (b *BAMPrefetcher) OnFileOpen(fileID string, header []byte) []FetchRequest {
	if len(header) < 4 {
		return nil
	}
	if header[0] == 'B' && header[1] == 'A' && header[2] == 'A' {
		// unreachable guard
		return nil
	}
	if header[0] == 'B' && header[1] == 'A' && header[2] == 'M' && header[3] == 1 {
		return []FetchRequest{
			{FileID: fileID, Block: 1, Priority: PriorityHigh},
		}
	}
	if header[0] == 'C' && header[1] == 'R' && header[2] == 'A' && header[3] == 'M' {
		return []FetchRequest{
			{FileID: fileID, Block: 1, Priority: PriorityHigh},
		}
	}
	return nil
}

func (b *BAMPrefetcher) OnBlockLoaded(_ string, _ int, _ []byte) []FetchRequest {
	return nil
}

func fileExtension(logicalPath string) string {
	return filepath.Ext(logicalPath)
}

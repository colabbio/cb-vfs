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
	// PriorityHigh is for format-aware structural prefetch (TIFF IFD, DICOM PixelData, BAM header).
	PriorityHigh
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

	readAheadBlocks int
	formatProfiles  map[string]FormatPrefetcher

	highPrioQueue chan FetchRequest
	lowPrioQueue  chan FetchRequest

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	fileExtensions map[string]string
}

// NewPrefetcher creates a bounded priority prefetch engine.
func NewPrefetcher(bm *BlockManager, readAheadBlocks int, concurrency int, log *zap.Logger) *Prefetcher {
	if readAheadBlocks <= 0 {
		readAheadBlocks = 3
	}
	if concurrency <= 0 {
		concurrency = 4
	}
	if log == nil {
		log = zap.NewNop()
	}

	ctx, cancel := context.WithCancel(context.Background())

	p := &Prefetcher{
		bm:              bm,
		log:             log,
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

	dicomPrefetcher := &DICOMPrefetcher{}
	p.formatProfiles[".dcm"] = dicomPrefetcher
	p.formatProfiles[".dicom"] = dicomPrefetcher

	bamPrefetcher := &BAMPrefetcher{}
	p.formatProfiles[".bam"] = bamPrefetcher
	p.formatProfiles[".cram"] = bamPrefetcher

	for i := 0; i < concurrency; i++ {
		p.wg.Add(1)
		go p.fetchWorker(i)
	}

	return p
}

// RegisterFileExtension records the normalized lowercase file extension for format-aware prefetch.
func (p *Prefetcher) RegisterFileExtension(fileID string, ext string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.fileExtensions[fileID] = strings.ToLower(ext)
}

// Enqueue submits a prefetch request to the priority-appropriate bounded channel without blocking.
func (p *Prefetcher) Enqueue(req FetchRequest) {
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

// OnBlockAccess triggers L1 sequential read-ahead (PriorityLow).
func (p *Prefetcher) OnBlockAccess(fileID string, blockIdx int) {
	for i := 1; i <= p.readAheadBlocks; i++ {
		p.Enqueue(FetchRequest{
			FileID:   fileID,
			Block:    blockIdx + i,
			Priority: PriorityLow,
		})
	}
}

// OnFileOpen triggers L2 format-aware header prefetch (PriorityHigh).
func (p *Prefetcher) OnFileOpen(fileID string, header []byte) {
	fp, ok := p.lookupFormatProfile(fileID)
	if !ok {
		return
	}
	for _, req := range fp.OnFileOpen(fileID, header) {
		p.Enqueue(req)
	}
}

// OnBlockLoaded triggers L2 format-aware structural block prediction (PriorityHigh),
// e.g., parsing newly fetched TIFF IFD blocks for tile offsets or DICOM blocks for PixelData.
func (p *Prefetcher) OnBlockLoaded(fileID string, blockIdx int, data []byte) {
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
	if warmupPercent <= 0 || len(mappings) == 0 {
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

// ─── TIFF/SVS Format-Aware Prefetcher ────────────────────────────────────────

type TIFFPrefetcher struct{}

func (t *TIFFPrefetcher) OnFileOpen(fileID string, header []byte) []FetchRequest {
	if len(header) < 8 {
		return nil
	}

	var ifdOffset uint32
	var littleEndian bool
	switch {
	case header[0] == 'I' && header[1] == 'I':
		littleEndian = true
		ifdOffset = readU32(header[4:8], littleEndian)
	case header[0] == 'M' && header[1] == 'M':
		littleEndian = false
		ifdOffset = readU32(header[4:8], littleEndian)
	default:
		return nil
	}

	var requests []FetchRequest
	ifdBlock := int(int64(ifdOffset) / DefaultBlockSize)
	if ifdBlock > 0 {
		requests = append(requests, FetchRequest{
			FileID: fileID, Block: ifdBlock, Priority: PriorityHigh,
		})
	}
	return requests
}

func (t *TIFFPrefetcher) OnBlockLoaded(fileID string, blockIdx int, data []byte) []FetchRequest {
	if len(data) < 12 {
		return nil
	}

	offsets := extractTileOffsets(data)
	if len(offsets) == 0 {
		return nil
	}

	blockSet := make(map[int]struct{})
	for _, offset := range offsets {
		block := int(offset / DefaultBlockSize)
		if block != blockIdx {
			blockSet[block] = struct{}{}
		}
	}

	var requests []FetchRequest
	count := 0
	for block := range blockSet {
		if count >= 16 {
			break
		}
		requests = append(requests, FetchRequest{
			FileID:   fileID,
			Block:    block,
			Priority: PriorityHigh,
		})
		count++
	}
	return requests
}

func extractTileOffsets(data []byte) []int64 {
	if len(data) < 2 {
		return nil
	}
	for _, le := range []bool{true, false} {
		offsets := tryParseIFDOffsets(data, le)
		if len(offsets) > 0 {
			return offsets
		}
	}
	return nil
}

func tryParseIFDOffsets(data []byte, littleEndian bool) []int64 {
	for pos := 0; pos+2 < len(data); pos++ {
		count := int(readU16(data[pos:pos+2], littleEndian))
		if count < 1 || count > 500 {
			continue
		}

		endPos := pos + 2 + count*12
		if endPos+4 > len(data) {
			continue
		}

		validEntries := 0
		var offsets []int64

		for i := 0; i < count && pos+2+i*12+12 <= len(data); i++ {
			entry := data[pos+2+i*12 : pos+2+i*12+12]
			tag := readU16(entry[0:2], littleEndian)
			fieldType := readU16(entry[2:4], littleEndian)
			valCount := readU32(entry[4:8], littleEndian)

			if tag > 0 && tag < 65535 && fieldType >= 1 && fieldType <= 13 {
				validEntries++
			}

			if tag == 273 || tag == 324 {
				if valCount == 1 {
					offset := int64(readU32(entry[8:12], littleEndian))
					offsets = append(offsets, offset)
				}
			}
		}

		if validEntries >= 3 && len(offsets) > 0 {
			return offsets
		}
	}
	return nil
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

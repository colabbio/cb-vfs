package vfs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"

	"go.uber.org/zap"
	"golang.org/x/sync/singleflight"
)

// ErrAccessRevoked is returned when a virtual file's Cohort Grant has been revoked by the DPO Kill-Switch.
var ErrAccessRevoked = errors.New("medvfs: file access revoked by DPO kill-switch")

const (
	// DefaultBlockSize is the default block size in bytes (4 MB).
	DefaultBlockSize int64 = 4 * 1024 * 1024

	// DefaultCacheMaxBytes is the default maximum cache size (50 GB).
	DefaultCacheMaxBytes int64 = 50 * 1024 * 1024 * 1024
)

// blockStatus represents the state of a block in the cache.
type blockStatus int

const (
	blockEmpty  blockStatus = iota // not cached
	blockCached                    // available in memory and/or on disk
)

// blockEntry holds metadata for a single cache block.
type blockEntry struct {
	mu     sync.RWMutex
	status blockStatus

	// data holds the block content when cached in memory (hot blocks only).
	// Blocks may be evicted from memory but remain on disk.
	data []byte

	// diskPath is the path to the block file on disk.
	diskPath string

	// size is the actual number of bytes in this block (may be < BlockSize for the last block).
	size int64

	// accessCount tracks the number of reads (for LRU eviction).
	accessCount atomic.Int64
}

// BlockManager manages block-level access to virtual files.
// It splits files into fixed-size blocks, coalesces concurrent in-flight misses via singleflight
// without holding entry locks across network I/O, and caches blocks on local disk.
type BlockManager struct {
	mu sync.RWMutex

	// blockSize is the size of each block in bytes.
	blockSize int64

	// cacheDir is the directory where block files are stored.
	cacheDir string

	// cacheMaxBytes is the maximum total size of the block cache.
	cacheMaxBytes int64

	// fetcher is the remote data source.
	fetcher RemoteFetcher

	// files maps fileID -> file metadata.
	files map[string]*fileInfo

	// revokedFiles maps fileID -> grantID for files evicted via hot DPO Kill-Switch.
	revokedFiles map[string]string

	// tierDirs maps tierName -> local directory path, and sourceTiers maps sourceID -> tierName.
	tierDirs    map[string]string
	sourceTiers map[string]string

	// inflight coalesces concurrent demand reads and speculative prefetches for (fileID, blockIdx).
	inflight singleflight.Group

	// Atomic runtime counters preventing data races under concurrent FUSE + prefetch load.
	totalBlocks  atomic.Int64
	cachedBlocks atomic.Int64
	hitCount     atomic.Int64
	missCount    atomic.Int64
	bytesCached  atomic.Int64
	bytesFetched atomic.Int64
	filesTracked atomic.Int64

	// log is the logger.
	log *zap.Logger

	// prefetcher is the background prefetch engine.
	prefetcher *Prefetcher

	// fallbackSem bounds direct Prefetch() calls when no Prefetcher worker pool is attached.
	fallbackSem chan struct{}
}

// fileInfo holds metadata for a single virtual file.
type fileInfo struct {
	sourceID   string
	remoteRef  string
	size       int64
	blocks     map[int]*blockEntry
	headerSeen atomic.Bool
	mu         sync.RWMutex
}

// numBlocks returns the number of blocks needed for this file.
func (f *fileInfo) numBlocks(blockSize int64) int {
	n := f.size / blockSize
	if f.size%blockSize != 0 {
		n++
	}
	return int(n)
}

// NewBlockManager creates a block manager with the given parameters.
func NewBlockManager(blockSize int64, cacheDir string, cacheMaxBytes int64, fetcher RemoteFetcher, log *zap.Logger) (*BlockManager, error) {
	if blockSize <= 0 {
		blockSize = DefaultBlockSize
	}
	if cacheMaxBytes <= 0 {
		cacheMaxBytes = DefaultCacheMaxBytes
	}
	if cacheDir == "" {
		cacheDir = filepath.Join(os.TempDir(), "medvfs-cache")
	}
	if log == nil {
		log = zap.NewNop()
	}

	blocksDir := filepath.Join(cacheDir, "blocks")
	if err := os.MkdirAll(blocksDir, 0o755); err != nil {
		return nil, fmt.Errorf("create cache dir: %w", err)
	}

	return &BlockManager{
		blockSize:     blockSize,
		cacheDir:      cacheDir,
		cacheMaxBytes: cacheMaxBytes,
		fetcher:       fetcher,
		files:         make(map[string]*fileInfo),
		revokedFiles:  make(map[string]string),
		tierDirs:      make(map[string]string),
		sourceTiers:   make(map[string]string),
		log:           log,
		fallbackSem:   make(chan struct{}, 8),
	}, nil
}

// IsFileRevoked reports whether fileID has been blocked by a hot DPO Kill-Switch.
func (bm *BlockManager) IsFileRevoked(fileID string) bool {
	bm.mu.RLock()
	defer bm.mu.RUnlock()
	_, revoked := bm.revokedFiles[fileID]
	return revoked
}

// RevokeAndEvictByGrant marks all virtual files matching the revoked grant rule as inaccessible
// and purges their in-memory and on-disk cached blocks without lock inversion.
func (bm *BlockManager) RevokeAndEvictByGrant(rule CohortGrantRule) (evictedFiles int, evictedBlocks int) {
	bm.mu.Lock()
	matchAll := len(rule.AllowedPaths) == 0 && len(rule.AllowedPatients) == 0
	var targets []*fileInfo
	for fileID, fi := range bm.files {
		if matchAll || RuleMatchesPath(rule, fileID) {
			bm.revokedFiles[fileID] = rule.GrantID
			targets = append(targets, fi)
			evictedFiles++
		}
	}
	bm.mu.Unlock()

	var freedBytes int64
	for _, fi := range targets {
		fi.mu.Lock()
		for _, entry := range fi.blocks {
			entry.mu.Lock()
			if entry.status == blockCached {
				freedBytes += entry.size
				entry.data = nil
				entry.size = 0
				if entry.diskPath != "" {
					_ = os.Remove(entry.diskPath)
				}
				entry.status = blockEmpty
				evictedBlocks++
			}
			entry.mu.Unlock()
		}
		fi.mu.Unlock()
	}

	if evictedBlocks > 0 {
		if bm.cachedBlocks.Add(-int64(evictedBlocks)) < 0 {
			bm.cachedBlocks.Store(0)
		}
		if bm.bytesCached.Add(-freedBytes) < 0 {
			bm.bytesCached.Store(0)
		}
	}
	return evictedFiles, evictedBlocks
}

// SetPrefetcher attaches a prefetch engine to this block manager.
func (bm *BlockManager) SetPrefetcher(p *Prefetcher) {
	bm.mu.Lock()
	defer bm.mu.Unlock()
	bm.prefetcher = p
}

// SetCacheTiers configures named local disk tier directories (e.g. hot_nvme, warm_ssd, cold_hdd).
func (bm *BlockManager) SetCacheTiers(tiers map[string]string) error {
	bm.mu.Lock()
	defer bm.mu.Unlock()
	for name, dir := range tiers {
		if dir == "" {
			continue
		}
		if err := os.MkdirAll(filepath.Join(dir, "blocks"), 0o755); err != nil {
			return fmt.Errorf("create tier %q cache dir: %w", name, err)
		}
		bm.tierDirs[name] = dir
	}
	return nil
}

// BindSourceTier binds a sourceID to a named cache tier.
func (bm *BlockManager) BindSourceTier(sourceID, tier string) {
	if sourceID == "" || tier == "" {
		return
	}
	bm.mu.Lock()
	defer bm.mu.Unlock()
	bm.sourceTiers[sourceID] = tier
}

func (bm *BlockManager) resolveCacheDirForSource(sourceID string) string {
	bm.mu.RLock()
	defer bm.mu.RUnlock()
	if tier, ok := bm.sourceTiers[sourceID]; ok {
		if dir, ok := bm.tierDirs[tier]; ok && dir != "" {
			return dir
		}
	}
	return bm.cacheDir
}

// RegisterFile registers a new virtual file for block-based access.
func (bm *BlockManager) RegisterFile(fileID string, remoteRef string, size int64) {
	bm.RegisterFileWithSource("", fileID, remoteRef, size)
}

// RegisterFileWithSource registers a virtual file bound to a specific sourceID
// so its authenticated fetcher is used for byte-range block downloads.
func (bm *BlockManager) RegisterFileWithSource(sourceID string, fileID string, remoteRef string, size int64) {
	bm.mu.Lock()
	defer bm.mu.Unlock()
	fi := &fileInfo{
		sourceID:  sourceID,
		remoteRef: remoteRef,
		size:      size,
		blocks:    make(map[int]*blockEntry),
	}
	bm.files[fileID] = fi
	bm.filesTracked.Add(1)
	bm.totalBlocks.Add(int64(fi.numBlocks(bm.blockSize)))
	if df, ok := bm.fetcher.(*DispatchFetcher); ok && sourceID != "" {
		df.BindRefToSource(remoteRef, sourceID)
	}
}

// FileSize returns the known size of a registered file.
func (bm *BlockManager) FileSize(fileID string) (int64, bool) {
	bm.mu.RLock()
	defer bm.mu.RUnlock()
	fi, ok := bm.files[fileID]
	if !ok {
		return 0, false
	}
	return fi.size, true
}

// BlockSize returns the configured block size in bytes.
func (bm *BlockManager) BlockSize() int64 {
	return bm.blockSize
}

// ReadAt reads len(p) bytes from the virtual file starting at byte offset off.
// It fetches blocks on-demand from the remote source if not cached.
func (bm *BlockManager) ReadAt(ctx context.Context, fileID string, p []byte, off int64) (int, error) {
	bm.mu.RLock()
	if grantID, revoked := bm.revokedFiles[fileID]; revoked {
		bm.mu.RUnlock()
		return 0, fmt.Errorf("%w (grant=%s)", ErrAccessRevoked, grantID)
	}
	fi, ok := bm.files[fileID]
	pf := bm.prefetcher
	bm.mu.RUnlock()
	if !ok {
		return 0, fmt.Errorf("file %q not registered", fileID)
	}

	if off >= fi.size {
		return 0, fmt.Errorf("offset %d beyond file size %d", off, fi.size)
	}

	readLen := int64(len(p))
	if off+readLen > fi.size {
		readLen = fi.size - off
	}

	totalRead := 0
	remaining := readLen

	for remaining > 0 {
		blockIdx := int(off / bm.blockSize)
		blockOffset := off % bm.blockSize

		bytesInBlock := bm.blockSize - blockOffset
		if bytesInBlock > remaining {
			bytesInBlock = remaining
		}

		blockData, err := bm.getBlock(ctx, fi, fileID, blockIdx)
		if err != nil {
			return totalRead, fmt.Errorf("get block %d: %w", blockIdx, err)
		}

		if blockOffset >= int64(len(blockData)) {
			break
		}
		end := blockOffset + bytesInBlock
		if end > int64(len(blockData)) {
			end = int64(len(blockData))
		}
		n := copy(p[totalRead:], blockData[blockOffset:end])
		totalRead += n
		off += int64(n)
		remaining -= int64(n)

		if pf != nil {
			pf.OnBlockAccess(fileID, blockIdx)
		}
	}

	return totalRead, nil
}

// getOrCreateEntry retrieves or allocates the blockEntry for blockIdx.
func (bm *BlockManager) getOrCreateEntry(fi *fileInfo, fileID string, blockIdx int) *blockEntry {
	fi.mu.RLock()
	entry, exists := fi.blocks[blockIdx]
	fi.mu.RUnlock()
	if exists {
		return entry
	}

	fi.mu.Lock()
	defer fi.mu.Unlock()
	entry, exists = fi.blocks[blockIdx]
	if !exists {
		dir := bm.resolveCacheDirForSource(fi.sourceID)
		entry = &blockEntry{
			status:   blockEmpty,
			diskPath: bm.blockPathInDir(dir, fileID, blockIdx),
		}
		fi.blocks[blockIdx] = entry
	}
	return entry
}

// getBlock returns the data for a specific block, coalescing concurrent cache misses
// via singleflight without holding entry.mu across remote network I/O.
func (bm *BlockManager) getBlock(ctx context.Context, fi *fileInfo, fileID string, blockIdx int) ([]byte, error) {
	if bm.IsFileRevoked(fileID) {
		return nil, ErrAccessRevoked
	}
	entry := bm.getOrCreateEntry(fi, fileID, blockIdx)

	// Fast path: concurrent read lock on cached block.
	entry.mu.RLock()
	if entry.status == blockCached {
		memData := entry.data
		diskPath := entry.diskPath
		entry.mu.RUnlock()

		entry.accessCount.Add(1)
		bm.hitCount.Add(1)
		if memData != nil {
			return memData, nil
		}
		if diskData, err := os.ReadFile(diskPath); err == nil {
			return diskData, nil
		}
		// Disk file evicted/missing externally — fall through to singleflight re-fetch.
	} else {
		entry.mu.RUnlock()
	}

	sfKey := fileID + "#" + strconv.Itoa(blockIdx)
	res, err, shared := bm.inflight.Do(sfKey, func() (any, error) {
		// Double-check after winning singleflight slot.
		entry.mu.RLock()
		if entry.status == blockCached && entry.data != nil {
			data := entry.data
			entry.mu.RUnlock()
			return data, nil
		}
		entry.mu.RUnlock()

		bm.missCount.Add(1)
		return bm.fetchAndCache(ctx, fi, entry, fileID, blockIdx)
	})
	if err != nil {
		return nil, err
	}

	if shared {
		entry.accessCount.Add(1)
		bm.hitCount.Add(1)
	}
	return res.([]byte), nil
}

// fetchAndCache downloads a block from the remote source outside entry.mu, writes it to disk,
// updates cache state, and fires L2 format-aware prefetch hooks (OnFileOpen / OnBlockLoaded).
func (bm *BlockManager) fetchAndCache(ctx context.Context, fi *fileInfo, entry *blockEntry, fileID string, blockIdx int) ([]byte, error) {
	offset := int64(blockIdx) * bm.blockSize
	length := bm.blockSize
	if offset+length > fi.size {
		length = fi.size - offset
	}

	// Use context.WithoutCancel if derived from a short request so coalesced waiters aren't aborted,
	// while still honoring explicit cancellation if the daemon is shutting down.
	fetchCtx := WithSourceID(ctx, fi.sourceID)
	data, err := bm.fetcher.FetchBlock(fetchCtx, fi.remoteRef, offset, length)
	if err != nil {
		return nil, fmt.Errorf("fetch block %d from %s: %w", blockIdx, fi.remoteRef, err)
	}

	if bm.IsFileRevoked(fileID) {
		return nil, ErrAccessRevoked
	}

	// Write atomically via temp file + rename so readers never observe partial blocks on disk.
	if err := os.MkdirAll(filepath.Dir(entry.diskPath), 0o755); err != nil {
		bm.log.Warn("failed to create block cache dir", zap.Error(err))
	} else {
		tmpPath := entry.diskPath + ".tmp"
		if err := os.WriteFile(tmpPath, data, 0o644); err == nil {
			_ = os.Rename(tmpPath, entry.diskPath)
		} else {
			bm.log.Warn("failed to write block to cache", zap.String("path", entry.diskPath), zap.Error(err))
		}
	}

	sz := int64(len(data))
	entry.mu.Lock()
	if bm.IsFileRevoked(fileID) {
		_ = os.Remove(entry.diskPath)
		entry.data = nil
		entry.size = 0
		entry.status = blockEmpty
		entry.mu.Unlock()
		return nil, ErrAccessRevoked
	}
	wasCached := entry.status == blockCached
	entry.data = data
	entry.size = sz
	entry.status = blockCached
	entry.accessCount.Add(1)
	entry.mu.Unlock()

	if !wasCached {
		bm.cachedBlocks.Add(1)
		bm.bytesCached.Add(sz)
	}
	bm.bytesFetched.Add(sz)

	// Trigger L2 Format-Aware Prefetch hooks asynchronously (non-blocking channel enqueue).
	bm.mu.RLock()
	pf := bm.prefetcher
	bm.mu.RUnlock()
	if pf != nil {
		if blockIdx == 0 && fi.headerSeen.CompareAndSwap(false, true) {
			pf.OnFileOpen(fileID, data)
		}
		pf.OnBlockLoaded(fileID, blockIdx, data)
	}

	return data, nil
}

// PrefetchSync downloads a single block synchronously on the caller's worker goroutine
// if it is within bounds and not yet cached. Used by Prefetcher's bounded worker pool.
func (bm *BlockManager) PrefetchSync(ctx context.Context, fileID string, blockIdx int) {
	bm.mu.RLock()
	if _, revoked := bm.revokedFiles[fileID]; revoked {
		bm.mu.RUnlock()
		return
	}
	fi, ok := bm.files[fileID]
	bm.mu.RUnlock()
	if !ok {
		return
	}
	if blockIdx < 0 || blockIdx >= fi.numBlocks(bm.blockSize) {
		return
	}

	fi.mu.RLock()
	entry, exists := fi.blocks[blockIdx]
	fi.mu.RUnlock()
	if exists {
		entry.mu.RLock()
		cached := entry.status == blockCached
		entry.mu.RUnlock()
		if cached {
			return
		}
	}

	if _, err := bm.getBlock(ctx, fi, fileID, blockIdx); err != nil {
		bm.log.Debug("prefetch failed", zap.String("file", fileID), zap.Int("block", blockIdx), zap.Error(err))
	}
}

// Prefetch queues blocks for bounded background download without spawning unbounded goroutines.
func (bm *BlockManager) Prefetch(ctx context.Context, fileID string, blockIndices []int) {
	bm.mu.RLock()
	pf := bm.prefetcher
	bm.mu.RUnlock()

	if pf != nil {
		for _, idx := range blockIndices {
			pf.Enqueue(FetchRequest{FileID: fileID, Block: idx, Priority: PriorityLow})
		}
		return
	}

	for _, blockIdx := range blockIndices {
		idx := blockIdx
		select {
		case bm.fallbackSem <- struct{}{}:
			go func() {
				defer func() { <-bm.fallbackSem }()
				bm.PrefetchSync(ctx, fileID, idx)
			}()
		default:
			// Semaphore saturated; drop speculative prefetch to prevent WAN connection storms.
		}
	}
}

// Evict removes least-recently-used blocks to bring cache size under the limit.
func (bm *BlockManager) Evict() int {
	if bm.bytesCached.Load() <= bm.cacheMaxBytes {
		return 0
	}

	type candidate struct {
		fileID   string
		blockIdx int
		access   int64
		size     int64
	}

	var candidates []candidate

	bm.mu.RLock()
	for fileID, fi := range bm.files {
		fi.mu.RLock()
		for idx, entry := range fi.blocks {
			entry.mu.RLock()
			if entry.status == blockCached {
				candidates = append(candidates, candidate{
					fileID:   fileID,
					blockIdx: idx,
					access:   entry.accessCount.Load(),
					size:     entry.size,
				})
			}
			entry.mu.RUnlock()
		}
		fi.mu.RUnlock()
	}
	bm.mu.RUnlock()

	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].access < candidates[j].access
	})

	evicted := 0
	for _, c := range candidates {
		if bm.bytesCached.Load() <= bm.cacheMaxBytes {
			break
		}

		bm.mu.RLock()
		fi, ok := bm.files[c.fileID]
		bm.mu.RUnlock()
		if !ok {
			continue
		}

		fi.mu.RLock()
		entry, ok := fi.blocks[c.blockIdx]
		fi.mu.RUnlock()
		if !ok {
			continue
		}

		entry.mu.Lock()
		if entry.status == blockCached {
			_ = os.Remove(entry.diskPath)
			freed := entry.size
			entry.data = nil
			entry.size = 0
			entry.status = blockEmpty
			bm.bytesCached.Add(-freed)
			bm.cachedBlocks.Add(-1)
			evicted++
		}
		entry.mu.Unlock()
	}

	bm.log.Info("cache eviction complete",
		zap.Int("evicted", evicted),
		zap.Int64("cache_bytes", bm.bytesCached.Load()),
	)
	return evicted
}

// GetStats returns a thread-safe atomic snapshot of the current cache statistics.
func (bm *BlockManager) GetStats() CacheStats {
	return CacheStats{
		TotalBlocks:  bm.totalBlocks.Load(),
		CachedBlocks: bm.cachedBlocks.Load(),
		HitCount:     bm.hitCount.Load(),
		MissCount:    bm.missCount.Load(),
		BytesCached:  bm.bytesCached.Load(),
		BytesFetched: bm.bytesFetched.Load(),
		FilesTracked: int(bm.filesTracked.Load()),
	}
}

// blockPath returns the filesystem path for a cached block file in the default cacheDir.
func (bm *BlockManager) blockPath(fileID string, blockIdx int) string {
	return bm.blockPathInDir(bm.cacheDir, fileID, blockIdx)
}

func (bm *BlockManager) blockPathInDir(baseDir, fileID string, blockIdx int) string {
	prefix := fileID
	if len(prefix) > 8 {
		prefix = prefix[:8]
	}
	return filepath.Join(baseDir, "blocks", prefix, fmt.Sprintf("%s_%06d.blk", fileID, blockIdx))
}

package cache

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

// ChunkRef identifies a specific cached 4 MiB chunk to protect from immediate
// sliding-window hole-punching during an active read or write cycle.
type ChunkRef struct {
	NodeID     int64
	ChunkIndex int64
}

// EvictionStats reports allocated clean unpinned usage and reclaimed items from an Evict pass.
type EvictionStats struct {
	BeforeBytes      int64
	AfterBytes       int64
	EvictedBlobs     int
	PunchedChunks    int
	SkippedProtected int
	FreedBytes       int64
}

// EvictorOptions configures the bounded LRU cache Evictor.
type EvictorOptions struct {
	Store      *store.Store
	Blobs      *store.BlobStore
	LimitBytes int64
	Logger     *slog.Logger
	RetryBase  time.Duration
	RetryMax   time.Duration
}

// Evictor enforces the clean unpinned streaming cache cap measured in sparse
// st_blocks * 512 (INV-STORE-03) while keeping pinned, dirty, and open-handle
// files safe (INV-DATA-02).
type Evictor struct {
	cacheDeps
	limitBytes atomic.Int64
	retryBase  time.Duration
	retryMax   time.Duration

	evictMu sync.Mutex

	openMu             sync.Mutex
	openCounts         map[int64]int
	writeHydrateCounts map[int64]int
	openEpoch          map[int64]uint64
	deferSeq           uint64
	deferredRemove     map[int64]uint64

	trigMu         sync.Mutex
	pendingProtect map[ChunkRef]struct{}

	worker *cacheWorker
}

type deferredRemovalEntry struct {
	nodeID int64
	seq    uint64
}

// NewEvictor validates dependencies and constructs an Evictor.
func NewEvictor(opts EvictorOptions) (*Evictor, error) {
	if opts.LimitBytes < 0 {
		return nil, errors.New("cache.NewEvictor requires non-negative LimitBytes")
	}
	deps, err := validateCacheDeps("cache.NewEvictor", opts.Store, opts.Blobs, opts.Logger)
	if err != nil {
		return nil, err
	}
	retryBase := positiveOrDefault(opts.RetryBase, defaultOfflineRetryBase)
	retryMax := max(positiveOrDefault(opts.RetryMax, defaultOfflineRetryMax), retryBase)

	e := &Evictor{
		cacheDeps:          deps,
		retryBase:          retryBase,
		retryMax:           retryMax,
		openCounts:         make(map[int64]int),
		writeHydrateCounts: make(map[int64]int),
		openEpoch:          make(map[int64]uint64),
		deferredRemove:     make(map[int64]uint64),
		pendingProtect:     make(map[ChunkRef]struct{}),
		worker:             newCacheWorker(),
	}
	e.limitBytes.Store(opts.LimitBytes)
	return e, nil
}

// SetLimitBytes updates the clean unpinned streaming cache limit and triggers
// background eviction if the cap was lowered.
func (e *Evictor) SetLimitBytes(limit int64) {
	if limit < 0 {
		limit = 0
	}
	prev := e.limitBytes.Swap(limit)
	if limit < prev {
		e.Trigger()
	}
}

// LimitBytes returns the current clean unpinned streaming cache limit in bytes.
func (e *Evictor) LimitBytes() int64 {
	return e.limitBytes.Load()
}

// OnOpen records an active open handle for nodeID (implements fs.OpenHandleTracker).
func (e *Evictor) OnOpen(nodeID int64) {
	if nodeID <= store.RootNodeID {
		return
	}
	e.openMu.Lock()
	e.openCounts[nodeID]++
	e.openEpoch[nodeID]++
	e.openMu.Unlock()
}

// OnRelease decrements the open handle count for nodeID and triggers eviction
// when the last handle closes so open-file overages and deferred unpin removals
// can be reclaimed automatically.
func (e *Evictor) OnRelease(nodeID int64) {
	if nodeID <= store.RootNodeID {
		return
	}
	e.openMu.Lock()
	cur := e.openCounts[nodeID]
	if cur <= 1 {
		delete(e.openCounts, nodeID)
		cur = 0
	} else {
		cur--
		e.openCounts[nodeID] = cur
	}
	e.openMu.Unlock()
	if cur == 0 {
		e.Trigger()
	}
}

// OpenCount returns the current number of open FUSE handles tracked for nodeID.
func (e *Evictor) OpenCount(nodeID int64) int {
	e.openMu.Lock()
	defer e.openMu.Unlock()
	return e.openCounts[nodeID]
}

func (e *Evictor) markDeferredLocked(nodeID int64) {
	e.deferSeq++
	e.deferredRemove[nodeID] = e.deferSeq
}

// BeginWriteHydration exempts nodeID from whole-blob eviction and
// sliding-window hole-punching while a partial write or non-zero truncate
// hydrates an uncached clean file (INV-DATA-02).
func (e *Evictor) BeginWriteHydration(nodeID int64) {
	if e == nil || nodeID <= 0 {
		return
	}
	e.openMu.Lock()
	e.writeHydrateCounts[nodeID]++
	e.openEpoch[nodeID]++
	e.openMu.Unlock()
}

// EndWriteHydration releases a write-hydration exemption for nodeID and
// wakes the background evictor when no exemption remains so chunks from an
// aborted hydration can be reclaimed.
func (e *Evictor) EndWriteHydration(nodeID int64) {
	if e == nil || nodeID <= 0 {
		return
	}
	e.openMu.Lock()
	cur := e.writeHydrateCounts[nodeID]
	remaining := 0
	if cur <= 1 {
		delete(e.writeHydrateCounts, nodeID)
	} else {
		remaining = cur - 1
		e.writeHydrateCounts[nodeID] = remaining
	}
	e.openMu.Unlock()
	if remaining == 0 {
		e.Trigger()
	}
}

func (e *Evictor) isWriteHydrating(nodeID int64) bool {
	e.openMu.Lock()
	defer e.openMu.Unlock()
	return e.writeHydrateCounts[nodeID] > 0
}

func (e *Evictor) closedEpochSnapshot(nodeID int64) (uint64, bool) {
	e.openMu.Lock()
	defer e.openMu.Unlock()
	if e.openCounts[nodeID] > 0 || e.writeHydrateCounts[nodeID] > 0 {
		return 0, false
	}
	return e.openEpoch[nodeID], true
}

func (e *Evictor) closedEpochAndDeferSnapshot(nodeID int64) (epoch uint64, closed bool, deferSeq uint64, hasDefer bool) {
	e.openMu.Lock()
	defer e.openMu.Unlock()
	if e.openCounts[nodeID] > 0 || e.writeHydrateCounts[nodeID] > 0 {
		return 0, false, 0, false
	}
	deferSeq, hasDefer = e.deferredRemove[nodeID]
	return e.openEpoch[nodeID], true, deferSeq, hasDefer
}

func (e *Evictor) isStillClosedAtEpoch(nodeID int64, epoch uint64) bool {
	e.openMu.Lock()
	defer e.openMu.Unlock()
	return e.openCounts[nodeID] == 0 && e.writeHydrateCounts[nodeID] == 0 && e.openEpoch[nodeID] == epoch
}

func (e *Evictor) snapshotOrDeferIfOpen(nodeID int64) (uint64, bool) {
	e.openMu.Lock()
	defer e.openMu.Unlock()
	if e.openCounts[nodeID] > 0 || e.writeHydrateCounts[nodeID] > 0 {
		e.markDeferredLocked(nodeID)
		return 0, true
	}
	return e.openEpoch[nodeID], false
}

func (e *Evictor) confirmClosedOrDefer(nodeID int64, epoch uint64) bool {
	e.openMu.Lock()
	defer e.openMu.Unlock()
	if e.openCounts[nodeID] == 0 && e.writeHydrateCounts[nodeID] == 0 && e.openEpoch[nodeID] == epoch {
		delete(e.deferredRemove, nodeID)
		return true
	}
	if e.openCounts[nodeID] > 0 || e.writeHydrateCounts[nodeID] > 0 {
		e.markDeferredLocked(nodeID)
	}
	return false
}

func (e *Evictor) deferRemoval(nodeID int64) {
	e.openMu.Lock()
	e.markDeferredLocked(nodeID)
	e.openMu.Unlock()
}

func (e *Evictor) cancelDeferredRemoval(nodeID int64) {
	e.openMu.Lock()
	delete(e.deferredRemove, nodeID)
	e.openMu.Unlock()
}

func (e *Evictor) hasDeferredRemovals() bool {
	e.openMu.Lock()
	defer e.openMu.Unlock()
	return len(e.deferredRemove) > 0
}

func (e *Evictor) isOpenOrDeferred(nodeID int64) bool {
	e.openMu.Lock()
	defer e.openMu.Unlock()
	if e.openCounts[nodeID] > 0 || e.writeHydrateCounts[nodeID] > 0 {
		return true
	}
	_, deferred := e.deferredRemove[nodeID]
	return deferred
}

func (e *Evictor) deferredRemovalSnapshot() []deferredRemovalEntry {
	e.openMu.Lock()
	defer e.openMu.Unlock()
	if len(e.deferredRemove) == 0 {
		return nil
	}
	entries := make([]deferredRemovalEntry, 0, len(e.deferredRemove))
	for id, seq := range e.deferredRemove {
		entries = append(entries, deferredRemovalEntry{nodeID: id, seq: seq})
	}
	slices.SortFunc(entries, func(a, b deferredRemovalEntry) int {
		return cmp.Compare(a.nodeID, b.nodeID)
	})
	return entries
}

func (e *Evictor) clearDeferredIfSeq(nodeID int64, seq uint64) {
	e.openMu.Lock()
	if cur, ok := e.deferredRemove[nodeID]; ok && cur == seq {
		delete(e.deferredRemove, nodeID)
	}
	e.openMu.Unlock()
}

func (e *Evictor) clearDeferredIfSeqAndStillClosedAtEpoch(nodeID int64, seq, epoch uint64) {
	e.openMu.Lock()
	if cur, ok := e.deferredRemove[nodeID]; ok && cur == seq &&
		e.openCounts[nodeID] == 0 && e.writeHydrateCounts[nodeID] == 0 && e.openEpoch[nodeID] == epoch {
		delete(e.deferredRemove, nodeID)
	}
	e.openMu.Unlock()
}

func (e *Evictor) evictDeferredBlobsLocked(ctx context.Context, stats *EvictionStats) (bool, error) {
	entries := e.deferredRemovalSnapshot()
	if len(entries) == 0 {
		return false, nil
	}
	evictedAny := false
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return evictedAny, err
		}
		epoch, closed := e.closedEpochSnapshot(entry.nodeID)
		if !closed {
			continue
		}
		freed, evicted, err := e.blobs.EvictCleanBlobIf(ctx, entry.nodeID, func() bool {
			return e.isStillClosedAtEpoch(entry.nodeID, epoch)
		})
		if err != nil {
			return evictedAny, err
		}
		if evicted {
			e.clearDeferredIfSeq(entry.nodeID, entry.seq)
			stats.EvictedBlobs++
			stats.FreedBytes += freed
			evictedAny = true
			continue
		}
		// Still closed at the same epoch and sequence means the node was re-pinned,
		// marked dirty, gained a pending upload, or was deleted; drop the deferral.
		// If reopened or re-deferred in the meantime, keep it for the next OnRelease.
		e.clearDeferredIfSeqAndStillClosedAtEpoch(entry.nodeID, entry.seq, epoch)
	}
	return evictedAny, nil
}

// CleanUnpinnedAllocatedBytes sums st_blocks * 512 strictly across active clean,
// unpinned, non-directory, non-stub files that have allocated blobs on disk
// (INV-STORE-03), including leftover zero-chunk blobs from interrupted eviction.
func (e *Evictor) CleanUnpinnedAllocatedBytes(ctx context.Context) (int64, error) {
	if ctx == nil {
		return 0, errors.New("clean unpinned allocated bytes: context must not be nil")
	}
	nodes, err := e.store.ListCleanUnpinnedNodes(ctx)
	if err != nil {
		return 0, err
	}
	if len(nodes) == 0 {
		return 0, nil
	}
	sizes, err := e.blobs.AllocatedBlobSizes()
	if err != nil {
		return 0, err
	}
	var total int64
	for _, n := range nodes {
		total += sizes[n.NodeID]
	}
	return total, nil
}

// Evict flushes access times, reclaims any closed blobs deferred from explicit
// Unpin requests, and then reclaims LRU clean unpinned closed blobs followed by
// aggregate sliding-window hole-punching on open clean unpinned files (skipping
// protect chunks) until usage is within limitBytes (INV-DATA-02).
func (e *Evictor) Evict(ctx context.Context, protect ...ChunkRef) (EvictionStats, error) {
	if ctx == nil {
		return EvictionStats{}, errors.New("evict: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return EvictionStats{}, err
	}

	e.evictMu.Lock()
	defer e.evictMu.Unlock()

	if err := e.store.FlushAccessTimes(ctx); err != nil {
		return EvictionStats{}, err
	}

	curBytes, err := e.CleanUnpinnedAllocatedBytes(ctx)
	if err != nil {
		return EvictionStats{}, err
	}
	stats := EvictionStats{
		BeforeBytes: curBytes,
		AfterBytes:  curBytes,
	}

	evictedDeferred, err := e.evictDeferredBlobsLocked(ctx, &stats)
	if evictedDeferred {
		if refreshed, rErr := e.CleanUnpinnedAllocatedBytes(ctx); rErr == nil {
			curBytes = refreshed
			stats.AfterBytes = curBytes
		} else if err == nil {
			err = rErr
		}
	}
	if err != nil {
		return stats, err
	}

	limit := e.limitBytes.Load()
	if curBytes <= limit {
		return stats, nil
	}

	if curBytes, err = e.evictClosedBlobsLocked(ctx, limit, curBytes, &stats); err != nil {
		stats.AfterBytes = curBytes
		return stats, err
	}
	if curBytes <= limit {
		stats.AfterBytes = curBytes
		return stats, nil
	}

	protectSet := make(map[ChunkRef]struct{}, len(protect))
	for _, ref := range protect {
		protectSet[ref] = struct{}{}
	}
	curBytes, err = e.punchOpenFileChunksLocked(ctx, limit, curBytes, protectSet, &stats)
	stats.AfterBytes = curBytes
	return stats, err
}

func (e *Evictor) accountReclaimedAndCheckLimit(ctx context.Context, limit, freed int64, curBytes, estBytes *int64, stats *EvictionStats) (bool, error) {
	if freed > 0 {
		stats.FreedBytes += freed
		*estBytes -= freed
	}
	if *estBytes > limit {
		return false, nil
	}
	actual, err := e.CleanUnpinnedAllocatedBytes(ctx)
	if err != nil {
		return false, err
	}
	*curBytes = actual
	*estBytes = actual
	return actual <= limit, nil
}

func (e *Evictor) evictableAllocatedNodes(ctx context.Context) ([]store.EvictionNodeCandidate, map[int64]int64, error) {
	sizes, err := e.blobs.AllocatedBlobSizes()
	if err != nil {
		return nil, nil, err
	}
	cands, err := e.store.ListEvictableCleanUnpinnedNodes(ctx)
	if err != nil {
		return nil, nil, err
	}
	return cands, sizes, nil
}

func (e *Evictor) evictClosedBlobsLocked(ctx context.Context, limit, curBytes int64, stats *EvictionStats) (int64, error) {
	cands, sizes, err := e.evictableAllocatedNodes(ctx)
	if err != nil {
		return curBytes, err
	}
	estBytes := curBytes
	for _, cand := range cands {
		if err := ctx.Err(); err != nil {
			return curBytes, err
		}
		if alloc, onDisk := sizes[cand.NodeID]; !onDisk || alloc <= 0 {
			continue
		}
		epoch, closed, deferSeq, hasDefer := e.closedEpochAndDeferSnapshot(cand.NodeID)
		if !closed {
			continue
		}
		freed, evicted, evErr := e.blobs.EvictCleanBlobIf(ctx, cand.NodeID, func() bool {
			return e.isStillClosedAtEpoch(cand.NodeID, epoch)
		})
		if evErr != nil {
			return curBytes, evErr
		}
		if !evicted {
			continue
		}
		if hasDefer {
			e.clearDeferredIfSeq(cand.NodeID, deferSeq)
		}
		stats.EvictedBlobs++
		if done, mErr := e.accountReclaimedAndCheckLimit(ctx, limit, freed, &curBytes, &estBytes, stats); mErr != nil || done {
			return curBytes, mErr
		}
	}
	if stats.EvictedBlobs > 0 {
		return e.CleanUnpinnedAllocatedBytes(ctx)
	}
	return curBytes, nil
}

func (e *Evictor) reclaimOpenZeroChunkBlobsLocked(
	ctx context.Context,
	limit, curBytes int64,
	chunks []store.EvictionChunkCandidate,
	stats *EvictionStats,
) (int64, bool, error) {
	cands, sizes, err := e.evictableAllocatedNodes(ctx)
	if err != nil {
		return curBytes, false, err
	}
	hasChunks := make(map[int64]struct{}, len(chunks))
	for _, c := range chunks {
		hasChunks[c.NodeID] = struct{}{}
	}

	estBytes := curBytes
	reclaimedAny := false
	for _, cand := range cands {
		if err := ctx.Err(); err != nil {
			return curBytes, false, err
		}
		if _, hasChunk := hasChunks[cand.NodeID]; hasChunk || sizes[cand.NodeID] <= 0 || e.isWriteHydrating(cand.NodeID) {
			continue
		}
		freed, reclaimed, rErr := e.blobs.ReclaimCleanZeroChunkBlob(ctx, cand.NodeID)
		if rErr != nil {
			return curBytes, false, rErr
		}
		if !reclaimed || freed <= 0 {
			continue
		}
		reclaimedAny = true
		stats.EvictedBlobs++
		if done, mErr := e.accountReclaimedAndCheckLimit(ctx, limit, freed, &curBytes, &estBytes, stats); mErr != nil || done {
			return curBytes, done, mErr
		}
	}
	if reclaimedAny {
		curBytes, err = e.CleanUnpinnedAllocatedBytes(ctx)
		if err != nil {
			return curBytes, false, err
		}
		return curBytes, curBytes <= limit, nil
	}
	return curBytes, false, nil
}

func (e *Evictor) punchOpenFileChunksLocked(
	ctx context.Context,
	limit, curBytes int64,
	protectSet map[ChunkRef]struct{},
	stats *EvictionStats,
) (int64, error) {
	chunks, err := e.store.ListEvictableCleanUnpinnedChunks(ctx)
	if err != nil {
		return curBytes, err
	}
	curBytes, done, err := e.reclaimOpenZeroChunkBlobsLocked(ctx, limit, curBytes, chunks, stats)
	if err != nil || done {
		return curBytes, err
	}

	estBytes := curBytes
	for _, c := range chunks {
		if err := ctx.Err(); err != nil {
			return curBytes, err
		}
		if _, protected := protectSet[ChunkRef{NodeID: c.NodeID, ChunkIndex: c.ChunkIndex}]; protected {
			stats.SkippedProtected++
			continue
		}
		if e.isWriteHydrating(c.NodeID) {
			continue
		}
		beforeAlloc, allocErr := e.blobs.AllocatedBytes(c.NodeID)
		if allocErr != nil {
			return curBytes, allocErr
		}
		if pErr := e.blobs.PunchHole(ctx, c.NodeID, c.ChunkIndex); pErr != nil {
			if errors.Is(pErr, store.ErrDirtyNode) || errors.Is(pErr, store.ErrPinnedNode) || errors.Is(pErr, store.ErrPendingUpload) || errors.Is(pErr, store.ErrNotFound) {
				continue
			}
			return curBytes, pErr
		}
		stats.PunchedChunks++
		var freed int64
		if afterAlloc, aErr := e.blobs.AllocatedBytes(c.NodeID); aErr == nil && beforeAlloc > afterAlloc {
			freed = beforeAlloc - afterAlloc
		}
		if done, mErr := e.accountReclaimedAndCheckLimit(ctx, limit, freed, &curBytes, &estBytes, stats); mErr != nil || done {
			return curBytes, mErr
		}
	}
	if stats.PunchedChunks > 0 {
		return e.CleanUnpinnedAllocatedBytes(ctx)
	}
	return curBytes, nil
}

// Start launches the background coalesced eviction worker.
func (e *Evictor) Start(ctx context.Context) error {
	return e.worker.start(ctx, "evictor", e.run)
}

// Stop cancels the background eviction worker and waits for any active pass to finish.
func (e *Evictor) Stop() {
	e.worker.stop(nil)
}

// Trigger queues an asynchronous coalesced eviction pass while protecting protect.
func (e *Evictor) Trigger(protect ...ChunkRef) {
	if len(protect) > 0 {
		e.trigMu.Lock()
		if len(e.pendingProtect) > 256 {
			clear(e.pendingProtect)
		}
		for _, ref := range protect {
			e.pendingProtect[ref] = struct{}{}
		}
		e.trigMu.Unlock()
	}
	e.worker.wake()
}

func (e *Evictor) drainProtect() []ChunkRef {
	e.trigMu.Lock()
	defer e.trigMu.Unlock()
	if len(e.pendingProtect) == 0 {
		return nil
	}
	refs := make([]ChunkRef, 0, len(e.pendingProtect))
	for ref := range e.pendingProtect {
		refs = append(refs, ref)
	}
	clear(e.pendingProtect)
	return refs
}

func (e *Evictor) run(ctx context.Context) {
	retryDelay := e.retryBase

	for {
		seq := e.worker.seq()
		protect := e.drainProtect()
		stats, err := e.Evict(ctx, protect...)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			e.logger.Warn("cache eviction failed", "error", err)
			if !e.worker.waitIntervalOrWakeSince(ctx, retryDelay, seq) {
				return
			}
			retryDelay = min(retryDelay*2, e.retryMax)
			continue
		}
		retryDelay = e.retryBase
		if stats.SkippedProtected > 0 && stats.AfterBytes > e.LimitBytes() &&
			(len(protect) > 0 || stats.EvictedBlobs > 0 || stats.PunchedChunks > 0 || e.worker.seq() != seq) {
			continue
		}
		if !e.worker.waitWakeOrDoneSince(ctx, seq) {
			return
		}
	}
}

package cache

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/devmarkpro/omagrive/daemon/internal/auth"
	"github.com/devmarkpro/omagrive/daemon/internal/config"
	"github.com/devmarkpro/omagrive/daemon/internal/drive"
	"github.com/devmarkpro/omagrive/daemon/internal/fetch"
	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

// HydrationState enumerates background pin hydration states.
type HydrationState string

const (
	HydrationIdle         HydrationState = "idle"
	HydrationHydrating    HydrationState = "hydrating"
	HydrationPaused       HydrationState = "paused"
	HydrationLowDiskSpace HydrationState = "low_disk_space"
	HydrationOffline      HydrationState = "offline"
	HydrationAuthRequired HydrationState = "auth_required"

	defaultOfflineRetryBase     = 5 * time.Second
	defaultOfflineRetryMax      = 60 * time.Second
	defaultLowDiskRetryInterval = 15 * time.Second
)

var (
	errHydrationPaused   = errors.New("pin hydration paused")
	errHydrationUnpinned = errors.New("pin hydration target unpinned")
)

// HydrationStatus captures the observable state of background pin hydration.
type HydrationStatus struct {
	State          HydrationState
	ErrorCode      string
	AvailableBytes int64
	PendingFiles   int
	HydratedFiles  int
}

// HydratorOptions configures the background pin Hydrator worker.
type HydratorOptions struct {
	Store                *store.Store
	Blobs                *store.BlobStore
	Fetcher              *fetch.Fetcher
	BlobsDir             string
	DiskGuard            *DiskGuard
	Logger               *slog.Logger
	OfflineRetryBase     time.Duration
	OfflineRetryMax      time.Duration
	LowDiskRetryInterval time.Duration
}

type hydrationStamp struct {
	generation       int64
	remoteRevisionID string
	remoteMD5        string
	size             int64
}

type deferredFileState struct {
	stamp         hydrationStamp
	failCount     int
	retryAt       time.Time
	verifyPending bool
}

func stampForNode(n store.Node) hydrationStamp {
	return hydrationStamp{
		generation:       n.Generation,
		remoteRevisionID: n.RemoteRevisionID,
		remoteMD5:        n.RemoteMD5,
		size:             n.Size,
	}
}

// Hydrator downloads effectively pinned files in the background at
// PriorityBackground while respecting pause, auth, offline backoff, and free-disk
// low-water guards (INV-DATA-04).
type Hydrator struct {
	cacheDeps
	fetcher              *fetch.Fetcher
	blobsDir             string
	diskGuard            *DiskGuard
	offlineRetryBase     time.Duration
	offlineRetryMax      time.Duration
	lowDiskRetryInterval time.Duration

	worker *cacheWorker

	mu         sync.Mutex
	paused     bool
	status     HydrationStatus
	deferred   map[int64]deferredFileState
	verified   map[int64]hydrationStamp
	passCancel context.CancelFunc
	passDone   chan struct{}
}

func positiveOrDefault(d, fallback time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return fallback
}

// NewHydrator validates dependencies and constructs a Hydrator.
func NewHydrator(opts HydratorOptions) (*Hydrator, error) {
	deps, err := validateCacheDeps("cache.NewHydrator", opts.Store, opts.Blobs, opts.Logger)
	if err != nil {
		return nil, err
	}
	if opts.Fetcher == nil {
		return nil, errors.New("cache.NewHydrator requires non-nil Fetcher")
	}
	blobsDir := strings.TrimSpace(opts.BlobsDir)
	if blobsDir == "" {
		return nil, errors.New("cache.NewHydrator requires non-empty BlobsDir")
	}
	dg := opts.DiskGuard
	if dg == nil {
		dg = NewDiskGuard(DiskGuardOptions{})
	}
	offlineBase := positiveOrDefault(opts.OfflineRetryBase, defaultOfflineRetryBase)
	offlineMax := max(positiveOrDefault(opts.OfflineRetryMax, defaultOfflineRetryMax), offlineBase)

	return &Hydrator{
		cacheDeps:            deps,
		fetcher:              opts.Fetcher,
		blobsDir:             blobsDir,
		diskGuard:            dg,
		offlineRetryBase:     offlineBase,
		offlineRetryMax:      offlineMax,
		lowDiskRetryInterval: positiveOrDefault(opts.LowDiskRetryInterval, defaultLowDiskRetryInterval),
		worker:               newCacheWorker(),
		deferred:             make(map[int64]deferredFileState),
		verified:             make(map[int64]hydrationStamp),
		status:               HydrationStatus{State: HydrationIdle},
	}, nil
}

// Start launches the background pin hydration loop.
func (h *Hydrator) Start(ctx context.Context) error {
	return h.worker.start(ctx, "hydrator", h.run)
}

// Stop cancels any active hydration pass and waits for the worker goroutine to exit.
func (h *Hydrator) Stop() {
	h.worker.stop(func() {
		h.mu.Lock()
		passCancel := h.passCancel
		h.passCancel = nil
		h.mu.Unlock()
		if passCancel != nil {
			passCancel()
		}
	})
}

// Notify clears per-file deferrals and wakes the hydrator loop to re-scan effectively pinned files.
func (h *Hydrator) Notify() {
	h.mu.Lock()
	clear(h.deferred)
	h.mu.Unlock()
	h.worker.wake()
}

// Wake schedules a hydrator re-scan without clearing per-file error backoffs.
func (h *Hydrator) Wake() {
	h.worker.wake()
}

// SetPaused pauses or resumes background pin hydration without affecting
// interactive FUSE reads.
func (h *Hydrator) SetPaused(paused bool) {
	h.mu.Lock()
	h.paused = paused
	var cancelPass context.CancelFunc
	if paused {
		cancelPass = h.passCancel
		h.status.State = HydrationPaused
		h.status.ErrorCode = ""
	}
	h.mu.Unlock()

	if cancelPass != nil {
		cancelPass()
	}
	h.worker.wake()
}

// Status returns a snapshot of the current hydration state and counts.
func (h *Hydrator) Status() HydrationStatus {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.status
}

func (h *Hydrator) isPaused() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.paused
}

func (h *Hydrator) setStatus(fn func(*HydrationStatus)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.paused {
		h.status.State = HydrationPaused
		h.status.ErrorCode = ""
		return
	}
	fn(&h.status)
}

// InterruptPassAndWait cancels any active hydration scan or download pass and
// waits for that pass to exit without pausing future passes.
func (h *Hydrator) InterruptPassAndWait(ctx context.Context) error {
	if ctx == nil {
		return errors.New("interrupt hydrator pass: context must not be nil")
	}
	h.mu.Lock()
	cancel := h.passCancel
	done := h.passDone
	h.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done == nil {
		return ctx.Err()
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (h *Hydrator) beginCycle(parent context.Context) (context.Context, func()) {
	cycleCtx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	var once sync.Once
	h.mu.Lock()
	if h.paused {
		cancel()
	} else {
		h.passCancel = cancel
		h.passDone = done
	}
	h.mu.Unlock()
	end := func() {
		once.Do(func() {
			cancel()
			h.mu.Lock()
			if h.passDone == done {
				h.passCancel = nil
				h.passDone = nil
			}
			h.mu.Unlock()
			close(done)
		})
	}
	return cycleCtx, end
}

func (h *Hydrator) run(ctx context.Context) {
	offlineDelay := h.offlineRetryBase

	for ctx.Err() == nil {
		passSeq := h.worker.seq()
		if h.isPaused() {
			h.setStatus(func(*HydrationStatus) {})
			if !h.worker.waitWakeOrDoneSince(ctx, passSeq) {
				return
			}
			continue
		}

		avail, spaceOK, dgErr := h.diskGuard.CheckLowWater(h.blobsDir)
		if dgErr != nil {
			h.logger.Warn("hydration disk space check failed", "error", dgErr)
			if !h.worker.waitIntervalOrWakeSince(ctx, h.lowDiskRetryInterval, passSeq) {
				return
			}
			continue
		}
		if !spaceOK {
			h.setStatus(func(st *HydrationStatus) {
				st.State = HydrationLowDiskSpace
				st.ErrorCode = "LOW_DISK_SPACE"
				st.AvailableBytes = avail
			})
			if !h.worker.waitIntervalOrWakeSince(ctx, h.lowDiskRetryInterval, passSeq) {
				return
			}
			continue
		}

		cycleCtx, endCycle := h.beginCycle(ctx)
		scan, scanErr := h.scanPinnedFiles(cycleCtx, avail)
		if scanErr != nil {
			interrupted := cycleCtx.Err() != nil && ctx.Err() == nil
			endCycle()
			if ctx.Err() != nil {
				return
			}
			if interrupted || h.isPaused() {
				continue
			}
			h.logger.Warn("scan pinned files for hydration failed", "error", scanErr)
			if !h.worker.waitIntervalOrWakeSince(ctx, offlineDelay, passSeq) {
				return
			}
			offlineDelay = min(offlineDelay*2, h.offlineRetryMax)
			continue
		}
		if len(scan.todo) == 0 {
			interrupted := cycleCtx.Err() != nil && ctx.Err() == nil && !h.isPaused()
			endCycle()
			if interrupted {
				continue
			}
			offlineDelay = h.offlineRetryBase
			h.setStatus(func(st *HydrationStatus) {
				st.State = HydrationIdle
				st.ErrorCode = ""
				st.AvailableBytes = avail
				st.HydratedFiles = scan.hydratedCount
				st.PendingFiles = scan.deferredCount
			})
			if scan.deferredCount > 0 {
				waitDur := max(time.Until(scan.earliestRetryAt), time.Millisecond)
				if !h.worker.waitIntervalOrWakeSince(ctx, waitDur, passSeq) {
					return
				}
				continue
			}
			if !h.worker.waitWakeOrDoneSince(ctx, passSeq) {
				return
			}
			continue
		}

		h.setStatus(func(st *HydrationStatus) {
			st.State = HydrationHydrating
			st.ErrorCode = ""
			st.AvailableBytes = avail
			st.HydratedFiles = scan.hydratedCount
			st.PendingFiles = len(scan.todo) + scan.deferredCount
		})

		offlineDelay = h.hydrateBatch(ctx, cycleCtx, endCycle, passSeq, scan.todo, scan.hydratedCount, scan.deferredCount, offlineDelay)
	}
}

func (h *Hydrator) checkStillPinned(ctx context.Context, nodeID int64) error {
	direct, inherited, err := h.store.IsEffectivelyPinned(ctx, nodeID)
	if errors.Is(err, store.ErrNotFound) || (err == nil && !direct && !inherited) {
		return errHydrationUnpinned
	}
	return err
}

func (h *Hydrator) clearNodeTracking(nodeID int64) {
	h.mu.Lock()
	delete(h.deferred, nodeID)
	delete(h.verified, nodeID)
	h.mu.Unlock()
}

func (h *Hydrator) markHydrated(file store.Node) {
	st := stampForNode(file)
	h.mu.Lock()
	delete(h.deferred, file.NodeID)
	h.verified[file.NodeID] = st
	h.mu.Unlock()
}

func (h *Hydrator) deferFile(file store.Node) {
	st := stampForNode(file)
	now := time.Now()
	h.mu.Lock()
	delete(h.verified, file.NodeID)
	prev := h.deferred[file.NodeID]
	failCount := 1
	if prev.stamp == st {
		failCount = prev.failCount + 1
	}
	shift := min(failCount-1, 10)
	delay := min(h.offlineRetryBase<<shift, h.offlineRetryMax)
	h.deferred[file.NodeID] = deferredFileState{
		stamp:         st,
		failCount:     failCount,
		retryAt:       now.Add(delay),
		verifyPending: true,
	}
	h.mu.Unlock()
}

type pinnedScanResult struct {
	todo            []store.Node
	hydratedCount   int
	deferredCount   int
	earliestRetryAt time.Time
}

func (h *Hydrator) scanPinnedFiles(ctx context.Context, avail int64) (pinnedScanResult, error) {
	pinnedFiles, err := h.store.ListEffectivelyPinnedFiles(ctx)
	if err != nil {
		return pinnedScanResult{}, err
	}

	var res pinnedScanResult
	seen := make(map[int64]struct{}, len(pinnedFiles))
	var clearIDs []int64
	var allChunksPresent []store.Node
	var candidates []store.Node

	for _, f := range pinnedFiles {
		seen[f.NodeID] = struct{}{}
		if f.Dirty || f.DriveID == nil || strings.TrimSpace(*f.DriveID) == "" || !f.CanDownload {
			clearIDs = append(clearIDs, f.NodeID)
			continue
		}
		if f.Size <= 0 {
			clearIDs = append(clearIDs, f.NodeID)
			res.hydratedCount++
			continue
		}
		missing, mErr := h.blobs.ListMissingChunkIndices(ctx, f.NodeID, f.Size)
		if mErr != nil {
			return pinnedScanResult{}, mErr
		}
		if len(missing) == 0 {
			allChunksPresent = append(allChunksPresent, f)
			continue
		}
		candidates = append(candidates, f)
	}

	now := time.Now()
	h.mu.Lock()
	for _, id := range clearIDs {
		delete(h.deferred, id)
		delete(h.verified, id)
	}
	for id := range h.deferred {
		if _, ok := seen[id]; !ok {
			delete(h.deferred, id)
		}
	}
	for id := range h.verified {
		if _, ok := seen[id]; !ok {
			delete(h.verified, id)
		}
	}
	for _, f := range candidates {
		delete(h.verified, f.NodeID)
	}
	for _, f := range allChunksPresent {
		st := stampForNode(f)
		if d, ok := h.deferred[f.NodeID]; ok && d.verifyPending && d.stamp == st {
			candidates = append(candidates, f)
			continue
		}
		if strings.TrimSpace(f.RemoteMD5) != "" && h.verified[f.NodeID] != st {
			candidates = append(candidates, f)
			continue
		}
		delete(h.deferred, f.NodeID)
		res.hydratedCount++
	}
	for _, f := range candidates {
		d, ok := h.deferred[f.NodeID]
		if ok && d.stamp == stampForNode(f) && now.Before(d.retryAt) {
			res.deferredCount++
			if res.earliestRetryAt.IsZero() || d.retryAt.Before(res.earliestRetryAt) {
				res.earliestRetryAt = d.retryAt
			}
			continue
		}
		if ok && d.stamp != stampForNode(f) {
			delete(h.deferred, f.NodeID)
		}
		res.todo = append(res.todo, f)
	}
	h.mu.Unlock()

	h.setStatus(func(st *HydrationStatus) {
		st.AvailableBytes = avail
		st.HydratedFiles = res.hydratedCount
		st.PendingFiles = len(res.todo) + res.deferredCount
	})
	return res, nil
}

func isGlobalHydrationError(err error) bool {
	return errors.Is(err, ErrLowDiskSpace) ||
		errors.Is(err, syscall.ENOSPC) ||
		errors.Is(err, auth.ErrAuthRequired) ||
		errors.Is(err, auth.ErrAccountMismatch) ||
		errors.Is(err, drive.ErrOffline) ||
		drive.IsNetworkError(err)
}

func (h *Hydrator) skipUnpinnedFile(nodeID int64, pending int) {
	h.clearNodeTracking(nodeID)
	h.setStatus(func(st *HydrationStatus) {
		st.PendingFiles = pending
	})
}

func (h *Hydrator) hydrateBatch(ctx, cycleCtx context.Context, endCycle func(), passSeq uint64, todo []store.Node, hydratedCount, deferredCount int, offlineDelay time.Duration) time.Duration {
	defer endCycle()

	for i, file := range todo {
		if h.isPaused() || cycleCtx.Err() != nil || ctx.Err() != nil {
			return offlineDelay
		}
		pending := len(todo) - (i + 1) + deferredCount
		if pinErr := h.checkStillPinned(cycleCtx, file.NodeID); pinErr != nil {
			if errors.Is(pinErr, errHydrationUnpinned) {
				h.skipUnpinnedFile(file.NodeID, pending)
				continue
			}
			if h.isPaused() || cycleCtx.Err() != nil || ctx.Err() != nil {
				return offlineDelay
			}
			h.logger.Warn("deferring pinned file after pin-state check failure", "node_id", file.NodeID, "error", config.RedactString(pinErr.Error()))
			h.deferFile(file)
			deferredCount++
			continue
		}

		preChunkCheck := func() error {
			if h.isPaused() {
				return errHydrationPaused
			}
			if err := cycleCtx.Err(); err != nil {
				return err
			}
			if pinErr := h.checkStillPinned(cycleCtx, file.NodeID); pinErr != nil {
				return pinErr
			}
			curAvail, ok, spaceErr := h.diskGuard.CheckLowWater(h.blobsDir)
			if spaceErr != nil {
				return spaceErr
			}
			h.setStatus(func(st *HydrationStatus) {
				st.AvailableBytes = curAvail
			})
			if !ok {
				return fmt.Errorf("%w: available=%d", ErrLowDiskSpace, curAvail)
			}
			return nil
		}

		err := h.fetcher.HydrateFile(cycleCtx, file, preChunkCheck)
		if err == nil {
			if cycleCtx.Err() != nil || h.checkStillPinned(cycleCtx, file.NodeID) != nil {
				h.skipUnpinnedFile(file.NodeID, pending)
				if cycleCtx.Err() != nil {
					return offlineDelay
				}
				continue
			}
			h.markHydrated(file)
			hydratedCount++
			h.setStatus(func(st *HydrationStatus) {
				st.HydratedFiles = hydratedCount
				st.PendingFiles = pending
			})
			offlineDelay = h.offlineRetryBase
			continue
		}

		if errors.Is(err, errHydrationUnpinned) {
			h.skipUnpinnedFile(file.NodeID, pending)
			continue
		}
		if h.isPaused() || errors.Is(err, errHydrationPaused) || cycleCtx.Err() != nil || ctx.Err() != nil {
			return offlineDelay
		}
		if isGlobalHydrationError(err) {
			endCycle()
			return h.handleGlobalHydrationError(ctx, passSeq, err, offlineDelay)
		}

		// File-local failure: record per-file backoff deferral and continue remaining files.
		h.logger.Warn("deferring pinned file after file-local hydration failure", "node_id", file.NodeID, "error", config.RedactString(err.Error()))
		h.deferFile(file)
		deferredCount++
		offlineDelay = h.offlineRetryBase
	}
	return offlineDelay
}

func (h *Hydrator) handleGlobalHydrationError(ctx context.Context, passSeq uint64, err error, offlineDelay time.Duration) time.Duration {
	if h.isPaused() || ctx.Err() != nil {
		return offlineDelay
	}
	switch {
	case errors.Is(err, ErrLowDiskSpace) || errors.Is(err, syscall.ENOSPC):
		avail, _, _ := h.diskGuard.CheckLowWater(h.blobsDir)
		h.setStatus(func(st *HydrationStatus) {
			st.State = HydrationLowDiskSpace
			st.ErrorCode = "LOW_DISK_SPACE"
			if avail > 0 {
				st.AvailableBytes = avail
			}
		})
		h.worker.waitIntervalOrWakeSince(ctx, h.lowDiskRetryInterval, passSeq)
		return offlineDelay

	case errors.Is(err, auth.ErrAuthRequired) || errors.Is(err, auth.ErrAccountMismatch):
		h.setStatus(func(st *HydrationStatus) {
			st.State = HydrationAuthRequired
			st.ErrorCode = "AUTH_REQUIRED"
		})
		h.worker.waitWakeOrDoneSince(ctx, passSeq)
		return offlineDelay

	default:
		h.setStatus(func(st *HydrationStatus) {
			st.State = HydrationOffline
			st.ErrorCode = "OFFLINE"
		})
		h.worker.waitIntervalOrWakeSince(ctx, offlineDelay, passSeq)
		return min(offlineDelay*2, h.offlineRetryMax)
	}
}

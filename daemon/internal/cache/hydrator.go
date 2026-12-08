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

var errHydrationPaused = errors.New("pin hydration paused")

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

	mu            sync.Mutex
	paused        bool
	status        HydrationStatus
	skippedAccess map[int64]int64
	passCancel    context.CancelFunc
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
		skippedAccess:        make(map[int64]int64),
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

// Notify clears per-pass access skips and wakes the hydrator loop to re-scan effectively pinned files.
func (h *Hydrator) Notify() {
	h.mu.Lock()
	clear(h.skippedAccess)
	h.mu.Unlock()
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

func (h *Hydrator) beginPassCtx(parent context.Context) (context.Context, func()) {
	passCtx, cancel := context.WithCancel(parent)
	h.mu.Lock()
	if h.paused {
		cancel()
	} else {
		h.passCancel = cancel
	}
	h.mu.Unlock()
	return passCtx, func() {
		cancel()
		h.mu.Lock()
		h.passCancel = nil
		h.mu.Unlock()
	}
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

		todo, hydratedCount, scanErr := h.scanPinnedFiles(ctx, avail)
		if scanErr != nil {
			if ctx.Err() != nil {
				return
			}
			h.logger.Warn("scan pinned files for hydration failed", "error", scanErr)
			if !h.worker.waitIntervalOrWakeSince(ctx, offlineDelay, passSeq) {
				return
			}
			offlineDelay = min(offlineDelay*2, h.offlineRetryMax)
			continue
		}
		if len(todo) == 0 {
			offlineDelay = h.offlineRetryBase
			h.setStatus(func(st *HydrationStatus) {
				st.State = HydrationIdle
				st.ErrorCode = ""
				st.AvailableBytes = avail
				st.HydratedFiles = hydratedCount
				st.PendingFiles = 0
			})
			if !h.worker.waitWakeOrDoneSince(ctx, passSeq) {
				return
			}
			continue
		}

		h.setStatus(func(st *HydrationStatus) {
			st.State = HydrationHydrating
			st.ErrorCode = ""
			st.AvailableBytes = avail
			st.HydratedFiles = hydratedCount
			st.PendingFiles = len(todo)
		})

		offlineDelay = h.hydrateBatch(ctx, passSeq, todo, hydratedCount, offlineDelay)
	}
}

func (h *Hydrator) isAccessSkipped(nodeID, gen int64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	skippedGen, ok := h.skippedAccess[nodeID]
	return ok && skippedGen == gen
}

func (h *Hydrator) markAccessSkipped(nodeID, gen int64) {
	h.mu.Lock()
	h.skippedAccess[nodeID] = gen
	h.mu.Unlock()
}

func (h *Hydrator) scanPinnedFiles(ctx context.Context, avail int64) (todo []store.Node, hydratedCount int, err error) {
	pinnedFiles, err := h.store.ListEffectivelyPinnedFiles(ctx)
	if err != nil {
		return nil, 0, err
	}
	for _, f := range pinnedFiles {
		if f.Dirty || f.DriveID == nil || strings.TrimSpace(*f.DriveID) == "" {
			continue
		}
		if !f.CanDownload || h.isAccessSkipped(f.NodeID, f.Generation) {
			continue
		}
		if f.Size <= 0 {
			hydratedCount++
			continue
		}
		missing, mErr := h.blobs.ListMissingChunkIndices(ctx, f.NodeID, f.Size)
		if mErr != nil {
			return nil, 0, mErr
		}
		if len(missing) == 0 {
			hydratedCount++
			continue
		}
		todo = append(todo, f)
	}
	h.setStatus(func(st *HydrationStatus) {
		st.AvailableBytes = avail
		st.HydratedFiles = hydratedCount
		st.PendingFiles = len(todo)
	})
	return todo, hydratedCount, nil
}

func (h *Hydrator) hydrateBatch(ctx context.Context, passSeq uint64, todo []store.Node, hydratedCount int, offlineDelay time.Duration) time.Duration {
	passCtx, endPass := h.beginPassCtx(ctx)
	defer endPass()

	for i, file := range todo {
		if h.isPaused() || ctx.Err() != nil {
			return offlineDelay
		}

		preChunkCheck := func() error {
			if h.isPaused() {
				return errHydrationPaused
			}
			if err := ctx.Err(); err != nil {
				return err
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

		err := h.fetcher.HydrateFile(passCtx, file, preChunkCheck)
		if err == nil {
			hydratedCount++
			pending := len(todo) - (i + 1)
			h.setStatus(func(st *HydrationStatus) {
				st.HydratedFiles = hydratedCount
				st.PendingFiles = pending
			})
			offlineDelay = h.offlineRetryBase
			continue
		}

		if h.isPaused() || errors.Is(err, errHydrationPaused) || ctx.Err() != nil {
			return offlineDelay
		}
		if errors.Is(err, syscall.EACCES) {
			h.logger.Warn("skipping non-downloadable pinned file", "node_id", file.NodeID, "error", err)
			h.markAccessSkipped(file.NodeID, file.Generation)
			continue
		}
		if errors.Is(err, store.ErrDirtyNode) {
			continue
		}
		endPass()
		return h.handleHydrationError(ctx, passSeq, file.NodeID, err, offlineDelay)
	}
	return offlineDelay
}

func (h *Hydrator) handleHydrationError(ctx context.Context, passSeq uint64, nodeID int64, err error, offlineDelay time.Duration) time.Duration {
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

	case errors.Is(err, drive.ErrOffline) || drive.IsNetworkError(err):
		h.setStatus(func(st *HydrationStatus) {
			st.State = HydrationOffline
			st.ErrorCode = "OFFLINE"
		})
		h.worker.waitIntervalOrWakeSince(ctx, offlineDelay, passSeq)
		return min(offlineDelay*2, h.offlineRetryMax)

	case errors.Is(err, store.ErrNotFound) || errors.Is(err, store.ErrStaleNodeVersion):
		h.logger.Debug("hydration metadata changed; restarting pass", "node_id", nodeID, "error", err)
		return offlineDelay

	default:
		h.logger.Warn("pin hydration failed", "node_id", nodeID, "error", err)
		h.worker.waitIntervalOrWakeSince(ctx, offlineDelay, passSeq)
		return min(offlineDelay*2, h.offlineRetryMax)
	}
}

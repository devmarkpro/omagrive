package cache

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/devmarkpro/omagrive/daemon/internal/config"
	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

type cacheDeps struct {
	store  *store.Store
	blobs  *store.BlobStore
	logger *slog.Logger
}

func validateCacheDeps(ctor string, st *store.Store, blobs *store.BlobStore, logger *slog.Logger) (cacheDeps, error) {
	if st == nil || blobs == nil {
		return cacheDeps{}, fmt.Errorf("%s requires non-nil Store and Blobs", ctor)
	}
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, config.NewLoggerOptions(slog.LevelInfo)))
	}
	return cacheDeps{store: st, blobs: blobs, logger: logger}, nil
}

type cacheWorker struct {
	mu      sync.Mutex
	started bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	wakeCh  chan struct{}
}

func newCacheWorker() *cacheWorker {
	return &cacheWorker{wakeCh: make(chan struct{}, 1)}
}

func (w *cacheWorker) start(ctx context.Context, name string, loop func(context.Context)) error {
	if ctx == nil {
		return fmt.Errorf("%s start: context must not be nil", name)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.started {
		return fmt.Errorf("%s already started", name)
	}
	workerCtx, cancel := context.WithCancel(ctx)
	w.cancel = cancel
	w.started = true
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		loop(workerCtx)
	}()
	w.wake()
	return nil
}

func (w *cacheWorker) stop(beforeCancel func()) {
	w.mu.Lock()
	if !w.started {
		w.mu.Unlock()
		return
	}
	cancel := w.cancel
	w.cancel = nil
	w.started = false
	w.mu.Unlock()

	if beforeCancel != nil {
		beforeCancel()
	}
	if cancel != nil {
		cancel()
	}
	w.wg.Wait()
}

func (w *cacheWorker) wake() {
	select {
	case w.wakeCh <- struct{}{}:
	default:
	}
}

func (w *cacheWorker) drain() {
	select {
	case <-w.wakeCh:
	default:
	}
}

func (w *cacheWorker) waitWakeOrDone(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return false
	case <-w.wakeCh:
		return true
	}
}

func (w *cacheWorker) waitIntervalOrWake(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-w.wakeCh:
		return true
	case <-timer.C:
		return true
	}
}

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
	mu       sync.Mutex
	started  bool
	stopping bool
	cancel   context.CancelFunc
	loopDone chan struct{}
	stopDone chan struct{}
	wg       sync.WaitGroup
	wakeCh   chan struct{}
	wakeSeq  uint64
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
	if w.started || w.stopping {
		return fmt.Errorf("%s already started or stopping", name)
	}
	workerCtx, cancel := context.WithCancel(ctx)
	loopDone := make(chan struct{})
	w.cancel = cancel
	w.loopDone = loopDone
	w.started = true
	w.wg.Go(func() {
		defer close(loopDone)
		loop(workerCtx)
	})
	return nil
}

func (w *cacheWorker) stop(beforeCancel func()) {
	w.mu.Lock()
	if !w.started {
		w.mu.Unlock()
		return
	}
	if w.stopping {
		sd := w.stopDone
		w.mu.Unlock()
		if sd != nil {
			<-sd
		}
		return
	}
	w.stopping = true
	cancel := w.cancel
	ld := w.loopDone
	sd := make(chan struct{})
	w.stopDone = sd
	w.mu.Unlock()

	if beforeCancel != nil {
		beforeCancel()
	}
	if cancel != nil {
		cancel()
	}
	if ld != nil {
		<-ld
	}
	w.wg.Wait()

	w.mu.Lock()
	w.started = false
	w.stopping = false
	w.cancel = nil
	w.loopDone = nil
	w.stopDone = nil
	w.mu.Unlock()
	close(sd)
}

func (w *cacheWorker) wake() {
	w.mu.Lock()
	w.wakeSeq++
	w.mu.Unlock()
	select {
	case w.wakeCh <- struct{}{}:
	default:
	}
}

func (w *cacheWorker) seq() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.wakeSeq
}

func (w *cacheWorker) waitWakeOrDoneSince(ctx context.Context, sinceSeq uint64) bool {
	if ctx.Err() != nil {
		return false
	}
	if w.seq() != sinceSeq {
		return true
	}
	select {
	case <-ctx.Done():
		return false
	case <-w.wakeCh:
		return true
	}
}

func (w *cacheWorker) waitIntervalOrWakeSince(ctx context.Context, d time.Duration, sinceSeq uint64) bool {
	if ctx.Err() != nil {
		return false
	}
	if w.seq() != sinceSeq {
		return true
	}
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

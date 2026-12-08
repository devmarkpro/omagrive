package fetch

import (
	"context"
	"errors"
	"slices"
	"sync"
)

// DownloadPriority controls download admission so interactive FUSE reads preempt
// background pin hydration and retain reserved concurrency headroom.
type DownloadPriority int

const (
	// PriorityInteractive marks foreground FUSE read downloads.
	PriorityInteractive DownloadPriority = iota
	// PriorityBackground marks background pin hydration downloads.
	PriorityBackground
)

type semWaiter struct {
	prio        DownloadPriority
	grantedPrio DownloadPriority
	queued      bool
	granted     bool
	removed     bool
	ch          chan struct{}
}

type semTicket struct {
	sem  *prioritySem
	prio DownloadPriority
	once sync.Once
}

func (t *semTicket) Release() {
	if t == nil || t.sem == nil {
		return
	}
	t.once.Do(func() {
		t.sem.release(t.prio)
	})
}

type prioritySem struct {
	totalLimit int
	bgLimit    int

	mu           sync.Mutex
	activeTotal  int
	activeBG     int
	interactiveQ []*semWaiter
	backgroundQ  []*semWaiter
}

func newPrioritySem(totalLimit, bgLimit int) *prioritySem {
	if totalLimit <= 0 {
		totalLimit = defaultMaxConcurrentDownloads
	}
	if bgLimit <= 0 {
		if totalLimit >= 2 {
			bgLimit = max(1, totalLimit/2)
		} else {
			bgLimit = 1
		}
	}
	if totalLimit >= 2 && bgLimit >= totalLimit {
		bgLimit = totalLimit - 1
	} else if totalLimit == 1 {
		bgLimit = 1
	}
	return &prioritySem{
		totalLimit: totalLimit,
		bgLimit:    bgLimit,
	}
}

func (s *prioritySem) NewWaiter(prio DownloadPriority) *semWaiter {
	return &semWaiter{
		prio: prio,
		ch:   make(chan struct{}),
	}
}

func (s *prioritySem) Acquire(ctx context.Context, prio DownloadPriority) (*semTicket, error) {
	return s.AcquireWaiter(ctx, s.NewWaiter(prio))
}

func (s *prioritySem) AcquireWaiter(ctx context.Context, w *semWaiter) (*semTicket, error) {
	if ctx == nil {
		return nil, errors.New("acquire download slot: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if w == nil {
		return nil, errors.New("acquire download slot: waiter must not be nil")
	}

	s.mu.Lock()
	if w.removed {
		s.mu.Unlock()
		return nil, context.Canceled
	}
	if err := ctx.Err(); err != nil {
		w.removed = true
		s.mu.Unlock()
		return nil, err
	}

	if s.canGrantImmediateLocked(w.prio) {
		w.granted = true
		w.grantedPrio = w.prio
		s.activeTotal++
		if w.prio == PriorityBackground {
			s.activeBG++
		}
		close(w.ch)
		s.mu.Unlock()
		return &semTicket{sem: s, prio: w.grantedPrio}, nil
	}

	w.queued = true
	if w.prio == PriorityInteractive {
		s.interactiveQ = append(s.interactiveQ, w)
	} else {
		s.backgroundQ = append(s.backgroundQ, w)
	}
	s.mu.Unlock()

	select {
	case <-w.ch:
		return &semTicket{sem: s, prio: w.grantedPrio}, nil
	case <-ctx.Done():
		s.mu.Lock()
		if w.granted {
			// Dispatch raced with ctx.Done(): release the handed-off slot cleanly.
			s.releaseLocked(w.grantedPrio)
			s.mu.Unlock()
			return nil, ctx.Err()
		}
		w.removed = true
		s.removeWaiterLocked(w)
		s.mu.Unlock()
		return nil, ctx.Err()
	}
}

func (s *prioritySem) Promote(w *semWaiter) {
	if w == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if w.granted || w.removed || w.prio == PriorityInteractive {
		return
	}
	w.prio = PriorityInteractive
	if !w.queued {
		return
	}
	if idx := slices.Index(s.backgroundQ, w); idx >= 0 {
		s.backgroundQ = slices.Delete(s.backgroundQ, idx, idx+1)
		s.interactiveQ = append(s.interactiveQ, w)
		s.dispatchLocked()
	}
}

func (s *prioritySem) release(prio DownloadPriority) {
	s.mu.Lock()
	s.releaseLocked(prio)
	s.mu.Unlock()
}

func (s *prioritySem) releaseLocked(prio DownloadPriority) {
	s.activeTotal--
	if prio == PriorityBackground {
		s.activeBG--
	}
	s.dispatchLocked()
}

func (s *prioritySem) canGrantImmediateLocked(prio DownloadPriority) bool {
	if s.activeTotal >= s.totalLimit || len(s.interactiveQ) > 0 {
		return false
	}
	if prio == PriorityBackground {
		return s.activeBG < s.bgLimit && len(s.backgroundQ) == 0
	}
	return true
}

func (s *prioritySem) dispatchLocked() {
	for len(s.interactiveQ) > 0 && s.activeTotal < s.totalLimit {
		w := s.interactiveQ[0]
		s.interactiveQ = slices.Delete(s.interactiveQ, 0, 1)
		w.queued = false
		w.granted = true
		w.grantedPrio = PriorityInteractive
		s.activeTotal++
		close(w.ch)
	}
	for len(s.backgroundQ) > 0 && len(s.interactiveQ) == 0 && s.activeTotal < s.totalLimit && s.activeBG < s.bgLimit {
		w := s.backgroundQ[0]
		s.backgroundQ = slices.Delete(s.backgroundQ, 0, 1)
		w.queued = false
		w.granted = true
		w.grantedPrio = PriorityBackground
		s.activeTotal++
		s.activeBG++
		close(w.ch)
	}
}

func (s *prioritySem) removeWaiterLocked(w *semWaiter) {
	w.queued = false
	if idx := slices.Index(s.interactiveQ, w); idx >= 0 {
		s.interactiveQ = slices.Delete(s.interactiveQ, idx, idx+1)
		return
	}
	if idx := slices.Index(s.backgroundQ, w); idx >= 0 {
		s.backgroundQ = slices.Delete(s.backgroundQ, idx, idx+1)
	}
}

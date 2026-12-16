package fs

import (
	"slices"
	"sync"
	"time"

	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

// DefaultReattachWindow bounds how long rename-away editor backup stashes
// retain their Drive identity for an immediately following CREATE of the
// original filename (design.md §4, INV-FUSE-04).
const DefaultReattachWindow = 10 * time.Second

type reattachKey struct {
	parentID int64
	name     string
}

type reattachEntry struct {
	token     uint64
	meta      store.ReattachMetadata
	expiresAt time.Time
	timer     *time.Timer
}

type reattachTable struct {
	mu        sync.Mutex
	stopped   bool
	window    time.Duration
	now       func() time.Time
	nextToken uint64
	entries   map[reattachKey]*reattachEntry
	onExpire  func(driveID string)
}

func newReattachTable(window time.Duration, now func() time.Time, onExpire func(driveID string)) *reattachTable {
	if window <= 0 {
		window = DefaultReattachWindow
	}
	if now == nil {
		now = time.Now
	}
	return &reattachTable{
		window:   window,
		now:      now,
		entries:  make(map[reattachKey]*reattachEntry),
		onExpire: onExpire,
	}
}

func (t *reattachTable) notifyExpire(driveID string) {
	if t == nil || driveID == "" || t.onExpire == nil {
		return
	}
	t.onExpire(driveID)
}

func (t *reattachTable) put(parentID int64, name string, meta store.ReattachMetadata) {
	if t == nil || meta.DriveID == "" {
		return
	}
	var displacedID string

	t.mu.Lock()
	if t.stopped {
		t.mu.Unlock()
		t.notifyExpire(meta.DriveID)
		return
	}
	key := reattachKey{parentID: parentID, name: name}
	if prev, ok := t.entries[key]; ok {
		if prev.timer != nil {
			prev.timer.Stop()
		}
		displacedID = prev.meta.DriveID
		delete(t.entries, key)
	}
	t.nextToken++
	token := t.nextToken
	entry := &reattachEntry{
		token:     token,
		meta:      meta,
		expiresAt: t.now().Add(t.window),
	}
	entry.timer = time.AfterFunc(t.window, func() {
		t.expire(key, token)
	})
	t.entries[key] = entry
	t.mu.Unlock()

	t.notifyExpire(displacedID)
}

func (t *reattachTable) consume(parentID int64, name string) (store.ReattachMetadata, time.Time, bool) {
	if t == nil {
		return store.ReattachMetadata{}, time.Time{}, false
	}

	t.mu.Lock()
	if t.stopped {
		t.mu.Unlock()
		return store.ReattachMetadata{}, time.Time{}, false
	}
	key := reattachKey{parentID: parentID, name: name}
	entry, ok := t.entries[key]
	if !ok {
		t.mu.Unlock()
		return store.ReattachMetadata{}, time.Time{}, false
	}
	delete(t.entries, key)
	if entry.timer != nil {
		entry.timer.Stop()
	}
	expired := !t.now().Before(entry.expiresAt)
	t.mu.Unlock()

	if expired {
		t.notifyExpire(entry.meta.DriveID)
		return store.ReattachMetadata{}, time.Time{}, false
	}
	return entry.meta, entry.expiresAt, true
}

func (t *reattachTable) restore(parentID int64, name string, meta store.ReattachMetadata, expiresAt time.Time) {
	if t == nil || meta.DriveID == "" {
		return
	}

	t.mu.Lock()
	now := t.now()
	if t.stopped || !now.Before(expiresAt) {
		t.mu.Unlock()
		t.notifyExpire(meta.DriveID)
		return
	}
	key := reattachKey{parentID: parentID, name: name}
	if _, exists := t.entries[key]; exists {
		t.mu.Unlock()
		t.notifyExpire(meta.DriveID)
		return
	}
	rem := expiresAt.Sub(now)
	if rem <= 0 {
		t.mu.Unlock()
		t.notifyExpire(meta.DriveID)
		return
	}
	t.nextToken++
	token := t.nextToken
	entry := &reattachEntry{
		token:     token,
		meta:      meta,
		expiresAt: expiresAt,
	}
	entry.timer = time.AfterFunc(rem, func() {
		t.expire(key, token)
	})
	t.entries[key] = entry
	t.mu.Unlock()
}

func (t *reattachTable) expire(key reattachKey, token uint64) {
	if t == nil {
		return
	}
	t.mu.Lock()
	if t.stopped {
		t.mu.Unlock()
		return
	}
	entry, ok := t.entries[key]
	if !ok || entry.token != token {
		t.mu.Unlock()
		return
	}
	delete(t.entries, key)
	t.mu.Unlock()

	t.notifyExpire(entry.meta.DriveID)
}

func (t *reattachTable) stop() {
	if t == nil {
		return
	}

	t.mu.Lock()
	if t.stopped {
		t.mu.Unlock()
		return
	}
	t.stopped = true
	driveIDs := make([]string, 0, len(t.entries))
	for key, entry := range t.entries {
		if entry.timer != nil {
			entry.timer.Stop()
		}
		if entry.meta.DriveID != "" {
			driveIDs = append(driveIDs, entry.meta.DriveID)
		}
		delete(t.entries, key)
	}
	t.mu.Unlock()

	slices.Sort(driveIDs)
	for _, id := range driveIDs {
		t.notifyExpire(id)
	}
}

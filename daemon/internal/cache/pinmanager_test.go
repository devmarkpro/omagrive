package cache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/devmarkpro/omagrive/daemon/internal/drive"
	"github.com/devmarkpro/omagrive/daemon/internal/fetch"
	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

type pinTestRig struct {
	fx      *cacheFixture
	fetcher *fetch.Fetcher
	ev      *Evictor
	hy      *Hydrator
	pm      *PinManager
	avail   atomic.Int64
}

func newPinTestRig(t *testing.T, cacheLimit, availBytes int64) *pinTestRig {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)

	fx, fetcher := newCacheFixture(t)
	rig := &pinTestRig{
		fx:      fx,
		fetcher: fetcher,
	}
	rig.avail.Store(availBytes)
	dg := NewDiskGuard(DiskGuardOptions{
		StatfsFn: func(string) (int64, error) { return rig.avail.Load(), nil },
	})
	ev, err := NewEvictor(EvictorOptions{
		Store:      fx.st,
		Blobs:      fx.blobs,
		LimitBytes: cacheLimit,
	})
	if err != nil {
		t.Fatalf("NewEvictor: %v", err)
	}
	if err := ev.Start(ctx); err != nil {
		t.Fatalf("ev.Start: %v", err)
	}
	t.Cleanup(ev.Stop)

	hy := startTestHydrator(t, ctx, fx, fetcher, dg)
	pm, err := NewPinManager(PinManagerOptions{
		Store:     fx.st,
		Blobs:     fx.blobs,
		Hydrator:  hy,
		Evictor:   ev,
		DiskGuard: dg,
		BlobsDir:  fx.blobsDir,
	})
	if err != nil {
		t.Fatalf("NewPinManager: %v", err)
	}
	rig.ev = ev
	rig.hy = hy
	rig.pm = pm
	return rig
}

func (r *pinTestRig) seedStub(t *testing.T, ctx context.Context, parentID int64, name, mimeType string) store.Node {
	t.Helper()
	did := "stub-" + name
	n, err := r.fx.st.UpsertNode(ctx, store.Node{
		ParentID:        &parentID,
		DriveID:         &did,
		DriveName:       name,
		MimeType:        mimeType,
		Size:            120,
		IsWorkspaceStub: true,
		WebViewLink:     "https://docs.google.com/document/d/" + did + "/edit",
		CanTrash:        true,
	})
	if err != nil {
		t.Fatalf("UpsertNode stub %q: %v", name, err)
	}
	return n
}

func TestNewPinManagerValidation(t *testing.T) {
	fx, _ := newCacheFixture(t)
	if _, err := NewPinManager(PinManagerOptions{}); err == nil {
		t.Fatal("expected error for nil Store")
	}
	if _, err := NewPinManager(PinManagerOptions{Store: fx.st}); err == nil {
		t.Fatal("expected error for nil Blobs")
	}
	if _, err := NewPinManager(PinManagerOptions{Store: fx.st, Blobs: fx.blobs}); err == nil {
		t.Fatal("expected error for empty BlobsDir")
	}
}

func TestPinManager_PinStubNoOpAndAlreadyPinned(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rig := newPinTestRig(t, 16*1024*1024, 10*1024*1024*1024)

	var nilCtx context.Context
	if _, err := rig.pm.Pin(nilCtx, store.RootNodeID); err == nil {
		t.Fatal("expected error for nil context")
	}
	if _, err := rig.pm.Pin(ctx, 0); err == nil {
		t.Fatal("expected error for invalid node_id")
	}
	if _, err := rig.pm.Pin(ctx, 99999); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("missing node err = %v, want ErrNotFound", err)
	}

	for _, sc := range []struct {
		name string
		mime string
	}{
		{"Spec", drive.MimeTypeDocument},
		{"Shortcut", drive.MimeTypeShortcut},
	} {
		stub := rig.seedStub(t, ctx, store.RootNodeID, sc.name, sc.mime)
		stubRes, err := rig.pm.Pin(ctx, stub.NodeID)
		if err != nil || !stubRes.NoOp || stubRes.QueuedHydration || stubRes.AlreadyPinned {
			t.Fatalf("Pin(%s stub) = (%+v, %v), want NoOp=true", sc.name, stubRes, err)
		}
		if gotStub, _ := rig.fx.st.GetNode(ctx, stub.NodeID); gotStub.DirectPin {
			t.Fatalf("%s stub unexpectedly marked DirectPin=true", sc.name)
		}
	}

	payload := deterministicPayload(8192, 11)
	fileNode := rig.fx.seedRemoteFile(t, ctx, store.RootNodeID, "doc.bin", payload, false, true)
	res1, err := rig.pm.Pin(ctx, fileNode.NodeID)
	if err != nil || res1.NoOp || res1.AlreadyPinned || !res1.QueuedHydration || res1.EstimatedBytes != int64(len(payload)) {
		t.Fatalf("first Pin(file) = (%+v, %v)", res1, err)
	}
	waitUntil(t, 5*time.Second, "fileNode hydrated", func() bool {
		st := rig.hy.Status()
		return st.State == HydrationIdle && st.HydratedFiles == 1 && st.PendingFiles == 0
	})

	callsBefore := len(rig.fx.dl.Calls())
	res2, err := rig.pm.Pin(ctx, fileNode.NodeID)
	if err != nil || !res2.AlreadyPinned || !res2.NoOp || res2.QueuedHydration || res2.EstimatedBytes != 0 {
		t.Fatalf("second Pin(hydrated file) = (%+v, %v), want AlreadyPinned+NoOp", res2, err)
	}
	if len(rig.fx.dl.Calls()) != callsBefore {
		t.Fatalf("re-pinning hydrated file triggered extra downloads: %v", rig.fx.dl.Calls())
	}

	// Already directly pinned folder or unhydrated file still queues hydration check cleanly.
	dir := rig.fx.seedDir(t, ctx, store.RootNodeID, "pinned-dir", true)
	dirRes, err := rig.pm.Pin(ctx, dir.NodeID)
	if err != nil || !dirRes.AlreadyPinned || !dirRes.QueuedHydration || dirRes.NoOp {
		t.Fatalf("Pin(already pinned dir) = (%+v, %v)", dirRes, err)
	}
}

func TestPinManager_PinLowDiskReserveRefused(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Exactly 2 GiB + 1024 free: a 4096-byte pin must be refused without setting direct_pin = 1 (INV-DATA-04).
	rig := newPinTestRig(t, 16*1024*1024, DefaultPinReserveBytes+1024)
	node := rig.fx.seedRemoteFile(t, ctx, store.RootNodeID, "too-big.bin", deterministicPayload(4096, 12), false, true)

	if _, err := rig.pm.Pin(ctx, node.NodeID); !errors.Is(err, ErrLowDiskSpace) {
		t.Fatalf("Pin over 2 GiB reserve err = %v, want ErrLowDiskSpace", err)
	}
	if got, _ := rig.fx.st.GetNode(ctx, node.NodeID); got.DirectPin {
		t.Fatal("DirectPin set despite ErrLowDiskSpace refusal")
	}
	if len(rig.fx.dl.Calls()) != 0 {
		t.Fatalf("unexpected downloads after low-disk refusal: %v", rig.fx.dl.Calls())
	}

	// Promoting an already-hydrated inherited-pinned item to a direct pin requires 0 extra
	// bytes and must succeed even below the 2 GiB reserve, then survive ancestor unpin.
	rig.avail.Store(10 * 1024 * 1024 * 1024)
	ancDir := rig.fx.seedDir(t, ctx, store.RootNodeID, "LowDiskAnc", false)
	child := rig.fx.seedRemoteFile(t, ctx, ancDir.NodeID, "inherited.bin", deterministicPayload(4096, 13), false, true)
	if _, err := rig.pm.Pin(ctx, ancDir.NodeID); err != nil {
		t.Fatalf("Pin(ancDir): %v", err)
	}
	waitUntil(t, 5*time.Second, "inherited child hydrated", func() bool {
		ok, hErr := rig.fx.blobs.HasChunk(ctx, child.NodeID, 0)
		return hErr == nil && ok
	})

	rig.avail.Store(512 * 1024 * 1024)
	promRes, err := rig.pm.Pin(ctx, child.NodeID)
	if err != nil || promRes.NoOp || promRes.EstimatedBytes != 0 || !promRes.AlreadyPinned || promRes.QueuedHydration {
		t.Fatalf("Pin(inherited hydrated under low disk) = (%+v, %v), want AlreadyPinned direct promotion", promRes, err)
	}
	if gotChild, gErr := rig.fx.st.GetNode(ctx, child.NodeID); gErr != nil || !gotChild.DirectPin {
		t.Fatalf("child DirectPin after promotion = (%+v, %v), want true", gotChild, gErr)
	}
	unpinAncRes, err := rig.pm.Unpin(ctx, ancDir.NodeID)
	if err != nil || unpinAncRes.RemovedCount != 0 || unpinAncRes.KeptPinnedCount != 1 {
		t.Fatalf("Unpin(ancDir) after child promotion = (%+v, %v), want Removed=0 KeptPinned=1", unpinAncRes, err)
	}
	assertHasChunks(t, ctx, rig.fx.blobs, child.NodeID, []bool{true})

	// Pin and Unpin on trashed files/folders must return errors without mutating pins or blobs.
	rig.avail.Store(10 * 1024 * 1024 * 1024)
	trashedUnpinned := rig.fx.seedRemoteFile(t, ctx, store.RootNodeID, "trashed-unpinned.bin", deterministicPayload(4096, 14), false, true)
	trashedPinned := rig.fx.seedRemoteFile(t, ctx, store.RootNodeID, "trashed-pinned.bin", deterministicPayload(4096, 15), true, true)
	rig.fx.writeChunksWithOrder(t, ctx, trashedPinned, deterministicPayload(4096, 15), time.Now().UnixNano(), 1)
	trashedDir := rig.fx.seedDir(t, ctx, store.RootNodeID, "TrashedDir", true)
	for _, tid := range []int64{trashedUnpinned.NodeID, trashedPinned.NodeID, trashedDir.NodeID} {
		if _, err := rig.fx.st.Writer().ExecContext(ctx, `UPDATE nodes SET trashed = 1 WHERE node_id = ?`, tid); err != nil {
			t.Fatalf("trash node %d: %v", tid, err)
		}
	}
	if _, err := rig.pm.Pin(ctx, trashedUnpinned.NodeID); err == nil {
		t.Fatal("expected Pin(trashed file) error")
	}
	if got, _ := rig.fx.st.GetNode(ctx, trashedUnpinned.NodeID); got.DirectPin {
		t.Fatal("Pin(trashed file) mutated DirectPin")
	}
	if _, err := rig.pm.Unpin(ctx, trashedPinned.NodeID); err == nil {
		t.Fatal("expected Unpin(trashed file) error")
	}
	if got, _ := rig.fx.st.GetNode(ctx, trashedPinned.NodeID); !got.DirectPin {
		t.Fatal("Unpin(trashed file) cleared DirectPin")
	}
	assertHasChunks(t, ctx, rig.fx.blobs, trashedPinned.NodeID, []bool{true})
	if _, err := rig.pm.Unpin(ctx, trashedDir.NodeID); err == nil {
		t.Fatal("expected Unpin(trashed dir) error")
	}
	if got, _ := rig.fx.st.GetNode(ctx, trashedDir.NodeID); !got.DirectPin {
		t.Fatal("Unpin(trashed dir) cleared DirectPin")
	}
}

func TestPinManager_UnpinNestedFoldersDirtyAndCachedFiles(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rig := newPinTestRig(t, 32*1024*1024, 10*1024*1024*1024)

	// Build nested directly pinned folders A and A/B.
	dirA := rig.fx.seedDir(t, ctx, store.RootNodeID, "A", false)
	dirB := rig.fx.seedDir(t, ctx, dirA.NodeID, "B", false)
	alpha := rig.fx.seedRemoteFile(t, ctx, dirA.NodeID, "alpha.bin", deterministicPayload(4096, 21), false, true)
	uncached := rig.fx.seedRemoteFile(t, ctx, dirA.NodeID, "uncached.bin", deterministicPayload(4096, 22), false, false)
	dirty := rig.fx.seedRemoteFile(t, ctx, dirA.NodeID, "dirty.bin", deterministicPayload(4096, 23), false, true)
	pending := rig.fx.seedRemoteFile(t, ctx, dirA.NodeID, "pending.bin", deterministicPayload(4096, 24), false, true)
	directChild := rig.fx.seedRemoteFile(t, ctx, dirA.NodeID, "direct.bin", deterministicPayload(4096, 25), true, true)
	beta := rig.fx.seedRemoteFile(t, ctx, dirB.NodeID, "beta.bin", deterministicPayload(4096, 26), false, true)
	_ = rig.seedStub(t, ctx, dirA.NodeID, "Readme", drive.MimeTypeDocument)

	// Pin both A and A/B, hydrate clean downloadable files, then mark dirty & pending.
	if _, err := rig.pm.Pin(ctx, dirA.NodeID); err != nil {
		t.Fatalf("Pin(A): %v", err)
	}
	if _, err := rig.pm.Pin(ctx, dirB.NodeID); err != nil {
		t.Fatalf("Pin(B): %v", err)
	}
	waitUntil(t, 5*time.Second, "A subtree hydrated", func() bool {
		st := rig.hy.Status()
		return st.State == HydrationIdle && st.HydratedFiles == 5 && st.PendingFiles == 0
	})

	if err := rig.fx.st.SetDirty(ctx, dirty.NodeID, true); err != nil {
		t.Fatalf("SetDirty: %v", err)
	}
	if _, err := rig.fx.st.Writer().ExecContext(ctx, `INSERT INTO upload_queue (op_type, node_id, created_at) VALUES ('update', ?, 1)`, pending.NodeID); err != nil {
		t.Fatalf("enqueue update: %v", err)
	}

	// Refusal: unpinning child inside pinned ancestor A returns *PinnedByAncestorError naming A.
	for _, blocked := range []int64{alpha.NodeID, dirB.NodeID} {
		_, err := rig.pm.Unpin(ctx, blocked)
		var pErr *PinnedByAncestorError
		if !errors.Is(err, ErrPinnedByAncestor) || !errors.As(err, &pErr) || pErr.AncestorID != dirA.NodeID || pErr.AncestorName != "A" {
			t.Fatalf("Unpin(%d) inside pinned A = %v, want *PinnedByAncestorError(A)", blocked, err)
		}
		if !strings.Contains(err.Error(), "A") {
			t.Fatalf("error %q does not name ancestor A", err.Error())
		}
	}
	assertHasChunks(t, ctx, rig.fx.blobs, beta.NodeID, []bool{true})

	// Unpinning A clears only A's direct pin, deletes only alpha.bin, and keeps dirty/pending + directChild + A/B/beta.bin.
	alphaAlloc, _ := rig.fx.blobs.AllocatedBytes(alpha.NodeID)
	resA, err := rig.pm.Unpin(ctx, dirA.NodeID)
	if err != nil {
		t.Fatalf("Unpin(A): %v", err)
	}
	if resA.RemovedCount != 1 || resA.FreedBytes != alphaAlloc || resA.KeptDirtyCount != 2 || resA.KeptPinnedCount != 2 {
		t.Fatalf("Unpin(A) = %+v, want Removed=1 Freed=%d KeptDirty=2 KeptPinned=2", resA, alphaAlloc)
	}
	waitUntil(t, 5*time.Second, "hydrator refreshes hydrated count after Unpin(A)", func() bool {
		st := rig.hy.Status()
		return st.State == HydrationIdle && st.HydratedFiles == 2 && st.PendingFiles == 0
	})
	assertHasChunks(t, ctx, rig.fx.blobs, alpha.NodeID, []bool{false})
	assertHasChunks(t, ctx, rig.fx.blobs, uncached.NodeID, []bool{false})
	for _, keptID := range []int64{dirty.NodeID, pending.NodeID, directChild.NodeID, beta.NodeID} {
		assertHasChunks(t, ctx, rig.fx.blobs, keptID, []bool{true})
	}
	if gotB, _ := rig.fx.st.GetNode(ctx, dirB.NodeID); !gotB.DirectPin {
		t.Fatal("A/B lost direct_pin when A was unpinned")
	}

	// Now A/B has no pinned ancestor, so Unpin(A/B) succeeds and removes beta.bin.
	betaAlloc, _ := rig.fx.blobs.AllocatedBytes(beta.NodeID)
	resB, err := rig.pm.Unpin(ctx, dirB.NodeID)
	if err != nil || resB.RemovedCount != 1 || resB.FreedBytes != betaAlloc {
		t.Fatalf("Unpin(B) after Unpin(A) = (%+v, %v), want Removed=1 Freed=%d", resB, err, betaAlloc)
	}
	assertHasChunks(t, ctx, rig.fx.blobs, beta.NodeID, []bool{false})

	// Merely cached unpinned file with no pinned ancestor can also have its local copy removed while staying visible.
	cachedOnly := rig.fx.seedRemoteFile(t, ctx, store.RootNodeID, "cached-only.bin", deterministicPayload(4096, 27), false, true)
	rig.fx.writeChunksWithOrder(t, ctx, cachedOnly, deterministicPayload(4096, 27), time.Now().UnixNano(), 1)
	cachedAlloc, _ := rig.fx.blobs.AllocatedBytes(cachedOnly.NodeID)
	resCached, err := rig.pm.Unpin(ctx, cachedOnly.NodeID)
	if err != nil || resCached.RemovedCount != 1 || resCached.FreedBytes != cachedAlloc {
		t.Fatalf("Unpin(merely cached file) = (%+v, %v)", resCached, err)
	}
	assertHasChunks(t, ctx, rig.fx.blobs, cachedOnly.NodeID, []bool{false})
	if visible, gErr := rig.fx.st.GetNode(ctx, cachedOnly.NodeID); gErr != nil || visible.Trashed {
		t.Fatalf("cached-only node missing or trashed after Remove Local Copy: (%+v, %v)", visible, gErr)
	}

	// Merely cached unpinned folder frees clean cached children while preserving dirty and directly pinned children.
	unpinnedDir := rig.fx.seedDir(t, ctx, store.RootNodeID, "CachedDir", false)
	cdClean := rig.fx.seedRemoteFile(t, ctx, unpinnedDir.NodeID, "cd-clean.bin", deterministicPayload(4096, 30), false, true)
	rig.fx.writeChunksWithOrder(t, ctx, cdClean, deterministicPayload(4096, 30), time.Now().UnixNano(), 1)
	cdCleanAlloc, _ := rig.fx.blobs.AllocatedBytes(cdClean.NodeID)
	resUnpinnedDir, err := rig.pm.Unpin(ctx, unpinnedDir.NodeID)
	if err != nil || resUnpinnedDir.RemovedCount != 1 || resUnpinnedDir.FreedBytes != cdCleanAlloc {
		t.Fatalf("Unpin(unpinned cached dir) = (%+v, %v), want Removed=1 Freed=%d", resUnpinnedDir, err, cdCleanAlloc)
	}
	assertHasChunks(t, ctx, rig.fx.blobs, cdClean.NodeID, []bool{false})

	// Single dirty or pending-upload file at root refuses Remove Local Copy and preserves local copy & direct_pin.
	singleDirty := rig.fx.seedRemoteFile(t, ctx, store.RootNodeID, "single-dirty.bin", deterministicPayload(4096, 28), true, true)
	rig.fx.writeChunksWithOrder(t, ctx, singleDirty, deterministicPayload(4096, 28), time.Now().UnixNano(), 2)
	if err := rig.fx.st.SetDirty(ctx, singleDirty.NodeID, true); err != nil {
		t.Fatalf("SetDirty singleDirty: %v", err)
	}
	if _, err := rig.pm.Unpin(ctx, singleDirty.NodeID); !errors.Is(err, ErrUnsyncedChanges) {
		t.Fatalf("Unpin(singleDirty) err = %v, want ErrUnsyncedChanges", err)
	}
	assertHasChunks(t, ctx, rig.fx.blobs, singleDirty.NodeID, []bool{true})
	if gotSD, _ := rig.fx.st.GetNode(ctx, singleDirty.NodeID); !gotSD.DirectPin {
		t.Fatal("singleDirty lost DirectPin after refused Unpin")
	}
	if _, err := rig.pm.Unpin(ctx, pending.NodeID); !errors.Is(err, ErrUnsyncedChanges) {
		t.Fatalf("Unpin(single pending upload) err = %v, want ErrUnsyncedChanges", err)
	}
	assertHasChunks(t, ctx, rig.fx.blobs, pending.NodeID, []bool{true})

	// Uncaching an already uncached file returns 0 removed and does not inflate RemovedCount.
	uncachedRoot := rig.fx.seedRemoteFile(t, ctx, store.RootNodeID, "uncached-root.bin", deterministicPayload(4096, 29), false, true)
	if resZero, err := rig.pm.Unpin(ctx, uncachedRoot.NodeID); err != nil || resZero.RemovedCount != 0 || resZero.FreedBytes != 0 {
		t.Fatalf("Unpin(uncached file) = (%+v, %v), want zero counts", resZero, err)
	}
}

func TestPinManager_MoveSemanticsHydrationAndDemotion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Cache limit 4096 bytes: 1 cached 4 KiB file stays within limit; 2 exceed limit.
	rig := newPinTestRig(t, 4096, 10*1024*1024*1024)

	pinnedFolder := rig.fx.seedDir(t, ctx, store.RootNodeID, "Pinned", true)
	unpinnedFolder := rig.fx.seedDir(t, ctx, store.RootNodeID, "Unpinned", false)

	// 1. Move unpinned file into pinned folder -> inherits pin and hydrates automatically.
	mvIn := rig.fx.seedRemoteFile(t, ctx, unpinnedFolder.NodeID, "move-in.bin", deterministicPayload(4096, 31), false, true)
	effIn, err := rig.pm.MoveNode(ctx, mvIn.NodeID, pinnedFolder.NodeID)
	if err != nil || !effIn.EffectivelyPinned || !effIn.QueuedHydration || effIn.DemotedToNormalCache {
		t.Fatalf("MoveNode(into pinned) = (%+v, %v)", effIn, err)
	}
	waitUntil(t, 5*time.Second, "moved-in file hydrated", func() bool {
		ok, cErr := rig.fx.blobs.HasChunk(ctx, mvIn.NodeID, 0)
		return cErr == nil && ok
	})

	// 2. Move unpinned subfolder containing a nested file into pinned folder -> hydrates automatically without falsely setting RemainedPinned.
	subDir := rig.fx.seedDir(t, ctx, unpinnedFolder.NodeID, "Sub", false)
	subFile := rig.fx.seedRemoteFile(t, ctx, subDir.NodeID, "sub.bin", deterministicPayload(4096, 32), false, true)
	effDirIn, err := rig.pm.MoveNode(ctx, subDir.NodeID, pinnedFolder.NodeID)
	if err != nil || !effDirIn.EffectivelyPinned || !effDirIn.QueuedHydration || effDirIn.RemainedPinned {
		t.Fatalf("MoveNode(dir into pinned) = (%+v, %v)", effDirIn, err)
	}
	waitUntil(t, 5*time.Second, "moved-in dir file hydrated", func() bool {
		ok, cErr := rig.fx.blobs.HasChunk(ctx, subFile.NodeID, 0)
		return cErr == nil && ok
	})

	// 3. Move directly pinned file out of pinned folder -> remains pinned & immune to eviction.
	directOut := rig.fx.seedRemoteFile(t, ctx, pinnedFolder.NodeID, "direct-out.bin", deterministicPayload(4096, 33), false, true)
	if _, err := rig.pm.Pin(ctx, directOut.NodeID); err != nil {
		t.Fatalf("Pin(directOut): %v", err)
	}
	waitUntil(t, 5*time.Second, "directOut hydrated", func() bool {
		ok, cErr := rig.fx.blobs.HasChunk(ctx, directOut.NodeID, 0)
		return cErr == nil && ok
	})
	effDirectOut, err := rig.pm.MoveNode(ctx, directOut.NodeID, unpinnedFolder.NodeID)
	if err != nil || !effDirectOut.EffectivelyPinned || !effDirectOut.RemainedPinned || effDirectOut.DemotedToNormalCache {
		t.Fatalf("MoveNode(direct out) = (%+v, %v)", effDirectOut, err)
	}

	// 4. Move inherited-pinned file out into unpinned folder while within limit -> demoted, kept in cache.
	rig.fx.st.TouchAccess(mvIn.NodeID, time.Now().UnixNano())
	_ = rig.fx.st.FlushAccessTimes(ctx)
	effOutWithin, err := rig.pm.MoveNode(ctx, mvIn.NodeID, unpinnedFolder.NodeID)
	if err != nil || effOutWithin.EffectivelyPinned || !effOutWithin.DemotedToNormalCache {
		t.Fatalf("MoveNode(out within limit) = (%+v, %v)", effOutWithin, err)
	}
	time.Sleep(40 * time.Millisecond)
	assertHasChunks(t, ctx, rig.fx.blobs, mvIn.NodeID, []bool{true})

	// 5. Move subDir (containing unpinned subFile + directly pinned nested folder KeepSub/keep.bin) out of pinnedFolder
	// via UpsertNode + HandleNodeMoved -> triggers LRU eviction over cap for demoted unpinned files while keeping KeepSub immune.
	keepSub := rig.fx.seedDir(t, ctx, subDir.NodeID, "KeepSub", false)
	keepFile := rig.fx.seedRemoteFile(t, ctx, keepSub.NodeID, "keep.bin", deterministicPayload(4096, 34), false, true)
	if _, err := rig.pm.Pin(ctx, keepSub.NodeID); err != nil {
		t.Fatalf("Pin(keepSub): %v", err)
	}
	waitUntil(t, 5*time.Second, "keep.bin hydrated", func() bool {
		ok, cErr := rig.fx.blobs.HasChunk(ctx, keepFile.NodeID, 0)
		return cErr == nil && ok
	})

	subDir.ParentID = &unpinnedFolder.NodeID
	if _, err := rig.fx.st.UpsertNode(ctx, subDir); err != nil {
		t.Fatalf("remote UpsertNode move subDir: %v", err)
	}
	effDirOut, err := rig.pm.HandleNodeMoved(ctx, subDir.NodeID, true)
	if err != nil || effDirOut.EffectivelyPinned || !effDirOut.DemotedToNormalCache || !effDirOut.RemainedPinned {
		t.Fatalf("HandleNodeMoved(mixed dir out) = (%+v, %v), want Demoted+RemainedPinned", effDirOut, err)
	}
	waitUntil(t, 5*time.Second, "demoted clean cache bounded <= limit", func() bool {
		cur, cErr := rig.ev.CleanUnpinnedAllocatedBytes(ctx)
		return cErr == nil && cur <= rig.ev.LimitBytes()
	})
	assertHasChunks(t, ctx, rig.fx.blobs, subFile.NodeID, []bool{false})
	assertHasChunks(t, ctx, rig.fx.blobs, mvIn.NodeID, []bool{true})
	assertHasChunks(t, ctx, rig.fx.blobs, keepFile.NodeID, []bool{true})
	assertHasChunks(t, ctx, rig.fx.blobs, directOut.NodeID, []bool{true})

	// Remote items must never be deleted locally when demoted.
	if n, gErr := rig.fx.st.GetNode(ctx, mvIn.NodeID); gErr != nil || n.Trashed {
		t.Fatalf("demoted node trashed/missing: (%+v, %v)", n, gErr)
	}

	// Directory cycle rejection on MoveNode.
	if _, err := rig.pm.MoveNode(ctx, subDir.NodeID, keepSub.NodeID); err == nil {
		t.Fatal("expected cycle error moving folder under child")
	}

	// Moving an empty directory into a pinned parent must not set QueuedHydration.
	emptyDir := rig.fx.seedDir(t, ctx, unpinnedFolder.NodeID, "EmptyChild", false)
	emptyMove, err := rig.pm.MoveNode(ctx, emptyDir.NodeID, pinnedFolder.NodeID)
	if err != nil || !emptyMove.EffectivelyPinned || emptyMove.QueuedHydration {
		t.Fatalf("MoveNode(empty dir into pinned) = (%+v, %v), want EffectivelyPinned=true QueuedHydration=false", emptyMove, err)
	}
}

func TestPinManager_UnpinAndDemoteInterruptInFlightHydrator(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rig := newPinTestRig(t, 16*1024*1024, 10*1024*1024*1024)
	twoChunks := deterministicPayload(int(2*store.ChunkSize), 61)
	unpinTarget := rig.fx.seedRemoteFile(t, ctx, store.RootNodeID, "interrupt-unpin.bin", twoChunks, false, true)

	pinnedParent := rig.fx.seedDir(t, ctx, store.RootNodeID, "IntPinnedParent", false)
	unpinnedDst := rig.fx.seedDir(t, ctx, store.RootNodeID, "IntUnpinnedDst", false)
	demoteDir := rig.fx.seedDir(t, ctx, pinnedParent.NodeID, "IntDemoteSub", false)
	demoteTarget := rig.fx.seedRemoteFile(t, ctx, demoteDir.NodeID, "interrupt-demote.bin", twoChunks, false, true)

	var (
		unpinChunk1Once  sync.Once
		demoteChunk1Once sync.Once
	)
	unpinChunk1Started := make(chan struct{})
	demoteChunk1Started := make(chan struct{})

	rig.fx.dl.mu.Lock()
	rig.fx.dl.onDownload = func(dlCtx context.Context, driveID string, start, _ int64) ([]byte, error) {
		switch driveID {
		case *unpinTarget.DriveID:
			if start > 0 {
				unpinChunk1Once.Do(func() { close(unpinChunk1Started) })
				<-dlCtx.Done()
				return nil, dlCtx.Err()
			}
		case *demoteTarget.DriveID:
			if start > 0 {
				demoteChunk1Once.Do(func() { close(demoteChunk1Started) })
				<-dlCtx.Done()
				return nil, dlCtx.Err()
			}
		}
		return nil, nil
	}
	rig.fx.dl.mu.Unlock()

	if _, err := rig.pm.Pin(ctx, unpinTarget.NodeID); err != nil {
		t.Fatalf("Pin(unpinTarget): %v", err)
	}
	select {
	case <-unpinChunk1Started:
	case <-ctx.Done():
		t.Fatal("timed out waiting for chunk 1 download start on unpinTarget")
	}

	unpinRes, err := rig.pm.Unpin(ctx, unpinTarget.NodeID)
	if err != nil || unpinRes.RemovedCount != 1 || unpinRes.FreedBytes <= 0 {
		t.Fatalf("Unpin(mid-hydration) = (%+v, %v), want RemovedCount=1", unpinRes, err)
	}
	waitUntil(t, 5*time.Second, "hydrator returns to idle after unpin interruption", func() bool {
		return rig.hy.Status().State == HydrationIdle
	})
	assertHasChunks(t, ctx, rig.fx.blobs, unpinTarget.NodeID, []bool{false, false})
	if alloc, err := rig.fx.blobs.AllocatedBytes(unpinTarget.NodeID); err != nil || alloc != 0 {
		t.Fatalf("AllocatedBytes(unpinTarget) = (%d, %v), want 0", alloc, err)
	}
	rig.hy.mu.Lock()
	deferCount := len(rig.hy.deferred)
	rig.hy.mu.Unlock()
	if deferCount != 0 {
		t.Fatalf("expected 0 deferred files after unpin interruption, got %d", deferCount)
	}

	// Verify move-out demotion interrupts active folder hydration without deferring.
	if _, err := rig.pm.Pin(ctx, pinnedParent.NodeID); err != nil {
		t.Fatalf("Pin(pinnedParent): %v", err)
	}
	select {
	case <-demoteChunk1Started:
	case <-ctx.Done():
		t.Fatal("timed out waiting for chunk 1 download start on demoteTarget")
	}

	mvRes, err := rig.pm.MoveNode(ctx, demoteDir.NodeID, unpinnedDst.NodeID)
	if err != nil || mvRes.EffectivelyPinned || !mvRes.DemotedToNormalCache {
		t.Fatalf("MoveNode(mid-hydration demote) = (%+v, %v), want DemotedToNormalCache=true", mvRes, err)
	}
	waitUntil(t, 5*time.Second, "hydrator returns to idle after demote interruption", func() bool {
		return rig.hy.Status().State == HydrationIdle
	})
	has1, err := rig.fx.blobs.HasChunk(ctx, demoteTarget.NodeID, 1)
	if err != nil || has1 {
		t.Fatalf("demoteTarget chunk 1 after move-out demotion = (%v, %v), want false", has1, err)
	}
	rig.hy.mu.Lock()
	deferCountAfterMove := len(rig.hy.deferred)
	rig.hy.mu.Unlock()
	if deferCountAfterMove != 0 {
		t.Fatalf("expected 0 deferred files after move-out demotion, got %d", deferCountAfterMove)
	}
}

func TestPinManager_ConcurrentRaceAndInspectBlocks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rig := newPinTestRig(t, 4096, 10*1024*1024*1024)
	dirA := rig.fx.seedDir(t, ctx, store.RootNodeID, "RaceA", false)
	dirB := rig.fx.seedDir(t, ctx, store.RootNodeID, "RaceB", true)

	var files []store.Node
	for i := range 6 {
		n := rig.fx.seedRemoteFile(t, ctx, dirA.NodeID, fmt.Sprintf("f-%d.bin", i), deterministicPayload(4096, byte(40+i)), false, true)
		files = append(files, n)
	}

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := range 6 {
			_, _ = rig.pm.Pin(ctx, files[i].NodeID)
			_, _ = rig.pm.Unpin(ctx, files[i].NodeID)
		}
	}()
	go func() {
		defer wg.Done()
		for range 4 {
			_, _ = rig.pm.MoveNode(ctx, files[0].NodeID, dirB.NodeID)
			_, _ = rig.pm.MoveNode(ctx, files[0].NodeID, dirA.NodeID)
		}
	}()
	go func() {
		defer wg.Done()
		for range 8 {
			_, _ = rig.ev.Evict(ctx)
			time.Sleep(5 * time.Millisecond)
		}
	}()
	wg.Wait()

	// Exercise inspectConcurrentEvictBlock branches directly.
	pinnedTarget := rig.fx.seedRemoteFile(t, ctx, dirB.NodeID, "race-pinned.bin", deterministicPayload(4096, 51), false, true)
	dirtyTarget := rig.fx.seedRemoteFile(t, ctx, store.RootNodeID, "race-dirty.bin", deterministicPayload(4096, 52), false, true)
	_ = rig.fx.st.SetDirty(ctx, dirtyTarget.NodeID, true)
	if dirty, _, _, err := rig.pm.inspectConcurrentEvictBlock(ctx, dirtyTarget.NodeID); err != nil || !dirty {
		t.Fatalf("inspectConcurrentEvictBlock(dirty) = (dirty=%v, err=%v)", dirty, err)
	}
	if _, ancErr, pinned, err := rig.pm.inspectConcurrentEvictBlock(ctx, pinnedTarget.NodeID); err != nil || !pinned || !errors.Is(ancErr, ErrPinnedByAncestor) {
		t.Fatalf("inspectConcurrentEvictBlock(pinned anc) = (ancErr=%v pinned=%v err=%v)", ancErr, pinned, err)
	}
	if dirty, ancErr, pinned, err := rig.pm.inspectConcurrentEvictBlock(ctx, 999999); err != nil || dirty || ancErr != nil || pinned {
		t.Fatalf("inspectConcurrentEvictBlock(missing) = (%v, %v, %v, %v)", dirty, ancErr, pinned, err)
	}
}

func TestPinManager_PinReservesSpaceAcrossPendingPins(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const gib = int64(1024 * 1024 * 1024)
	// 4 GiB free with default 2 GiB reserve -> 2 GiB total usable pin headroom (INV-DATA-04).
	rig := newPinTestRig(t, 16*1024*1024, 4*gib)
	rig.hy.SetPaused(true)

	seedMeta := func(name string, size int64, canDownload bool) store.Node {
		t.Helper()
		did := "meta-" + name
		parentID := store.RootNodeID
		n, err := rig.fx.st.UpsertNode(ctx, store.Node{
			ParentID:    &parentID,
			DriveID:     &did,
			DriveName:   name,
			MimeType:    "application/octet-stream",
			Size:        size,
			CanEdit:     true,
			CanDownload: canDownload,
			CanTrash:    true,
		})
		if err != nil {
			t.Fatalf("UpsertNode(%s): %v", name, err)
		}
		return n
	}

	fileA := seedMeta("reserve-a.bin", 1536*1024*1024, true) // 1.5 GiB
	fileB := seedMeta("reserve-b.bin", 1*gib, true)          // 1.0 GiB
	noDownload := seedMeta("shared-nodl.bin", 5*gib, false)  // can_download=0 must not count

	noDlRes, err := rig.pm.Pin(ctx, noDownload.NodeID)
	if err != nil || noDlRes.EstimatedBytes != 0 {
		t.Fatalf("Pin(can_download=0) = (%+v, %v), want EstimatedBytes=0", noDlRes, err)
	}

	resA, err := rig.pm.Pin(ctx, fileA.NodeID)
	if err != nil || resA.EstimatedBytes != fileA.Size {
		t.Fatalf("Pin(A 1.5 GiB) = (%+v, %v), want EstimatedBytes=%d", resA, err, fileA.Size)
	}

	// Pin B (1.0 GiB) must fail because pending A (1.5 GiB) + B (1.0 GiB) = 2.5 GiB > 2.0 GiB headroom.
	if _, err := rig.pm.Pin(ctx, fileB.NodeID); !errors.Is(err, ErrLowDiskSpace) {
		t.Fatalf("Pin(B 1.0 GiB while A pending) err = %v, want ErrLowDiskSpace", err)
	}
	if gotB, _ := rig.fx.st.GetNode(ctx, fileB.NodeID); gotB.DirectPin {
		t.Fatal("fileB DirectPin set despite cross-pin ErrLowDiskSpace refusal")
	}

	// Unpinning A frees its reservation so Pin B now succeeds.
	if _, err := rig.pm.Unpin(ctx, fileA.NodeID); err != nil {
		t.Fatalf("Unpin(A): %v", err)
	}
	resB, err := rig.pm.Pin(ctx, fileB.NodeID)
	if err != nil || resB.EstimatedBytes != fileB.Size {
		t.Fatalf("Pin(B after Unpin A) = (%+v, %v), want EstimatedBytes=%d", resB, err, fileB.Size)
	}
	if _, err := rig.pm.Unpin(ctx, fileB.NodeID); err != nil {
		t.Fatalf("Unpin(B): %v", err)
	}

	// Verify real hydration consumes reservation cleanly without double-counting written chunks against statfs.
	const chunkPayloadLen = 24 * 1024
	rig.avail.Store(DefaultPinReserveBytes + 32*1024)
	hydA := rig.fx.seedRemoteFile(t, ctx, store.RootNodeID, "hyd-a.bin", deterministicPayload(chunkPayloadLen, 71), false, true)
	hydB := rig.fx.seedRemoteFile(t, ctx, store.RootNodeID, "hyd-b.bin", deterministicPayload(chunkPayloadLen, 72), false, true)

	if _, err := rig.pm.Pin(ctx, hydA.NodeID); err != nil {
		t.Fatalf("Pin(hydA): %v", err)
	}
	if _, err := rig.pm.Pin(ctx, hydB.NodeID); !errors.Is(err, ErrLowDiskSpace) {
		t.Fatalf("Pin(hydB before hydA hydrated) err = %v, want ErrLowDiskSpace", err)
	}

	rig.hy.SetPaused(false)
	waitUntil(t, 5*time.Second, "hydA hydrated", func() bool {
		ok, hErr := rig.fx.blobs.HasChunk(ctx, hydA.NodeID, 0)
		return hErr == nil && ok
	})
	// Simulate disk space after hydA landed on disk with enough headroom for hydB alone (28 KiB >= 24 KiB).
	rig.avail.Store(DefaultPinReserveBytes + 28*1024)
	resHydB, err := rig.pm.Pin(ctx, hydB.NodeID)
	if err != nil || resHydB.EstimatedBytes != chunkPayloadLen {
		t.Fatalf("Pin(hydB after hydA hydrated) = (%+v, %v), want EstimatedBytes=%d", resHydB, err, chunkPayloadLen)
	}
}

func TestPinManager_UnpinDefersRemovalWhileOpenAndCleansOnRelease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Huge 64 MiB cache limit ensures normal LRU eviction will NOT touch 4 KiB files.
	rig := newPinTestRig(t, 64*1024*1024, 10*1024*1024*1024)

	pinAndHydrate := func(pinID int64, fileIDs ...int64) {
		t.Helper()
		if _, err := rig.pm.Pin(ctx, pinID); err != nil {
			t.Fatalf("Pin(%d): %v", pinID, err)
		}
		waitUntil(t, 5*time.Second, fmt.Sprintf("hydrated pin %d", pinID), func() bool {
			for _, id := range fileIDs {
				ok, err := rig.fx.blobs.HasChunk(ctx, id, 0)
				if err != nil || !ok {
					return false
				}
			}
			return true
		})
	}
	assertReadableOffline := func(nodeID int64, want []byte) {
		t.Helper()
		assertHasChunks(t, ctx, rig.fx.blobs, nodeID, []bool{true})
		got, err := rig.fx.blobs.ReadChunk(ctx, nodeID, 0, int64(len(want)))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("offline ReadChunk(%d) = (len=%d, err=%v), want exact %d-byte payload", nodeID, len(got), err, len(want))
		}
	}
	waitRemoved := func(nodeID int64, desc string) {
		t.Helper()
		waitUntil(t, 5*time.Second, desc, func() bool {
			has, hErr := rig.fx.blobs.HasChunk(ctx, nodeID, 0)
			alloc, aErr := rig.fx.blobs.AllocatedBytes(nodeID)
			return hErr == nil && !has && aErr == nil && alloc == 0
		})
	}

	// 1. Single-file Unpin while open defers removal and Evictor cleans on OnRelease even well below limitBytes.
	singlePayload := deterministicPayload(4096, 81)
	singleFile := rig.fx.seedRemoteFile(t, ctx, store.RootNodeID, "open-single.bin", singlePayload, false, true)
	pinAndHydrate(singleFile.NodeID, singleFile.NodeID)

	rig.ev.OnOpen(singleFile.NodeID)
	resSingle, err := rig.pm.Unpin(ctx, singleFile.NodeID)
	if err != nil || resSingle.KeptOpenCount != 1 || resSingle.RemovedCount != 0 || resSingle.FreedBytes != 0 {
		t.Fatalf("Unpin(open singleFile) = (%+v, %v), want KeptOpenCount=1 RemovedCount=0", resSingle, err)
	}
	if got, _ := rig.fx.st.GetNode(ctx, singleFile.NodeID); got.DirectPin {
		t.Fatal("singleFile retained DirectPin after Unpin")
	}
	if _, err := rig.ev.Evict(ctx); err != nil {
		t.Fatalf("Evict while singleFile open: %v", err)
	}
	assertReadableOffline(singleFile.NodeID, singlePayload)

	rig.ev.OnRelease(singleFile.NodeID)
	waitRemoved(singleFile.NodeID, "deferred singleFile removed on release")

	// 2. Folder Unpin removes closed sibling immediately while deferring open sibling until OnRelease.
	folder := rig.fx.seedDir(t, ctx, store.RootNodeID, "OpenFolder", false)
	openPayload := deterministicPayload(4096, 82)
	closedPayload := deterministicPayload(4096, 83)
	openChild := rig.fx.seedRemoteFile(t, ctx, folder.NodeID, "open-child.bin", openPayload, false, true)
	closedChild := rig.fx.seedRemoteFile(t, ctx, folder.NodeID, "closed-child.bin", closedPayload, false, true)
	pinAndHydrate(folder.NodeID, openChild.NodeID, closedChild.NodeID)

	rig.ev.OnOpen(openChild.NodeID)
	resFolder, err := rig.pm.Unpin(ctx, folder.NodeID)
	if err != nil || resFolder.RemovedCount != 1 || resFolder.FreedBytes <= 0 || resFolder.KeptOpenCount != 1 {
		t.Fatalf("Unpin(folder with open child) = (%+v, %v), want RemovedCount=1 KeptOpenCount=1", resFolder, err)
	}
	assertHasChunks(t, ctx, rig.fx.blobs, closedChild.NodeID, []bool{false})
	assertReadableOffline(openChild.NodeID, openPayload)

	rig.ev.OnRelease(openChild.NodeID)
	waitRemoved(openChild.NodeID, "deferred openChild removed on release")

	// 3. Re-pinning before OnRelease cancels deferred removal (single file and ancestor folder).
	repinPayload := deterministicPayload(4096, 84)
	repinFile := rig.fx.seedRemoteFile(t, ctx, store.RootNodeID, "repin-open.bin", repinPayload, false, true)
	pinAndHydrate(repinFile.NodeID, repinFile.NodeID)
	rig.ev.OnOpen(repinFile.NodeID)
	if res, err := rig.pm.Unpin(ctx, repinFile.NodeID); err != nil || res.KeptOpenCount != 1 {
		t.Fatalf("Unpin(open repinFile) = (%+v, %v), want KeptOpenCount=1", res, err)
	}
	if _, err := rig.pm.Pin(ctx, repinFile.NodeID); err != nil {
		t.Fatalf("re-Pin(repinFile): %v", err)
	}
	rig.ev.OnRelease(repinFile.NodeID)
	if _, err := rig.ev.Evict(ctx); err != nil {
		t.Fatalf("Evict after re-Pin+OnRelease: %v", err)
	}
	assertReadableOffline(repinFile.NodeID, repinPayload)

	repinAnc := rig.fx.seedDir(t, ctx, store.RootNodeID, "RepinOpenAnc", false)
	repinAncPayload := deterministicPayload(4096, 86)
	repinAncChild := rig.fx.seedRemoteFile(t, ctx, repinAnc.NodeID, "repin-anc-child.bin", repinAncPayload, false, true)
	pinAndHydrate(repinAnc.NodeID, repinAncChild.NodeID)
	rig.ev.OnOpen(repinAncChild.NodeID)
	if res, err := rig.pm.Unpin(ctx, repinAnc.NodeID); err != nil || res.KeptOpenCount != 1 || res.RemovedCount != 0 {
		t.Fatalf("Unpin(repinAnc) = (%+v, %v), want KeptOpenCount=1 RemovedCount=0", res, err)
	}
	if _, err := rig.pm.Pin(ctx, repinAnc.NodeID); err != nil {
		t.Fatalf("re-Pin(repinAnc): %v", err)
	}
	rig.ev.OnRelease(repinAncChild.NodeID)
	if rig.ev.isOpenOrDeferred(repinAncChild.NodeID) {
		t.Fatal("expected ancestor Pin to cancel deferred removal on open child")
	}
	if _, err := rig.ev.Evict(ctx); err != nil {
		t.Fatalf("Evict after ancestor re-Pin+OnRelease: %v", err)
	}
	assertReadableOffline(repinAncChild.NodeID, repinAncPayload)

	// 4. Multi-handle open (2x OnOpen): 1st OnRelease retains blob; 2nd OnRelease triggers Evictor cleanup below limitBytes.
	multiPayload := deterministicPayload(4096, 87)
	multiFile := rig.fx.seedRemoteFile(t, ctx, store.RootNodeID, "multi-open.bin", multiPayload, false, true)
	pinAndHydrate(multiFile.NodeID, multiFile.NodeID)
	rig.ev.OnOpen(multiFile.NodeID)
	rig.ev.OnOpen(multiFile.NodeID)
	if res, err := rig.pm.Unpin(ctx, multiFile.NodeID); err != nil || res.KeptOpenCount != 1 || res.RemovedCount != 0 {
		t.Fatalf("Unpin(multi-open) = (%+v, %v), want KeptOpenCount=1 RemovedCount=0", res, err)
	}
	rig.ev.OnRelease(multiFile.NodeID)
	if gotOpen := rig.ev.OpenCount(multiFile.NodeID); gotOpen != 1 {
		t.Fatalf("OpenCount after 1st release = %d, want 1", gotOpen)
	}
	if _, err := rig.ev.Evict(ctx); err != nil {
		t.Fatalf("Evict after 1st release: %v", err)
	}
	assertReadableOffline(multiFile.NodeID, multiPayload)
	rig.ev.OnRelease(multiFile.NodeID)
	waitRemoved(multiFile.NodeID, "multi-handle deferred blob removed after final release")

	// 5. Marking a deferred open file dirty before OnRelease protects it and clears deferral.
	dirtyPayload := deterministicPayload(4096, 85)
	dirtyOpen := rig.fx.seedRemoteFile(t, ctx, store.RootNodeID, "dirty-open.bin", dirtyPayload, false, true)
	pinAndHydrate(dirtyOpen.NodeID, dirtyOpen.NodeID)
	rig.ev.OnOpen(dirtyOpen.NodeID)
	if res, err := rig.pm.Unpin(ctx, dirtyOpen.NodeID); err != nil || res.KeptOpenCount != 1 {
		t.Fatalf("Unpin(dirtyOpen) = (%+v, %v), want KeptOpenCount=1", res, err)
	}
	if err := rig.fx.st.SetDirty(ctx, dirtyOpen.NodeID, true); err != nil {
		t.Fatalf("SetDirty(dirtyOpen): %v", err)
	}
	rig.ev.OnRelease(dirtyOpen.NodeID)
	if _, err := rig.ev.Evict(ctx); err != nil {
		t.Fatalf("Evict after dirty+OnRelease: %v", err)
	}
	assertReadableOffline(dirtyOpen.NodeID, dirtyPayload)
	if rig.ev.isOpenOrDeferred(dirtyOpen.NodeID) {
		t.Fatal("expected deferred removal entry cleared for dirty closed file")
	}

	// 6. Monotonic deferral sequence prevents an older clearDeferredIfSeq from erasing a newer deferral.
	const seqNodeID int64 = 77777
	rig.ev.deferRemoval(seqNodeID)
	epoch, closed, oldSeq, hasOld := rig.ev.closedEpochAndDeferSnapshot(seqNodeID)
	if !closed || !hasOld || oldSeq == 0 {
		t.Fatalf("initial closedEpochAndDeferSnapshot = (epoch=%d closed=%v seq=%d has=%v), want closed+hasOld", epoch, closed, oldSeq, hasOld)
	}
	rig.ev.deferRemoval(seqNodeID)
	_, _, newSeq, hasNew := rig.ev.closedEpochAndDeferSnapshot(seqNodeID)
	if !hasNew || newSeq <= oldSeq {
		t.Fatalf("second deferral seq = (%d, %v), want > %d", newSeq, hasNew, oldSeq)
	}
	rig.ev.clearDeferredIfSeq(seqNodeID, oldSeq)
	rig.ev.clearDeferredIfSeqAndStillClosedAtEpoch(seqNodeID, oldSeq, epoch)
	if !rig.ev.isOpenOrDeferred(seqNodeID) {
		t.Fatal("older clearDeferredIfSeq erased newer deferral sequence")
	}
	rig.ev.clearDeferredIfSeq(seqNodeID, newSeq)
	if rig.ev.isOpenOrDeferred(seqNodeID) {
		t.Fatal("matching clearDeferredIfSeq failed to clear deferral")
	}
}

func TestPinManager_DemoteCancelAndUnpinEvictErrorStillWakeWorkers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 4 KiB cache limit so any demoted 8 KiB cached blob exceeds the limit and requires Evictor.
	rig := newPinTestRig(t, 4096, 10*1024*1024*1024)
	t.Cleanup(func() { rig.fx.blobs.SetEvictCheckpointHookForTest(nil) })

	payload := deterministicPayload(8192, 91)
	unpinnedDst := rig.fx.seedDir(t, ctx, store.RootNodeID, "WakeDst", false)

	// Helper verifying canceled MoveNode demotion wait still wakes Hydrator and triggers Evictor.
	runCanceledDemoteCase := func(name string, moveDir bool) {
		t.Helper()
		pinnedSrc := rig.fx.seedDir(t, ctx, store.RootNodeID, "WakeSrc-"+name, false)
		parentID := pinnedSrc.NodeID
		moveID := int64(0)
		if moveDir {
			sub := rig.fx.seedDir(t, ctx, pinnedSrc.NodeID, "WakeSub-"+name, false)
			parentID = sub.NodeID
			moveID = sub.NodeID
		}
		target := rig.fx.seedRemoteFile(t, ctx, parentID, "wake-"+name+".bin", payload, false, true)
		if !moveDir {
			moveID = target.NodeID
		}

		if _, err := rig.pm.Pin(ctx, pinnedSrc.NodeID); err != nil {
			t.Fatalf("%s Pin(pinnedSrc): %v", name, err)
		}
		waitUntil(t, 5*time.Second, name+" hydrated before demote cancel", func() bool {
			st := rig.hy.Status()
			return st.State == HydrationIdle && st.HydratedFiles == 1 && st.PendingFiles == 0
		})

		passCanceled := make(chan struct{})
		passDone := make(chan struct{})
		var cancelOnce sync.Once
		rig.hy.mu.Lock()
		rig.hy.passCancel = func() { cancelOnce.Do(func() { close(passCanceled) }) }
		rig.hy.passDone = passDone
		rig.hy.mu.Unlock()
		cleanupPass := func() {
			rig.hy.mu.Lock()
			if rig.hy.passDone == passDone {
				rig.hy.passCancel = nil
				rig.hy.passDone = nil
			}
			rig.hy.mu.Unlock()
			select {
			case <-passDone:
			default:
				close(passDone)
			}
		}
		defer cleanupPass()

		mvCtx, cancelMv := context.WithCancel(ctx)
		mvErrCh := make(chan error, 1)
		go func() {
			_, err := rig.pm.MoveNode(mvCtx, moveID, unpinnedDst.NodeID)
			mvErrCh <- err
		}()

		select {
		case <-passCanceled:
		case <-ctx.Done():
			t.Fatalf("%s timed out waiting for MoveNode to interrupt hydrator pass", name)
		}

		hySeqBefore := rig.hy.worker.seq()
		evSeqBefore := rig.ev.worker.seq()
		cancelMv()

		if mvErr := <-mvErrCh; !errors.Is(mvErr, context.Canceled) {
			t.Fatalf("%s MoveNode err = %v, want context.Canceled", name, mvErr)
		}
		if rig.hy.worker.seq() <= hySeqBefore {
			t.Fatalf("%s Hydrator was not woken after canceled MoveNode demotion", name)
		}
		if rig.ev.worker.seq() <= evSeqBefore {
			t.Fatalf("%s Evictor was not triggered after canceled MoveNode demotion", name)
		}

		cleanupPass()
		waitUntil(t, 5*time.Second, name+" hydrator refreshes count after canceled demote", func() bool {
			st := rig.hy.Status()
			return st.State == HydrationIdle && st.HydratedFiles == 0 && st.PendingFiles == 0
		})
		waitUntil(t, 5*time.Second, name+" evictor reclaimed demoted blob <= limit", func() bool {
			cur, cErr := rig.ev.CleanUnpinnedAllocatedBytes(ctx)
			return cErr == nil && cur <= rig.ev.LimitBytes()
		})
		assertHasChunks(t, ctx, rig.fx.blobs, target.NodeID, []bool{false})
		if _, err := rig.pm.Unpin(ctx, pinnedSrc.NodeID); err != nil {
			t.Fatalf("%s cleanup Unpin(pinnedSrc): %v", name, err)
		}
	}

	runCanceledDemoteCase("file", false)
	runCanceledDemoteCase("dir", true)

	// Failed EvictCleanBlob during single-file and folder Unpin still wakes Hydrator.
	simErr := errors.New("simulated evict checkpoint failure")
	for _, isFolder := range []bool{false, true} {
		label := "single"
		targetID := int64(0)
		failNodeID := int64(0)
		if isFolder {
			label = "folder"
			d := rig.fx.seedDir(t, ctx, store.RootNodeID, "EvFailDir", false)
			f := rig.fx.seedRemoteFile(t, ctx, d.NodeID, "ev-fail-child.bin", deterministicPayload(4096, 92), false, true)
			targetID = d.NodeID
			failNodeID = f.NodeID
		} else {
			f := rig.fx.seedRemoteFile(t, ctx, store.RootNodeID, "ev-fail-single.bin", deterministicPayload(4096, 93), false, true)
			targetID = f.NodeID
			failNodeID = f.NodeID
		}

		if _, err := rig.pm.Pin(ctx, targetID); err != nil {
			t.Fatalf("%s Pin: %v", label, err)
		}
		waitUntil(t, 5*time.Second, label+" hydrated before evict error", func() bool {
			st := rig.hy.Status()
			return st.State == HydrationIdle && st.HydratedFiles == 1 && st.PendingFiles == 0
		})

		rig.fx.blobs.SetEvictCheckpointHookForTest(func(id int64) error {
			if id == failNodeID {
				return simErr
			}
			return nil
		})
		hySeqBefore := rig.hy.worker.seq()
		_, unpinErr := rig.pm.Unpin(ctx, targetID)
		rig.fx.blobs.SetEvictCheckpointHookForTest(nil)
		if !errors.Is(unpinErr, simErr) {
			t.Fatalf("%s Unpin err = %v, want %v", label, unpinErr, simErr)
		}
		if rig.hy.worker.seq() <= hySeqBefore {
			t.Fatalf("%s Hydrator was not woken after failed EvictCleanBlob", label)
		}
		waitUntil(t, 5*time.Second, label+" hydrator refreshes count after failed evict", func() bool {
			st := rig.hy.Status()
			return st.State == HydrationIdle && st.HydratedFiles == 0 && st.PendingFiles == 0
		})
	}
}

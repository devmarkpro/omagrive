package cache

import (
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

	pinnedParent := rig.fx.seedDir(t, ctx, store.RootNodeID, "IntPinnedParent", true)
	unpinnedDst := rig.fx.seedDir(t, ctx, store.RootNodeID, "IntUnpinnedDst", false)
	demoteDir := rig.fx.seedDir(t, ctx, pinnedParent.NodeID, "IntDemoteSub", false)
	demoteTarget := rig.fx.seedRemoteFile(t, ctx, demoteDir.NodeID, "interrupt-demote.bin", twoChunks, false, true)
	if err := rig.fx.st.SetDirectPin(ctx, pinnedParent.NodeID, false); err != nil {
		t.Fatalf("clear pinnedParent initial pin: %v", err)
	}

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

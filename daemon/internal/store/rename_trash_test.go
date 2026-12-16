package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func setupRenameTestEnv(t *testing.T) (context.Context, *Store, *BlobStore) {
	t.Helper()
	dir := t.TempDir()
	st, err := Open(filepath.Join(dir, "index.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	blobs, err := NewBlobStore(filepath.Join(dir, "blobs"), st)
	if err != nil {
		t.Fatalf("NewBlobStore: %v", err)
	}
	return context.Background(), st, blobs
}

func seedRemoteNode(t *testing.T, ctx context.Context, st *Store, parentID int64, driveID, name, mime string, size, mtime int64, isDir, canEdit, canTrash, pin bool) Node {
	t.Helper()
	n, err := st.UpsertNode(ctx, Node{
		ParentID:         &parentID,
		DriveID:          &driveID,
		DriveName:        name,
		LocalName:        name,
		MimeType:         mime,
		Size:             size,
		MTime:            mtime,
		CanEdit:          canEdit,
		CanDownload:      true,
		CanTrash:         canTrash,
		BaseRevisionID:   "rev-" + driveID,
		BaseMD5:          "md5-" + driveID,
		RemoteRevisionID: "rev-" + driveID,
		RemoteMD5:        "md5-" + driveID,
		WebViewLink:      "https://drive.google.com/file/d/" + driveID + "/view",
		IsDir:            isDir,
		DirectPin:        pin,
	})
	if err != nil {
		t.Fatalf("UpsertNode(%q): %v", name, err)
	}
	return n
}

func TestLockNodesDeduplicatesSameStripe(t *testing.T) {
	_, st, _ := setupRenameTestEnv(t)
	// Node 2 and Node 66 collide on stripe 2 (64-bucket stripe table); LockNodes must deduplicate without deadlocking.
	unlock := st.LockNodes(66, 2, 2, 66)
	unlock()
	unlock() // idempotent
}

func TestINV_FUSE_04_NonDirOverwriteCompleteLocalContent(t *testing.T) {
	ctx, st, blobs := setupRenameTestEnv(t)

	// Subcase 1: Local-only QSaveFile temp overwrites pinned Drive-backed dst.
	dst1 := seedRemoteNode(t, ctx, st, RootNodeID, "drv-dst1", "doc.txt", "text/plain", 12, 1000, false, true, true, true)
	if err := blobs.WriteChunk(ctx, dst1.NodeID, 0, []byte("old-dst1-txt")); err != nil {
		t.Fatalf("WriteChunk dst1: %v", err)
	}
	tmp1, err := st.CreateLocalNode(ctx, RootNodeID, "doc.txt.A1b2c3", false, 2000, false)
	if err != nil {
		t.Fatalf("CreateLocalNode tmp1: %v", err)
	}
	if _, _, err := blobs.WriteLocalAt(ctx, tmp1.NodeID, []byte("new-local"), 0, 2100); err != nil {
		t.Fatalf("WriteLocalAt tmp1: %v", err)
	}

	res1, err := blobs.RenameLocal(ctx, RenameLocalRequest{
		OldParentID: RootNodeID,
		OldName:     "doc.txt.A1b2c3",
		NewParentID: RootNodeID,
		NewName:     "doc.txt",
		NowNano:     3000,
	})
	if err != nil {
		t.Fatalf("RenameLocal subcase 1: %v", err)
	}
	if res1.SurvivingNode.NodeID != tmp1.NodeID || res1.RetiredNodeID != dst1.NodeID {
		t.Fatalf("unexpected survivor/retired: got (%d, %d) want (%d, %d)", res1.SurvivingNode.NodeID, res1.RetiredNodeID, tmp1.NodeID, dst1.NodeID)
	}
	if res1.SurvivingNode.DriveID == nil || *res1.SurvivingNode.DriveID != "drv-dst1" || !res1.SurvivingNode.Dirty || !res1.SurvivingNode.DirectPin {
		t.Fatalf("unexpected survivor metadata: %+v", res1.SurvivingNode)
	}
	if _, err := os.Lstat(filepath.Join(blobs.Dir(), "1")); err == nil {
		t.Fatal("unexpected root blob")
	}
	if _, _, exists, _ := blobs.StatLocalBlob(dst1.NodeID); exists {
		t.Fatalf("expected retired dst1 blob %d removed from disk", dst1.NodeID)
	}

	// Subcase 2: Pre-uploaded clean fully hydrated QSaveFile temp (drv-temp2) overwrites drv-dst2.
	_ = seedRemoteNode(t, ctx, st, RootNodeID, "drv-dst2", "sheet.csv", "text/csv", 10, 1000, false, true, true, false)
	hydratedPayload := []byte("hydrated-temp2-data")
	src2 := seedRemoteNode(t, ctx, st, RootNodeID, "drv-temp2", "sheet.csv.Zx98Yw", "text/csv", int64(len(hydratedPayload)), 2500, false, true, true, false)
	if err := blobs.WriteChunk(ctx, src2.NodeID, 0, hydratedPayload); err != nil {
		t.Fatalf("WriteChunk src2: %v", err)
	}

	res2, err := blobs.RenameLocal(ctx, RenameLocalRequest{
		OldParentID: RootNodeID,
		OldName:     "sheet.csv.Zx98Yw",
		NewParentID: RootNodeID,
		NewName:     "sheet.csv",
		NowNano:     4000,
	})
	if err != nil {
		t.Fatalf("RenameLocal subcase 2: %v", err)
	}
	if res2.SurvivingNode.NodeID != src2.NodeID || res2.SurvivingNode.DriveID == nil || *res2.SurvivingNode.DriveID != "drv-dst2" {
		t.Fatalf("unexpected hydrated overwrite survivor: %+v", res2.SurvivingNode)
	}
	if res2.SurvivingNode.Size != int64(len(hydratedPayload)) || res2.SurvivingNode.MTime != 2500 || !res2.SurvivingNode.Dirty {
		t.Fatalf("expected clean hydrated survivor to preserve size/mtime and set dirty: %+v", res2.SurvivingNode)
	}
	// Verify pending ops include update for src2 and detached trash for drv-temp2.
	ops, err := st.ListPendingUploadOps(ctx)
	if err != nil {
		t.Fatalf("ListPendingUploadOps: %v", err)
	}
	var sawUpdateDst2, sawDetachedTrashTemp2 bool
	for _, op := range ops {
		if op.OpType == UploadOpUpdate && op.NodeID != nil && *op.NodeID == src2.NodeID {
			sawUpdateDst2 = true
		}
		if op.OpType == UploadOpTrash && op.NodeID == nil && op.TargetDriveID != nil && *op.TargetDriveID == "drv-temp2" {
			sawDetachedTrashTemp2 = true
		}
	}
	if !sawUpdateDst2 || !sawDetachedTrashTemp2 {
		t.Fatalf("expected update(src2) and detached trash(drv-temp2), got %+v", ops)
	}
}

func TestINV_FUSE_04_NonDirOverwriteIncompleteBlobNoPartialUpload(t *testing.T) {
	ctx, st, blobs := setupRenameTestEnv(t)

	// src has size = ChunkSize + 100 but only chunk 0 is cached (partially hydrated).
	srcSize := ChunkSize + 100
	src := seedRemoteNode(t, ctx, st, RootNodeID, "drv-src-part", "part.bin", "application/octet-stream", srcSize, 1000, false, true, true, false)
	if err := blobs.WriteChunk(ctx, src.NodeID, 0, bytes.Repeat([]byte("A"), int(ChunkSize))); err != nil {
		t.Fatalf("WriteChunk src partial: %v", err)
	}
	_ = seedRemoteNode(t, ctx, st, RootNodeID, "drv-dst-pin", "target.bin", "application/octet-stream", 50, 900, false, true, true, true)

	res, err := blobs.RenameLocal(ctx, RenameLocalRequest{
		OldParentID: RootNodeID,
		OldName:     "part.bin",
		NewParentID: RootNodeID,
		NewName:     "target.bin",
		NowNano:     5000,
	})
	if err != nil {
		t.Fatalf("RenameLocal incomplete-blob overwrite: %v", err)
	}
	if res.SurvivingNode.NodeID != src.NodeID || res.SurvivingNode.DriveID == nil || *res.SurvivingNode.DriveID != "drv-src-part" {
		t.Fatalf("incomplete overwrite must preserve src's own drive_id: %+v", res.SurvivingNode)
	}
	if res.SurvivingNode.Dirty {
		t.Fatal("incomplete overwrite must never mark node dirty or queue partial content upload")
	}
	if !res.SurvivingNode.DirectPin || !res.NowEffectivelyPinned {
		t.Fatal("incomplete overwrite must inherit dst direct_pin")
	}
	has0, err := blobs.HasChunk(ctx, src.NodeID, 0)
	if err != nil || !has0 {
		t.Fatalf("expected src cached chunk 0 preserved, has0=%v err=%v", has0, err)
	}

	ops, err := st.ListPendingUploadOps(ctx)
	if err != nil {
		t.Fatalf("ListPendingUploadOps: %v", err)
	}
	var sawRename, sawDetachedTrashDst bool
	for _, op := range ops {
		if op.OpType == UploadOpUpdate || op.OpType == UploadOpCreate {
			t.Fatalf("unexpected content upload queued on incomplete overwrite: %+v", op)
		}
		if op.OpType == UploadOpRename && op.NodeID != nil && *op.NodeID == src.NodeID {
			sawRename = true
		}
		if op.OpType == UploadOpTrash && op.NodeID == nil && op.TargetDriveID != nil && *op.TargetDriveID == "drv-dst-pin" {
			sawDetachedTrashDst = true
		}
	}
	if !sawRename || !sawDetachedTrashDst {
		t.Fatalf("expected rename(src) + detached trash(drv-dst-pin), got %+v", ops)
	}
}

func TestINV_FUSE_04_InFlightCreateSupersededByRename(t *testing.T) {
	ctx, st, blobs := setupRenameTestEnv(t)

	dst := seedRemoteNode(t, ctx, st, RootNodeID, "drv-dst-inflight", "report.txt", "text/plain", 4, 1000, false, true, true, false)
	tmp, err := st.CreateLocalNode(ctx, RootNodeID, "report.txt.Tm99", false, 2000, false)
	if err != nil {
		t.Fatalf("CreateLocalNode: %v", err)
	}
	_, tmpDirty, err := blobs.WriteLocalAt(ctx, tmp.NodeID, []byte("updated-body"), 0, 2001)
	if err != nil {
		t.Fatalf("WriteLocalAt: %v", err)
	}
	createOpID, err := st.EnqueueOrCoalesceContentUpload(ctx, tmp.NodeID, 0)
	if err != nil {
		t.Fatalf("EnqueueOrCoalesceContentUpload: %v", err)
	}
	createSnap, _, err := blobs.OpenLocalBlobForUpload(ctx, tmp.NodeID, createOpID, tmpDirty.Generation)
	if err != nil {
		t.Fatalf("OpenLocalBlobForUpload: %v", err)
	}
	_ = createSnap.Close()

	// Rename supersedes in-flight create and transfers drv-dst-inflight onto tmp.NodeID.
	if _, err := blobs.RenameLocal(ctx, RenameLocalRequest{
		OldParentID: RootNodeID,
		OldName:     "report.txt.Tm99",
		NewParentID: RootNodeID,
		NewName:     "report.txt",
		NowNano:     3000,
	}); err != nil {
		t.Fatalf("RenameLocal: %v", err)
	}

	// Late completion of in-flight create must leave drv-dst-inflight untouched and trash stray-created-id.
	superseded, err := st.ApplyUploadCreateResult(ctx, tmp.NodeID, createOpID, tmpDirty.Generation, "stray-created-id", "r1", "m1", "", 12, 2001, 12, 2001, false)
	if err != nil || !superseded {
		t.Fatalf("ApplyUploadCreateResult = (superseded=%v, err=%v), want (true, nil)", superseded, err)
	}
	surv, err := st.GetNode(ctx, tmp.NodeID)
	if err != nil {
		t.Fatalf("GetNode: %v", err)
	}
	if surv.DriveID == nil || *surv.DriveID != dst.DriveIDValue() && *surv.DriveID != "drv-dst-inflight" {
		// Compare directly against "drv-dst-inflight"
		t.Fatalf("survivor DriveID overwritten: %+v", surv)
	}
	ops, err := st.ListPendingUploadOps(ctx)
	if err != nil {
		t.Fatalf("ListPendingUploadOps: %v", err)
	}
	var sawTrashStray, sawUpdateDst bool
	for _, op := range ops {
		if op.OpType == UploadOpTrash && op.NodeID == nil && op.TargetDriveID != nil && *op.TargetDriveID == "stray-created-id" {
			sawTrashStray = true
		}
		if op.OpType == UploadOpUpdate && op.NodeID != nil && *op.NodeID == tmp.NodeID {
			sawUpdateDst = true
		}
	}
	if !sawTrashStray || !sawUpdateDst {
		t.Fatalf("expected detached trash(stray-created-id) and update(survivor), got %+v", ops)
	}
}

func (n Node) DriveIDValue() string {
	if n.DriveID == nil {
		return ""
	}
	return *n.DriveID
}

func TestINV_FUSE_04_DirectoryOverwriteEmptyAndNonEmpty(t *testing.T) {
	ctx, st, blobs := setupRenameTestEnv(t)

	srcDir := seedRemoteNode(t, ctx, st, RootNodeID, "drv-srcdir", "SrcDir", "application/vnd.google-apps.folder", 0, 1000, true, true, true, false)
	dstDir := seedRemoteNode(t, ctx, st, RootNodeID, "drv-dstdir", "DstDir", "application/vnd.google-apps.folder", 0, 1000, true, true, true, true)
	child := seedRemoteNode(t, ctx, st, dstDir.NodeID, "drv-kid", "kid.txt", "text/plain", 4, 1000, false, true, true, false)

	// Non-empty dstDir must fail with ErrNotEmpty.
	if _, err := blobs.RenameLocal(ctx, RenameLocalRequest{
		OldParentID: RootNodeID,
		OldName:     "SrcDir",
		NewParentID: RootNodeID,
		NewName:     "DstDir",
	}); !errors.Is(err, ErrNotEmpty) {
		t.Fatalf("non-empty dir overwrite err = %v, want ErrNotEmpty", err)
	}

	// Remove child locally, then overwrite empty dstDir.
	if _, err := blobs.TrashOrDeleteLocalChild(ctx, dstDir.NodeID, child.LocalName, false); err != nil {
		t.Fatalf("TrashOrDeleteLocalChild: %v", err)
	}
	res, err := blobs.RenameLocal(ctx, RenameLocalRequest{
		OldParentID: RootNodeID,
		OldName:     "SrcDir",
		NewParentID: RootNodeID,
		NewName:     "DstDir",
		NowNano:     6000,
	})
	if err != nil {
		t.Fatalf("empty dir overwrite: %v", err)
	}
	if res.SurvivingNode.NodeID != srcDir.NodeID || res.SurvivingNode.DriveIDValue() != "drv-srcdir" || !res.SurvivingNode.DirectPin {
		t.Fatalf("unexpected dir overwrite survivor: %+v", res.SurvivingNode)
	}
	// dstDir stays trashed with its drive_id intact for conflict recovery if remote children appeared.
	dstAfter, err := st.GetNode(ctx, dstDir.NodeID)
	if err != nil || !dstAfter.Trashed || dstAfter.DriveIDValue() != "drv-dstdir" {
		t.Fatalf("dstDir after overwrite = (%+v, %v)", dstAfter, err)
	}

	ops, err := st.ListPendingUploadOps(ctx)
	if err != nil {
		t.Fatalf("ListPendingUploadOps: %v", err)
	}
	var renameIdx, checkTrashIdx = -1, -1
	for i, op := range ops {
		if op.OpType == UploadOpRename && op.NodeID != nil && *op.NodeID == srcDir.NodeID {
			renameIdx = i
		}
		if op.OpType == UploadOpTrash && op.NodeID == nil && op.TargetDriveID != nil && *op.TargetDriveID == "drv-dstdir" {
			var p dirOverwriteTrashPayload
			if jErr := json.Unmarshal([]byte(op.PayloadJSON), &p); jErr == nil && p.CheckEmpty && p.ReplacedByNodeID == srcDir.NodeID {
				checkTrashIdx = i
			}
		}
	}
	if renameIdx < 0 || checkTrashIdx <= renameIdx {
		t.Fatalf("expected rename(srcDir) before guarded trash(drv-dstdir), got ops=%+v", ops)
	}
}

func TestTrashOrDeleteLocalChild_CanTrashAndZeroDownload(t *testing.T) {
	ctx, st, blobs := setupRenameTestEnv(t)

	noTrash := seedRemoteNode(t, ctx, st, RootNodeID, "drv-no-trash", "locked.txt", "text/plain", 100, 1000, false, true, false, false)
	if _, err := blobs.TrashOrDeleteLocalChild(ctx, RootNodeID, "locked.txt", false); !errors.Is(err, ErrPermission) {
		t.Fatalf("can_trash=false err = %v, want ErrPermission", err)
	}
	if _, err := st.LookupChild(ctx, RootNodeID, "locked.txt"); err != nil {
		t.Fatalf("locked.txt unexpectedly removed: %v (node=%d)", err, noTrash.NodeID)
	}

	cached := seedRemoteNode(t, ctx, st, RootNodeID, "drv-cached", "cached.txt", "text/plain", 9, 1000, false, true, true, true)
	if err := blobs.WriteChunk(ctx, cached.NodeID, 0, []byte("cached123")); err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}
	res, err := blobs.TrashOrDeleteLocalChild(ctx, RootNodeID, "cached.txt", false)
	if err != nil || !res.QueuedTrash {
		t.Fatalf("TrashOrDeleteLocalChild(cached) = (%+v, %v)", res, err)
	}
	if _, _, exists, _ := blobs.StatLocalBlob(cached.NodeID); exists {
		t.Fatal("expected cached.txt blob reclaimed after trash")
	}
	hasChunk, _ := blobs.HasChunk(ctx, cached.NodeID, 0)
	if hasChunk {
		t.Fatal("expected cached.txt chunks cleared after trash")
	}

	localOnly, err := st.CreateLocalNode(ctx, RootNodeID, "local.txt", false, 1000, false)
	if err != nil {
		t.Fatalf("CreateLocalNode: %v", err)
	}
	if err := blobs.CreateEmptyDirtyBlob(ctx, localOnly.NodeID); err != nil {
		t.Fatalf("CreateEmptyDirtyBlob: %v", err)
	}
	resLoc, err := blobs.TrashOrDeleteLocalChild(ctx, RootNodeID, "local.txt", false)
	if err != nil || resLoc.QueuedTrash {
		t.Fatalf("TrashOrDeleteLocalChild(localOnly) = (%+v, %v), want QueuedTrash=false", resLoc, err)
	}
	if _, err := st.GetNode(ctx, localOnly.NodeID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected localOnly node deleted, got %v", err)
	}
}

func TestTrashSubtree_NonEmptyAndPendingMoveDescendant(t *testing.T) {
	ctx, st, blobs := setupRenameTestEnv(t)

	folder := seedRemoteNode(t, ctx, st, RootNodeID, "drv-folder", "Project", "application/vnd.google-apps.folder", 0, 1000, true, true, true, false)
	sub := seedRemoteNode(t, ctx, st, folder.NodeID, "drv-sub", "Sub", "application/vnd.google-apps.folder", 0, 1000, true, true, true, false)
	inSub := seedRemoteNode(t, ctx, st, sub.NodeID, "drv-in-sub", "a.bin", "application/octet-stream", 12, 1000, false, true, true, false)
	if err := blobs.WriteChunk(ctx, inSub.NodeID, 0, []byte("0123456789ab")); err != nil {
		t.Fatalf("WriteChunk inSub: %v", err)
	}
	_ = seedRemoteNode(t, ctx, st, RootNodeID, "drv-moved", "moved.bin", "application/octet-stream", 4, 1000, false, true, true, false)
	if _, err := blobs.RenameLocal(ctx, RenameLocalRequest{
		OldParentID: RootNodeID,
		OldName:     "moved.bin",
		NewParentID: sub.NodeID,
		NewName:     "moved.bin",
		NowNano:     2000,
	}); err != nil {
		t.Fatalf("RenameLocal move into sub: %v", err)
	}

	res, err := blobs.TrashSubtree(ctx, RootNodeID, "Project")
	if err != nil || !res.QueuedTrash {
		t.Fatalf("TrashSubtree = (%+v, %v)", res, err)
	}
	if _, _, exists, _ := blobs.StatLocalBlob(inSub.NodeID); exists {
		t.Fatal("expected inSub blob reclaimed on subtree trash")
	}

	ops, err := st.ListPendingUploadOps(ctx)
	if err != nil {
		t.Fatalf("ListPendingUploadOps: %v", err)
	}
	var trashedFolder, trashedMoved bool
	for _, op := range ops {
		if op.OpType == UploadOpMove {
			t.Fatalf("expected pending move cancelled on subtree trash, got %+v", op)
		}
		if op.OpType == UploadOpTrash && op.TargetDriveID != nil {
			if *op.TargetDriveID == "drv-folder" {
				trashedFolder = true
			}
			if *op.TargetDriveID == "drv-moved" {
				trashedMoved = true
			}
		}
	}
	if !trashedFolder || !trashedMoved {
		t.Fatalf("expected trash ops for both drv-folder and pending-move descendant drv-moved, got %+v", ops)
	}
}

func TestINV_FUSE_04_OutcomeAUncachedPartialAndCanTrashFalseDoNotCorrupt(t *testing.T) {
	ctx, st, blobs := setupRenameTestEnv(t)

	// 1. Uncached regular file renamed to ignored backup must keep drive_id and stay clean.
	uncached := seedRemoteNode(t, ctx, st, RootNodeID, "drv-uncached", "uncached.txt", "text/plain", 100, 1000, false, true, true, false)
	res1, err := blobs.RenameLocal(ctx, RenameLocalRequest{
		OldParentID: RootNodeID, OldName: "uncached.txt", NewParentID: RootNodeID, NewName: "uncached.txt~", NowNano: 2000,
	})
	if err != nil {
		t.Fatalf("RenameLocal uncached -> ~: %v", err)
	}
	if res1.StashedForReattach != nil {
		t.Fatalf("uncached file must not enter Outcome A reattach stash: %+v", res1.StashedForReattach)
	}
	gotUncached, err := st.GetNode(ctx, uncached.NodeID)
	if err != nil || gotUncached.DriveID == nil || *gotUncached.DriveID != "drv-uncached" || gotUncached.Dirty {
		t.Fatalf("uncached after ~ rename = (%+v, %v), want clean drv-uncached", gotUncached, err)
	}

	// 2. Partially cached file (only chunk 1 present of 2 chunks) must NOT enter Outcome A or dirty-commit sparse zeroes.
	partialSize := ChunkSize + 10
	partial := seedRemoteNode(t, ctx, st, RootNodeID, "drv-partial", "partial.bin", "application/octet-stream", partialSize, 1000, false, true, true, false)
	if err := blobs.WriteChunk(ctx, partial.NodeID, 1, []byte("0123456789")); err != nil {
		t.Fatalf("WriteChunk chunk 1: %v", err)
	}
	res2, err := blobs.RenameLocal(ctx, RenameLocalRequest{
		OldParentID: RootNodeID, OldName: "partial.bin", NewParentID: RootNodeID, NewName: "partial.bin~", NowNano: 3000,
	})
	if err != nil {
		t.Fatalf("RenameLocal partial -> ~: %v", err)
	}
	if res2.StashedForReattach != nil {
		t.Fatalf("partial blob must not enter Outcome A reattach stash: %+v", res2.StashedForReattach)
	}
	gotPartial, err := st.GetNode(ctx, partial.NodeID)
	if err != nil || gotPartial.DriveID == nil || *gotPartial.DriveID != "drv-partial" || gotPartial.Dirty {
		t.Fatalf("partial after ~ rename = (%+v, %v), want clean drv-partial", gotPartial, err)
	}

	// 3. Hydrated file with can_trash=false must NOT enter Outcome A (would enqueue doomed 403 trash on expiry).
	noTrash := seedRemoteNode(t, ctx, st, RootNodeID, "drv-notrash", "notrash.txt", "text/plain", 4, 1000, false, true, false, false)
	if err := blobs.WriteChunk(ctx, noTrash.NodeID, 0, []byte("keep")); err != nil {
		t.Fatalf("WriteChunk noTrash: %v", err)
	}
	res3, err := blobs.RenameLocal(ctx, RenameLocalRequest{
		OldParentID: RootNodeID, OldName: "notrash.txt", NewParentID: RootNodeID, NewName: "notrash.txt~", NowNano: 4000,
	})
	if err != nil {
		t.Fatalf("RenameLocal noTrash -> ~: %v", err)
	}
	if res3.StashedForReattach != nil {
		t.Fatalf("can_trash=false file must not enter Outcome A: %+v", res3.StashedForReattach)
	}
	gotNoTrash, err := st.GetNode(ctx, noTrash.NodeID)
	if err != nil || gotNoTrash.DriveID == nil || *gotNoTrash.DriveID != "drv-notrash" || gotNoTrash.Dirty {
		t.Fatalf("noTrash after ~ rename = (%+v, %v), want clean drv-notrash", gotNoTrash, err)
	}
}

func TestINV_FUSE_04_OutcomeBOversizedCleanBlobMimeAndDstMovePreserved(t *testing.T) {
	ctx, st, blobs := setupRenameTestEnv(t)

	folder := seedRemoteNode(t, ctx, st, RootNodeID, "drv-dir", "Work", "application/vnd.google-apps.folder", 0, 1000, true, true, true, false)
	dst := seedRemoteNode(t, ctx, st, folder.NodeID, "drv-dst", "target.pdf", "application/pdf", 6, 1000, false, true, true, false)
	if _, err := blobs.RenameLocal(ctx, RenameLocalRequest{
		OldParentID: folder.NodeID, OldName: "target.pdf", NewParentID: RootNodeID, NewName: "target.pdf", NowNano: 1500,
	}); err != nil {
		t.Fatalf("move target.pdf -> root: %v", err)
	}

	src := seedRemoteNode(t, ctx, st, RootNodeID, "drv-src", "src.bin", "text/plain", 5, 1000, false, true, true, false)
	if err := blobs.WriteChunk(ctx, src.NodeID, 0, []byte("hello")); err != nil {
		t.Fatalf("WriteChunk src: %v", err)
	}
	srcBlobPath, err := blobs.blobPath(src.NodeID)
	if err != nil {
		t.Fatalf("blobPath src: %v", err)
	}
	if err := os.WriteFile(srcBlobPath, []byte("helloEXTRA"), 0o600); err != nil {
		t.Fatalf("write oversized blob: %v", err)
	}

	res, err := blobs.RenameLocal(ctx, RenameLocalRequest{
		OldParentID: RootNodeID, OldName: "src.bin", NewParentID: RootNodeID, NewName: "target.pdf", NowNano: 2000,
	})
	if err != nil {
		t.Fatalf("RenameLocal overwrite dst: %v", err)
	}
	if !res.QueuedContentUpload || !res.QueuedUpload {
		t.Fatalf("expected QueuedContentUpload & QueuedUpload, got %+v", res)
	}
	if res.SurvivingNode.NodeID != src.NodeID || res.SurvivingNode.NodeID == dst.NodeID {
		t.Fatalf("unexpected surviving node: %+v", res.SurvivingNode)
	}
	if res.SurvivingNode.MimeType != "application/pdf" || res.SurvivingNode.Size != 5 {
		t.Fatalf("surviving node metadata = (mime=%q size=%d), want application/pdf and 5", res.SurvivingNode.MimeType, res.SurvivingNode.Size)
	}
	sz, _, exists, sErr := blobs.StatLocalBlob(src.NodeID)
	if sErr != nil || !exists || sz != 5 {
		t.Fatalf("trimmed blob stat = (sz=%d exists=%v err=%v), want sz=5", sz, exists, sErr)
	}

	ops, err := st.ListPendingUploadOps(ctx)
	if err != nil {
		t.Fatalf("ListPendingUploadOps: %v", err)
	}
	var sawMove, sawUpdate, sawTrash bool
	var updateOp UploadOp
	for _, op := range ops {
		switch op.OpType {
		case UploadOpMove:
			if op.NodeID != nil && *op.NodeID == src.NodeID {
				sawMove = true
			}
		case UploadOpUpdate:
			if op.NodeID != nil && *op.NodeID == src.NodeID {
				sawUpdate = true
				updateOp = op
			}
		case UploadOpTrash:
			if op.TargetDriveID != nil && *op.TargetDriveID == "drv-src" {
				sawTrash = true
			}
		}
	}
	if !sawMove || !sawUpdate || !sawTrash {
		t.Fatalf("ops after Outcome B = %+v, want move(src), update(src), trash(drv-src)", ops)
	}
	f, _, snapErr := blobs.OpenLocalBlobForUpload(ctx, src.NodeID, updateOp.OpID, updateOp.OpGeneration)
	if snapErr != nil {
		t.Fatalf("OpenLocalBlobForUpload after oversized blob trim failed: %v", snapErr)
	}
	_ = f.Close()

	// Zero-byte clean hydrated file with stale non-empty blob also truncates cleanly to 0 on Outcome B.
	_ = seedRemoteNode(t, ctx, st, RootNodeID, "drv-dst0", "empty.txt", "text/plain", 3, 1000, false, true, true, false)
	src0 := seedRemoteNode(t, ctx, st, RootNodeID, "drv-src0", "zero.txt", "text/plain", 0, 1000, false, true, true, false)
	zeroBlobPath, err := blobs.blobPath(src0.NodeID)
	if err != nil {
		t.Fatalf("blobPath src0: %v", err)
	}
	if err := os.WriteFile(zeroBlobPath, []byte("stale-nonzero"), 0o600); err != nil {
		t.Fatalf("write stale blob for zero-byte src0: %v", err)
	}
	if _, err := blobs.RenameLocal(ctx, RenameLocalRequest{
		OldParentID: RootNodeID, OldName: "zero.txt", NewParentID: RootNodeID, NewName: "empty.txt", NowNano: 3000,
	}); err != nil {
		t.Fatalf("RenameLocal zero-byte overwrite: %v", err)
	}
	if sz0, _, _, _ := blobs.StatLocalBlob(src0.NodeID); sz0 != 0 {
		t.Fatalf("zero-byte src0 blob size = %d, want 0", sz0)
	}
}

func TestINV_FUSE_04_OutcomeAReattachPreservesPendingMove(t *testing.T) {
	ctx, st, blobs := setupRenameTestEnv(t)
	dir := seedRemoteNode(t, ctx, st, RootNodeID, "drv-dir", "Folder", "application/vnd.google-apps.folder", 0, 1000, true, true, true, false)
	f := seedRemoteNode(t, ctx, st, dir.NodeID, "drv-mv", "note.txt", "text/plain", 4, 1000, false, true, true, false)
	if err := blobs.WriteChunk(ctx, f.NodeID, 0, []byte("note")); err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}
	if _, err := blobs.RenameLocal(ctx, RenameLocalRequest{
		OldParentID: dir.NodeID, OldName: "note.txt", NewParentID: RootNodeID, NewName: "note.txt", NowNano: 1500,
	}); err != nil {
		t.Fatalf("RenameLocal move: %v", err)
	}
	res, err := blobs.RenameLocal(ctx, RenameLocalRequest{
		OldParentID: RootNodeID, OldName: "note.txt", NewParentID: RootNodeID, NewName: "note.txt~", NowNano: 2000,
	})
	if err != nil || res.StashedForReattach == nil || res.StashedForReattach.PendingMetaOpType != UploadOpMove {
		t.Fatalf("Outcome A stash = (%+v, %v), want PendingMetaOpType=move", res, err)
	}

	reattached, err := st.CreateLocalNodeWithReattach(ctx, RootNodeID, "note.txt", 2500, *res.StashedForReattach)
	if err != nil {
		t.Fatalf("CreateLocalNodeWithReattach: %v", err)
	}
	ops, err := st.ListPendingUploadOps(ctx)
	if err != nil {
		t.Fatalf("ListPendingUploadOps: %v", err)
	}
	foundMove := false
	for _, op := range ops {
		if op.OpType == UploadOpMove && op.NodeID != nil && *op.NodeID == reattached.NodeID {
			foundMove = true
		}
	}
	if !foundMove {
		t.Fatalf("expected restored UploadOpMove on reattached node %d, ops=%+v", reattached.NodeID, ops)
	}
}

func TestTrashOrDeleteLocalChild_NestedTrashedSubdirAndTrashSubtreeDescendantCanTrash(t *testing.T) {
	ctx, st, blobs := setupRenameTestEnv(t)

	outer, err := st.CreateLocalNode(ctx, RootNodeID, "LocalOuter", true, 1000, false)
	if err != nil {
		t.Fatalf("CreateLocalNode outer: %v", err)
	}
	inner, err := st.CreateLocalNode(ctx, outer.NodeID, "Inner", true, 1000, false)
	if err != nil {
		t.Fatalf("CreateLocalNode inner: %v", err)
	}
	kid, err := st.CreateLocalNode(ctx, inner.NodeID, "leaf.txt", false, 1000, false)
	if err != nil {
		t.Fatalf("CreateLocalNode leaf: %v", err)
	}
	_ = kid
	// Seed a Drive-backed child under inner (now trashed via TrashSubtree) + direct trashed Drive child under outer.
	if _, err := blobs.TrashSubtree(ctx, outer.NodeID, "Inner"); err != nil {
		t.Fatalf("TrashSubtree(Inner): %v", err)
	}
	driveTombstone := seedRemoteNode(t, ctx, st, outer.NodeID, "drv-tombstone", "gone.txt", "text/plain", 4, 1000, false, true, true, false)
	if _, err := blobs.TrashOrDeleteLocalChild(ctx, outer.NodeID, "gone.txt", false); err != nil {
		t.Fatalf("trash gone.txt: %v", err)
	}

	// rmdir on LocalOuter must not fail with FK constraint or delete Drive-backed trashed tombstone.
	if _, err := blobs.TrashOrDeleteLocalChild(ctx, RootNodeID, "LocalOuter", true); err != nil {
		t.Fatalf("rmdir LocalOuter failed: %v", err)
	}
	gotTombstone, err := st.GetNode(ctx, driveTombstone.NodeID)
	if err != nil || !gotTombstone.Trashed || gotTombstone.DriveID == nil || *gotTombstone.DriveID != "drv-tombstone" {
		t.Fatalf("Drive tombstone after outer rmdir = (%+v, %v), want preserved trashed row", gotTombstone, err)
	}

	// TrashSubtree on a local-only folder containing a can_trash=false Drive descendant must fail atomically with ErrPermission.
	parentDir, err := st.CreateLocalNode(ctx, RootNodeID, "ProtectDir", true, 1000, false)
	if err != nil {
		t.Fatalf("CreateLocalNode ProtectDir: %v", err)
	}
	protected := seedRemoteNode(t, ctx, st, parentDir.NodeID, "drv-protected", "locked.txt", "text/plain", 4, 1000, false, true, false, false)
	_, err = blobs.TrashSubtree(ctx, RootNodeID, "ProtectDir")
	if !errors.Is(err, ErrPermission) {
		t.Fatalf("TrashSubtree with can_trash=false descendant = %v, want ErrPermission", err)
	}
	gotParent, err := st.GetNode(ctx, parentDir.NodeID)
	if err != nil || gotParent.Trashed {
		t.Fatalf("ProtectDir mutated on rejected TrashSubtree: (%+v, %v)", gotParent, err)
	}
	gotProtected, err := st.GetNode(ctx, protected.NodeID)
	if err != nil || gotProtected.Trashed {
		t.Fatalf("protected descendant mutated on rejected TrashSubtree: (%+v, %v)", gotProtected, err)
	}
}

func TestRenameLocal_InFlightMoveNotCoalescedAndLocalDirGenerationAndConflictFallback(t *testing.T) {
	ctx, st, blobs := setupRenameTestEnv(t)

	dirA := seedRemoteNode(t, ctx, st, RootNodeID, "drv-dirA", "DirA", "application/vnd.google-apps.folder", 0, 1000, true, true, true, false)
	dirB := seedRemoteNode(t, ctx, st, RootNodeID, "drv-dirB", "DirB", "application/vnd.google-apps.folder", 0, 1000, true, true, true, false)
	mvFile := seedRemoteNode(t, ctx, st, dirA.NodeID, "drv-mvfile", "a.txt", "text/plain", 4, 1000, false, true, true, false)

	// 1. Move A -> B queues op1; while op1 is marked in-flight, B -> A must queue distinct op2 rather than coalescing.
	if _, err := blobs.RenameLocal(ctx, RenameLocalRequest{
		OldParentID: dirA.NodeID, OldName: "a.txt", NewParentID: dirB.NodeID, NewName: "a.txt", NowNano: 1000,
	}); err != nil {
		t.Fatalf("move A->B: %v", err)
	}
	opsBefore, err := st.ListPendingUploadOps(ctx)
	if err != nil || len(opsBefore) != 1 || opsBefore[0].OpType != UploadOpMove {
		t.Fatalf("ops before in-flight move = (%+v, %v)", opsBefore, err)
	}
	endInFlight := st.BeginInFlightUploadOp(opsBefore[0].OpID)
	if _, err := blobs.RenameLocal(ctx, RenameLocalRequest{
		OldParentID: dirB.NodeID, OldName: "a.txt", NewParentID: dirA.NodeID, NewName: "a.txt", NowNano: 2000,
	}); err != nil {
		endInFlight()
		t.Fatalf("move B->A during in-flight: %v", err)
	}
	endInFlight()

	opsAfter, err := st.ListPendingUploadOps(ctx)
	if err != nil || len(opsAfter) != 2 {
		t.Fatalf("expected 2 ordered move ops after A->B (in-flight) -> B->A, got (%+v, %v)", opsAfter, err)
	}
	if opsAfter[0].OpID != opsBefore[0].OpID || opsAfter[1].OpType != UploadOpMove || opsAfter[1].NodeID == nil || *opsAfter[1].NodeID != mvFile.NodeID {
		t.Fatalf("unexpected move ops order: %+v", opsAfter)
	}

	// 2. Local-only dir rename bumps generation and supersedes an in-flight CreateFolder via ApplyUploadCreateResult.
	localDir, err := st.CreateLocalNode(ctx, RootNodeID, "DraftDir", true, 1000, true)
	if err != nil {
		t.Fatalf("CreateLocalNode DraftDir: %v", err)
	}
	var createOpID int64
	opsDraft, _ := st.ListPendingUploadOps(ctx)
	for _, op := range opsDraft {
		if op.OpType == UploadOpCreate && op.NodeID != nil && *op.NodeID == localDir.NodeID {
			createOpID = op.OpID
		}
	}
	if createOpID == 0 {
		t.Fatal("expected initial Create op for DraftDir")
	}
	endDirCreate := st.BeginInFlightUploadOp(createOpID)
	resDir, err := blobs.RenameLocal(ctx, RenameLocalRequest{
		OldParentID: RootNodeID, OldName: "DraftDir", NewParentID: RootNodeID, NewName: "FinalDir", NowNano: 3000,
	})
	endDirCreate()
	if err != nil || resDir.SurvivingNode.Generation != localDir.Generation+1 {
		t.Fatalf("local dir rename result = (%+v, %v), want generation=%d", resDir, err, localDir.Generation+1)
	}
	superseded, err := st.ApplyUploadCreateResult(ctx, localDir.NodeID, createOpID, 1, "drv-stray-dir", "", "", "", 0, 1000, 0, 1000, true)
	if err != nil || !superseded {
		t.Fatalf("ApplyUploadCreateResult after dir rename = (superseded=%v, err=%v), want true,nil", superseded, err)
	}
	opsDirPost, _ := st.ListPendingUploadOps(ctx)
	var sawStrayTrash, sawResetCreate bool
	for _, op := range opsDirPost {
		if op.OpType == UploadOpTrash && op.TargetDriveID != nil && *op.TargetDriveID == "drv-stray-dir" {
			sawStrayTrash = true
		}
		if op.OpType == UploadOpCreate && op.NodeID != nil && *op.NodeID == localDir.NodeID && op.OpGeneration == resDir.SurvivingNode.Generation {
			sawResetCreate = true
		}
	}
	if !sawStrayTrash || !sawResetCreate {
		t.Fatalf("expected stray dir trash and reset create(gen=%d), got %+v", resDir.SurvivingNode.Generation, opsDirPost)
	}

	// 2b. Non-in-flight local dir rename during backoff clears persisted pregenerated_id and trashes it.
	pregenDir, err := st.CreateLocalNode(ctx, RootNodeID, "PregenDir", true, 1000, true)
	if err != nil {
		t.Fatalf("CreateLocalNode PregenDir: %v", err)
	}
	var pregenCreateID int64
	opsPregenPre, _ := st.ListPendingUploadOps(ctx)
	for _, op := range opsPregenPre {
		if op.OpType == UploadOpCreate && op.NodeID != nil && *op.NodeID == pregenDir.NodeID {
			pregenCreateID = op.OpID
		}
	}
	if pregenCreateID == 0 {
		t.Fatal("expected initial Create op for PregenDir")
	}
	if err := st.UpdateUploadPayloadJSON(ctx, pregenCreateID, `{"pregenerated_id":"drv-pregen-stale"}`); err != nil {
		t.Fatalf("UpdateUploadPayloadJSON PregenDir: %v", err)
	}
	resPregen, err := blobs.RenameLocal(ctx, RenameLocalRequest{
		OldParentID: RootNodeID, OldName: "PregenDir", NewParentID: RootNodeID, NewName: "RenamedPregenDir", NowNano: 3500,
	})
	if err != nil {
		t.Fatalf("RenameLocal PregenDir: %v", err)
	}
	opsPregenPost, _ := st.ListPendingUploadOps(ctx)
	var sawPregenTrash, sawClearedCreate bool
	for _, op := range opsPregenPost {
		if op.OpType == UploadOpTrash && op.TargetDriveID != nil && *op.TargetDriveID == "drv-pregen-stale" {
			sawPregenTrash = true
		}
		if op.OpID == pregenCreateID && op.OpGeneration == resPregen.SurvivingNode.Generation && op.PayloadJSON == "{}" {
			sawClearedCreate = true
		}
	}
	if !sawPregenTrash || !sawClearedCreate {
		t.Fatalf("expected detached trash for drv-pregen-stale and cleared payload on op %d (gen=%d), got %+v", pregenCreateID, resPregen.SurvivingNode.Generation, opsPregenPost)
	}

	// 3. ApplyDirOverwriteConflict falls back to RootNodeID when orig parent folder was removed.
	goneParent, err := st.CreateLocalNode(ctx, RootNodeID, "GoneParent", true, 1000, false)
	if err != nil {
		t.Fatalf("CreateLocalNode GoneParent: %v", err)
	}
	srcOver := seedRemoteNode(t, ctx, st, goneParent.NodeID, "drv-over-src", "S", "application/vnd.google-apps.folder", 0, 1000, true, true, true, false)
	dstOver := seedRemoteNode(t, ctx, st, goneParent.NodeID, "drv-over-dst", "Target", "application/vnd.google-apps.folder", 0, 1000, true, true, true, false)
	if _, err := blobs.RenameLocal(ctx, RenameLocalRequest{
		OldParentID: goneParent.NodeID, OldName: "S", NewParentID: goneParent.NodeID, NewName: "Target", NowNano: 4000,
	}); err != nil {
		t.Fatalf("RenameLocal S->Target: %v", err)
	}
	if _, err := blobs.TrashOrDeleteLocalChild(ctx, goneParent.NodeID, "Target", true); err != nil {
		t.Fatalf("remove moved S: %v", err)
	}
	if _, err := blobs.TrashOrDeleteLocalChild(ctx, RootNodeID, "GoneParent", true); err != nil {
		t.Fatalf("remove GoneParent: %v", err)
	}
	var conflictTrashID int64
	opsConflict, _ := st.ListPendingUploadOps(ctx)
	for _, op := range opsConflict {
		if op.OpType == UploadOpTrash && op.TargetDriveID != nil && *op.TargetDriveID == "drv-over-dst" && op.PayloadJSON != "{}" {
			var p dirOverwriteTrashPayload
			if jErr := json.Unmarshal([]byte(op.PayloadJSON), &p); jErr == nil && p.CheckEmpty {
				conflictTrashID = op.OpID
			}
		}
	}
	if conflictTrashID == 0 {
		t.Fatal("expected dir overwrite check_empty trash op")
	}
	restoredID, err := st.ApplyDirOverwriteConflict(ctx, conflictTrashID, srcOver.NodeID, goneParent.NodeID, "Target", "Target (conflict)", dstOver, nil)
	if err != nil {
		t.Fatalf("ApplyDirOverwriteConflict fallback failed: %v", err)
	}
	restoredNode, err := st.GetNode(ctx, restoredID)
	if err != nil || restoredNode.ParentID == nil || *restoredNode.ParentID != RootNodeID || restoredNode.Trashed {
		t.Fatalf("restored node after parent deletion = (%+v, %v), want active under RootNodeID", restoredNode, err)
	}
}

func TestApplyUploadConflictResult_OutcomeAAndOpenHandleOutcomeBNoRequeue(t *testing.T) {
	ctx, st, blobs := setupRenameTestEnv(t)

	// 1. Outcome A: in-flight conflict upload finishes after target.txt -> target.txt~ clears drive_id and deletes op1.
	target := seedRemoteNode(t, ctx, st, RootNodeID, "drv-conflict-a", "target.txt", "text/plain", 4, 1000, false, true, true, false)
	if err := blobs.WriteChunk(ctx, target.NodeID, 0, []byte("base")); err != nil {
		t.Fatalf("WriteChunk target: %v", err)
	}
	if _, _, err := blobs.WriteLocalAt(ctx, target.NodeID, []byte("edit"), 0, 1500); err != nil {
		t.Fatalf("WriteLocalAt target: %v", err)
	}
	opA, err := st.EnqueueOrCoalesceContentUpload(ctx, target.NodeID, 0)
	if err != nil {
		t.Fatalf("EnqueueOrCoalesceContentUpload target: %v", err)
	}
	targetPre, err := st.GetNode(ctx, target.NodeID)
	if err != nil {
		t.Fatalf("GetNode targetPre: %v", err)
	}

	endA := st.BeginInFlightUploadOp(opA)
	if _, err := blobs.RenameLocal(ctx, RenameLocalRequest{
		OldParentID: RootNodeID, OldName: "target.txt", NewParentID: RootNodeID, NewName: "target.txt~", NowNano: 2000,
	}); err != nil {
		endA()
		t.Fatalf("RenameLocal Outcome A: %v", err)
	}
	endA()

	supersededA, err := blobs.ApplyUploadConflictResult(
		ctx, target.NodeID, opA, targetPre.Generation,
		RemoteFileMeta{ID: "drv-conflict-a", Name: "target.txt"},
		RemoteFileMeta{ID: "drv-orphan-conflict-a", Name: "target (conflict).txt"},
		"target (conflict).txt", 2000,
	)
	if err != nil || !supersededA {
		t.Fatalf("ApplyUploadConflictResult after Outcome A = (%v, %v), want (true, nil)", supersededA, err)
	}
	opsA, err := st.ListPendingUploadOps(ctx)
	if err != nil {
		t.Fatalf("ListPendingUploadOps A: %v", err)
	}
	var sawOrphanTrashA bool
	for _, op := range opsA {
		if op.NodeID != nil && *op.NodeID == target.NodeID && (op.OpType == UploadOpUpdate || op.OpType == UploadOpCreate) {
			t.Fatalf("unexpected re-queued content op after Outcome A conflict supersede: %+v", op)
		}
		if op.OpType == UploadOpTrash && op.TargetDriveID != nil && *op.TargetDriveID == "drv-orphan-conflict-a" {
			sawOrphanTrashA = true
		}
	}
	if !sawOrphanTrashA {
		t.Fatalf("expected detached trash op for drv-orphan-conflict-a, got %+v", opsA)
	}

	// Drain Outcome A queued ops so Outcome B assertions stay isolated.
	for _, op := range opsA {
		if err := st.CompleteUploadOp(ctx, op.OpID); err != nil {
			t.Fatalf("CompleteUploadOp drain A: %v", err)
		}
	}

	// 2. Open-handle Outcome B: src overwrites dst with SrcOpenWriteHandles=true (switches drive_id to drv-conflict-b-dst and omits new Update op).
	src := seedRemoteNode(t, ctx, st, RootNodeID, "drv-conflict-b-src", "src.txt", "text/plain", 4, 1000, false, true, true, false)
	_ = seedRemoteNode(t, ctx, st, RootNodeID, "drv-conflict-b-dst", "dst.txt", "text/plain", 4, 1000, false, true, true, false)
	if err := blobs.WriteChunk(ctx, src.NodeID, 0, []byte("base")); err != nil {
		t.Fatalf("WriteChunk src: %v", err)
	}
	if _, _, err := blobs.WriteLocalAt(ctx, src.NodeID, []byte("next"), 0, 2500); err != nil {
		t.Fatalf("WriteLocalAt src: %v", err)
	}
	opB, err := st.EnqueueOrCoalesceContentUpload(ctx, src.NodeID, 0)
	if err != nil {
		t.Fatalf("EnqueueOrCoalesceContentUpload src: %v", err)
	}
	srcPre, err := st.GetNode(ctx, src.NodeID)
	if err != nil {
		t.Fatalf("GetNode srcPre: %v", err)
	}

	endB := st.BeginInFlightUploadOp(opB)
	if _, err := blobs.RenameLocal(ctx, RenameLocalRequest{
		OldParentID: RootNodeID, OldName: "src.txt", NewParentID: RootNodeID, NewName: "dst.txt",
		NowNano: 3000, SrcOpenWriteHandles: true,
	}); err != nil {
		endB()
		t.Fatalf("RenameLocal Outcome B open handle: %v", err)
	}
	endB()

	supersededB, err := blobs.ApplyUploadConflictResult(
		ctx, src.NodeID, opB, srcPre.Generation,
		RemoteFileMeta{ID: "drv-conflict-b-src", Name: "src.txt"},
		RemoteFileMeta{ID: "drv-orphan-conflict-b", Name: "src (conflict).txt"},
		"src (conflict).txt", 3000,
	)
	if err != nil || !supersededB {
		t.Fatalf("ApplyUploadConflictResult after open-handle Outcome B = (%v, %v), want (true, nil)", supersededB, err)
	}
	opsB, err := st.ListPendingUploadOps(ctx)
	if err != nil {
		t.Fatalf("ListPendingUploadOps B: %v", err)
	}
	var sawOrphanTrashB bool
	for _, op := range opsB {
		if op.NodeID != nil && *op.NodeID == src.NodeID && (op.OpType == UploadOpUpdate || op.OpType == UploadOpCreate) {
			t.Fatalf("unexpected re-queued content op after open-handle Outcome B conflict supersede: %+v", op)
		}
		if op.OpType == UploadOpTrash && op.TargetDriveID != nil && *op.TargetDriveID == "drv-orphan-conflict-b" {
			sawOrphanTrashB = true
		}
	}
	if !sawOrphanTrashB {
		t.Fatalf("expected detached trash op for drv-orphan-conflict-b, got %+v", opsB)
	}
}

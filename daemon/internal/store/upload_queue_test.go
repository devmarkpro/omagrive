package store

import (
	"context"
	"errors"
	"testing"
	"time"
)

func seedQueueTestFolderAndFile(t *testing.T, st *Store, ctx context.Context, name string, size int64) Node {
	t.Helper()
	n, err := st.CreateLocalNode(ctx, RootNodeID, name, false, 1000, false)
	if err != nil {
		t.Fatalf("CreateLocalNode(%q): %v", name, err)
	}
	if size > 0 {
		if _, err := st.writer.ExecContext(ctx, `UPDATE nodes SET size = ? WHERE node_id = ?`, size, n.NodeID); err != nil {
			t.Fatalf("seed size: %v", err)
		}
		n.Size = size
	}
	return n
}

func mustGetNode(t *testing.T, st *Store, ctx context.Context, nodeID int64) Node {
	t.Helper()
	n, err := getNodeWith(ctx, st.writer, nodeID)
	if err != nil {
		t.Fatalf("getNodeWith(%d): %v", nodeID, err)
	}
	return n
}

func assertPendingCount(t *testing.T, st *Store, ctx context.Context, want int) {
	t.Helper()
	got, err := st.CountPendingUploads(ctx)
	if err != nil {
		t.Fatalf("CountPendingUploads: %v", err)
	}
	if got != want {
		t.Fatalf("CountPendingUploads = %d, want %d", got, want)
	}
}

func TestCreateLocalNodeAndUpdateMTime(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	folder, err := st.CreateLocalNode(ctx, RootNodeID, "docs", true, 5000, true)
	if err != nil {
		t.Fatalf("CreateLocalNode folder: %v", err)
	}
	if !folder.IsDir || folder.Dirty || folder.Generation != 1 || !folder.CanEdit || !folder.CanDownload || !folder.CanTrash {
		t.Fatalf("unexpected folder attrs: %+v", folder)
	}
	assertPendingCount(t, st, ctx, 1)

	if _, err := st.CreateLocalNode(ctx, RootNodeID, "docs", false, 6000, false); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("duplicate CreateLocalNode err = %v, want ErrAlreadyExists", err)
	}

	roParent, err := st.UpsertNode(ctx, Node{
		ParentID:  intPtr(RootNodeID),
		DriveID:   strPtr("ro-dir"),
		DriveName: "readonly",
		IsDir:     true,
		CanEdit:   false,
	})
	if err != nil {
		t.Fatalf("UpsertNode roParent: %v", err)
	}
	if _, err := st.CreateLocalNode(ctx, roParent.NodeID, "x.txt", false, 10, false); !errors.Is(err, ErrPermission) {
		t.Fatalf("ro parent err = %v, want ErrPermission", err)
	}

	fileNode := seedQueueTestFolderAndFile(t, st, ctx, "note.txt", 12)
	if _, err := st.CreateLocalNode(ctx, fileNode.NodeID, "child", false, 10, false); !errors.Is(err, ErrNotDir) {
		t.Fatalf("non-dir parent err = %v, want ErrNotDir", err)
	}

	// Dirty local-only file should update mtime without queueing utimens.
	if _, err := st.UpdateNodeMTime(ctx, fileNode.NodeID, 9000, true); err != nil {
		t.Fatalf("UpdateNodeMTime dirty: %v", err)
	}
	assertPendingCount(t, st, ctx, 1)

	cleanNode, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("drv-clean"),
		DriveName:   "clean.txt",
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
		MTime:       100,
	})
	if err != nil {
		t.Fatalf("UpsertNode cleanNode: %v", err)
	}
	updatedClean, err := st.UpdateNodeMTime(ctx, cleanNode.NodeID, 2000, true)
	if err != nil {
		t.Fatalf("UpdateNodeMTime clean: %v", err)
	}
	if updatedClean.MTime != 2000 {
		t.Fatalf("MTime = %d, want 2000", updatedClean.MTime)
	}
	assertPendingCount(t, st, ctx, 2)

	// Second UpdateNodeMTime updates existing utimens op rather than adding duplicates.
	if _, err := st.UpdateNodeMTime(ctx, cleanNode.NodeID, 3000, true); err != nil {
		t.Fatalf("UpdateNodeMTime second: %v", err)
	}
	assertPendingCount(t, st, ctx, 2)

	stub, err := st.UpsertNode(ctx, Node{
		ParentID:        intPtr(RootNodeID),
		DriveID:         strPtr("drv-stub"),
		DriveName:       "doc.gdoc",
		IsWorkspaceStub: true,
		CanEdit:         true,
	})
	if err != nil {
		t.Fatalf("UpsertNode stub: %v", err)
	}
	if _, err := st.UpdateNodeMTime(ctx, stub.NodeID, 4000, true); !errors.Is(err, ErrPermission) {
		t.Fatalf("stub UpdateNodeMTime err = %v, want ErrPermission", err)
	}
}

func TestUploadQueueCoalesceAndParentOrdering(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	if _, err := st.EnqueueUploadOp(ctx, UploadOp{OpType: "bogus"}); err == nil {
		t.Fatal("expected error for invalid op type")
	}

	parentDir, err := st.CreateLocalNode(ctx, RootNodeID, "sub", true, 1000, true)
	if err != nil {
		t.Fatalf("CreateLocalNode parentDir: %v", err)
	}
	childFile, err := st.CreateLocalNode(ctx, parentDir.NodeID, "child.txt", false, 1100, false)
	if err != nil {
		t.Fatalf("CreateLocalNode childFile: %v", err)
	}

	op1, err := st.EnqueueOrCoalesceContentUpload(ctx, childFile.NodeID, 0)
	if err != nil {
		t.Fatalf("EnqueueOrCoalesceContentUpload op1: %v", err)
	}
	if err := st.UpdateUploadResumableURI(ctx, op1, "https://www.googleapis.com/upload/drive/v3/files?upload_id=u1"); err != nil {
		t.Fatalf("UpdateUploadResumableURI: %v", err)
	}
	if err := st.UpdateUploadPayloadJSON(ctx, op1, `{"conflict_id":"c1","conflict_gen":1}`); err != nil {
		t.Fatalf("UpdateUploadPayloadJSON: %v", err)
	}

	// Same generation coalesces and keeps resumable URI and payload_json.
	op2, err := st.EnqueueOrCoalesceContentUpload(ctx, childFile.NodeID, 0)
	if err != nil {
		t.Fatalf("EnqueueOrCoalesceContentUpload op2: %v", err)
	}
	pending, err := st.ListPendingUploadOps(ctx)
	if err != nil {
		t.Fatalf("ListPendingUploadOps: %v", err)
	}
	if len(pending) != 2 {
		t.Fatalf("pending len = %d, want 2", len(pending))
	}
	if pending[1].OpID != op2 || pending[1].ResumableURI == "" || pending[1].PayloadJSON != `{"conflict_id":"c1","conflict_gen":1}` {
		t.Fatalf("expected preserved resumable URI and payload_json on same generation, got %+v", pending[1])
	}

	// Bump generation and coalesce -> resumable URI and payload_json must be cleared.
	if _, err := st.writer.ExecContext(ctx, `UPDATE nodes SET generation = generation + 1 WHERE node_id = ?`, childFile.NodeID); err != nil {
		t.Fatalf("bump gen: %v", err)
	}
	op3, err := st.EnqueueOrCoalesceContentUpload(ctx, childFile.NodeID, 0)
	if err != nil {
		t.Fatalf("EnqueueOrCoalesceContentUpload op3: %v", err)
	}

	// Ready ops should only contain parentDir create (child is blocked until parent has drive_id).
	nowNano := time.Now().Add(time.Minute).UnixNano()
	ready, err := st.ListReadyUploadOps(ctx, nowNano, 10)
	if err != nil {
		t.Fatalf("ListReadyUploadOps: %v", err)
	}
	if len(ready) != 1 || ready[0].NodeID == nil || *ready[0].NodeID != parentDir.NodeID {
		t.Fatalf("ready ops = %+v, want only parentDir %d", ready, parentDir.NodeID)
	}

	// Complete parent folder creation -> child becomes ready with cleared resumable URI and payload_json.
	superseded, err := st.ApplyUploadCreateResult(ctx, parentDir.NodeID, ready[0].OpID, parentDir.Generation, "drv-parent", "", "", "https://drive.google.com/parent", 0, 1000, 0, 1000, true)
	if err != nil || superseded {
		t.Fatalf("ApplyUploadCreateResult parent: superseded=%v err=%v", superseded, err)
	}
	ready, err = st.ListReadyUploadOps(ctx, nowNano, 10)
	if err != nil {
		t.Fatalf("ListReadyUploadOps after parent: %v", err)
	}
	if len(ready) != 1 || ready[0].OpID != op3 || ready[0].ResumableURI != "" || ready[0].PayloadJSON != "{}" || ready[0].OpType != UploadOpCreate {
		t.Fatalf("ready child = %+v, want op3 with cleared resumable URI and payload_json", ready)
	}
}

func TestApplyUploadResultsAndSupersede(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	// Case 1: Normal file create sets chunks and clears dirty.
	f1 := seedQueueTestFolderAndFile(t, st, ctx, "f1.bin", 5*1024*1024)
	op1, err := st.EnqueueOrCoalesceContentUpload(ctx, f1.NodeID, 0)
	if err != nil {
		t.Fatalf("enqueue f1: %v", err)
	}
	superseded, err := st.ApplyUploadCreateResult(ctx, f1.NodeID, op1, f1.Generation, "drv-f1", "rev1", "md5f1", "https://drive.google.com/f1", 5*1024*1024, 2222, 5*1024*1024, f1.MTime, false)
	if err != nil || superseded {
		t.Fatalf("ApplyUploadCreateResult f1: superseded=%v err=%v", superseded, err)
	}
	gotF1 := mustGetNode(t, st, ctx, f1.NodeID)
	if gotF1.Dirty || gotF1.DriveID == nil || *gotF1.DriveID != "drv-f1" || gotF1.RemoteRevisionID != "rev1" {
		t.Fatalf("unexpected f1 after create: %+v", gotF1)
	}
	var chunkCount, chunkBytes int64
	if err := st.writer.QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(SUM(byte_len),0) FROM chunks WHERE node_id = ?`, f1.NodeID).Scan(&chunkCount, &chunkBytes); err != nil {
		t.Fatalf("query chunks f1: %v", err)
	}
	if chunkCount != 2 || chunkBytes != 5*1024*1024 {
		t.Fatalf("chunks after create: count=%d bytes=%d, want 2 and %d", chunkCount, chunkBytes, 5*1024*1024)
	}
	assertPendingCount(t, st, ctx, 0)

	// Case 2: Update flow + stale generation update leaves dirty=1 and keeps/ensures retry op.
	if _, err := st.writer.ExecContext(ctx, `UPDATE nodes SET dirty = 1, generation = generation + 1, size = 4096 WHERE node_id = ?`, f1.NodeID); err != nil {
		t.Fatalf("dirty f1: %v", err)
	}
	upOp, err := st.EnqueueOrCoalesceContentUpload(ctx, f1.NodeID, 0)
	if err != nil {
		t.Fatalf("enqueue update: %v", err)
	}
	if err := st.UpdateUploadResumableURI(ctx, upOp, "https://www.googleapis.com/upload/drive/v3/files/drv-f1?upload_id=abc"); err != nil {
		t.Fatalf("set resumable URI: %v", err)
	}
	if err := st.UpdateUploadPayloadJSON(ctx, upOp, `{"conflict_id":"stale-c","conflict_gen":2}`); err != nil {
		t.Fatalf("set stale conflict payload: %v", err)
	}
	// Concurrent local write increments generation while upload was in flight.
	if _, err := st.writer.ExecContext(ctx, `UPDATE nodes SET generation = generation + 1 WHERE node_id = ?`, f1.NodeID); err != nil {
		t.Fatalf("concurrent gen bump: %v", err)
	}
	stale, err := st.ApplyUploadUpdateResult(ctx, f1.NodeID, upOp, 2, "drv-f1", "rev2", "md5rev2", 4096, 3333, 4096, 2222)
	if err != nil || !stale {
		t.Fatalf("ApplyUploadUpdateResult stale=%v err=%v, want stale=true", stale, err)
	}
	gotF1 = mustGetNode(t, st, ctx, f1.NodeID)
	if !gotF1.Dirty || gotF1.Generation != 3 || gotF1.BaseRevisionID != "rev2" || gotF1.BaseMD5 != "md5rev2" || gotF1.RemoteRevisionID != "rev2" || gotF1.RemoteMD5 != "md5rev2" || gotF1.RemoteChanged {
		t.Fatalf("f1 after stale update = %+v, want dirty=true gen=3 base/remote=rev2/md5rev2", gotF1)
	}
	pending, err := st.ListPendingUploadOps(ctx)
	if err != nil || len(pending) != 1 || pending[0].OpGeneration != 3 || pending[0].ResumableURI != "" || pending[0].PayloadJSON != "{}" {
		t.Fatalf("pending after stale update = %+v, want refreshed gen=3 op with cleared URI and payload_json", pending)
	}
	// Complete matching generation update.
	stale, err = st.ApplyUploadUpdateResult(ctx, f1.NodeID, pending[0].OpID, 3, "drv-f1", "rev3", "md5rev3", 1024, 4444, 1024, gotF1.MTime)
	if err != nil || stale {
		t.Fatalf("ApplyUploadUpdateResult matching: stale=%v err=%v", stale, err)
	}
	gotF1 = mustGetNode(t, st, ctx, f1.NodeID)
	if gotF1.Dirty || gotF1.RemoteRevisionID != "rev3" || gotF1.Size != 1024 {
		t.Fatalf("f1 after matching update = %+v", gotF1)
	}

	// Case 3: Superseded create with existing drive_id emits detached trash op without overwriting drive_id.
	f2 := seedQueueTestFolderAndFile(t, st, ctx, "f2.txt", 10)
	op2, err := st.EnqueueOrCoalesceContentUpload(ctx, f2.NodeID, 0)
	if err != nil {
		t.Fatalf("enqueue f2: %v", err)
	}
	if _, err := st.writer.ExecContext(ctx, `UPDATE nodes SET drive_id = 'existing-drv' WHERE node_id = ?`, f2.NodeID); err != nil {
		t.Fatalf("assign drive_id: %v", err)
	}
	superseded, err = st.ApplyUploadCreateResult(ctx, f2.NodeID, op2, f2.Generation, "orphan-created-id", "r", "m", "", 10, 5555, 10, f2.MTime, false)
	if err != nil || !superseded {
		t.Fatalf("ApplyUploadCreateResult superseded=%v err=%v", superseded, err)
	}
	gotF2 := mustGetNode(t, st, ctx, f2.NodeID)
	if gotF2.DriveID == nil || *gotF2.DriveID != "existing-drv" {
		t.Fatalf("existing drive_id overwritten: %+v", gotF2.DriveID)
	}
	pending, _ = st.ListPendingUploadOps(ctx)
	if len(pending) != 1 || pending[0].OpType != UploadOpTrash || pending[0].NodeID != nil || pending[0].TargetDriveID == nil || *pending[0].TargetDriveID != "orphan-created-id" {
		t.Fatalf("expected detached trash op for orphan create, got %+v", pending)
	}

	// Test retry/failure/cancel helpers.
	futureRetry := time.Now().Add(time.Hour).UnixNano()
	if err := st.RecordUploadFailure(ctx, pending[0].OpID, futureRetry, "boom"); err != nil {
		t.Fatalf("RecordUploadFailure: %v", err)
	}
	nextAt, hasNext, err := st.NextUploadRetryAt(ctx)
	if err != nil || !hasNext || nextAt != futureRetry {
		t.Fatalf("NextUploadRetryAt = (%d, %v, %v), want (%d, true)", nextAt, hasNext, err, futureRetry)
	}
	if err := st.ApplyUtimensResult(ctx, pending[0].OpID); err != nil {
		t.Fatalf("ApplyUtimensResult: %v", err)
	}
	assertPendingCount(t, st, ctx, 0)

	// CancelPendingUploadOpsForNode filtered vs all.
	opC1, _ := st.EnqueueUploadOp(ctx, UploadOp{OpType: UploadOpUtimens, NodeID: intPtr(f1.NodeID)})
	_, _ = st.EnqueueUploadOp(ctx, UploadOp{OpType: UploadOpRename, NodeID: intPtr(f1.NodeID)})
	cancelled, err := st.CancelPendingUploadOpsForNode(ctx, f1.NodeID, UploadOpUtimens)
	if err != nil || cancelled != 1 {
		t.Fatalf("CancelPendingUploadOpsForNode filtered = (%d, %v), want 1", cancelled, err)
	}
	_ = opC1
	cancelledAll, err := st.CancelPendingUploadOpsForNode(ctx, f1.NodeID)
	if err != nil || cancelledAll != 1 {
		t.Fatalf("CancelPendingUploadOpsForNode all = (%d, %v), want 1", cancelledAll, err)
	}
}

func TestUploadQueueReviewEdgeCases(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	// 1. Create generation mismatch when drive_id is still NULL preserves/resets 'create' AND trashes stray createdDriveID.
	genFile := seedQueueTestFolderAndFile(t, st, ctx, "gen-create.txt", 16)
	cOp, err := st.EnqueueOrCoalesceContentUpload(ctx, genFile.NodeID, 0)
	if err != nil {
		t.Fatalf("enqueue genFile: %v", err)
	}
	if _, err := st.writer.ExecContext(ctx, `UPDATE nodes SET generation = generation + 1 WHERE node_id = ?`, genFile.NodeID); err != nil {
		t.Fatalf("bump gen: %v", err)
	}
	superseded, err := st.ApplyUploadCreateResult(ctx, genFile.NodeID, cOp, 1, "stray-id", "r", "m", "", 16, 2000, 16, genFile.MTime, false)
	if err != nil || !superseded {
		t.Fatalf("gen-mismatch ApplyUploadCreateResult = (%v, %v)", superseded, err)
	}
	ops, _ := st.ListPendingUploadOps(ctx)
	if len(ops) != 2 || ops[0].OpType != UploadOpCreate || ops[0].OpGeneration != 2 || ops[1].OpType != UploadOpTrash || *ops[1].TargetDriveID != "stray-id" {
		t.Fatalf("expected preserved create@gen2 + detached trash, got %+v", ops)
	}
	_ = st.CompleteUploadOp(ctx, ops[0].OpID)
	_ = st.CompleteUploadOp(ctx, ops[1].OpID)

	// 2. Concurrent utimens during in-flight create preserves local mtime, queues 'utimens', and mismatched meta.Size clears chunks.
	mFile := seedQueueTestFolderAndFile(t, st, ctx, "utime-create.txt", 32)
	mOp, err := st.EnqueueOrCoalesceContentUpload(ctx, mFile.NodeID, 0)
	if err != nil {
		t.Fatalf("enqueue mFile: %v", err)
	}
	if _, err := st.UpdateNodeMTime(ctx, mFile.NodeID, 7777, true); err != nil {
		t.Fatalf("UpdateNodeMTime in flight: %v", err)
	}
	superseded, err = st.ApplyUploadCreateResult(ctx, mFile.NodeID, mOp, mFile.Generation, "drv-ut", "rev", "md5", "", 64, 9999, 32, mFile.MTime, false)
	if err != nil || superseded {
		t.Fatalf("in-flight utimens create = (%v, %v)", superseded, err)
	}
	gotM := mustGetNode(t, st, ctx, mFile.NodeID)
	if gotM.MTime != 7777 {
		t.Fatalf("in-flight utimens overwritten: MTime=%d, want 7777", gotM.MTime)
	}
	var mChunks int
	if err := st.writer.QueryRowContext(ctx, `SELECT COUNT(*) FROM chunks WHERE node_id = ?`, mFile.NodeID).Scan(&mChunks); err != nil || mChunks != 0 {
		t.Fatalf("expected 0 chunks on meta.Size mismatch, got %d (%v)", mChunks, err)
	}
	pendingUt, _ := st.ListPendingUploadOps(ctx)
	if len(pendingUt) != 1 || pendingUt[0].OpType != UploadOpUtimens || pendingUt[0].PayloadJSON != `{"mtime":7777}` {
		t.Fatalf("expected queued utimens op with local mtime, got %+v", pendingUt)
	}
	_ = st.CompleteUploadOp(ctx, pendingUt[0].OpID)

	// 3. ListReadyUploadOps and NextUploadRetryAt yield child 'create' when local parent folder is trashed.
	trashedDir, err := st.CreateLocalNode(ctx, RootNodeID, "dead-dir", true, 100, false)
	if err != nil {
		t.Fatalf("CreateLocalNode dead-dir: %v", err)
	}
	orphanChild, err := st.CreateLocalNode(ctx, trashedDir.NodeID, "orphan.txt", false, 110, false)
	if err != nil {
		t.Fatalf("CreateLocalNode orphan: %v", err)
	}
	orphanOp, _ := st.EnqueueOrCoalesceContentUpload(ctx, orphanChild.NodeID, 0)
	if _, err := st.writer.ExecContext(ctx, `UPDATE nodes SET trashed = 1 WHERE node_id = ?`, trashedDir.NodeID); err != nil {
		t.Fatalf("trash parent: %v", err)
	}
	ready, err := st.ListReadyUploadOps(ctx, time.Now().Add(time.Minute).UnixNano(), 10)
	if err != nil || len(ready) != 1 || ready[0].OpID != orphanOp {
		t.Fatalf("ListReadyUploadOps with trashed parent = (%+v, %v), want op %d", ready, err, orphanOp)
	}
	if _, hasNext, err := st.NextUploadRetryAt(ctx); err != nil || !hasNext {
		t.Fatalf("NextUploadRetryAt with trashed parent = (%v, %v)", hasNext, err)
	}
}

func TestUpdateNodeMTimeClearsInFlightUtimensPayload(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	f := seedQueueTestFolderAndFile(t, st, ctx, "utimens-coalesce.txt", 16)
	opID, err := st.EnqueueOrCoalesceContentUpload(ctx, f.NodeID, 0)
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	if _, err := st.UpdateNodeMTime(ctx, f.NodeID, 7777, true); err != nil {
		t.Fatalf("in-flight UpdateNodeMTime(T1): %v", err)
	}
	if _, err := st.ApplyUploadCreateResult(ctx, f.NodeID, opID, f.Generation, "drv-ut-clear", "rev1", "md5", "", 16, 2000, 16, f.MTime, false); err != nil {
		t.Fatalf("ApplyUploadCreateResult: %v", err)
	}

	if updated, err := st.UpdateNodeMTime(ctx, f.NodeID, 8888, true); err != nil || updated.MTime != 8888 {
		t.Fatalf("subsequent UpdateNodeMTime(T2) = (%+v, %v)", updated, err)
	}
	ops, err := st.ListPendingUploadOps(ctx)
	if err != nil || len(ops) != 1 || ops[0].OpType != UploadOpUtimens || ops[0].PayloadJSON != `{"mtime":8888}` {
		t.Fatalf("expected replaced utimens with T2 payload, got %+v (err=%v)", ops, err)
	}
	prevOpID := ops[0].OpID
	if _, err := st.UpdateNodeMTime(ctx, f.NodeID, 9999, true); err != nil {
		t.Fatalf("third UpdateNodeMTime(T3): %v", err)
	}
	ops2, err := st.ListPendingUploadOps(ctx)
	if err != nil || len(ops2) != 1 || ops2[0].OpID == prevOpID || ops2[0].PayloadJSON != `{"mtime":9999}` {
		t.Fatalf("expected new op_id on utimens replacement, got %+v (prev=%d, err=%v)", ops2, prevOpID, err)
	}
	// Completing old prevOpID must leave T3 intact.
	if err := st.ApplyUtimensResult(ctx, prevOpID); err != nil {
		t.Fatalf("ApplyUtimensResult(prevOpID): %v", err)
	}
	opsAfter, _ := st.ListPendingUploadOps(ctx)
	if len(opsAfter) != 1 || opsAfter[0].OpID != ops2[0].OpID {
		t.Fatalf("stale ApplyUtimensResult deleted newer op: %+v", opsAfter)
	}
}

func TestUpdateUploadPayloadJSONAndReconcileDirtyUploadQueue(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	// 1. UpdateUploadPayloadJSON persists payload and rejects missing ops.
	dirNode, err := st.CreateLocalNode(ctx, RootNodeID, "pregen-dir", true, 100, true)
	if err != nil {
		t.Fatalf("CreateLocalNode dir: %v", err)
	}
	dirOps, _ := st.ListPendingUploadOps(ctx)
	if len(dirOps) != 1 {
		t.Fatalf("expected 1 dir create op, got %+v", dirOps)
	}
	if err := st.UpdateUploadPayloadJSON(ctx, dirOps[0].OpID, `{"pregenerated_id":"drv-gen-1"}`); err != nil {
		t.Fatalf("UpdateUploadPayloadJSON: %v", err)
	}
	if err := st.UpdateUploadPayloadJSON(ctx, 999999, `{}`); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing op UpdateUploadPayloadJSON err = %v, want ErrNotFound", err)
	}
	updatedDirOps, _ := st.ListPendingUploadOps(ctx)
	if updatedDirOps[0].PayloadJSON != `{"pregenerated_id":"drv-gen-1"}` {
		t.Fatalf("unexpected PayloadJSON: %q", updatedDirOps[0].PayloadJSON)
	}
	_ = st.CompleteUploadOp(ctx, dirOps[0].OpID)

	// 2. ReconcileDirtyUploadQueue recovers dirty files without create/update ops.
	localDirty := seedQueueTestFolderAndFile(t, st, ctx, "dirty-local.bin", 12)
	existingDriveDirty, err := st.UpsertNode(ctx, Node{
		ParentID: intPtr(RootNodeID), DriveID: strPtr("drv-dirty"), DriveName: "dirty-drive.bin", CanEdit: true, CanDownload: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode existingDriveDirty: %v", err)
	}
	if _, err := st.writer.ExecContext(ctx, `UPDATE nodes SET dirty = 1, generation = 3 WHERE node_id = ?`, existingDriveDirty.NodeID); err != nil {
		t.Fatalf("mark existingDriveDirty dirty: %v", err)
	}
	alreadyQueued := seedQueueTestFolderAndFile(t, st, ctx, "already-queued.bin", 4)
	if _, err := st.EnqueueOrCoalesceContentUpload(ctx, alreadyQueued.NodeID, 0); err != nil {
		t.Fatalf("enqueue alreadyQueued: %v", err)
	}

	recovered, err := st.ReconcileDirtyUploadQueue(ctx)
	if err != nil || recovered != 2 {
		t.Fatalf("ReconcileDirtyUploadQueue = (%d, %v), want 2", recovered, err)
	}
	pending, _ := st.ListPendingUploadOps(ctx)
	if len(pending) != 3 {
		t.Fatalf("expected 3 pending ops after recovery, got %+v", pending)
	}
	gotTypes := make(map[int64]string)
	for _, op := range pending {
		if op.NodeID != nil {
			gotTypes[*op.NodeID] = op.OpType
		}
	}
	if gotTypes[localDirty.NodeID] != UploadOpCreate || gotTypes[existingDriveDirty.NodeID] != UploadOpUpdate {
		t.Fatalf("unexpected recovered op types: %+v", gotTypes)
	}
	_ = dirNode
}

func TestResolveAndCommitEpochZeroAndNegativeMTime(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	// 1. UpdateNodeMTime cleanly queues explicit mtime payload for 0 and negative timestamps.
	cleanZero, err := st.UpsertNode(ctx, Node{
		ParentID: intPtr(RootNodeID), DriveID: strPtr("drv-ut-zero"), DriveName: "ut-zero.txt",
		Size: 10, MTime: 5000, CanEdit: true, CanDownload: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}
	if _, err := st.UpdateNodeMTime(ctx, cleanZero.NodeID, 0, true); err != nil {
		t.Fatalf("UpdateNodeMTime(0): %v", err)
	}
	ops, err := st.ListPendingUploadOps(ctx)
	if err != nil || len(ops) != 1 || ops[0].PayloadJSON != `{"mtime":0}` {
		t.Fatalf("utimens(0) ops = %+v err=%v", ops, err)
	}
	_ = st.CompleteUploadOp(ctx, ops[0].OpID)

	// 2. Concurrent change to 0 during create when op started at 1000 queues utimens {"mtime":0}.
	cFile := seedQueueTestFolderAndFile(t, st, ctx, "create-epoch0.txt", 8)
	cOp, err := st.EnqueueOrCoalesceContentUpload(ctx, cFile.NodeID, 0)
	if err != nil {
		t.Fatalf("Enqueue create: %v", err)
	}
	if _, err := st.UpdateNodeMTime(ctx, cFile.NodeID, 0, true); err != nil {
		t.Fatalf("UpdateNodeMTime(create -> 0): %v", err)
	}
	if sup, err := st.ApplyUploadCreateResult(ctx, cFile.NodeID, cOp, cFile.Generation, "drv-c-zero", "r1", "m1", "", 8, 9000, 8, cFile.MTime, false); err != nil || sup {
		t.Fatalf("ApplyUploadCreateResult = (%v, %v)", sup, err)
	}
	gotC := mustGetNode(t, st, ctx, cFile.NodeID)
	if gotC.MTime != 0 {
		t.Fatalf("create node MTime = %d, want 0", gotC.MTime)
	}
	ops, _ = st.ListPendingUploadOps(ctx)
	if len(ops) != 1 || ops[0].OpType != UploadOpUtimens || ops[0].PayloadJSON != `{"mtime":0}` {
		t.Fatalf("post-create utimens(0) ops = %+v", ops)
	}
	_ = st.CompleteUploadOp(ctx, ops[0].OpID)

	// 3. Concurrent change from initial opMTime=0 to negative -5s during update preserves -5s and queues utimens.
	if _, err := st.writer.ExecContext(ctx, `UPDATE nodes SET dirty = 1, generation = generation + 1, mtime = 0 WHERE node_id = ?`, cFile.NodeID); err != nil {
		t.Fatalf("mark dirty with mtime=0: %v", err)
	}
	dirtyZero := mustGetNode(t, st, ctx, cFile.NodeID)
	uOp, err := st.EnqueueOrCoalesceContentUpload(ctx, dirtyZero.NodeID, 0)
	if err != nil {
		t.Fatalf("Enqueue update: %v", err)
	}
	const negMTime = int64(-5_000_000_000)
	if _, err := st.UpdateNodeMTime(ctx, dirtyZero.NodeID, negMTime, true); err != nil {
		t.Fatalf("UpdateNodeMTime(update -> -5s): %v", err)
	}
	if stale, err := st.ApplyUploadUpdateResult(ctx, dirtyZero.NodeID, uOp, dirtyZero.Generation, *dirtyZero.DriveID, "r2", "m2", 8, 9000, 8, dirtyZero.MTime); err != nil || stale {
		t.Fatalf("ApplyUploadUpdateResult = (%v, %v)", stale, err)
	}
	gotU := mustGetNode(t, st, ctx, dirtyZero.NodeID)
	if gotU.MTime != negMTime {
		t.Fatalf("update node MTime = %d, want %d", gotU.MTime, negMTime)
	}
	ops, _ = st.ListPendingUploadOps(ctx)
	if len(ops) != 1 || ops[0].OpType != UploadOpUtimens || ops[0].PayloadJSON != `{"mtime":-5000000000}` {
		t.Fatalf("post-update utimens(-5s) ops = %+v", ops)
	}
}

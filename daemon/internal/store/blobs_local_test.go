package store

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func seedCleanDriveFileNode(t *testing.T, st *Store, ctx context.Context, name string, size int64) Node {
	t.Helper()
	n, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("drv-" + name),
		DriveName:   name,
		Size:        size,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
		MTime:       1000,
	})
	if err != nil {
		t.Fatalf("UpsertNode(%q): %v", name, err)
	}
	return n
}

func TestLocalBlobCreateWriteTruncateReadAndStat(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)

	// Create local file + empty dirty blob.
	localFile, err := st.CreateLocalNode(ctx, RootNodeID, "draft.txt", false, 5000, false)
	if err != nil {
		t.Fatalf("CreateLocalNode: %v", err)
	}
	if err := bs.CreateEmptyDirtyBlob(ctx, localFile.NodeID); err != nil {
		t.Fatalf("CreateEmptyDirtyBlob: %v", err)
	}
	sz, mtime, exists, err := bs.StatLocalBlob(localFile.NodeID)
	if err != nil || !exists || sz != 0 || mtime != 5000 {
		t.Fatalf("StatLocalBlob initial = (%d, %d, %v, %v), want (0, 5000, true, nil)", sz, mtime, exists, err)
	}

	// Write at offset leaves zero hole + updates size/mtime/generation.
	n, updated, err := bs.WriteLocalAt(ctx, localFile.NodeID, []byte("world"), 6, 7000)
	if err != nil || n != 5 {
		t.Fatalf("WriteLocalAt = (%d, %+v, %v)", n, updated, err)
	}
	if updated.Size != 11 || updated.MTime != 7000 || !updated.Dirty || updated.Generation != 2 {
		t.Fatalf("updated after write = %+v", updated)
	}

	// Overwrite prefix without shrinking file size.
	if _, updated, err = bs.WriteLocalAt(ctx, localFile.NodeID, []byte("hello"), 0, 8000); err != nil {
		t.Fatalf("WriteLocalAt prefix: %v", err)
	}
	if updated.Size != 11 {
		t.Fatalf("size after prefix write = %d, want 11", updated.Size)
	}

	buf := make([]byte, 16)
	readN, err := bs.ReadLocalDirtyAt(ctx, localFile.NodeID, buf, 0)
	if !errors.Is(err, io.EOF) || readN != 11 {
		t.Fatalf("ReadLocalDirtyAt = (%d, %v), want (11, io.EOF)", readN, err)
	}
	want := []byte("hello\x00world")
	if !bytes.Equal(buf[:readN], want) {
		t.Fatalf("ReadLocalDirtyAt bytes = %q, want %q", buf[:readN], want)
	}

	if err := bs.SetLocalBlobMTime(ctx, localFile.NodeID, 9500); err != nil {
		t.Fatalf("SetLocalBlobMTime: %v", err)
	}
	if err := bs.SyncLocalBlob(ctx, localFile.NodeID); err != nil {
		t.Fatalf("SyncLocalBlob: %v", err)
	}
	sz, mtime, exists, err = bs.StatLocalBlob(localFile.NodeID)
	if err != nil || !exists || sz != 11 || mtime != 9500 {
		t.Fatalf("StatLocalBlob after mtime = (%d, %d, %v, %v)", sz, mtime, exists, err)
	}

	uploadOpID, err := st.EnqueueOrCoalesceContentUpload(ctx, localFile.NodeID, 0)
	if err != nil {
		t.Fatalf("EnqueueOrCoalesceContentUpload: %v", err)
	}
	f, uploadSize, err := bs.OpenLocalBlobForUpload(ctx, localFile.NodeID, uploadOpID, updated.Generation)
	if err != nil {
		t.Fatalf("OpenLocalBlobForUpload: %v", err)
	}
	if uploadSize != 11 {
		_ = f.Close()
		t.Fatalf("uploadSize = %d, want 11", uploadSize)
	}
	uploadedBytes, err := io.ReadAll(f)
	_ = f.Close()
	if err != nil || !bytes.Equal(uploadedBytes, want) {
		t.Fatalf("uploaded bytes = (%q, %v), want %q", uploadedBytes, err, want)
	}
	if err := bs.RemoveUploadSnapshots(uploadOpID); err != nil {
		t.Fatalf("RemoveUploadSnapshots: %v", err)
	}

	// TruncateLocal non-zero on dirty file preserves prefix and extends with zeros.
	truncNode, err := bs.TruncateLocal(ctx, localFile.NodeID, 5, 9900)
	if err != nil {
		t.Fatalf("TruncateLocal shrink: %v", err)
	}
	if truncNode.Size != 5 || truncNode.MTime != 9900 {
		t.Fatalf("truncNode = %+v", truncNode)
	}
}

func TestLocalBlobHydrationGatesAndZeroTruncate(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)

	// Uncached clean non-empty Drive file rejects partial write and non-zero truncate.
	uncached := seedCleanDriveFileNode(t, st, ctx, "uncached.bin", 64)
	if _, _, err := bs.WriteLocalAt(ctx, uncached.NodeID, []byte("x"), 0, 1200); !errors.Is(err, ErrIncompleteHydration) {
		t.Fatalf("uncached WriteLocalAt err = %v, want ErrIncompleteHydration", err)
	}
	if _, err := bs.TruncateLocal(ctx, uncached.NodeID, 32, 1200); !errors.Is(err, ErrIncompleteHydration) {
		t.Fatalf("uncached shrink TruncateLocal err = %v, want ErrIncompleteHydration", err)
	}
	if _, err := bs.TruncateLocal(ctx, uncached.NodeID, 128, 1200); !errors.Is(err, ErrIncompleteHydration) {
		t.Fatalf("uncached extend TruncateLocal err = %v, want ErrIncompleteHydration", err)
	}

	// TruncateLocal(0) on uncached clean Drive file succeeds with zero downloads!
	zeroed, err := bs.TruncateLocal(ctx, uncached.NodeID, 0, 1300)
	if err != nil {
		t.Fatalf("TruncateLocal(0) uncached err = %v", err)
	}
	if !zeroed.Dirty || zeroed.Size != 0 || zeroed.Generation != uncached.Generation+1 {
		t.Fatalf("zeroed = %+v", zeroed)
	}

	// Clean 0-byte Drive file writes cleanly without needing hydration.
	zeroClean := seedCleanDriveFileNode(t, st, ctx, "empty.bin", 0)
	if _, written, err := bs.WriteLocalAt(ctx, zeroClean.NodeID, []byte("abc"), 0, 1400); err != nil || written.Size != 3 {
		t.Fatalf("zeroClean WriteLocalAt = (%+v, %v)", written, err)
	}

	// Clean hydrated file allows partial edit and invalidates chunks.
	hydrated := seedCleanDriveFileNode(t, st, ctx, "hydrated.bin", 8)
	if err := bs.WriteChunk(ctx, hydrated.NodeID, 0, []byte("01234567")); err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}
	if _, edited, err := bs.WriteLocalAt(ctx, hydrated.NodeID, []byte("XY"), 3, 1500); err != nil || !edited.Dirty {
		t.Fatalf("hydrated WriteLocalAt = (%+v, %v)", edited, err)
	}
	var chunkCnt int
	if err := st.writer.QueryRowContext(ctx, `SELECT COUNT(*) FROM chunks WHERE node_id = ?`, hydrated.NodeID).Scan(&chunkCnt); err != nil {
		t.Fatalf("count chunks: %v", err)
	}
	if chunkCnt != 0 {
		t.Fatalf("chunk count after edit = %d, want 0", chunkCnt)
	}
}

func TestLocalBlobSymlinkAndPermissionRejection(t *testing.T) {
	ctx := context.Background()
	st, bs, blobsDir := openTestBlobStore(t)

	// Symlink in blob directory must fail Stat/Write/Truncate/Open/SetMTime.
	fileNode := seedQueueTestFolderAndFile(t, st, ctx, "sym.txt", 0)
	blobPath, err := bs.blobPath(fileNode.NodeID)
	if err != nil {
		t.Fatalf("blobPath: %v", err)
	}
	target := filepath.Join(blobsDir, "victim")
	if err := os.WriteFile(target, []byte("keep"), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	if err := os.Symlink(target, blobPath); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	if _, _, _, err := bs.StatLocalBlob(fileNode.NodeID); !errors.Is(err, ErrBlobSymlink) {
		t.Fatalf("StatLocalBlob symlink err = %v, want ErrBlobSymlink", err)
	}
	if _, _, err := bs.WriteLocalAt(ctx, fileNode.NodeID, []byte("x"), 0, 100); !errors.Is(err, ErrBlobSymlink) {
		t.Fatalf("WriteLocalAt symlink err = %v, want ErrBlobSymlink", err)
	}
	if _, err := bs.TruncateLocal(ctx, fileNode.NodeID, 0, 100); !errors.Is(err, ErrBlobSymlink) {
		t.Fatalf("TruncateLocal symlink err = %v, want ErrBlobSymlink", err)
	}
	if err := bs.SetLocalBlobMTime(ctx, fileNode.NodeID, 200); !errors.Is(err, ErrBlobSymlink) {
		t.Fatalf("SetLocalBlobMTime symlink err = %v, want ErrBlobSymlink", err)
	}
	if _, _, err := bs.OpenLocalBlobForUpload(ctx, fileNode.NodeID, 1, fileNode.Generation); !errors.Is(err, ErrBlobSymlink) {
		t.Fatalf("OpenLocalBlobForUpload symlink err = %v, want ErrBlobSymlink", err)
	}

	// Read-only node & folder rejected.
	roFile, _ := st.UpsertNode(ctx, Node{
		ParentID:  intPtr(RootNodeID),
		DriveID:   strPtr("ro-file"),
		DriveName: "ro.txt",
		CanEdit:   false,
	})
	if err := bs.CreateEmptyDirtyBlob(ctx, roFile.NodeID); !errors.Is(err, ErrPermission) {
		t.Fatalf("CreateEmptyDirtyBlob ro err = %v, want ErrPermission", err)
	}
	dirNode, _ := st.CreateLocalNode(ctx, RootNodeID, "adir", true, 100, false)
	if err := bs.CreateEmptyDirtyBlob(ctx, dirNode.NodeID); !errors.Is(err, ErrIsDir) {
		t.Fatalf("CreateEmptyDirtyBlob dir err = %v, want ErrIsDir", err)
	}
}

func TestLocalBlobOverflowOversizedTrimAndStaleRead(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)

	nonZero := seedQueueTestFolderAndFile(t, st, ctx, "nz.bin", 10)
	if err := bs.CreateEmptyDirtyBlob(ctx, nonZero.NodeID); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("CreateEmptyDirtyBlob(Size=10) err = %v, want EINVAL", err)
	}

	if _, _, err := bs.WriteLocalAt(ctx, nonZero.NodeID, []byte("ab"), math.MaxInt64-1, 100); !errors.Is(err, syscall.EFBIG) {
		t.Fatalf("WriteLocalAt overflow err = %v, want EFBIG", err)
	}

	// Oversized stale blob on disk trims to newSize during WriteLocalAt.
	blobPath, err := bs.blobPath(nonZero.NodeID)
	if err != nil {
		t.Fatalf("blobPath: %v", err)
	}
	if err := os.WriteFile(blobPath, bytes.Repeat([]byte("Z"), 64), 0o600); err != nil {
		t.Fatalf("seed oversized blob: %v", err)
	}
	if _, updated, err := bs.WriteLocalAt(ctx, nonZero.NodeID, []byte("OK"), 0, 200); err != nil || updated.Size != 10 {
		t.Fatalf("WriteLocalAt oversized trim = (%+v, %v)", updated, err)
	}
	if sz, _, exists, err := bs.StatLocalBlob(nonZero.NodeID); err != nil || !exists || sz != 10 {
		t.Fatalf("expected oversized blob trimmed to 10, got (%d, %v, %v)", sz, exists, err)
	}

	cleanNode := seedCleanDriveFileNode(t, st, ctx, "clean-stale.bin", 8)
	if _, err := bs.ReadLocalDirtyAt(ctx, cleanNode.NodeID, make([]byte, 4), 0); !errors.Is(err, ErrStaleNodeVersion) {
		t.Fatalf("ReadLocalDirtyAt clean node err = %v, want ErrStaleNodeVersion", err)
	}
}

func TestLocalBlobUndoJournalPreExtendTrimSnapshotAndMTimeSync(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)

	// 1. Pre-extend trim after remote shrink (8 -> 4) prevents stale bytes leaking at [4..6).
	shrinkWrite := seedCleanDriveFileNode(t, st, ctx, "shrink-write.bin", 4)
	shrinkWritePath, _ := bs.blobPath(shrinkWrite.NodeID)
	if err := os.WriteFile(shrinkWritePath, []byte("ABCDZZZZ"), 0o600); err != nil {
		t.Fatalf("seed stale shrink-write blob: %v", err)
	}
	if _, err := st.writer.ExecContext(ctx, `INSERT INTO chunks (node_id, chunk_index, byte_len, last_accessed) VALUES (?, 0, 4, 1)`, shrinkWrite.NodeID); err != nil {
		t.Fatalf("seed chunk shrinkWrite: %v", err)
	}
	if _, _, err := bs.WriteLocalAt(ctx, shrinkWrite.NodeID, []byte("XY"), 6, 300); err != nil {
		t.Fatalf("WriteLocalAt post-shrink: %v", err)
	}
	gotSW, _ := os.ReadFile(shrinkWritePath)
	if !bytes.Equal(gotSW, []byte("ABCD\x00\x00XY")) {
		t.Fatalf("stale tail leaked after remote shrink + extend write: %q", gotSW)
	}

	shrinkTrunc := seedCleanDriveFileNode(t, st, ctx, "shrink-trunc.bin", 4)
	shrinkTruncPath, _ := bs.blobPath(shrinkTrunc.NodeID)
	if err := os.WriteFile(shrinkTruncPath, []byte("ABCDZZZZ"), 0o600); err != nil {
		t.Fatalf("seed stale shrink-trunc blob: %v", err)
	}
	if _, err := st.writer.ExecContext(ctx, `INSERT INTO chunks (node_id, chunk_index, byte_len, last_accessed) VALUES (?, 0, 4, 1)`, shrinkTrunc.NodeID); err != nil {
		t.Fatalf("seed chunk shrinkTrunc: %v", err)
	}
	if _, err := bs.TruncateLocal(ctx, shrinkTrunc.NodeID, 8, 300); err != nil {
		t.Fatalf("TruncateLocal extend post-shrink: %v", err)
	}
	gotST, _ := os.ReadFile(shrinkTruncPath)
	if !bytes.Equal(gotST, []byte("ABCD\x00\x00\x00\x00")) {
		t.Fatalf("stale tail leaked after remote shrink + TruncateLocal(8): %q", gotST)
	}

	// 2. Failed SQLite commit on TruncateLocal(12 -> 7) and WriteLocalAt restores previous 12-byte dirty blob.
	jNode, err := st.CreateLocalNode(ctx, RootNodeID, "journal.bin", false, 1000, false)
	if err != nil {
		t.Fatalf("CreateLocalNode journal.bin: %v", err)
	}
	if _, _, err := bs.WriteLocalAt(ctx, jNode.NodeID, []byte("0123456789AB"), 0, 5000); err != nil {
		t.Fatalf("seed 12B dirty blob: %v", err)
	}
	jBlobPath, _ := bs.blobPath(jNode.NodeID)
	bs.faultBeforeLocalBlobCommit = func(int64) error { return errors.New("injected sqlite fail") }
	if _, err := bs.TruncateLocal(ctx, jNode.NodeID, 7, 9000); err == nil {
		t.Fatal("expected TruncateLocal commit failure")
	}
	if _, _, err := bs.WriteLocalAt(ctx, jNode.NodeID, []byte("XXXXXX"), 2, 9500); err == nil {
		t.Fatal("expected WriteLocalAt commit failure")
	}
	bs.faultBeforeLocalBlobCommit = nil

	gotJ, _ := os.ReadFile(jBlobPath)
	szJ, mtJ, existsJ, errJ := bs.StatLocalBlob(jNode.NodeID)
	if errJ != nil || !existsJ || szJ != 12 || mtJ != 5000 || string(gotJ) != "0123456789AB" {
		t.Fatalf("undo rollback failed: data=%q stat=(%d,%d,%v,%v)", gotJ, szJ, mtJ, existsJ, errJ)
	}

	// 3. Startup Reconcile recovers committed 12-byte dirty blob from .undo journal after crash before DB commit.
	bs.faultCrashBeforeLocalCommit = func(int64) error { return errors.New("simulated SIGKILL") }
	if _, err := bs.TruncateLocal(ctx, jNode.NodeID, 5, 9999); err == nil {
		t.Fatal("expected simulated crash error")
	}
	bs.faultCrashBeforeLocalCommit = nil
	if crashedBytes, _ := os.ReadFile(jBlobPath); string(crashedBytes) != "01234" {
		t.Fatalf("expected truncated pre-recovery disk bytes '01234', got %q", crashedBytes)
	}
	if err := bs.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile after undo crash: %v", err)
	}
	recoveredBytes, _ := os.ReadFile(jBlobPath)
	szRec, mtRec, _, _ := bs.StatLocalBlob(jNode.NodeID)
	if szRec != 12 || mtRec != 5000 || string(recoveredBytes) != "0123456789AB" {
		t.Fatalf("Reconcile undo recovery failed: data=%q sz=%d mt=%d", recoveredBytes, szRec, mtRec)
	}
	if entries, _ := os.ReadDir(bs.journalsDir()); len(entries) != 0 {
		t.Fatalf("expected .journals clean after Reconcile, got %d entries", len(entries))
	}

	// 4. Immutable upload snapshot isolates gen from gen+1 and Reconcile purges stale snapshots.
	opID, err := st.EnqueueOrCoalesceContentUpload(ctx, jNode.NodeID, 0)
	if err != nil {
		t.Fatalf("EnqueueOrCoalesceContentUpload: %v", err)
	}
	if _, _, err := bs.OpenLocalBlobForUpload(ctx, jNode.NodeID, opID, 999); !errors.Is(err, ErrStaleNodeVersion) {
		t.Fatalf("expected ErrStaleNodeVersion on wrong gen, got %v", err)
	}
	snapF, snapSz, err := bs.OpenLocalBlobForUpload(ctx, jNode.NodeID, opID, 2)
	if err != nil || snapSz != 12 {
		t.Fatalf("OpenLocalBlobForUpload snapshot = (%d, %v)", snapSz, err)
	}
	// Mutate live blob to gen=3 while active snapshot stays open/reopenable at gen=2.
	if _, _, err := bs.WriteLocalAt(ctx, jNode.NodeID, []byte("NEW-CONTENT!"), 0, 6000); err != nil {
		_ = snapF.Close()
		t.Fatalf("WriteLocalAt gen+1: %v", err)
	}
	snapData, _ := io.ReadAll(snapF)
	_ = snapF.Close()
	if string(snapData) != "0123456789AB" {
		t.Fatalf("snapshot mutated after live write: got %q", snapData)
	}
	// Stale snapshot (opID still has op_generation=2 while gen is now 2? Actually check Reconcile removes snapshots with absent opID).
	_ = st.CompleteUploadOp(ctx, opID)
	if err := bs.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile stale snapshots: %v", err)
	}
	if entries, _ := os.ReadDir(bs.uploadSnapshotsDir()); len(entries) != 0 {
		t.Fatalf("expected stale upload snapshots purged, got %d", len(entries))
	}

	// 5. UpdateNodeMTimeSynced updates blob mtime + SQLite atomically and rolls back on DB failure.
	updatedMT, err := bs.UpdateNodeMTimeSynced(ctx, jNode.NodeID, 7777_000_000_000, false)
	if err != nil || updatedMT.MTime != 7777_000_000_000 {
		t.Fatalf("UpdateNodeMTimeSynced = (%+v, %v)", updatedMT, err)
	}
	_, diskMT, _, _ := bs.StatLocalBlob(jNode.NodeID)
	if diskMT != 7777_000_000_000 {
		t.Fatalf("disk blob mtime after UpdateNodeMTimeSynced = %d, want 7777000000000", diskMT)
	}
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := bs.UpdateNodeMTimeSynced(canceledCtx, jNode.NodeID, 8888_000_000_000, false); err == nil {
		t.Fatal("expected UpdateNodeMTimeSynced canceled ctx failure")
	}
	_, afterFailMT, _, _ := bs.StatLocalBlob(jNode.NodeID)
	if afterFailMT != 7777_000_000_000 {
		t.Fatalf("expected blob mtime preserved on failed UpdateNodeMTimeSynced, got %d", afterFailMT)
	}
}

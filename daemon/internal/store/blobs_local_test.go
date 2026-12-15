package store

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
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
	symOpID, err := st.EnqueueOrCoalesceContentUpload(ctx, fileNode.NodeID, 0)
	if err != nil {
		t.Fatalf("EnqueueOrCoalesceContentUpload symlink node: %v", err)
	}
	if _, _, err := bs.OpenLocalBlobForUpload(ctx, fileNode.NodeID, symOpID, fileNode.Generation); !errors.Is(err, ErrBlobSymlink) {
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

func TestLocalBlobZeroCopyTruncateJournalWALAndSnapshots(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	st, err := Open(filepath.Join(base, "index.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	bs, err := NewBlobStore(filepath.Join(base, "blobs"), st)
	if err != nil {
		t.Fatalf("NewBlobStore: %v", err)
	}

	// 1. Zero-copy TruncateLocal(0) uses rename-based undoModeSwapOrig, restores exact inode + epoch-0 mtime.
	zcNode, err := st.CreateLocalNode(ctx, RootNodeID, "zerocopy.bin", false, 1000, false)
	if err != nil {
		t.Fatalf("CreateLocalNode zerocopy: %v", err)
	}
	payload := bytes.Repeat([]byte("Z"), 64*1024)
	if _, _, err := bs.WriteLocalAt(ctx, zcNode.NodeID, payload, 0, 2000); err != nil {
		t.Fatalf("WriteLocalAt zerocopy: %v", err)
	}
	zcPath, _ := bs.blobPath(zcNode.NodeID)
	if err := setFileMTimeNoFollow(zcPath, 0); err != nil {
		t.Fatalf("set epoch-0 mtime: %v", err)
	}
	var origStat syscall.Stat_t
	if err := syscall.Lstat(zcPath, &origStat); err != nil {
		t.Fatalf("lstat orig: %v", err)
	}

	var copyBytes atomic.Bool
	bs.onUndoByteCopy = func(int64, int64) { copyBytes.Store(true) }
	bs.faultCrashBeforeLocalCommit = func(int64) error { return errors.New("crash after zero-copy truncate") }
	if _, err := bs.TruncateLocal(ctx, zcNode.NodeID, 0, 5000); err == nil {
		t.Fatal("expected simulated crash error on TruncateLocal(0)")
	}
	bs.faultCrashBeforeLocalCommit = nil
	if copyBytes.Load() {
		t.Fatal("TruncateLocal(0) copied file bytes instead of zero-copy swap")
	}
	if jInfo, sErr := os.Stat(bs.undoJournalPath(zcNode.NodeID)); sErr != nil || jInfo.Size() != undoJournalHeaderSize {
		t.Fatalf("zero-copy undo journal = (%v, %v), want %dB", jInfo, sErr, undoJournalHeaderSize)
	}
	if _, oErr := os.Stat(bs.undoOrigPath(zcNode.NodeID)); oErr != nil {
		t.Fatalf("expected zero-copy .orig backup preserved: %v", oErr)
	}
	if err := bs.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile zero-copy crash: %v", err)
	}
	var restoredStat syscall.Stat_t
	if err := syscall.Lstat(zcPath, &restoredStat); err != nil {
		t.Fatalf("lstat restored: %v", err)
	}
	_, mtAfterZC, _, _ := bs.StatLocalBlob(zcNode.NodeID)
	gotZC, _ := os.ReadFile(zcPath)
	if restoredStat.Ino != origStat.Ino || mtAfterZC != 0 || !bytes.Equal(gotZC, payload) {
		t.Fatalf("zero-copy rollback mismatch: ino=%d/%d mtime=%d len=%d", restoredStat.Ino, origStat.Ino, mtAfterZC, len(gotZC))
	}
	if _, err := bs.TruncateLocal(ctx, zcNode.NodeID, 0, 6000); err != nil || copyBytes.Load() {
		t.Fatalf("clean TruncateLocal(0) = %v copy=%v", err, copyBytes.Load())
	}
	bs.onUndoByteCopy = nil

	// 2. Failed rollback preserves journal before next write (O_EXCL safety).
	rbNode, err := st.CreateLocalNode(ctx, RootNodeID, "rollback.bin", false, 1000, false)
	if err != nil {
		t.Fatalf("CreateLocalNode rollback: %v", err)
	}
	if _, _, err := bs.WriteLocalAt(ctx, rbNode.NodeID, []byte("0123456789"), 0, 1000); err != nil {
		t.Fatalf("WriteLocalAt seed: %v", err)
	}
	rbPath, _ := bs.blobPath(rbNode.NodeID)
	t.Cleanup(func() {
		bs.SetReplayUndoErrForTest(nil)
		bs.SetOpenUndoJournalErrForTest(nil)
		bs.SetCheckpointWALErrForTest(nil)
	})
	bs.SetReplayUndoErrForTest(func(id int64) error {
		if id == rbNode.NodeID {
			return errors.New("injected undo replay failure")
		}
		return nil
	})
	bs.faultBeforeLocalBlobCommit = func(int64) error {
		return errors.New("db commit failed")
	}
	if _, _, err := bs.WriteLocalAt(ctx, rbNode.NodeID, []byte("XX"), 0, 2000); err == nil {
		t.Fatal("expected WriteLocalAt commit + rollback failure")
	}
	bs.faultBeforeLocalBlobCommit = nil
	if _, err := os.Stat(bs.undoJournalPath(rbNode.NodeID)); err != nil {
		t.Fatalf("expected failed rollback to preserve undo journal: %v", err)
	}
	if _, _, err := bs.WriteLocalAt(ctx, rbNode.NodeID, []byte("YY"), 0, 3000); err == nil {
		t.Fatal("expected next write to fail while unresolved journal replay fails")
	}
	bs.SetReplayUndoErrForTest(nil)
	if _, _, err := bs.WriteLocalAt(ctx, rbNode.NodeID, []byte("ABC"), 0, 4000); err != nil {
		t.Fatalf("WriteLocalAt after unblocking unresolved journal: %v", err)
	}
	if gotRB, _ := os.ReadFile(rbPath); string(gotRB) != "ABC3456789" {
		t.Fatalf("blob after unresolved journal repair + write = %q, want ABC3456789", gotRB)
	}

	// 3. WAL checkpoint busy keeps undoModeMTimeOnly journal, Reconcile replays crash or cleans after checkpoint, and trigger rolls back SQLite mtime failure.
	rTx, err := st.Reader().Begin()
	if err != nil {
		t.Fatalf("begin reader tx: %v", err)
	}
	var dummy int
	_ = rTx.QueryRow(`SELECT COUNT(*) FROM nodes`).Scan(&dummy)
	if _, err := bs.UpdateNodeMTimeSynced(ctx, rbNode.NodeID, 8888_000_000_000, false); err != nil {
		_ = rTx.Rollback()
		t.Fatalf("UpdateNodeMTimeSynced under busy WAL reader: %v", err)
	}
	if _, err := os.Stat(bs.undoJournalPath(rbNode.NodeID)); err != nil {
		_ = rTx.Rollback()
		t.Fatalf("expected journal kept while WAL checkpoint blocked: %v", err)
	}
	_ = rTx.Rollback()
	if err := bs.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile after WAL reader release: %v", err)
	}
	if _, err := os.Stat(bs.undoJournalPath(rbNode.NodeID)); !os.IsNotExist(err) {
		t.Fatalf("expected journal cleaned after WAL checkpoint, err=%v", err)
	}

	// Crash before mtime DB commit rolls back disk mtime on Reconcile.
	bs.faultCrashBeforeLocalCommit = func(int64) error { return errors.New("crash before mtime DB commit") }
	if _, err := bs.UpdateNodeMTimeSynced(ctx, rbNode.NodeID, 9999_000_000_000, false); err == nil {
		t.Fatal("expected mtime crash error")
	}
	bs.faultCrashBeforeLocalCommit = nil
	if err := bs.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile after mtime crash: %v", err)
	}
	if _, mt, _, _ := bs.StatLocalBlob(rbNode.NodeID); mt != 8888_000_000_000 {
		t.Fatalf("disk mtime after crash recovery = %d, want 8888000000000", mt)
	}

	// Fault-injected post-blob-sync SQLite failure on UpdateNodeMTimeSynced restores both disk and DB mtime.
	if _, err := st.Writer().ExecContext(ctx, `CREATE TRIGGER fail_mtime_upd BEFORE UPDATE ON nodes BEGIN SELECT RAISE(ABORT, 'sqlite mtime fail'); END`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}
	if _, err := bs.UpdateNodeMTimeSynced(ctx, rbNode.NodeID, 9500_000_000_000, false); err == nil {
		t.Fatal("expected SQLite trigger failure on UpdateNodeMTimeSynced")
	}
	if _, err := st.Writer().ExecContext(ctx, `DROP TRIGGER fail_mtime_upd`); err != nil {
		t.Fatalf("drop trigger: %v", err)
	}
	gotNodeMT, _ := st.GetNode(ctx, rbNode.NodeID)
	_, diskMTAfterTrig, _, _ := bs.StatLocalBlob(rbNode.NodeID)
	if gotNodeMT.MTime != 8888_000_000_000 || diskMTAfterTrig != 8888_000_000_000 {
		t.Fatalf("post-trigger mtime = (db=%d disk=%d), want 8888000000000", gotNodeMT.MTime, diskMTAfterTrig)
	}

	// 4. Reconcile preserves journal on non-format open I/O error and removes confirmed truncated journal.
	ioJPath := bs.undoJournalPath(rbNode.NodeID)
	if err := bs.writeUndoJournalLocked(ioJPath, nil, undoJournalHeader{
		Version: undoJournalVersion, Mode: undoModeMTimeOnly, HadBlob: true,
		NodeID: rbNode.NodeID, OrigGen: gotNodeMT.Generation, OrigMTime: 8888_000_000_000, TargetMTime: 8888_000_000_000,
	}); err != nil {
		t.Fatalf("seed io journal: %v", err)
	}
	bs.SetOpenUndoJournalErrForTest(func(jPath string) error {
		if jPath == ioJPath {
			return syscall.EIO
		}
		return nil
	})
	if err := bs.Reconcile(ctx); err == nil {
		t.Fatal("expected Reconcile error on unreadable journal")
	}
	if _, err := os.Lstat(ioJPath); err != nil {
		t.Fatalf("expected unreadable journal preserved on I/O error: %v", err)
	}
	bs.SetOpenUndoJournalErrForTest(nil)
	if err := os.WriteFile(filepath.Join(bs.journalsDir(), "99999.undo"), []byte("short"), 0o600); err != nil {
		t.Fatalf("write truncated journal: %v", err)
	}
	if err := bs.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile cleanup after clearing open journal fault: %v", err)
	}
	if entries, _ := os.ReadDir(bs.journalsDir()); len(entries) != 0 {
		t.Fatalf("expected .journals clean, got %d entries", len(entries))
	}

	// 5. Superseded snapshots: backed-off removed immediately, active open preserved until Close().
	op1, err := st.EnqueueOrCoalesceContentUpload(ctx, rbNode.NodeID, 0)
	if err != nil {
		t.Fatalf("enqueue op1: %v", err)
	}
	curRB, _ := st.GetNode(ctx, rbNode.NodeID)
	snap1, _, err := bs.OpenLocalBlobForUpload(ctx, rbNode.NodeID, op1, curRB.Generation)
	if err != nil {
		t.Fatalf("open snap1: %v", err)
	}
	_ = snap1.Close()
	snap1Path := bs.uploadSnapshotPath(op1, curRB.Generation)
	if _, err := os.Stat(snap1Path); err != nil {
		t.Fatalf("expected closed snap1 present before supersession: %v", err)
	}
	_, curRB2, err := bs.WriteLocalAt(ctx, rbNode.NodeID, []byte("NEXT-GEN-1"), 0, 5000)
	if err != nil {
		t.Fatalf("WriteLocalAt next gen: %v", err)
	}
	op2, err := st.EnqueueOrCoalesceContentUpload(ctx, rbNode.NodeID, 0)
	if err != nil {
		t.Fatalf("enqueue op2: %v", err)
	}
	if _, err := os.Stat(snap1Path); !os.IsNotExist(err) {
		t.Fatalf("expected closed superseded snap1 immediately removed, err=%v", err)
	}

	snap2, _, err := bs.OpenLocalBlobForUpload(ctx, rbNode.NodeID, op2, curRB2.Generation)
	if err != nil {
		t.Fatalf("open active snap2: %v", err)
	}
	snap2Path := bs.uploadSnapshotPath(op2, curRB2.Generation)
	if _, _, err := bs.WriteLocalAt(ctx, rbNode.NodeID, []byte("ACTIVE-G3!"), 0, 6000); err != nil {
		_ = snap2.Close()
		t.Fatalf("WriteLocalAt g3 while snap2 open: %v", err)
	}
	if _, err := st.EnqueueOrCoalesceContentUpload(ctx, rbNode.NodeID, 0); err != nil {
		_ = snap2.Close()
		t.Fatalf("enqueue op3 while snap2 open: %v", err)
	}
	if _, err := os.Stat(snap2Path); err != nil {
		_ = snap2.Close()
		t.Fatalf("expected open superseded snap2 retained until Close: %v", err)
	}
	snap2Bytes, _ := io.ReadAll(snap2)
	if string(snap2Bytes) != "NEXT-GEN-1" {
		_ = snap2.Close()
		t.Fatalf("active snap2 read = %q, want NEXT-GEN-1", snap2Bytes)
	}
	_ = snap2.Close()
	if _, err := os.Stat(snap2Path); !os.IsNotExist(err) {
		t.Fatalf("expected superseded snap2 unlinked immediately upon Close, err=%v", err)
	}
}

func TestOpenLocalBlobForUploadConcurrentWithReconcile(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	dir := t.TempDir()
	st, err := Open(filepath.Join(dir, "concurrent_reconcile.db"))
	if err != nil {
		t.Fatalf("Open db: %v", err)
	}
	defer func() { _ = st.Close() }()

	bs, err := NewBlobStore(filepath.Join(dir, "blobs"), st)
	if err != nil {
		t.Fatalf("NewBlobStore failed: %v", err)
	}

	node, err := st.CreateLocalNode(ctx, RootNodeID, "concurrent-snap.bin", false, 1000, false)
	if err != nil {
		t.Fatalf("CreateLocalNode: %v", err)
	}
	_, cur, err := bs.WriteLocalAt(ctx, node.NodeID, []byte("concurrent-upload-reconcile"), 0, 2000)
	if err != nil {
		t.Fatalf("WriteLocalAt: %v", err)
	}
	opID, err := st.EnqueueOrCoalesceContentUpload(ctx, node.NodeID, 0)
	if err != nil {
		t.Fatalf("EnqueueOrCoalesceContentUpload: %v", err)
	}

	const workers = 4
	const iters = 40
	errCh := make(chan error, workers*iters)
	var wg sync.WaitGroup

	for w := 0; w < workers; w++ {
		wg.Add(1)
		if w%2 == 0 {
			go func() {
				defer wg.Done()
				for i := 0; i < iters; i++ {
					snap, size, oErr := bs.OpenLocalBlobForUpload(ctx, node.NodeID, opID, cur.Generation)
					if oErr != nil {
						errCh <- oErr
						return
					}
					if size != cur.Size {
						_ = snap.Close()
						errCh <- errors.New("unexpected snapshot size")
						return
					}
					if cErr := snap.Close(); cErr != nil {
						errCh <- cErr
						return
					}
				}
			}()
		} else {
			go func() {
				defer wg.Done()
				for i := 0; i < iters; i++ {
					if rErr := bs.Reconcile(ctx); rErr != nil {
						errCh <- rErr
						return
					}
				}
			}()
		}
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(12 * time.Second):
		t.Fatal("deadlock detected running OpenLocalBlobForUpload concurrently with Reconcile")
	}
	close(errCh)
	for workerErr := range errCh {
		t.Fatalf("concurrent worker error: %v", workerErr)
	}
}

func assertZeroUploadSnapshots(t *testing.T, bs *BlobStore) {
	t.Helper()
	entries, err := os.ReadDir(bs.uploadSnapshotsDir())
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ReadDir upload snapshots: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected 0 files in .upload-snapshots/, got %d", len(entries))
	}
}

func TestOpenLocalBlobForUploadDeletedAndSupersededNoLeak(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)

	node, err := st.CreateLocalNode(ctx, RootNodeID, "noleak.bin", false, 1000, false)
	if err != nil {
		t.Fatalf("CreateLocalNode: %v", err)
	}
	_, cur, err := bs.WriteLocalAt(ctx, node.NodeID, []byte("snapshot-payload"), 0, 2000)
	if err != nil {
		t.Fatalf("WriteLocalAt: %v", err)
	}

	// 1. Deleted op returns ErrNotFound without creating any snapshot file.
	op1, err := st.EnqueueOrCoalesceContentUpload(ctx, node.NodeID, 0)
	if err != nil {
		t.Fatalf("enqueue op1: %v", err)
	}
	if err := st.CompleteUploadOp(ctx, op1); err != nil {
		t.Fatalf("CompleteUploadOp op1: %v", err)
	}
	if _, _, err := bs.OpenLocalBlobForUpload(ctx, node.NodeID, op1, cur.Generation); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted op OpenLocalBlobForUpload err = %v, want ErrNotFound", err)
	}
	assertZeroUploadSnapshots(t, bs)

	// 2. Superseded op_generation in upload_queue returns ErrStaleNodeVersion without creating any file.
	op2, err := st.EnqueueOrCoalesceContentUpload(ctx, node.NodeID, 0)
	if err != nil {
		t.Fatalf("enqueue op2: %v", err)
	}
	if _, err := st.writer.ExecContext(ctx, `UPDATE upload_queue SET op_generation = ? WHERE op_id = ?`, cur.Generation+1, op2); err != nil {
		t.Fatalf("bump op2 generation: %v", err)
	}
	if _, _, err := bs.OpenLocalBlobForUpload(ctx, node.NodeID, op2, cur.Generation); !errors.Is(err, ErrStaleNodeVersion) {
		t.Fatalf("superseded op OpenLocalBlobForUpload err = %v, want ErrStaleNodeVersion", err)
	}
	assertZeroUploadSnapshots(t, bs)

	// 3. Op deleted concurrently after publish and before post-acquire verification cleans up immediately.
	op3, err := st.EnqueueOrCoalesceContentUpload(ctx, node.NodeID, 0)
	if err != nil {
		t.Fatalf("enqueue op3: %v", err)
	}
	deletedMidOpen := false
	bs.onSyncDir = func(dir string) {
		if !deletedMidOpen && dir == bs.uploadSnapshotsDir() {
			deletedMidOpen = true
			_, _ = st.writer.ExecContext(ctx, `DELETE FROM upload_queue WHERE op_id = ?`, op3)
		}
	}
	t.Cleanup(func() { bs.onSyncDir = nil })
	if _, _, err := bs.OpenLocalBlobForUpload(ctx, node.NodeID, op3, cur.Generation); !errors.Is(err, ErrNotFound) {
		t.Fatalf("concurrently deleted op OpenLocalBlobForUpload err = %v, want ErrNotFound", err)
	}
	bs.onSyncDir = nil
	if !deletedMidOpen {
		t.Fatal("expected onSyncDir hook to trigger mid-publish deletion")
	}
	assertZeroUploadSnapshots(t, bs)
}

func TestSyncLocalBlobCompletesPendingWALJournalBarrier(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)
	t.Cleanup(func() { bs.SetCheckpointWALErrForTest(nil) })

	node, err := st.CreateLocalNode(ctx, RootNodeID, "fsync-barrier.bin", false, 1000, false)
	if err != nil {
		t.Fatalf("CreateLocalNode: %v", err)
	}
	if _, _, err := bs.WriteLocalAt(ctx, node.NodeID, bytes.Repeat([]byte("A"), 16*1024), 0, 2000); err != nil {
		t.Fatalf("WriteLocalAt: %v", err)
	}

	cpErr := errors.New("injected wal checkpoint failure")
	bs.SetCheckpointWALErrForTest(func() error { return cpErr })

	if _, err := bs.TruncateLocal(ctx, node.NodeID, 0, 3000); err != nil {
		t.Fatalf("TruncateLocal(0) with checkpoint fault: %v", err)
	}
	jPath := bs.undoJournalPath(node.NodeID)
	origPath := bs.undoOrigPath(node.NodeID)
	if _, err := os.Stat(jPath); err != nil {
		t.Fatalf("expected .undo journal retained after checkpoint fault: %v", err)
	}
	if _, err := os.Stat(origPath); err != nil {
		t.Fatalf("expected .orig backup retained after checkpoint fault: %v", err)
	}

	// SyncLocalBlob must fail and keep .undo/.orig intact while WAL checkpoint barrier fails.
	if err := bs.SyncLocalBlob(ctx, node.NodeID); !errors.Is(err, cpErr) {
		t.Fatalf("SyncLocalBlob during checkpoint fault err = %v, want %v", err, cpErr)
	}
	if _, err := os.Stat(jPath); err != nil {
		t.Fatalf("expected .undo journal kept when SyncLocalBlob barrier fails: %v", err)
	}
	if _, err := os.Stat(origPath); err != nil {
		t.Fatalf("expected .orig backup kept when SyncLocalBlob barrier fails: %v", err)
	}

	// Clearing the fault lets SyncLocalBlob complete the WAL barrier and clean .undo/.orig.
	bs.SetCheckpointWALErrForTest(nil)
	if err := bs.SyncLocalBlob(ctx, node.NodeID); err != nil {
		t.Fatalf("SyncLocalBlob after clearing checkpoint fault: %v", err)
	}
	if _, err := os.Stat(jPath); !os.IsNotExist(err) {
		t.Fatalf("expected .undo journal removed after SyncLocalBlob barrier success, err=%v", err)
	}
	if _, err := os.Stat(origPath); !os.IsNotExist(err) {
		t.Fatalf("expected .orig backup removed after SyncLocalBlob barrier success, err=%v", err)
	}
}

func TestApplyUploadConflictResultRemoteRenameAndTrashedUnpin(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := Open(filepath.Join(dir, "index.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	bs, err := NewBlobStore(filepath.Join(dir, "blobs"), st)
	if err != nil {
		t.Fatalf("NewBlobStore: %v", err)
	}

	// Case A: Concurrent remote edit + rename updates both drive_name and local_name on conflict refresh.
	nodeRename := seedCleanDriveFileNode(t, st, ctx, "before-rename.txt", 4)
	if err := bs.WriteChunk(ctx, nodeRename.NodeID, 0, []byte("seed")); err != nil {
		t.Fatalf("WriteChunk rename: %v", err)
	}
	if _, _, err := bs.WriteLocalAt(ctx, nodeRename.NodeID, []byte("mine"), 0, 2000); err != nil {
		t.Fatalf("WriteLocalAt rename: %v", err)
	}
	dirtyRename, err := st.GetNode(ctx, nodeRename.NodeID)
	if err != nil {
		t.Fatalf("GetNode(dirtyRename): %v", err)
	}
	opRenameID, err := st.EnqueueOrCoalesceContentUpload(ctx, dirtyRename.NodeID, 0)
	if err != nil {
		t.Fatalf("Enqueue rename: %v", err)
	}
	snapRename, _, err := bs.OpenLocalBlobForUpload(ctx, dirtyRename.NodeID, opRenameID, dirtyRename.Generation)
	if err != nil {
		t.Fatalf("OpenLocalBlobForUpload rename: %v", err)
	}
	_ = snapRename.Close()

	superseded, err := bs.ApplyUploadConflictResult(
		ctx, dirtyRename.NodeID, opRenameID, dirtyRename.Generation,
		RemoteFileMeta{
			ID:                   *dirtyRename.DriveID,
			Name:                 "after-rename.txt",
			MimeType:             "text/plain",
			Size:                 6,
			ModifiedTimeUnixNano: 3000,
			HeadRevisionID:       "rev-remote-2",
			MD5Checksum:          "remotemd5",
			CanEdit:              true,
			CanDownload:          true,
			CanTrash:             true,
		},
		RemoteFileMeta{
			ID:                   "drv-conflict-rename",
			Name:                 "before-rename.conflicted.txt",
			MimeType:             "text/plain",
			Size:                 4,
			ModifiedTimeUnixNano: 2000,
			HeadRevisionID:       "rev-conflict-1",
			MD5Checksum:          "conflictmd5",
			CanEdit:              true,
			CanDownload:          true,
			CanTrash:             true,
		},
		"before-rename.conflicted.txt",
		2000,
	)
	if err != nil || superseded {
		t.Fatalf("ApplyUploadConflictResult(rename) = (%v, %v), want (false, nil)", superseded, err)
	}
	refreshed, err := st.GetNode(ctx, dirtyRename.NodeID)
	if err != nil {
		t.Fatalf("GetNode(dirtyRename): %v", err)
	}
	if refreshed.DriveName != "after-rename.txt" || refreshed.LocalName != "after-rename.txt" {
		t.Fatalf("expected drive_name and local_name updated to after-rename.txt, got (%q, %q)", refreshed.DriveName, refreshed.LocalName)
	}

	// Case B: Remote trashed original node clears direct_pin = 0 alongside trashed = 1.
	nodePin := seedCleanDriveFileNode(t, st, ctx, "pinned-remote-trash.txt", 4)
	if err := st.SetDirectPin(ctx, nodePin.NodeID, true); err != nil {
		t.Fatalf("SetDirectPin: %v", err)
	}
	if err := bs.WriteChunk(ctx, nodePin.NodeID, 0, []byte("seed")); err != nil {
		t.Fatalf("WriteChunk pin: %v", err)
	}
	if _, _, err := bs.WriteLocalAt(ctx, nodePin.NodeID, []byte("mine"), 0, 2100); err != nil {
		t.Fatalf("WriteLocalAt pin: %v", err)
	}
	dirtyPin, err := st.GetNode(ctx, nodePin.NodeID)
	if err != nil {
		t.Fatalf("GetNode(dirtyPin): %v", err)
	}
	opPinID, err := st.EnqueueOrCoalesceContentUpload(ctx, dirtyPin.NodeID, 0)
	if err != nil {
		t.Fatalf("Enqueue pin: %v", err)
	}
	snapPin, _, err := bs.OpenLocalBlobForUpload(ctx, dirtyPin.NodeID, opPinID, dirtyPin.Generation)
	if err != nil {
		t.Fatalf("OpenLocalBlobForUpload pin: %v", err)
	}
	_ = snapPin.Close()

	superseded, err = bs.ApplyUploadConflictResult(
		ctx, dirtyPin.NodeID, opPinID, dirtyPin.Generation,
		RemoteFileMeta{
			ID:                   *dirtyPin.DriveID,
			Name:                 "pinned-remote-trash.txt",
			MimeType:             "text/plain",
			Size:                 4,
			ModifiedTimeUnixNano: 3100,
			HeadRevisionID:       "rev-trashed",
			Trashed:              true,
		},
		RemoteFileMeta{
			ID:                   "drv-conflict-pin",
			Name:                 "pinned-remote-trash.conflicted.txt",
			MimeType:             "text/plain",
			Size:                 4,
			ModifiedTimeUnixNano: 2100,
			HeadRevisionID:       "rev-conflict-pin",
			CanEdit:              true,
			CanDownload:          true,
			CanTrash:             true,
		},
		"pinned-remote-trash.conflicted.txt",
		2100,
	)
	if err != nil || superseded {
		t.Fatalf("ApplyUploadConflictResult(trashed) = (%v, %v), want (false, nil)", superseded, err)
	}
	trashedNode, err := st.GetNode(ctx, dirtyPin.NodeID)
	if err != nil {
		t.Fatalf("GetNode(nodePin): %v", err)
	}
	if !trashedNode.Trashed || trashedNode.DirectPin {
		t.Fatalf("expected Trashed=true and DirectPin=false, got (%+v)", trashedNode)
	}
}

func TestUndoModeMTimeOnlySkipsRevertAfterUploadMTimeUpdate(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := Open(filepath.Join(dir, "index.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	bs, err := NewBlobStore(filepath.Join(dir, "blobs"), st)
	if err != nil {
		t.Fatalf("NewBlobStore: %v", err)
	}

	const (
		t1 = int64(100_000_000_000)
		t2 = int64(200_000_000_000)
		t3 = int64(300_000_000_000)
	)
	n, err := st.CreateLocalNode(ctx, RootNodeID, "mtime-guard.txt", false, t1, false)
	if err != nil {
		t.Fatalf("CreateLocalNode: %v", err)
	}
	if _, _, err := bs.WriteLocalAt(ctx, n.NodeID, []byte("abc"), 0, t1); err != nil {
		t.Fatalf("WriteLocalAt: %v", err)
	}

	// Simulate WAL checkpoint failure after UpdateNodeMTimeSynced(T2, makeDirty=false) commits SQLite.
	bs.SetCheckpointWALErrForTest(func() error { return errors.New("busy reader") })
	if _, err := bs.UpdateNodeMTimeSynced(ctx, n.NodeID, t2, false); err != nil {
		t.Fatalf("UpdateNodeMTimeSynced(T2): %v", err)
	}
	bs.SetCheckpointWALErrForTest(nil)

	jPath := bs.undoJournalPath(n.NodeID)
	if _, err := os.Stat(jPath); err != nil {
		t.Fatalf("expected leftover .undo journal after WAL checkpoint failure: %v", err)
	}

	// Advance SQLite mtime to T3 (e.g., subsequent upload commit) without altering blob mtime.
	if _, err := st.Writer().ExecContext(ctx, `UPDATE nodes SET mtime = ? WHERE node_id = ?`, t3, n.NodeID); err != nil {
		t.Fatalf("advance SQLite mtime to T3: %v", err)
	}

	// Resolving leftover .undo must NOT revert blob mtime back to T1.
	if err := bs.SyncLocalBlob(ctx, n.NodeID); err != nil {
		t.Fatalf("SyncLocalBlob: %v", err)
	}
	_, gotBlobMTime, exists, err := bs.StatLocalBlob(n.NodeID)
	if err != nil || !exists || gotBlobMTime != t2 {
		t.Fatalf("blob mtime after .undo resolve = (%d, exists=%v, err=%v), want %d (must not revert to T1)", gotBlobMTime, exists, err, t2)
	}
	if _, err := os.Stat(jPath); !os.IsNotExist(err) {
		t.Fatalf("expected .undo journal removed after resolve, err=%v", err)
	}
}

func TestReconcileMissingLocalZeroByteBlobs(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := Open(filepath.Join(dir, "index.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	bs, err := NewBlobStore(filepath.Join(dir, "blobs"), st)
	if err != nil {
		t.Fatalf("NewBlobStore: %v", err)
	}

	// Case A: Aborted DriveNode.Create crashed before CreateEmptyDirtyBlob (no upload_queue op).
	aborted, err := st.CreateLocalNode(ctx, RootNodeID, "aborted-create.txt", false, 1000, false)
	if err != nil {
		t.Fatalf("CreateLocalNode aborted: %v", err)
	}

	// Case B: Queued 0-byte local file whose empty blob disappeared before upload.
	queued, err := st.CreateLocalNode(ctx, RootNodeID, "queued-empty.txt", false, 1000, true)
	if err != nil {
		t.Fatalf("CreateLocalNode queued: %v", err)
	}

	if err := bs.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if _, err := st.ReconcileDirtyUploadQueue(ctx); err != nil {
		t.Fatalf("ReconcileDirtyUploadQueue: %v", err)
	}

	if _, gErr := st.GetNode(ctx, aborted.NodeID); !errors.Is(gErr, ErrNotFound) {
		t.Fatalf("GetNode(aborted) err = %v, want ErrNotFound after reconcile", gErr)
	}
	if pending, pErr := st.CountPendingUploads(ctx); pErr != nil || pending != 1 {
		t.Fatalf("CountPendingUploads = (%d, %v), want 1 (only queued empty file)", pending, pErr)
	}

	size, _, exists, sErr := bs.StatLocalBlob(queued.NodeID)
	if sErr != nil || !exists || size != 0 {
		t.Fatalf("StatLocalBlob(queued) = (size=%d, exists=%v, err=%v), want (0, true, nil)", size, exists, sErr)
	}
	bPath, pErr := bs.blobPath(queued.NodeID)
	if pErr != nil {
		t.Fatalf("blobPath(queued): %v", pErr)
	}
	info, lErr := os.Lstat(bPath)
	if lErr != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("reconciled blob mode = (%v, %v), want 0600", info, lErr)
	}
	ops, err := st.ListReadyUploadOps(ctx, time.Now().Add(time.Minute).UnixNano(), 10)
	if err != nil || len(ops) != 1 {
		t.Fatalf("ListReadyUploadOps = (%+v, %v), want 1", ops, err)
	}
	snap, snapSize, err := bs.OpenLocalBlobForUpload(ctx, queued.NodeID, ops[0].OpID, ops[0].OpGeneration)
	if err != nil || snapSize != 0 {
		t.Fatalf("OpenLocalBlobForUpload(queued) = (%d, %v), want (0, nil)", snapSize, err)
	}
	_ = snap.Close()
}

func TestUndoModeMTimeOnlyHandlesEvictedBlob(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := Open(filepath.Join(dir, "index.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	bs, err := NewBlobStore(filepath.Join(dir, "blobs"), st)
	if err != nil {
		t.Fatalf("NewBlobStore: %v", err)
	}

	const (
		t1 = int64(100_000_000_000)
		t2 = int64(200_000_000_000)
	)
	cleanNode := seedCleanDriveFileNode(t, st, ctx, "evicted-undo-mtime.txt", 4)
	if _, err := st.Writer().ExecContext(ctx, `UPDATE nodes SET mtime = ? WHERE node_id = ?`, t1, cleanNode.NodeID); err != nil {
		t.Fatalf("seed mtime T1: %v", err)
	}
	if err := bs.WriteChunk(ctx, cleanNode.NodeID, 0, []byte("abcd")); err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}

	// Defer WAL checkpoint after UpdateNodeMTimeSynced(T2, makeDirty=false) on clean cached file.
	bs.SetCheckpointWALErrForTest(func() error { return errors.New("busy reader") })
	if _, err := bs.UpdateNodeMTimeSynced(ctx, cleanNode.NodeID, t2, false); err != nil {
		t.Fatalf("UpdateNodeMTimeSynced(T2): %v", err)
	}
	bs.SetCheckpointWALErrForTest(nil)

	// Evict the clean blob while .undo remains, and revert nodes.mtime to T1 (OrigDBMTime).
	bPath, err := bs.blobPath(cleanNode.NodeID)
	if err != nil {
		t.Fatalf("blobPath: %v", err)
	}
	if err := os.Remove(bPath); err != nil {
		t.Fatalf("remove clean blob: %v", err)
	}
	if _, err := st.Writer().ExecContext(ctx, `UPDATE nodes SET mtime = ? WHERE node_id = ?`, t1, cleanNode.NodeID); err != nil {
		t.Fatalf("revert SQLite mtime to T1: %v", err)
	}

	// SyncLocalBlob must cleanly retire the obsolete .undo journal instead of failing with ENOENT.
	if err := bs.SyncLocalBlob(ctx, cleanNode.NodeID); err != nil {
		t.Fatalf("SyncLocalBlob on evicted clean blob with deferred .undo: %v", err)
	}
	if _, sErr := os.Stat(bs.undoJournalPath(cleanNode.NodeID)); !os.IsNotExist(sErr) {
		t.Fatalf("expected .undo journal removed after evicted-blob resolution, err=%v", sErr)
	}
}

func TestEnsureHydratedForLocalWriteRejectsTruncatedCleanBlob(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)

	cleanNode := seedCleanDriveFileNode(t, st, ctx, "truncated-clean.bin", 1024)
	if err := bs.WriteChunk(ctx, cleanNode.NodeID, 0, make([]byte, 1024)); err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}
	bPath, err := bs.blobPath(cleanNode.NodeID)
	if err != nil {
		t.Fatalf("blobPath: %v", err)
	}
	if err := os.Truncate(bPath, 100); err != nil {
		t.Fatalf("truncate blob: %v", err)
	}

	if _, _, err := bs.WriteLocalAt(ctx, cleanNode.NodeID, []byte("x"), 0, 2000); !errors.Is(err, ErrIncompleteHydration) {
		t.Fatalf("WriteLocalAt on truncated clean blob err = %v, want ErrIncompleteHydration", err)
	}
	if _, err := bs.TruncateLocal(ctx, cleanNode.NodeID, 512, 2000); !errors.Is(err, ErrIncompleteHydration) {
		t.Fatalf("TruncateLocal(512) on truncated clean blob err = %v, want ErrIncompleteHydration", err)
	}
}

func TestSyncLocalBlobCheckpointsJournalLessMetadata(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)

	// 1. Newly created 0-byte local file (no .undo journal created).
	emptyNode, err := st.CreateLocalNode(ctx, RootNodeID, "empty-fsync.txt", false, 1000, true)
	if err != nil {
		t.Fatalf("CreateLocalNode: %v", err)
	}
	if err := bs.CreateEmptyDirtyBlob(ctx, emptyNode.NodeID); err != nil {
		t.Fatalf("CreateEmptyDirtyBlob: %v", err)
	}

	cpErr := errors.New("checkpoint blocked")
	bs.SetCheckpointWALErrForTest(func() error { return cpErr })
	if syncErr := bs.SyncLocalBlob(ctx, emptyNode.NodeID); !errors.Is(syncErr, cpErr) {
		t.Fatalf("SyncLocalBlob(empty) during checkpoint fault err = %v, want %v", syncErr, cpErr)
	}
	bs.SetCheckpointWALErrForTest(nil)
	if syncErr := bs.SyncLocalBlob(ctx, emptyNode.NodeID); syncErr != nil {
		t.Fatalf("SyncLocalBlob(empty) after clearing fault: %v", syncErr)
	}

	// 2. Uncached clean Drive-backed file with metadata-only utimens (no blob on disk, no .undo journal).
	uncachedClean := seedCleanDriveFileNode(t, st, ctx, "uncached-utimens.txt", 128)
	if _, err := bs.UpdateNodeMTimeSynced(ctx, uncachedClean.NodeID, 5555_000_000_000, true); err != nil {
		t.Fatalf("UpdateNodeMTimeSynced(uncached): %v", err)
	}
	bs.SetCheckpointWALErrForTest(func() error { return cpErr })
	if syncErr := bs.SyncLocalBlob(ctx, uncachedClean.NodeID); !errors.Is(syncErr, cpErr) {
		t.Fatalf("SyncLocalBlob(uncached clean) during checkpoint fault err = %v, want %v", syncErr, cpErr)
	}
	bs.SetCheckpointWALErrForTest(nil)
	if syncErr := bs.SyncLocalBlob(ctx, uncachedClean.NodeID); syncErr != nil {
		t.Fatalf("SyncLocalBlob(uncached clean) after clearing fault: %v", syncErr)
	}
}

func TestFailedSameSizeMutationUndoBlocksDirtyReadUploadAndCompletion(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)

	// Part A: Local create file with committed "AAAA", followed by double-fault same-size WriteLocalAt("BBBB").
	cNode, err := st.CreateLocalNode(ctx, RootNodeID, "undo-block-create.txt", false, 1000, true)
	if err != nil {
		t.Fatalf("CreateLocalNode: %v", err)
	}
	_, cCommitted, err := bs.WriteLocalAt(ctx, cNode.NodeID, []byte("AAAA"), 0, 1500)
	if err != nil {
		t.Fatalf("WriteLocalAt initial AAAA: %v", err)
	}
	cOpID, err := st.EnqueueOrCoalesceContentUpload(ctx, cNode.NodeID, 0)
	if err != nil {
		t.Fatalf("EnqueueOrCoalesceContentUpload create: %v", err)
	}

	replayErr := errors.New("injected undo replay fault")
	bs.SetReplayUndoErrForTest(func(int64) error { return replayErr })
	if _, err := st.Writer().ExecContext(ctx, `CREATE TRIGGER fail_undo_upd BEFORE UPDATE ON nodes BEGIN SELECT RAISE(ABORT, 'sqlite upd fail'); END`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}
	if _, _, wErr := bs.WriteLocalAt(ctx, cNode.NodeID, []byte("BBBB"), 0, 2000); wErr == nil {
		t.Fatal("expected double-fault WriteLocalAt(BBBB) to fail")
	}
	if _, err := st.Writer().ExecContext(ctx, `DROP TRIGGER fail_undo_upd`); err != nil {
		t.Fatalf("drop trigger: %v", err)
	}

	buf := make([]byte, 4)
	if _, rErr := bs.ReadLocalDirtyAt(ctx, cNode.NodeID, buf, 0); !errors.Is(rErr, replayErr) {
		t.Fatalf("ReadLocalDirtyAt during failed undo err = %v, want %v", rErr, replayErr)
	}
	if _, _, oErr := bs.OpenLocalBlobForUpload(ctx, cNode.NodeID, cOpID, cCommitted.Generation); !errors.Is(oErr, replayErr) {
		t.Fatalf("OpenLocalBlobForUpload during failed undo err = %v, want %v", oErr, replayErr)
	}
	if _, aErr := st.ApplyUploadCreateResult(ctx, cNode.NodeID, cOpID, cCommitted.Generation, "drv-undo-c", "rev-c1", "md5-c1", "", 4, 1500, 4, cCommitted.MTime, false); !errors.Is(aErr, replayErr) {
		t.Fatalf("ApplyUploadCreateResult during failed undo err = %v, want %v", aErr, replayErr)
	}

	// Clearing replay fault allows ReadLocalDirtyAt to replay "AAAA", retire .undo, and permit upload + completion.
	bs.SetReplayUndoErrForTest(nil)
	n, rErr := bs.ReadLocalDirtyAt(ctx, cNode.NodeID, buf, 0)
	if rErr != nil || n != 4 || string(buf) != "AAAA" {
		t.Fatalf("ReadLocalDirtyAt after clearing replay fault = (%q, %d, %v), want AAAA", string(buf[:n]), n, rErr)
	}
	snapC, szC, oErr := bs.OpenLocalBlobForUpload(ctx, cNode.NodeID, cOpID, cCommitted.Generation)
	if oErr != nil || szC != 4 {
		t.Fatalf("OpenLocalBlobForUpload after clearing fault = (%d, %v)", szC, oErr)
	}
	gotSnapC, _ := io.ReadAll(snapC)
	_ = snapC.Close()
	if string(gotSnapC) != "AAAA" {
		t.Fatalf("snapshot bytes = %q, want AAAA", string(gotSnapC))
	}
	if superseded, aErr := st.ApplyUploadCreateResult(ctx, cNode.NodeID, cOpID, cCommitted.Generation, "drv-undo-c", "rev-c1", "md5-c1", "", 4, 1500, 4, cCommitted.MTime, false); aErr != nil || superseded {
		t.Fatalf("ApplyUploadCreateResult after recovery = (superseded=%v, err=%v)", superseded, aErr)
	}

	// Part B: Same protection for ApplyUploadUpdateResult on Drive-backed dirty file.
	uNode := seedCleanDriveFileNode(t, st, ctx, "undo-block-update.txt", 4)
	if err := bs.WriteChunk(ctx, uNode.NodeID, 0, []byte("BASE")); err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}
	_, uCommitted, err := bs.WriteLocalAt(ctx, uNode.NodeID, []byte("CCCC"), 0, 2500)
	if err != nil {
		t.Fatalf("WriteLocalAt CCCC: %v", err)
	}
	uOpID, err := st.EnqueueOrCoalesceContentUpload(ctx, uNode.NodeID, 0)
	if err != nil {
		t.Fatalf("Enqueue update: %v", err)
	}

	bs.SetReplayUndoErrForTest(func(int64) error { return replayErr })
	if _, err := st.Writer().ExecContext(ctx, `CREATE TRIGGER fail_undo_upd2 BEFORE UPDATE ON nodes BEGIN SELECT RAISE(ABORT, 'sqlite upd fail 2'); END`); err != nil {
		t.Fatalf("create trigger 2: %v", err)
	}
	if _, _, wErr := bs.WriteLocalAt(ctx, uNode.NodeID, []byte("DDDD"), 0, 3000); wErr == nil {
		t.Fatal("expected double-fault WriteLocalAt(DDDD) to fail")
	}
	if _, err := st.Writer().ExecContext(ctx, `DROP TRIGGER fail_undo_upd2`); err != nil {
		t.Fatalf("drop trigger 2: %v", err)
	}

	if _, uErr := st.ApplyUploadUpdateResult(ctx, uNode.NodeID, uOpID, uCommitted.Generation, *uNode.DriveID, "rev-u2", "md5-u2", 4, 2500, 4, uCommitted.MTime); !errors.Is(uErr, replayErr) {
		t.Fatalf("ApplyUploadUpdateResult during failed undo err = %v, want %v", uErr, replayErr)
	}

	bs.SetReplayUndoErrForTest(nil)
	snapU, szU, oErr := bs.OpenLocalBlobForUpload(ctx, uNode.NodeID, uOpID, uCommitted.Generation)
	if oErr != nil || szU != 4 {
		t.Fatalf("OpenLocalBlobForUpload(update) after recovery = (%d, %v)", szU, oErr)
	}
	gotSnapU, _ := io.ReadAll(snapU)
	_ = snapU.Close()
	if string(gotSnapU) != "CCCC" {
		t.Fatalf("recovered update snapshot = %q, want CCCC", string(gotSnapU))
	}
	if stale, uErr := st.ApplyUploadUpdateResult(ctx, uNode.NodeID, uOpID, uCommitted.Generation, *uNode.DriveID, "rev-u2", "md5-u2", 4, 2500, 4, uCommitted.MTime); uErr != nil || stale {
		t.Fatalf("ApplyUploadUpdateResult after recovery = (stale=%v, err=%v)", stale, uErr)
	}
}

func TestApplyUploadConflictResultPreservesEpochZeroAndNegativeMTime(t *testing.T) {
	ctx := context.Background()

	for _, tc := range []struct {
		name     string
		targetMT int64
		wantJSON string
	}{
		{name: "epoch-zero.txt", targetMT: 0, wantJSON: `{"mtime":0}`},
		{name: "pre-1970.txt", targetMT: -5_000_000_000, wantJSON: `{"mtime":-5000000000}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, bs, _ := openTestBlobStore(t)
			node := seedCleanDriveFileNode(t, st, ctx, tc.name, 4)
			if err := bs.WriteChunk(ctx, node.NodeID, 0, []byte("seed")); err != nil {
				t.Fatalf("WriteChunk: %v", err)
			}
			_, dirty, err := bs.WriteLocalAt(ctx, node.NodeID, []byte("edit"), 0, 5000)
			if err != nil {
				t.Fatalf("WriteLocalAt: %v", err)
			}
			opMTime := dirty.MTime // 5000 (snapshot mtime at upload start)
			opID, err := st.EnqueueOrCoalesceContentUpload(ctx, node.NodeID, 0)
			if err != nil {
				t.Fatalf("Enqueue: %v", err)
			}
			// User updates local mtime to 0 or negative while conflict upload runs.
			if _, err := bs.UpdateNodeMTimeSynced(ctx, node.NodeID, tc.targetMT, true); err != nil {
				t.Fatalf("UpdateNodeMTimeSynced(%d): %v", tc.targetMT, err)
			}

			forkName := tc.name + " (conflict)"
			forkID := "drv-fork-" + tc.name
			superseded, err := bs.ApplyUploadConflictResult(
				ctx, node.NodeID, opID, dirty.Generation,
				RemoteFileMeta{
					ID:                   *dirty.DriveID,
					Name:                 tc.name,
					MimeType:             "text/plain",
					Size:                 4,
					ModifiedTimeUnixNano: 9000,
					HeadRevisionID:       "rev-remote",
					CanEdit:              true,
					CanDownload:          true,
					CanTrash:             true,
				},
				RemoteFileMeta{
					ID:                   forkID,
					Name:                 forkName,
					MimeType:             "text/plain",
					Size:                 4,
					ModifiedTimeUnixNano: opMTime,
					HeadRevisionID:       "rev-fork",
					CanEdit:              true,
					CanDownload:          true,
					CanTrash:             true,
				},
				forkName,
				opMTime,
			)
			if err != nil || superseded {
				t.Fatalf("ApplyUploadConflictResult = (%v, %v)", superseded, err)
			}

			forkNode, err := st.GetByDriveID(ctx, forkID)
			if err != nil {
				t.Fatalf("GetByDriveID(fork): %v", err)
			}
			if forkNode.MTime != tc.targetMT {
				t.Fatalf("forkNode.MTime = %d, want %d", forkNode.MTime, tc.targetMT)
			}
			ops, err := st.ListPendingUploadOps(ctx)
			if err != nil || len(ops) != 1 || ops[0].OpType != UploadOpUtimens || ops[0].PayloadJSON != tc.wantJSON {
				t.Fatalf("pending utimens ops = %+v (err=%v), want 1 op with PayloadJSON=%s", ops, err, tc.wantJSON)
			}
		})
	}
}

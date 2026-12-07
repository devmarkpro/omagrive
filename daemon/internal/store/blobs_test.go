package store

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func openTestBlobStore(t *testing.T) (*Store, *BlobStore, string) {
	t.Helper()
	st, _ := openTestStore(t)
	blobsDir := filepath.Join(t.TempDir(), "blobs")
	bs, err := NewBlobStore(blobsDir, st)
	if err != nil {
		t.Fatalf("NewBlobStore: %v", err)
	}
	return st, bs, blobsDir
}

func TestINV_STORE_01_CrashBetweenFsyncAndCommit(t *testing.T) {
	ctx := context.Background()
	st, bs, blobsDir := openTestBlobStore(t)

	cleanNode, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("clean-crash"),
		DriveName:   "clean.bin",
		Size:        4096,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert cleanNode: %v", err)
	}
	dirtyNode, err := st.InsertLocalNode(ctx, Node{
		ParentID:  intPtr(RootNodeID),
		LocalName: "dirty.bin",
		Size:      4096,
		CanEdit:   true,
		Dirty:     true,
	})
	if err != nil {
		t.Fatalf("insert dirtyNode: %v", err)
	}

	errSimulatedCrash := errors.New("simulated crash after fsync before SQLite commit")
	bs.faultBeforeCommit = func(nodeID, chunkIndex int64) error {
		return errSimulatedCrash
	}

	payload := bytes.Repeat([]byte("A"), 4096)
	if err := bs.WriteChunk(ctx, cleanNode.NodeID, 0, payload); !errors.Is(err, errSimulatedCrash) {
		t.Fatalf("clean WriteChunk err = %v, want %v", err, errSimulatedCrash)
	}
	bs.faultBeforeCommit = nil

	// Local dirty files written directly into blobsDir also have no chunks row yet.
	cleanBlobPath := filepath.Join(blobsDir, "2")
	dirtyBlobPath, err := bs.blobPath(dirtyNode.NodeID)
	if err != nil {
		t.Fatalf("blobPath dirtyNode: %v", err)
	}
	if err := os.WriteFile(dirtyBlobPath, payload, 0o600); err != nil {
		t.Fatalf("seed dirty blob: %v", err)
	}
	for _, p := range []string{cleanBlobPath, dirtyBlobPath} {
		info, statErr := os.Lstat(p)
		if statErr != nil {
			t.Fatalf("Lstat %s: %v", p, statErr)
		}
		if got := info.Mode().Perm(); got != 0o600 {
			t.Fatalf("%s mode = %04o, want 0600", p, got)
		}
	}
	hasClean, err := bs.HasChunk(ctx, cleanNode.NodeID, 0)
	if err != nil || hasClean {
		t.Fatalf("HasChunk clean = (%v, %v), want (false, nil)", hasClean, err)
	}

	// Reconcile deletes unrecorded clean blob while strictly preserving dirty blob (INV-DATA-02).
	if err := bs.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if _, err := os.Lstat(cleanBlobPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("clean unrecorded blob still exists after Reconcile (err=%v)", err)
	}
	if _, err := os.Lstat(dirtyBlobPath); err != nil {
		t.Fatalf("dirty blob was wrongly removed by Reconcile: %v", err)
	}
}

func TestINV_STORE_01_ReconcileOrphansAndStaleChunks(t *testing.T) {
	ctx := context.Background()
	st, bs, blobsDir := openTestBlobStore(t)

	validClean, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("valid-clean"),
		DriveName:   "valid.bin",
		Size:        1024,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert validClean: %v", err)
	}
	if err := bs.WriteChunk(ctx, validClean.NodeID, 0, []byte("hello world")); err != nil {
		t.Fatalf("WriteChunk validClean: %v", err)
	}

	trashedClean, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("trashed-clean"),
		DriveName:   "trashed.bin",
		Size:        512,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert trashedClean: %v", err)
	}
	if err := bs.WriteChunk(ctx, trashedClean.NodeID, 0, []byte("trash me")); err != nil {
		t.Fatalf("WriteChunk trashedClean: %v", err)
	}
	if _, err := st.Writer().ExecContext(ctx, `UPDATE nodes SET trashed = 1 WHERE node_id = ?`, trashedClean.NodeID); err != nil {
		t.Fatalf("mark trashed: %v", err)
	}

	truncatedClean, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("trunc-clean"),
		DriveName:   "trunc.bin",
		Size:        ChunkSize + 128,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert truncatedClean: %v", err)
	}
	if err := bs.WriteChunk(ctx, truncatedClean.NodeID, 1, []byte("tail")); err != nil {
		t.Fatalf("WriteChunk truncatedClean: %v", err)
	}
	// Truncate blob smaller than chunk 1 offset (ChunkSize) to simulate stale chunk metadata.
	truncPath := filepath.Join(blobsDir, "4")
	if err := os.Truncate(truncPath, 100); err != nil {
		t.Fatalf("Truncate: %v", err)
	}

	// Create malformed entries, symlink, subdirectory, and orphan blob for non-existent node.
	for _, name := range []string{"not-an-id", "-5", "02", "1"} {
		if err := os.WriteFile(filepath.Join(blobsDir, name), []byte("junk"), 0o600); err != nil {
			t.Fatalf("write malformed %s: %v", name, err)
		}
	}
	if err := os.WriteFile(filepath.Join(blobsDir, "9999"), []byte("orphan"), 0o600); err != nil {
		t.Fatalf("write orphan 9999: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(blobsDir, "subdir"), 0o700); err != nil {
		t.Fatalf("mkdir subdir: %v", err)
	}
	if err := os.Symlink("/etc/passwd", filepath.Join(blobsDir, "7777")); err != nil {
		t.Fatalf("symlink 7777: %v", err)
	}

	if err := bs.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	// Valid clean blob & chunk survive.
	got, err := bs.ReadChunk(ctx, validClean.NodeID, 0, 11)
	if err != nil || string(got) != "hello world" {
		t.Fatalf("validClean ReadChunk = (%q, %v), want 'hello world'", got, err)
	}

	// Trashed clean blob, truncated blob, stale chunks, orphan, and malformed entries are removed.
	for _, removed := range []string{"not-an-id", "-5", "02", "1", "9999", "subdir", "7777", "3", "4"} {
		if _, err := os.Lstat(filepath.Join(blobsDir, removed)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected %s removed after Reconcile (err=%v)", removed, err)
		}
	}
	for _, nodeID := range []int64{trashedClean.NodeID, truncatedClean.NodeID} {
		has, err := bs.HasChunk(ctx, nodeID, 0)
		if err != nil || has {
			t.Fatalf("stale chunk 0 for node %d = (%v, %v)", nodeID, has, err)
		}
		has1, err := bs.HasChunk(ctx, nodeID, 1)
		if err != nil || has1 {
			t.Fatalf("stale chunk 1 for node %d = (%v, %v)", nodeID, has1, err)
		}
	}
}

func TestINV_STORE_03_SparseAccountingAndHolePunch(t *testing.T) {
	ctx := context.Background()
	st, bs, blobsDir := openTestBlobStore(t)

	n1, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("sparse-1"),
		DriveName:   "big.bin",
		Size:        50 * 1024 * 1024,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert sparse-1: %v", err)
	}
	n2, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("sparse-2"),
		DriveName:   "small.bin",
		Size:        64 * 1024,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert sparse-2: %v", err)
	}

	// Write 512 KiB at chunkIndex=10 (offset 40 MiB -> logical size ~40.5 MiB).
	halfMiB := bytes.Repeat([]byte("S"), 512*1024)
	if err := bs.WriteChunk(ctx, n1.NodeID, 10, halfMiB); err != nil {
		t.Fatalf("WriteChunk n1 chunk 10: %v", err)
	}
	small := bytes.Repeat([]byte("Z"), 64*1024)
	if err := bs.WriteChunk(ctx, n2.NodeID, 0, small); err != nil {
		t.Fatalf("WriteChunk n2 chunk 0: %v", err)
	}

	info, err := os.Stat(filepath.Join(blobsDir, "2"))
	if err != nil {
		t.Fatalf("Stat blob 2: %v", err)
	}
	logicalSize := info.Size()
	if logicalSize < 40*1024*1024 {
		t.Fatalf("logicalSize = %d, expected > 40 MiB", logicalSize)
	}

	alloc1, err := bs.AllocatedBytes(n1.NodeID)
	if err != nil {
		t.Fatalf("AllocatedBytes n1: %v", err)
	}
	if alloc1 <= 0 || alloc1 >= 4*1024*1024 {
		t.Fatalf("sparse AllocatedBytes = %d, expected > 0 and << 40 MiB logical size (%d)", alloc1, logicalSize)
	}

	alloc2, err := bs.AllocatedBytes(n2.NodeID)
	if err != nil {
		t.Fatalf("AllocatedBytes n2: %v", err)
	}
	total, err := bs.TotalAllocatedBytes()
	if err != nil {
		t.Fatalf("TotalAllocatedBytes: %v", err)
	}
	if total != alloc1+alloc2 {
		t.Fatalf("TotalAllocatedBytes = %d, want %d + %d", total, alloc1, alloc2)
	}

	// Keep an open fd across PunchHole to verify FALLOC_FL_KEEP_SIZE keeps handles intact (INV-DATA-02).
	openHandle, err := os.Open(filepath.Join(blobsDir, "2"))
	if err != nil {
		t.Fatalf("open handle before PunchHole: %v", err)
	}
	defer func() { _ = openHandle.Close() }()

	if err := bs.PunchHole(ctx, n1.NodeID, 10); err != nil {
		t.Fatalf("PunchHole: %v", err)
	}
	has, err := bs.HasChunk(ctx, n1.NodeID, 10)
	if err != nil || has {
		t.Fatalf("HasChunk after PunchHole = (%v, %v), want (false, nil)", has, err)
	}
	afterPunch, err := bs.AllocatedBytes(n1.NodeID)
	if err != nil {
		t.Fatalf("AllocatedBytes after PunchHole: %v", err)
	}
	if afterPunch >= alloc1 {
		t.Fatalf("AllocatedBytes after PunchHole = %d, expected < %d", afterPunch, alloc1)
	}
	var openSt syscall.Stat_t
	if err := syscall.Fstat(int(openHandle.Fd()), &openSt); err != nil {
		t.Fatalf("Fstat open handle after PunchHole: %v", err)
	}
	if openSt.Size != logicalSize {
		t.Fatalf("open handle size changed from %d to %d despite FALLOC_FL_KEEP_SIZE", logicalSize, openSt.Size)
	}
}

func TestINV_DATA_02_ReclaimTrashedOrRemoved(t *testing.T) {
	ctx := context.Background()
	st, bs, blobsDir := openTestBlobStore(t)

	// 1. Clean pinned node -> direct_pin cleared and blob + chunks reclaimed.
	cleanPinned, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("reclaim-clean"),
		DriveName:   "clean-pin.bin",
		Size:        1024,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
		DirectPin:   true,
	})
	if err != nil {
		t.Fatalf("upsert cleanPinned: %v", err)
	}
	if err := bs.WriteChunk(ctx, cleanPinned.NodeID, 0, []byte("pinned-clean-data")); err != nil {
		t.Fatalf("WriteChunk cleanPinned: %v", err)
	}

	// 2. Dirty pinned node -> direct_pin cleared, blob & chunks preserved (INV-DATA-02).
	dirtyPinned, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("reclaim-dirty"),
		DriveName:   "dirty-pin.bin",
		Size:        1024,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
		DirectPin:   true,
	})
	if err != nil {
		t.Fatalf("upsert dirtyPinned: %v", err)
	}
	if err := bs.WriteChunk(ctx, dirtyPinned.NodeID, 0, []byte("dirty-unsynced-data")); err != nil {
		t.Fatalf("WriteChunk dirtyPinned: %v", err)
	}
	if err := st.SetDirty(ctx, dirtyPinned.NodeID, true); err != nil {
		t.Fatalf("SetDirty dirtyPinned: %v", err)
	}

	// 3. Clean node with pending non-trash upload_queue op -> direct_pin cleared, blob preserved.
	queuedNode, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("reclaim-queued"),
		DriveName:   "queued.bin",
		Size:        1024,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
		DirectPin:   true,
	})
	if err != nil {
		t.Fatalf("upsert queuedNode: %v", err)
	}
	if err := bs.WriteChunk(ctx, queuedNode.NodeID, 0, []byte("pending-update-data")); err != nil {
		t.Fatalf("WriteChunk queuedNode: %v", err)
	}
	if _, err := st.Writer().ExecContext(
		ctx,
		`INSERT INTO upload_queue (op_type, node_id, created_at) VALUES ('update', ?, 1)`,
		queuedNode.NodeID,
	); err != nil {
		t.Fatalf("enqueue update op: %v", err)
	}

	// Active (non-trashed) nodes MUST NOT be touched by ReclaimTrashedOrRemoved.
	if err := bs.ReclaimTrashedOrRemoved(ctx, cleanPinned.NodeID); err != nil {
		t.Fatalf("ReclaimTrashedOrRemoved(active cleanPinned): %v", err)
	}
	if activeNode, getErr := st.GetNode(ctx, cleanPinned.NodeID); getErr != nil || !activeNode.DirectPin {
		t.Fatalf("active node pin wrongly modified: node=%+v err=%v", activeNode, getErr)
	}
	if has, err := bs.HasChunk(ctx, cleanPinned.NodeID, 0); err != nil || !has {
		t.Fatalf("active node chunk wrongly reclaimed: (%v, %v)", has, err)
	}

	if _, err := st.Writer().ExecContext(
		ctx,
		`UPDATE nodes SET trashed = 1 WHERE node_id IN (?, ?, ?)`,
		cleanPinned.NodeID, dirtyPinned.NodeID, queuedNode.NodeID,
	); err != nil {
		t.Fatalf("mark nodes trashed: %v", err)
	}

	for _, id := range []int64{cleanPinned.NodeID, dirtyPinned.NodeID, queuedNode.NodeID} {
		if err := bs.ReclaimTrashedOrRemoved(ctx, id); err != nil {
			t.Fatalf("ReclaimTrashedOrRemoved(%d): %v", id, err)
		}
		got, getErr := st.GetNode(ctx, id)
		if getErr != nil {
			t.Fatalf("GetNode(%d): %v", id, getErr)
		}
		if got.DirectPin {
			t.Fatalf("node %d still has direct_pin=true after reclaim", id)
		}
	}

	// Clean blob must be gone.
	if _, err := os.Lstat(filepath.Join(blobsDir, "2")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("clean reclaimed blob 2 still exists: %v", err)
	}
	if has, err := bs.HasChunk(ctx, cleanPinned.NodeID, 0); err != nil || has {
		t.Fatalf("cleanPinned chunk still tracked: (%v, %v)", has, err)
	}

	// Dirty & pending-upload blobs MUST survive.
	for _, pair := range []struct {
		nodeID int64
		name   string
	}{
		{dirtyPinned.NodeID, "3"},
		{queuedNode.NodeID, "4"},
	} {
		if _, err := os.Lstat(filepath.Join(blobsDir, pair.name)); err != nil {
			t.Fatalf("expected protected blob %s intact: %v", pair.name, err)
		}
		if has, err := bs.HasChunk(ctx, pair.nodeID, 0); err != nil || !has {
			t.Fatalf("expected protected chunk for node %d intact: (%v, %v)", pair.nodeID, has, err)
		}
	}
}

func TestINV_STORE_01_VerifyFullHydrationMD5(t *testing.T) {
	ctx := context.Background()
	st, bs, blobsDir := openTestBlobStore(t)

	// 1. 0-byte file verification.
	zeroNode, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("zero-md5"),
		DriveName:   "empty.txt",
		Size:        0,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert zeroNode: %v", err)
	}
	emptyMD5 := "d41d8cd98f00b204e9800998ecf8427e"
	if err := bs.VerifyFullHydrationMD5(ctx, zeroNode.NodeID, emptyMD5); err != nil {
		t.Fatalf("VerifyFullHydrationMD5 0-byte: %v", err)
	}
	if err := bs.VerifyFullHydrationMD5(ctx, zeroNode.NodeID, "00000000000000000000000000000000"); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("VerifyFullHydrationMD5 0-byte bad md5 err = %v, want ErrChecksumMismatch", err)
	}

	// 2. Multi-chunk file verification (case-insensitive uppercase hex).
	chunk0 := bytes.Repeat([]byte("M"), int(ChunkSize))
	chunk1 := bytes.Repeat([]byte("N"), 1234)
	fullData := append(append([]byte(nil), chunk0...), chunk1...)
	sum := md5.Sum(fullData)
	upperMD5 := strings.ToUpper(hex.EncodeToString(sum[:]))

	multiNode, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("multi-md5"),
		DriveName:   "multi.bin",
		Size:        int64(len(fullData)),
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert multiNode: %v", err)
	}
	if err := bs.WriteChunk(ctx, multiNode.NodeID, 0, chunk0); err != nil {
		t.Fatalf("WriteChunk 0: %v", err)
	}

	// Missing chunk 1 -> ErrIncompleteHydration, preserves chunk 0.
	if err := bs.VerifyFullHydrationMD5(ctx, multiNode.NodeID, upperMD5); !errors.Is(err, ErrIncompleteHydration) {
		t.Fatalf("incomplete hydration err = %v, want ErrIncompleteHydration", err)
	}
	if has, err := bs.HasChunk(ctx, multiNode.NodeID, 0); err != nil || !has {
		t.Fatalf("incomplete hydration unexpectedly removed chunk 0: (%v, %v)", has, err)
	}

	if err := bs.WriteChunk(ctx, multiNode.NodeID, 1, chunk1); err != nil {
		t.Fatalf("WriteChunk 1: %v", err)
	}
	if err := bs.VerifyFullHydrationMD5(ctx, multiNode.NodeID, upperMD5); err != nil {
		t.Fatalf("VerifyFullHydrationMD5 multi-chunk: %v", err)
	}

	// Corrupt 1 byte on disk -> ErrChecksumMismatch, deletes blob and clears chunks rows.
	blobFile := filepath.Join(blobsDir, "3")
	f, err := os.OpenFile(blobFile, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open blob to corrupt: %v", err)
	}
	if _, err := f.WriteAt([]byte{'X'}, 100); err != nil {
		_ = f.Close()
		t.Fatalf("corrupt byte: %v", err)
	}
	_ = f.Close()

	if err := bs.VerifyFullHydrationMD5(ctx, multiNode.NodeID, upperMD5); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("corrupted MD5 err = %v, want ErrChecksumMismatch", err)
	}
	if _, err := os.Lstat(blobFile); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("corrupted blob still exists after mismatch: %v", err)
	}
	for _, idx := range []int64{0, 1} {
		if has, err := bs.HasChunk(ctx, multiNode.NodeID, idx); err != nil || has {
			t.Fatalf("chunk %d still exists after MD5 purge: (%v, %v)", idx, has, err)
		}
	}
}

func TestINV_STORE_01_PermissionsAndSymlinkRejection(t *testing.T) {
	oldMask := syscall.Umask(0)
	defer syscall.Umask(oldMask)

	ctx := context.Background()
	st, _ := openTestStore(t)
	blobsDir := filepath.Join(t.TempDir(), "blobs-umask")
	bs, err := NewBlobStore(blobsDir, st)
	if err != nil {
		t.Fatalf("NewBlobStore under umask 0: %v", err)
	}

	dirInfo, err := os.Lstat(blobsDir)
	if err != nil {
		t.Fatalf("Lstat blobsDir: %v", err)
	}
	if got := dirInfo.Mode().Perm(); got != 0o700 {
		t.Fatalf("blobsDir mode = %04o, want 0700", got)
	}

	node, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("perm-1"),
		DriveName:   "perm.bin",
		Size:        128,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert node: %v", err)
	}
	if err := bs.WriteChunk(ctx, node.NodeID, 0, []byte("secret-bytes")); err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}
	blobPath := filepath.Join(blobsDir, "2")
	blobInfo, err := os.Lstat(blobPath)
	if err != nil {
		t.Fatalf("Lstat blob: %v", err)
	}
	if got := blobInfo.Mode().Perm(); got != 0o600 {
		t.Fatalf("blob mode = %04o, want 0600", got)
	}

	// Uncached chunk read fails cleanly.
	if _, err := bs.ReadChunk(ctx, node.NodeID, 1, 16); !errors.Is(err, ErrChunkNotCached) {
		t.Fatalf("uncached ReadChunk err = %v, want ErrChunkNotCached", err)
	}

	// Replace blob with symlink and verify WriteChunk / ReadChunk / AllocatedBytes / PunchHole reject it.
	if err := os.Remove(blobPath); err != nil {
		t.Fatalf("remove blob: %v", err)
	}
	if err := os.Symlink("/etc/hosts", blobPath); err != nil {
		t.Fatalf("symlink blob: %v", err)
	}
	if err := bs.WriteChunk(ctx, node.NodeID, 0, []byte("x")); !errors.Is(err, ErrBlobSymlink) {
		t.Fatalf("WriteChunk on symlink err = %v, want ErrBlobSymlink", err)
	}
	if _, err := bs.ReadChunk(ctx, node.NodeID, 0, 1); !errors.Is(err, ErrBlobSymlink) {
		t.Fatalf("ReadChunk on symlink err = %v, want ErrBlobSymlink", err)
	}
	if _, err := bs.AllocatedBytes(node.NodeID); !errors.Is(err, ErrBlobSymlink) {
		t.Fatalf("AllocatedBytes on symlink err = %v, want ErrBlobSymlink", err)
	}
	if err := bs.PunchHole(ctx, node.NodeID, 0); !errors.Is(err, ErrBlobSymlink) {
		t.Fatalf("PunchHole on symlink err = %v, want ErrBlobSymlink", err)
	}
}

func TestINV_STORE_01_PunchHoleCrashSafety(t *testing.T) {
	ctx := context.Background()
	st, bs, blobsDir := openTestBlobStore(t)

	node, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("punch-crash"),
		DriveName:   "punch.bin",
		Size:        ChunkSize + 512*1024,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert node: %v", err)
	}
	c0 := bytes.Repeat([]byte("P"), int(ChunkSize))
	c1 := bytes.Repeat([]byte("Q"), 512*1024)
	if err := bs.WriteChunk(ctx, node.NodeID, 0, c0); err != nil {
		t.Fatalf("WriteChunk 0: %v", err)
	}
	if err := bs.WriteChunk(ctx, node.NodeID, 1, c1); err != nil {
		t.Fatalf("WriteChunk 1: %v", err)
	}

	beforeAlloc, err := bs.AllocatedBytes(node.NodeID)
	if err != nil {
		t.Fatalf("AllocatedBytes before crash: %v", err)
	}

	// Simulate crash right after SQLite chunk delete commit, before unix.Fallocate.
	errPunchCrash := errors.New("simulated crash after DB commit before Fallocate")
	bs.faultBeforePunchFallocate = func(nodeID, chunkIndex int64) error {
		return errPunchCrash
	}
	if err := bs.PunchHole(ctx, node.NodeID, 0); !errors.Is(err, errPunchCrash) {
		t.Fatalf("PunchHole fault err = %v, want %v", err, errPunchCrash)
	}
	bs.faultBeforePunchFallocate = nil

	// Chunk 0 is already unmarked in SQLite so ReadChunk never serves stale/zero data.
	if has, err := bs.HasChunk(ctx, node.NodeID, 0); err != nil || has {
		t.Fatalf("HasChunk(0) after DB commit = (%v, %v), want (false, nil)", has, err)
	}
	if _, err := bs.ReadChunk(ctx, node.NodeID, 0, 16); !errors.Is(err, ErrChunkNotCached) {
		t.Fatalf("ReadChunk(0) after PunchHole DB commit err = %v, want ErrChunkNotCached", err)
	}

	// Startup Reconcile reclaims orphaned disk blocks of chunk 0 while preserving chunk 1.
	if err := bs.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile after PunchHole crash: %v", err)
	}
	afterAlloc, err := bs.AllocatedBytes(node.NodeID)
	if err != nil {
		t.Fatalf("AllocatedBytes after Reconcile: %v", err)
	}
	if afterAlloc >= beforeAlloc {
		t.Fatalf("expected Reconcile to reclaim unrecorded chunk 0 blocks: before=%d after=%d", beforeAlloc, afterAlloc)
	}
	got1, err := bs.ReadChunk(ctx, node.NodeID, 1, int64(len(c1)))
	if err != nil || !bytes.Equal(got1, c1) {
		t.Fatalf("chunk 1 corrupted after Reconcile: len=%d err=%v", len(got1), err)
	}
	if _, err := os.Lstat(filepath.Join(blobsDir, "2")); err != nil {
		t.Fatalf("blob file missing after partial hole reclaim: %v", err)
	}

	// INV-DATA-02: PunchHole must refuse dirty nodes.
	dirtyNode, err := st.InsertLocalNode(ctx, Node{
		ParentID:  intPtr(RootNodeID),
		LocalName: "dirty-nopunch.bin",
		Size:      1024,
		CanEdit:   true,
	})
	if err != nil {
		t.Fatalf("insert dirtyNode: %v", err)
	}
	if err := bs.WriteChunk(ctx, dirtyNode.NodeID, 0, []byte("keep-dirty")); err != nil {
		t.Fatalf("WriteChunk dirtyNode: %v", err)
	}
	if err := st.SetDirty(ctx, dirtyNode.NodeID, true); err != nil {
		t.Fatalf("SetDirty dirtyNode: %v", err)
	}
	if err := bs.PunchHole(ctx, dirtyNode.NodeID, 0); err == nil {
		t.Fatal("PunchHole unexpectedly succeeded on dirty node")
	}
	if has, err := bs.HasChunk(ctx, dirtyNode.NodeID, 0); err != nil || !has {
		t.Fatalf("dirty node chunk lost: (%v, %v)", has, err)
	}
}

func TestINV_DATA_02_ReclaimHardDeletedAndDirtyMD5(t *testing.T) {
	ctx := context.Background()
	st, bs, blobsDir := openTestBlobStore(t)

	// Hard-deleted node row: ReclaimTrashedOrRemoved cleans up its leftover blob.
	deletedNode, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("hard-del"),
		DriveName:   "gone.bin",
		Size:        128,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert deletedNode: %v", err)
	}
	if err := bs.WriteChunk(ctx, deletedNode.NodeID, 0, []byte("orphan-bytes")); err != nil {
		t.Fatalf("WriteChunk deletedNode: %v", err)
	}
	if _, err := st.Writer().ExecContext(ctx, `DELETE FROM nodes WHERE node_id = ?`, deletedNode.NodeID); err != nil {
		t.Fatalf("hard delete node: %v", err)
	}
	if err := bs.ReclaimTrashedOrRemoved(ctx, deletedNode.NodeID); err != nil {
		t.Fatalf("ReclaimTrashedOrRemoved hard-deleted node: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(blobsDir, "2")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected hard-deleted node blob removed (err=%v)", err)
	}

	// Dirty node MD5 mismatch must NOT purge dirty blob or chunk rows (INV-DATA-02).
	dirtyNode, err := st.InsertLocalNode(ctx, Node{
		ParentID:  intPtr(RootNodeID),
		LocalName: "dirty-md5.bin",
		Size:      11,
		CanEdit:   true,
	})
	if err != nil {
		t.Fatalf("insert dirtyNode: %v", err)
	}
	if err := bs.WriteChunk(ctx, dirtyNode.NodeID, 0, []byte("unsynced-ok")); err != nil {
		t.Fatalf("WriteChunk dirtyNode: %v", err)
	}
	if err := st.SetDirty(ctx, dirtyNode.NodeID, true); err != nil {
		t.Fatalf("SetDirty dirtyNode: %v", err)
	}
	if err := bs.VerifyFullHydrationMD5(ctx, dirtyNode.NodeID, "00000000000000000000000000000000"); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("dirty VerifyFullHydrationMD5 err = %v, want ErrChecksumMismatch", err)
	}
	if _, err := os.Lstat(filepath.Join(blobsDir, "3")); err != nil {
		t.Fatalf("dirty blob was wrongly purged on MD5 mismatch: %v", err)
	}
	if has, err := bs.HasChunk(ctx, dirtyNode.NodeID, 0); err != nil || !has {
		t.Fatalf("dirty chunk row was wrongly purged on MD5 mismatch: (%v, %v)", has, err)
	}
}

func TestINV_STORE_01_OverwriteCachedChunkFaultSafety(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)

	node, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("overwrite-slot"),
		DriveName:   "slot.bin",
		Size:        16,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}

	if err := bs.WriteChunk(ctx, node.NodeID, 0, []byte("AAAA")); err != nil {
		t.Fatalf("initial WriteChunk: %v", err)
	}
	got, err := bs.ReadChunk(ctx, node.NodeID, 0, 16)
	if err != nil || string(got) != "AAAA" {
		t.Fatalf("initial ReadChunk = (%q, %v), want AAAA", got, err)
	}

	errFault := errors.New("crash mid-replacement before commit")
	bs.faultBeforeCommit = func(nodeID, chunkIndex int64) error {
		return errFault
	}
	if err := bs.WriteChunk(ctx, node.NodeID, 0, []byte("BBBBBBBB")); !errors.Is(err, errFault) {
		t.Fatalf("replacement WriteChunk err = %v, want %v", err, errFault)
	}
	bs.faultBeforeCommit = nil

	// Old slot must have been invalidated before in-place overwrite, so HasChunk
	// is false and ReadChunk never returns mixed/stale bytes.
	if has, err := bs.HasChunk(ctx, node.NodeID, 0); err != nil || has {
		t.Fatalf("HasChunk after failed replacement = (%v, %v), want (false, nil)", has, err)
	}
	if _, err := bs.ReadChunk(ctx, node.NodeID, 0, 16); !errors.Is(err, ErrChunkNotCached) {
		t.Fatalf("ReadChunk after failed replacement err = %v, want ErrChunkNotCached", err)
	}
}

func TestINV_STORE_01_PreExistingBlobTriggersDirSync(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	// Nested non-existent blobs directory verifies ensurePrivateDir creates and syncs parent chain.
	blobsDir := filepath.Join(t.TempDir(), "nested", "blobs")
	bs, err := NewBlobStore(blobsDir, st)
	if err != nil {
		t.Fatalf("NewBlobStore nested: %v", err)
	}

	node, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("dirsync-node"),
		DriveName:   "dirsync.bin",
		Size:        ChunkSize + 100,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}

	// Simulate an existing blob left on disk from an earlier interrupted creation.
	blobPath := filepath.Join(blobsDir, "2")
	if err := os.WriteFile(blobPath, []byte("pre"), 0o600); err != nil {
		t.Fatalf("seed pre-existing blob: %v", err)
	}

	var synced []string
	bs.onSyncDir = func(dir string) {
		synced = append(synced, dir)
	}

	if err := bs.WriteChunk(ctx, node.NodeID, 0, []byte("chunk0")); err != nil {
		t.Fatalf("WriteChunk 0: %v", err)
	}
	if len(synced) != 1 || synced[0] != blobsDir {
		t.Fatalf("synced dirs after first write on pre-existing blob = %v, want [%s]", synced, blobsDir)
	}

	// Subsequent chunk write on same BlobStore instance skips redundant dir fsync.
	if err := bs.WriteChunk(ctx, node.NodeID, 1, []byte("chunk1")); err != nil {
		t.Fatalf("WriteChunk 1: %v", err)
	}
	if len(synced) != 1 {
		t.Fatalf("synced dirs after second write = %v, want count 1", synced)
	}
}

func TestINV_DATA_02_PunchHoleRefusesPinnedNodes(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)

	folder, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("pin-folder"),
		DriveName:   "pinned-dir",
		IsDir:       true,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
		DirectPin:   true,
	})
	if err != nil {
		t.Fatalf("upsert pinned folder: %v", err)
	}

	directFile, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("direct-pin-file"),
		DriveName:   "direct.bin",
		Size:        ChunkSize,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
		DirectPin:   true,
	})
	if err != nil {
		t.Fatalf("upsert directFile: %v", err)
	}

	inheritedFile, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(folder.NodeID),
		DriveID:     strPtr("inherited-pin-file"),
		DriveName:   "inherited.bin",
		Size:        ChunkSize,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert inheritedFile: %v", err)
	}

	block := bytes.Repeat([]byte("P"), int(ChunkSize))
	for _, id := range []int64{directFile.NodeID, inheritedFile.NodeID} {
		if err := bs.WriteChunk(ctx, id, 0, block); err != nil {
			t.Fatalf("WriteChunk(%d): %v", id, err)
		}
		if err := bs.PunchHole(ctx, id, 0); err == nil {
			t.Fatalf("PunchHole(%d) succeeded on pinned file, want refusal", id)
		}
		if has, err := bs.HasChunk(ctx, id, 0); err != nil || !has {
			t.Fatalf("chunk on pinned node %d lost after refused PunchHole: (%v, %v)", id, has, err)
		}
	}

	// Unpinning restores evictability via PunchHole.
	if err := st.SetDirectPin(ctx, directFile.NodeID, false); err != nil {
		t.Fatalf("unpin directFile: %v", err)
	}
	if err := bs.PunchHole(ctx, directFile.NodeID, 0); err != nil {
		t.Fatalf("PunchHole after unpin failed: %v", err)
	}
	if has, err := bs.HasChunk(ctx, directFile.NodeID, 0); err != nil || has {
		t.Fatalf("expected directFile chunk punched after unpin, got (%v, %v)", has, err)
	}
}

func TestINV_DATA_02_PunchHoleSerializesWithSetDirty(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)

	node, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("race-dirty-punch"),
		DriveName:   "race.bin",
		Size:        ChunkSize,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}

	payload := bytes.Repeat([]byte("R"), int(ChunkSize))
	for iter := 0; iter < 10; iter++ {
		if err := st.SetDirty(ctx, node.NodeID, false); err != nil {
			t.Fatalf("iter %d SetDirty(false): %v", iter, err)
		}
		if err := bs.WriteChunk(ctx, node.NodeID, 0, payload); err != nil {
			t.Fatalf("iter %d WriteChunk: %v", iter, err)
		}

		var wg sync.WaitGroup
		var punchErr, dirtyErr error
		start := make(chan struct{})
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			punchErr = bs.PunchHole(ctx, node.NodeID, 0)
		}()
		go func() {
			defer wg.Done()
			<-start
			dirtyErr = st.SetDirty(ctx, node.NodeID, true)
		}()
		close(start)
		wg.Wait()

		if dirtyErr != nil {
			t.Fatalf("iter %d SetDirty(true): %v", iter, dirtyErr)
		}
		has, err := bs.HasChunk(ctx, node.NodeID, 0)
		if err != nil {
			t.Fatalf("iter %d HasChunk: %v", iter, err)
		}
		if punchErr == nil && has {
			t.Fatalf("iter %d PunchHole succeeded yet chunk still cached", iter)
		}
		if punchErr != nil && !has {
			t.Fatalf("iter %d PunchHole failed (%v) yet chunk missing", iter, punchErr)
		}
		if has {
			got, rErr := bs.ReadChunk(ctx, node.NodeID, 0, ChunkSize)
			if rErr != nil || !bytes.Equal(got, payload) {
				t.Fatalf("iter %d cached chunk corrupted across race: err=%v len=%d", iter, rErr, len(got))
			}
		}
	}
}

func TestINV_DATA_02_ReconcilePreservesPendingNonTrashTrashedBlob(t *testing.T) {
	ctx := context.Background()
	st, bs, blobsDir := openTestBlobStore(t)

	// Clean trashed node with a pending non-trash upload op ('update') MUST survive Reconcile.
	pendingUpdate, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("reconcile-pending-update"),
		DriveName:   "keep-pending.bin",
		Size:        64,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
		Trashed:     true,
	})
	if err != nil {
		t.Fatalf("upsert pendingUpdate: %v", err)
	}
	if err := bs.WriteChunk(ctx, pendingUpdate.NodeID, 0, []byte("keep-trashed-pending-update")); err != nil {
		t.Fatalf("WriteChunk pendingUpdate: %v", err)
	}
	if _, err := st.Writer().ExecContext(
		ctx,
		`INSERT INTO upload_queue (op_type, node_id, created_at) VALUES ('update', ?, 1)`,
		pendingUpdate.NodeID,
	); err != nil {
		t.Fatalf("enqueue update op: %v", err)
	}

	// Clean trashed node with only a 'trash' op in upload_queue CAN be reclaimed.
	pendingTrashOnly, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("reconcile-pending-trash"),
		DriveName:   "drop-trash.bin",
		Size:        64,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
		Trashed:     true,
	})
	if err != nil {
		t.Fatalf("upsert pendingTrashOnly: %v", err)
	}
	if err := bs.WriteChunk(ctx, pendingTrashOnly.NodeID, 0, []byte("reclaimable-trash-only")); err != nil {
		t.Fatalf("WriteChunk pendingTrashOnly: %v", err)
	}
	if _, err := st.Writer().ExecContext(
		ctx,
		`INSERT INTO upload_queue (op_type, node_id, created_at) VALUES ('trash', ?, 1)`,
		pendingTrashOnly.NodeID,
	); err != nil {
		t.Fatalf("enqueue trash op: %v", err)
	}

	if err := bs.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	if has, err := bs.HasChunk(ctx, pendingUpdate.NodeID, 0); err != nil || !has {
		t.Fatalf("pendingUpdate chunk pruned by Reconcile: (%v, %v)", has, err)
	}
	if _, err := os.Lstat(filepath.Join(blobsDir, "2")); err != nil {
		t.Fatalf("pendingUpdate blob removed by Reconcile: %v", err)
	}
	if has, err := bs.HasChunk(ctx, pendingTrashOnly.NodeID, 0); err != nil || has {
		t.Fatalf("pendingTrashOnly chunk survived Reconcile: (%v, %v)", has, err)
	}
	if _, err := os.Lstat(filepath.Join(blobsDir, "3")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("pendingTrashOnly blob survived Reconcile (err=%v)", err)
	}
}

func TestINV_STORE_01_WithinSlotChunkTruncation(t *testing.T) {
	ctx := context.Background()
	st, bs, blobsDir := openTestBlobStore(t)

	node, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("within-slot-trunc"),
		DriveName:   "trunc.bin",
		Size:        ChunkSize + 100,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}

	c0 := bytes.Repeat([]byte("0"), int(ChunkSize))
	c1 := bytes.Repeat([]byte("1"), 100)
	if err := bs.WriteChunk(ctx, node.NodeID, 0, c0); err != nil {
		t.Fatalf("WriteChunk 0: %v", err)
	}
	if err := bs.WriteChunk(ctx, node.NodeID, 1, c1); err != nil {
		t.Fatalf("WriteChunk 1: %v", err)
	}

	// Extend blob beyond byte_len=100 on slot 1; ReadChunk must cap to recorded byte_len (100).
	blobPath := filepath.Join(blobsDir, "2")
	if err := os.Truncate(blobPath, ChunkSize+4096); err != nil {
		t.Fatalf("extend blob: %v", err)
	}
	got1, err := bs.ReadChunk(ctx, node.NodeID, 1, ChunkSize)
	if err != nil {
		t.Fatalf("ReadChunk 1: %v", err)
	}
	if len(got1) != 100 || !bytes.Equal(got1, c1) {
		t.Fatalf("ReadChunk 1 returned len %d, want 100", len(got1))
	}

	// Truncate mid-slot inside chunk 1 (to ChunkSize + 50, below byte_len=100 while > ChunkSize).
	if err := os.Truncate(blobPath, ChunkSize+50); err != nil {
		t.Fatalf("truncate mid-slot: %v", err)
	}
	if _, err := bs.ReadChunk(ctx, node.NodeID, 1, ChunkSize); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("ReadChunk 1 after mid-slot truncation err = %v, want io.ErrUnexpectedEOF", err)
	}

	// Reconcile must prune chunk 1 (truncated mid-slot) while preserving intact chunk 0.
	if err := bs.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if has0, err := bs.HasChunk(ctx, node.NodeID, 0); err != nil || !has0 {
		t.Fatalf("chunk 0 wrongly pruned: (%v, %v)", has0, err)
	}
	if has1, err := bs.HasChunk(ctx, node.NodeID, 1); err != nil || has1 {
		t.Fatalf("truncated chunk 1 still marked cached: (%v, %v)", has1, err)
	}
}

func TestINV_STORE_01_IOErrorsDoNotPurgeCache(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission EACCES test requires non-root user")
	}

	ctx := context.Background()
	st, bs, blobsDir := openTestBlobStore(t)

	payload := []byte("preserve-on-eio")
	sum := md5.Sum(payload)
	wantMD5 := hex.EncodeToString(sum[:])

	node, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("ioerr-md5"),
		DriveName:   "ioerr.bin",
		Size:        int64(len(payload)),
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}
	if err := bs.WriteChunk(ctx, node.NodeID, 0, payload); err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}

	blobPath := filepath.Join(blobsDir, "2")
	// #nosec G302 -- test verifies non-ENOENT open failure does not purge cache.
	if err := os.Chmod(blobPath, 0o000); err != nil {
		t.Fatalf("chmod 0000: %v", err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(blobPath, 0o600)
	})

	err = bs.VerifyFullHydrationMD5(ctx, node.NodeID, wantMD5)
	if err == nil || errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("VerifyFullHydrationMD5 err = %v, want non-mismatch I/O error", err)
	}
	if has, hErr := bs.HasChunk(ctx, node.NodeID, 0); hErr != nil || !has {
		t.Fatalf("chunk row purged on non-ENOENT error: (%v, %v)", has, hErr)
	}
	if _, lErr := os.Lstat(blobPath); lErr != nil {
		t.Fatalf("blob removed on non-ENOENT error: %v", lErr)
	}

	// regularBlobSize must also return EACCES rather than exists=false on unsearchable parent.
	noSearchDir := filepath.Join(t.TempDir(), "nosearch")
	if err := os.MkdirAll(noSearchDir, 0o700); err != nil {
		t.Fatalf("mkdir nosearch: %v", err)
	}
	hiddenFile := filepath.Join(noSearchDir, "2")
	if err := os.WriteFile(hiddenFile, payload, 0o600); err != nil {
		t.Fatalf("write hidden file: %v", err)
	}
	if err := os.Chmod(noSearchDir, 0o000); err != nil {
		t.Fatalf("chmod nosearch 0000: %v", err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(noSearchDir, 0o700)
	})

	if _, _, statErr := regularBlobSize(hiddenFile); statErr == nil || !errors.Is(statErr, os.ErrPermission) {
		t.Fatalf("regularBlobSize on unsearchable dir err = %v, want permission error", statErr)
	}
}

func TestINV_STORE_01_NewBlobStoreRetriesDirChainSync(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	base := t.TempDir()
	dirA := filepath.Join(base, "a")
	dirB := filepath.Join(dirA, "b")
	blobsDir := filepath.Join(dirB, "blobs")

	// Simulate first NewBlobStore failing partway up the directory chain after
	// MkdirAll already created nested/blobs.
	errFailChain := errors.New("simulated ancestor dir sync error")
	_, err := newBlobStore(blobsDir, st, func(dir string) error {
		if dir == dirA {
			return errFailChain
		}
		return nil
	})
	if !errors.Is(err, errFailChain) {
		t.Fatalf("initial newBlobStore err = %v, want %v", err, errFailChain)
	}

	// Retry sees blobsDir already exists on disk; it MUST still re-sync the full
	// user-owned directory chain before allowing WriteChunk fast paths.
	var retrySynced []string
	bs, err := newBlobStore(blobsDir, st, func(dir string) error {
		retrySynced = append(retrySynced, dir)
		return nil
	})
	if err != nil {
		t.Fatalf("retry newBlobStore: %v", err)
	}

	wantChain := map[string]bool{
		blobsDir: false,
		dirB:     false,
		dirA:     false,
		base:     false,
	}
	uid := os.Geteuid()
	for _, d := range retrySynced {
		if _, ok := wantChain[d]; ok {
			wantChain[d] = true
		}
		if info, stErr := os.Lstat(d); stErr == nil {
			if st, ok := info.Sys().(*syscall.Stat_t); ok && int(st.Uid) != uid {
				t.Fatalf("syncUserOwnedDirChain synced non-user-owned dir %s (uid=%d want=%d)", d, st.Uid, uid)
			}
		}
	}
	for d, seen := range wantChain {
		if !seen {
			t.Fatalf("retry NewBlobStore did not sync ancestor %s; synced=%v", d, retrySynced)
		}
	}

	// Once dirDurable is established, WriteChunk uses fast path (syncing blobsDir once for new file, not ancestor chain).
	node, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("chain-fastpath"),
		DriveName:   "fast.bin",
		Size:        32,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}
	var writeSynced []string
	bs.onSyncDirErr = nil
	bs.onSyncDir = func(dir string) {
		writeSynced = append(writeSynced, dir)
	}
	if err := bs.WriteChunk(ctx, node.NodeID, 0, []byte("fast-path")); err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}
	if len(writeSynced) != 1 || writeSynced[0] != blobsDir {
		t.Fatalf("WriteChunk synced dirs = %v, want only [%s]", writeSynced, blobsDir)
	}
}

func TestINV_STORE_01_CleanSlotOverwriteAfterUpsertInvalidation(t *testing.T) {
	ctx := context.Background()
	st, bs, blobsDir := openTestBlobStore(t)

	node, err := st.UpsertNode(ctx, Node{
		ParentID:         intPtr(RootNodeID),
		DriveID:          strPtr("clean-slot-reuse"),
		DriveName:        "reuse.bin",
		Size:             64,
		CanEdit:          true,
		CanDownload:      true,
		CanTrash:         true,
		RemoteRevisionID: "rev-1",
	})
	if err != nil {
		t.Fatalf("initial UpsertNode: %v", err)
	}
	oldData := []byte("old-rev1-bytes")
	if err := bs.WriteChunk(ctx, node.NodeID, 0, oldData); err != nil {
		t.Fatalf("initial WriteChunk: %v", err)
	}

	// Clean remote revision update deletes chunks row in SQLite while disk slot
	// [0..ChunkSize) still holds oldData on disk.
	if _, err := st.UpsertNode(ctx, Node{
		ParentID:         intPtr(RootNodeID),
		DriveID:          strPtr("clean-slot-reuse"),
		DriveName:        "reuse.bin",
		Size:             64,
		CanEdit:          true,
		CanDownload:      true,
		CanTrash:         true,
		RemoteRevisionID: "rev-2",
	}); err != nil {
		t.Fatalf("rev-2 UpsertNode: %v", err)
	}
	if has, err := bs.HasChunk(ctx, node.NodeID, 0); err != nil || has {
		t.Fatalf("expected chunk row absent after UpsertNode, got (%v, %v)", has, err)
	}

	// Even with chunk row already deleted, reusing the occupied disk slot must
	// trigger durable invalidation barrier before writing new bytes.
	checkpointHit := false
	errCheckpoint := errors.New("simulated checkpoint barrier failure")
	bs.faultBeforeCleanOverwriteCheckpoint = func(nodeID, chunkIndex int64) error {
		checkpointHit = true
		return errCheckpoint
	}
	if err := bs.WriteChunk(ctx, node.NodeID, 0, []byte("new-rev2-bytes")); !errors.Is(err, errCheckpoint) {
		t.Fatalf("WriteChunk with checkpoint fault err = %v, want %v", err, errCheckpoint)
	}
	if !checkpointHit {
		t.Fatal("WriteChunk did not invoke durable overwrite checkpoint when chunk row was already absent")
	}

	// Disk bytes must not have been overwritten when checkpoint barrier failed.
	onDisk, err := os.ReadFile(filepath.Join(blobsDir, "2"))
	if err != nil {
		t.Fatalf("read blob: %v", err)
	}
	if string(onDisk) != string(oldData) {
		t.Fatalf("blob bytes changed despite failed checkpoint: got %q want %q", onDisk, oldData)
	}

	bs.faultBeforeCleanOverwriteCheckpoint = nil
	newData := []byte("new-rev2-bytes")
	if err := bs.WriteChunk(ctx, node.NodeID, 0, newData); err != nil {
		t.Fatalf("WriteChunk rev-2: %v", err)
	}
	got, err := bs.ReadChunk(ctx, node.NodeID, 0, 64)
	if err != nil || string(got) != string(newData) {
		t.Fatalf("ReadChunk rev-2 = (%q, %v), want %q", got, err, newData)
	}
}

func TestINV_DATA_03_WriteChunkRejectsDirtyNode(t *testing.T) {
	ctx := context.Background()
	st, bs, blobsDir := openTestBlobStore(t)

	// 1. Existing cached clean file transitioned to dirty: WriteChunk MUST fail with
	// ErrDirtyNode and leave existing local dirty bytes and chunk rows untouched.
	node, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("dirty-reject"),
		DriveName:   "dirty-reject.bin",
		Size:        ChunkSize + 32,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}

	origChunk0 := bytes.Repeat([]byte("D"), 4096)
	origChunk1 := []byte("chunk1-stays-intact")
	if err := bs.WriteChunk(ctx, node.NodeID, 0, origChunk0); err != nil {
		t.Fatalf("WriteChunk 0: %v", err)
	}
	if err := bs.WriteChunk(ctx, node.NodeID, 1, origChunk1); err != nil {
		t.Fatalf("WriteChunk 1: %v", err)
	}
	if err := st.SetDirty(ctx, node.NodeID, true); err != nil {
		t.Fatalf("SetDirty: %v", err)
	}

	if err := bs.WriteChunk(ctx, node.NodeID, 0, []byte("remote-overwrite")); !errors.Is(err, ErrDirtyNode) {
		t.Fatalf("WriteChunk on dirty node err = %v, want ErrDirtyNode", err)
	}
	if has, err := bs.HasChunk(ctx, node.NodeID, 0); err != nil || !has {
		t.Fatalf("dirty chunk 0 lost after rejected WriteChunk: (%v, %v)", has, err)
	}
	got0, err := bs.ReadChunk(ctx, node.NodeID, 0, ChunkSize)
	if err != nil || !bytes.Equal(got0, origChunk0) {
		t.Fatalf("dirty chunk 0 altered after rejected WriteChunk: len=%d err=%v", len(got0), err)
	}
	got1, err := bs.ReadChunk(ctx, node.NodeID, 1, ChunkSize)
	if err != nil || !bytes.Equal(got1, origChunk1) {
		t.Fatalf("dirty chunk 1 altered after rejected WriteChunk: (%q, %v)", got1, err)
	}

	// 2. Newly created dirty local file without blob: WriteChunk MUST refuse with
	// ErrDirtyNode without creating blobs/<id> or chunks rows.
	localDirty, err := st.InsertLocalNode(ctx, Node{
		ParentID:  intPtr(RootNodeID),
		LocalName: "new-local-dirty.bin",
		Size:      64,
		CanEdit:   true,
		Dirty:     true,
	})
	if err != nil {
		t.Fatalf("InsertLocalNode: %v", err)
	}
	if err := bs.WriteChunk(ctx, localDirty.NodeID, 0, []byte("should-reject")); !errors.Is(err, ErrDirtyNode) {
		t.Fatalf("WriteChunk on new dirty node err = %v, want ErrDirtyNode", err)
	}
	if _, statErr := os.Lstat(filepath.Join(blobsDir, "3")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("rejected dirty WriteChunk created blob 3 (err=%v)", statErr)
	}
	if has, err := bs.HasChunk(ctx, localDirty.NodeID, 0); err != nil || has {
		t.Fatalf("rejected dirty WriteChunk created chunk row: (%v, %v)", has, err)
	}

	// 3. Dirty check runs before directory-chain checks so even an unavailable blobsDir
	// returns ErrDirtyNode immediately without attempting filesystem creation/sync.
	if err := os.RemoveAll(blobsDir); err != nil {
		t.Fatalf("RemoveAll blobsDir: %v", err)
	}
	if err := os.WriteFile(blobsDir, []byte("not-a-dir"), 0o600); err != nil {
		t.Fatalf("replace blobsDir with file: %v", err)
	}
	if err := bs.WriteChunk(ctx, localDirty.NodeID, 0, []byte("still-dirty")); !errors.Is(err, ErrDirtyNode) {
		t.Fatalf("WriteChunk on dirty node with broken blobsDir err = %v, want ErrDirtyNode", err)
	}
}

func TestINV_DATA_02_PunchHoleSerializesWithSetDirectPin(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)

	folder, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("pin-race-folder"),
		DriveName:   "race-folder",
		IsDir:       true,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert folder: %v", err)
	}
	pinnedFolder, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("pin-race-pinned-folder"),
		DriveName:   "pinned-folder",
		IsDir:       true,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
		DirectPin:   true,
	})
	if err != nil {
		t.Fatalf("upsert pinnedFolder: %v", err)
	}
	file, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(folder.NodeID),
		DriveID:     strPtr("pin-race-file"),
		DriveName:   "race-file.bin",
		Size:        ChunkSize,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert file: %v", err)
	}

	payload := bytes.Repeat([]byte("S"), int(ChunkSize))

	// 1. Deterministic handshake proving SetDirectPin waits on pinGate while PunchHole holds it.
	if err := bs.WriteChunk(ctx, file.NodeID, 0, payload); err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}
	inPunch := make(chan struct{})
	releasePunch := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(releasePunch) })

	bs.faultBeforePunchFallocate = func(nodeID, chunkIndex int64) error {
		close(inPunch)
		<-releasePunch
		return nil
	}
	waitEntered := make(chan struct{})
	var waitOnce sync.Once
	st.pinGate.onExclusiveWait = func() {
		waitOnce.Do(func() { close(waitEntered) })
	}

	punchDone := make(chan error, 1)
	go func() {
		punchDone <- bs.PunchHole(ctx, file.NodeID, 0)
	}()

	select {
	case <-inPunch:
	case err := <-punchDone:
		t.Fatalf("PunchHole returned before barrier: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for PunchHole barrier")
	}

	pinDone := make(chan error, 1)
	go func() {
		pinDone <- st.SetDirectPin(ctx, folder.NodeID, true)
	}()

	select {
	case <-waitEntered:
	case err := <-pinDone:
		t.Fatalf("SetDirectPin returned before entering pinGate wait (err=%v)", err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SetDirectPin to enter pinGate wait")
	}
	select {
	case err := <-pinDone:
		t.Fatalf("SetDirectPin committed while PunchHole held pinGate (err=%v)", err)
	case <-time.After(15 * time.Millisecond):
	}

	releaseOnce.Do(func() { close(releasePunch) })
	if err := <-punchDone; err != nil {
		t.Fatalf("PunchHole: %v", err)
	}
	if err := <-pinDone; err != nil {
		t.Fatalf("SetDirectPin: %v", err)
	}
	bs.faultBeforePunchFallocate = nil
	st.pinGate.onExclusiveWait = nil

	// 2. SetDirectPin honors canceled ctx immediately while PunchHole holds pinGate.
	if err := st.SetDirectPin(ctx, folder.NodeID, false); err != nil {
		t.Fatalf("unpin folder: %v", err)
	}
	if err := bs.WriteChunk(ctx, file.NodeID, 0, payload); err != nil {
		t.Fatalf("rewrite chunk before cancel test: %v", err)
	}

	inPunch2 := make(chan struct{})
	releasePunch2 := make(chan struct{})
	var releaseOnce2 sync.Once
	defer releaseOnce2.Do(func() { close(releasePunch2) })

	bs.faultBeforePunchFallocate = func(nodeID, chunkIndex int64) error {
		close(inPunch2)
		<-releasePunch2
		return nil
	}
	waitEntered2 := make(chan struct{})
	var waitOnce2 sync.Once
	st.pinGate.onExclusiveWait = func() {
		waitOnce2.Do(func() { close(waitEntered2) })
	}

	punchDone2 := make(chan error, 1)
	go func() {
		punchDone2 <- bs.PunchHole(ctx, file.NodeID, 0)
	}()

	select {
	case <-inPunch2:
	case err := <-punchDone2:
		t.Fatalf("PunchHole 2 returned before barrier: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for PunchHole 2 barrier")
	}

	waitCtx, cancelWait := context.WithCancel(ctx)
	defer cancelWait()
	cancelDone := make(chan error, 1)
	go func() {
		cancelDone <- st.SetDirectPin(waitCtx, folder.NodeID, true)
	}()

	select {
	case <-waitEntered2:
	case err := <-cancelDone:
		t.Fatalf("SetDirectPin returned before entering pinGate wait (err=%v)", err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SetDirectPin to enter pinGate wait")
	}

	cancelWait()
	select {
	case err := <-cancelDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("blocked SetDirectPin err = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SetDirectPin did not honor canceled context while blocked on pinGate")
	}

	releaseOnce2.Do(func() { close(releasePunch2) })
	if err := <-punchDone2; err != nil {
		t.Fatalf("PunchHole 2: %v", err)
	}
	bs.faultBeforePunchFallocate = nil
	st.pinGate.onExclusiveWait = nil

	gotFolder, err := st.GetNode(ctx, folder.NodeID)
	if err != nil {
		t.Fatalf("GetNode(folder): %v", err)
	}
	if gotFolder.DirectPin {
		t.Fatal("canceled SetDirectPin still set direct_pin=true")
	}

	// 3. UpsertNode moving file into pinnedFolder serializes via pinGate and subsequent PunchHole refuses.
	if err := bs.WriteChunk(ctx, file.NodeID, 0, payload); err != nil {
		t.Fatalf("rewrite chunk before UpsertNode serialization test: %v", err)
	}
	inPunch3 := make(chan struct{})
	releasePunch3 := make(chan struct{})
	var releaseOnce3 sync.Once
	defer releaseOnce3.Do(func() { close(releasePunch3) })

	bs.faultBeforePunchFallocate = func(nodeID, chunkIndex int64) error {
		close(inPunch3)
		<-releasePunch3
		return nil
	}
	moveWaitEntered := make(chan struct{})
	var moveWaitOnce sync.Once
	st.pinGate.onExclusiveWait = func() {
		moveWaitOnce.Do(func() { close(moveWaitEntered) })
	}

	punchDone3 := make(chan error, 1)
	go func() {
		punchDone3 <- bs.PunchHole(ctx, file.NodeID, 0)
	}()

	select {
	case <-inPunch3:
	case err := <-punchDone3:
		t.Fatalf("PunchHole 3 returned before barrier: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for PunchHole 3 barrier")
	}

	moveDone := make(chan error, 1)
	go func() {
		_, uErr := st.UpsertNode(ctx, Node{
			ParentID:    intPtr(pinnedFolder.NodeID),
			DriveID:     strPtr("pin-race-file"),
			DriveName:   "race-file.bin",
			Size:        ChunkSize,
			CanEdit:     true,
			CanDownload: true,
			CanTrash:    true,
		})
		moveDone <- uErr
	}()

	select {
	case <-moveWaitEntered:
	case err := <-moveDone:
		t.Fatalf("UpsertNode returned before entering pinGate wait (err=%v)", err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for UpsertNode to enter pinGate wait")
	}

	select {
	case err := <-moveDone:
		t.Fatalf("UpsertNode moved file while PunchHole held pinGate (err=%v)", err)
	case <-time.After(15 * time.Millisecond):
	}

	releaseOnce3.Do(func() { close(releasePunch3) })
	if err := <-punchDone3; err != nil {
		t.Fatalf("PunchHole 3: %v", err)
	}
	if err := <-moveDone; err != nil {
		t.Fatalf("UpsertNode move: %v", err)
	}
	bs.faultBeforePunchFallocate = nil
	st.pinGate.onExclusiveWait = nil

	// Once moved under pinnedFolder, rewriting chunk and calling PunchHole must refuse (INV-DATA-02).
	if err := bs.WriteChunk(ctx, file.NodeID, 0, payload); err != nil {
		t.Fatalf("rewrite chunk after move into pinnedFolder: %v", err)
	}
	if err := bs.PunchHole(ctx, file.NodeID, 0); err == nil {
		t.Fatal("PunchHole succeeded on file moved under pinned folder")
	}
	if has, hErr := bs.HasChunk(ctx, file.NodeID, 0); hErr != nil || !has {
		t.Fatalf("chunk lost after refused PunchHole on inherited pin: (%v, %v)", has, hErr)
	}
	if alloc, aErr := bs.AllocatedBytes(file.NodeID); aErr != nil || alloc == 0 {
		t.Fatalf("allocated bytes lost after refused PunchHole: alloc=%d err=%v", alloc, aErr)
	}
}

func TestINV_STORE_01_ReconcileCheckpointsBeforePunch(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)

	node, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("reconcile-cp-punch"),
		DriveName:   "cp.bin",
		Size:        2 * ChunkSize,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}

	block0 := bytes.Repeat([]byte("A"), 4096)
	block1 := bytes.Repeat([]byte("B"), 4096)
	if err := bs.WriteChunk(ctx, node.NodeID, 0, block0); err != nil {
		t.Fatalf("WriteChunk 0: %v", err)
	}
	if err := bs.WriteChunk(ctx, node.NodeID, 1, block1); err != nil {
		t.Fatalf("WriteChunk 1: %v", err)
	}

	beforeAlloc, err := bs.AllocatedBytes(node.NodeID)
	if err != nil || beforeAlloc == 0 {
		t.Fatalf("AllocatedBytes before = %d, err=%v", beforeAlloc, err)
	}

	// Simulate an uncheckpointed deletion of chunk 1 while chunk 0 remains tracked.
	if _, err := st.Writer().ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ? AND chunk_index = 1`, node.NodeID); err != nil {
		t.Fatalf("delete chunk 1: %v", err)
	}

	errCP := errors.New("simulated WAL checkpoint failure during reconcile")
	bs.faultBeforeReconcileCheckpoint = func(context.Context) error {
		return errCP
	}
	if err := bs.Reconcile(ctx); !errors.Is(err, errCP) {
		t.Fatalf("Reconcile with checkpoint fault err = %v, want %v", err, errCP)
	}
	bs.faultBeforeReconcileCheckpoint = nil

	midAlloc, err := bs.AllocatedBytes(node.NodeID)
	if err != nil {
		t.Fatalf("AllocatedBytes mid: %v", err)
	}
	if midAlloc != beforeAlloc {
		t.Fatalf("Reconcile punched blocks despite failed checkpoint barrier: got %d want %d", midAlloc, beforeAlloc)
	}

	// Once checkpoint succeeds, Reconcile reclaims uncached chunk 1 while keeping chunk 0.
	if err := bs.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile retry: %v", err)
	}
	afterAlloc, err := bs.AllocatedBytes(node.NodeID)
	if err != nil {
		t.Fatalf("AllocatedBytes after: %v", err)
	}
	if afterAlloc >= beforeAlloc || afterAlloc == 0 {
		t.Fatalf("expected afterAlloc strictly between 0 and %d, got %d", beforeAlloc, afterAlloc)
	}
	got0, err := bs.ReadChunk(ctx, node.NodeID, 0, ChunkSize)
	if err != nil || !bytes.Equal(got0, block0) {
		t.Fatalf("chunk 0 corrupted after Reconcile: err=%v len=%d", err, len(got0))
	}
}

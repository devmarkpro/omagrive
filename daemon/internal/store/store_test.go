package store

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func strPtr(s string) *string { return &s }
func intPtr(v int64) *int64   { return &v }

func openTestStore(t *testing.T) (*Store, string) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "index.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open(%q): %v", dbPath, err)
	}
	t.Cleanup(func() {
		_ = st.Close()
	})
	return st, dbPath
}

func assertConnPragmas(t *testing.T, ctx context.Context, q queryRunner, wantQueryOnly int) {
	t.Helper()

	var busyTimeout int
	if err := q.QueryRowContext(ctx, `PRAGMA busy_timeout`).Scan(&busyTimeout); err != nil {
		t.Fatalf("PRAGMA busy_timeout: %v", err)
	}
	if busyTimeout != 5000 {
		t.Fatalf("busy_timeout = %d, want 5000", busyTimeout)
	}

	var journalMode string
	if err := q.QueryRowContext(ctx, `PRAGMA journal_mode`).Scan(&journalMode); err != nil {
		t.Fatalf("PRAGMA journal_mode: %v", err)
	}
	if journalMode != "wal" {
		t.Fatalf("journal_mode = %q, want wal", journalMode)
	}

	var synchronous int
	if err := q.QueryRowContext(ctx, `PRAGMA synchronous`).Scan(&synchronous); err != nil {
		t.Fatalf("PRAGMA synchronous: %v", err)
	}
	if synchronous != 1 {
		t.Fatalf("synchronous = %d, want 1 (NORMAL)", synchronous)
	}

	var foreignKeys int
	if err := q.QueryRowContext(ctx, `PRAGMA foreign_keys`).Scan(&foreignKeys); err != nil {
		t.Fatalf("PRAGMA foreign_keys: %v", err)
	}
	if foreignKeys != 1 {
		t.Fatalf("foreign_keys = %d, want 1", foreignKeys)
	}

	var queryOnly int
	if err := q.QueryRowContext(ctx, `PRAGMA query_only`).Scan(&queryOnly); err != nil {
		t.Fatalf("PRAGMA query_only: %v", err)
	}
	if queryOnly != wantQueryOnly {
		t.Fatalf("query_only = %d, want %d", queryOnly, wantQueryOnly)
	}
}

func TestINV_STORE_02_DSNPragmasAndReaderReadOnly(t *testing.T) {
	ctx := context.Background()
	// Include spaces and URI meta-characters in directory path to verify URL escaping.
	dbPath := filepath.Join(t.TempDir(), "acct #1 dir", "index.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open(%q): %v", dbPath, err)
	}
	defer func() {
		if err := st.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	assertConnPragmas(t, ctx, st.Writer(), 0)

	// Hold max(4, NumCPU) simultaneous connections from Reader() so every pooled
	// SQLite connection is materialized and verified individually.
	poolCount := max(4, runtime.NumCPU())
	conns := make([]*sql.Conn, poolCount)
	for i := 0; i < poolCount; i++ {
		c, connErr := st.Reader().Conn(ctx)
		if connErr != nil {
			t.Fatalf("Reader().Conn[%d]: %v", i, connErr)
		}
		conns[i] = c
	}
	for i, c := range conns {
		assertConnPragmas(t, ctx, c, 1)
		if _, writeErr := c.ExecContext(
			ctx,
			`UPDATE sync_state SET paused = 1 WHERE id = 1`,
		); writeErr == nil {
			_ = c.Close()
			t.Fatalf("reader pool conn[%d] unexpectedly permitted UPDATE despite query_only=1", i)
		}
		_ = c.Close()
	}

	if _, insErr := st.Reader().ExecContext(
		ctx,
		`INSERT INTO nodes (parent_id, drive_name, local_name) VALUES (1, 'bad', 'bad')`,
	); insErr == nil {
		t.Fatal("Reader() unexpectedly permitted INSERT")
	}
}

func TestINV_STORE_02_RootNodeAndReopenPersistence(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openTestStore(t)

	var userVersion int
	if err := st.Reader().QueryRowContext(ctx, `PRAGMA user_version`).Scan(&userVersion); err != nil {
		t.Fatalf("PRAGMA user_version: %v", err)
	}
	if userVersion != SchemaVersion {
		t.Fatalf("user_version = %d, want %d", userVersion, SchemaVersion)
	}

	root, err := st.GetNode(ctx, RootNodeID)
	if err != nil {
		t.Fatalf("GetNode(1): %v", err)
	}
	if root.NodeID != 1 || root.ParentID != nil || !root.IsDir || root.CanTrash {
		t.Fatalf("unexpected root row: %+v", root)
	}

	// Child inserts must start after reserved node_id = 1.
	child, err := st.InsertLocalNode(ctx, Node{
		ParentID:  intPtr(RootNodeID),
		LocalName: "notes.txt",
		Size:      42,
		MTime:     123456,
		CanEdit:   true,
		CanTrash:  true,
		Dirty:     true,
	})
	if err != nil {
		t.Fatalf("InsertLocalNode: %v", err)
	}
	if child.NodeID != 2 {
		t.Fatalf("first child NodeID = %d, want 2", child.NodeID)
	}

	// Verify upload_queue op_type CHECK constraint and ON DELETE SET NULL.
	if _, badOpErr := st.Writer().ExecContext(
		ctx,
		`INSERT INTO upload_queue (op_type, node_id, created_at) VALUES ('invalid', ?, 1)`,
		child.NodeID,
	); badOpErr == nil {
		t.Fatal("upload_queue allowed invalid op_type")
	}
	if _, opErr := st.Writer().ExecContext(
		ctx,
		`INSERT INTO upload_queue (op_type, node_id, target_drive_id, created_at) VALUES ('trash', ?, 'drv-trash-1', 100)`,
		child.NodeID,
	); opErr != nil {
		t.Fatalf("insert upload_queue trash op: %v", opErr)
	}
	if _, delErr := st.Writer().ExecContext(ctx, `DELETE FROM nodes WHERE node_id = ?`, child.NodeID); delErr != nil {
		t.Fatalf("delete child node: %v", delErr)
	}
	var opNodeID sql.NullInt64
	var targetDriveID string
	if err := st.Reader().QueryRowContext(
		ctx,
		`SELECT node_id, target_drive_id FROM upload_queue WHERE target_drive_id = 'drv-trash-1'`,
	).Scan(&opNodeID, &targetDriveID); err != nil {
		t.Fatalf("query detached upload_queue op: %v", err)
	}
	if opNodeID.Valid {
		t.Fatalf("expected upload_queue.node_id = NULL after ON DELETE SET NULL, got %d", opNodeID.Int64)
	}

	// Reinsert Drive-backed child and update sync_state, then reopen DB.
	driveChild, err := st.UpsertNode(ctx, Node{
		ParentID:         intPtr(RootNodeID),
		DriveID:          strPtr("drive-id-1"),
		DriveName:        "report.pdf",
		MimeType:         "application/pdf",
		Size:             4096,
		MTime:            987654321,
		CanEdit:          true,
		CanDownload:      true,
		CanTrash:         true,
		BaseRevisionID:   "rev-1",
		BaseMD5:          "abc123",
		RemoteRevisionID: "rev-1",
		RemoteMD5:        "abc123",
	})
	if err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}

	updatedState, err := st.UpdateSyncState(ctx, func(ss *SyncState) error {
		ss.RootDriveID = "root-drive-id"
		ss.StartPageToken = "page-100"
		ss.Paused = true
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateSyncState: %v", err)
	}
	if updatedState.StateGen != 2 {
		t.Fatalf("StateGen = %d, want 2", updatedState.StateGen)
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen Open: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	gotByID, err := reopened.GetByDriveID(ctx, "drive-id-1")
	if err != nil {
		t.Fatalf("GetByDriveID after reopen: %v", err)
	}
	if gotByID.NodeID != driveChild.NodeID || gotByID.LocalName != "report.pdf" || gotByID.BaseRevisionID != "rev-1" {
		t.Fatalf("reopened node mismatch: %+v", gotByID)
	}

	gotLookup, err := reopened.LookupChild(ctx, RootNodeID, "report.pdf")
	if err != nil {
		t.Fatalf("LookupChild after reopen: %v", err)
	}
	if gotLookup.NodeID != driveChild.NodeID {
		t.Fatalf("LookupChild NodeID = %d, want %d", gotLookup.NodeID, driveChild.NodeID)
	}

	children, err := reopened.ListChildren(ctx, RootNodeID)
	if err != nil {
		t.Fatalf("ListChildren after reopen: %v", err)
	}
	if len(children) != 1 || children[0].NodeID != driveChild.NodeID {
		t.Fatalf("ListChildren = %+v, want [report.pdf]", children)
	}

	gotState, err := reopened.GetSyncState(ctx)
	if err != nil {
		t.Fatalf("GetSyncState after reopen: %v", err)
	}
	if gotState != updatedState {
		t.Fatalf("reopened SyncState = %+v, want %+v", gotState, updatedState)
	}

	if _, err := reopened.GetNode(ctx, 9999); !errors.Is(err, ErrNotFound) || !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("missing GetNode err = %v, want ErrNotFound and sql.ErrNoRows", err)
	}

	// InsertLocalNode preserves exact intent and rejects duplicate active local_name.
	if _, dupErr := reopened.InsertLocalNode(ctx, Node{
		ParentID:  intPtr(RootNodeID),
		LocalName: "report.pdf",
		CanEdit:   true,
	}); dupErr == nil {
		t.Fatal("InsertLocalNode unexpectedly allowed duplicate active local_name")
	}

	// CHECK constraint rejects NULL parent_id for node_id > 1.
	if _, chkErr := reopened.Writer().ExecContext(
		ctx,
		`INSERT INTO nodes (parent_id, drive_name, local_name) VALUES (NULL, 'orphan', 'orphan')`,
	); chkErr == nil {
		t.Fatal("nodes CHECK constraint unexpectedly allowed parent_id=NULL for node_id > 1")
	}
}

func TestINV_STORE_02_ConcurrentReaderWriterStress(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	folder, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("folder-stress"),
		DriveName:   "Stress",
		IsDir:       true,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("UpsertNode folder: %v", err)
	}

	var wg sync.WaitGroup
	// 2 writer goroutines: upserts + sync_state updates + access flushes.
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			id := fmt.Sprintf("drv-%d", i)
			node, upErr := st.UpsertNode(ctx, Node{
				ParentID:    intPtr(folder.NodeID),
				DriveID:     strPtr(id),
				DriveName:   fmt.Sprintf("file-%02d.txt", i),
				Size:        int64(i * 100),
				CanEdit:     true,
				CanDownload: true,
				CanTrash:    true,
			})
			if upErr != nil {
				t.Errorf("UpsertNode %s: %v", id, upErr)
				return
			}
			st.TouchAccess(node.NodeID, int64(1000+i))
			if i%5 == 0 {
				if flushErr := st.FlushAccessTimes(ctx); flushErr != nil {
					t.Errorf("FlushAccessTimes: %v", flushErr)
					return
				}
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 25; i++ {
			if _, upErr := st.UpdateSyncState(ctx, func(ss *SyncState) error {
				ss.StartPageToken = fmt.Sprintf("tok-%d", i)
				return nil
			}); upErr != nil {
				t.Errorf("UpdateSyncState: %v", upErr)
				return
			}
		}
	}()

	// 6 concurrent reader goroutines exercising reader pool.
	for r := 0; r < 6; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if _, listErr := st.ListChildren(ctx, folder.NodeID); listErr != nil {
					t.Errorf("ListChildren: %v", listErr)
					return
				}
				if _, stateErr := st.GetSyncState(ctx); stateErr != nil {
					t.Errorf("GetSyncState: %v", stateErr)
					return
				}
			}
		}()
	}

	wg.Wait()
	children, err := st.ListChildren(ctx, folder.NodeID)
	if err != nil {
		t.Fatalf("final ListChildren: %v", err)
	}
	if len(children) != 40 {
		t.Fatalf("final child count = %d, want 40", len(children))
	}
}

func TestINV_STORE_02_BatchedAccessFlushAndClose(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "access.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	n1, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("acc-1"),
		DriveName:   "a.bin",
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("UpsertNode n1: %v", err)
	}

	// Empty flush should be a cheap no-op.
	if err := st.FlushAccessTimes(ctx); err != nil {
		t.Fatalf("empty FlushAccessTimes: %v", err)
	}

	// Coalesce multiple timestamps keeping the newest monotonic value.
	st.TouchAccess(n1.NodeID, 2000)
	st.TouchAccess(n1.NodeID, 5000)
	st.TouchAccess(n1.NodeID, 3000)

	before, err := st.GetNode(ctx, n1.NodeID)
	if err != nil {
		t.Fatalf("GetNode before flush: %v", err)
	}
	if before.LastAccessed != 0 {
		t.Fatalf("LastAccessed before flush = %d, want 0", before.LastAccessed)
	}

	if err := st.FlushAccessTimes(ctx); err != nil {
		t.Fatalf("FlushAccessTimes: %v", err)
	}
	after, err := st.GetNode(ctx, n1.NodeID)
	if err != nil {
		t.Fatalf("GetNode after flush: %v", err)
	}
	if after.LastAccessed != 5000 {
		t.Fatalf("LastAccessed after flush = %d, want 5000", after.LastAccessed)
	}

	// Touch again without explicit flush and verify Store.Close() flushes it.
	tsOnClose := time.Now().UnixNano()
	if tsOnClose <= 5000 {
		tsOnClose = 6000
	}
	st.TouchAccess(n1.NodeID, tsOnClose)
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen Open: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	persisted, err := reopened.GetNode(ctx, n1.NodeID)
	if err != nil {
		t.Fatalf("GetNode after close flush: %v", err)
	}
	if persisted.LastAccessed != tsOnClose {
		t.Fatalf("LastAccessed after Close() = %d, want %d", persisted.LastAccessed, tsOnClose)
	}
}

func TestINV_STORE_02_OpenDirectoryHardening(t *testing.T) {
	base := t.TempDir()

	realDir := filepath.Join(base, "real-acct")
	if err := os.MkdirAll(realDir, 0o700); err != nil {
		t.Fatalf("MkdirAll realDir: %v", err)
	}
	symDir := filepath.Join(base, "sym-acct")
	if err := os.Symlink(realDir, symDir); err != nil {
		t.Fatalf("Symlink symDir: %v", err)
	}
	if _, err := Open(filepath.Join(symDir, "index.db")); !errors.Is(err, ErrBlobSymlink) {
		t.Fatalf("Open on symlinked parent dir err = %v, want ErrBlobSymlink", err)
	}

	permDir := filepath.Join(base, "permissive-acct")
	if err := os.MkdirAll(permDir, 0o755); err != nil {
		t.Fatalf("MkdirAll permDir: %v", err)
	}
	if err := os.Chmod(permDir, 0o755); err != nil {
		t.Fatalf("Chmod 0755: %v", err)
	}
	st, err := Open(filepath.Join(permDir, "index.db"))
	if err != nil {
		t.Fatalf("Open on 0755 dir: %v", err)
	}
	_ = st.Close()
	info, err := os.Lstat(permDir)
	if err != nil {
		t.Fatalf("Lstat permDir: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o700 {
		t.Fatalf("Open did not tighten parent dir to 0700: got %04o", got)
	}
}

func TestINV_DATA_03_UpsertDirtyNodePreservesLocalState(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	otherFolder, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("drv-other-folder"),
		DriveName:   "Other",
		IsDir:       true,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("upsert otherFolder: %v", err)
	}

	orig, err := st.UpsertNode(ctx, Node{
		ParentID:         intPtr(RootNodeID),
		DriveID:          strPtr("drv-dirty-conflict"),
		DriveName:        "notes.txt",
		MimeType:         "text/plain",
		Size:             100,
		MTime:            1000,
		CanEdit:          true,
		CanDownload:      true,
		CanTrash:         true,
		BaseRevisionID:   "rev-base",
		BaseMD5:          "md5-base",
		RemoteRevisionID: "rev-base",
		RemoteMD5:        "md5-base",
		WebViewLink:      "https://drive.google.com/file/d/old",
	})
	if err != nil {
		t.Fatalf("upsert orig: %v", err)
	}

	// Simulate local dirty edit (modified size, mtime, local_name, dirty=1).
	if _, err := st.Writer().ExecContext(
		ctx,
		`UPDATE nodes SET dirty = 1, size = 250, mtime = 2000, local_name = 'notes-local.txt' WHERE node_id = ?`,
		orig.NodeID,
	); err != nil {
		t.Fatalf("mark dirty: %v", err)
	}

	// Apply remote change via UpsertNode: local state and base_* must stay untouched,
	// while remote_* and capabilities update and remote_changed = 1 (INV-DATA-03).
	updated, err := st.UpsertNode(ctx, Node{
		ParentID:         intPtr(otherFolder.NodeID),
		DriveID:          strPtr("drv-dirty-conflict"),
		DriveName:        "notes-remote.txt",
		MimeType:         "text/markdown",
		Size:             999,
		MTime:            9999,
		CanEdit:          false,
		CanDownload:      true,
		CanTrash:         false,
		BaseRevisionID:   "rev-should-not-overwrite",
		BaseMD5:          "md5-should-not-overwrite",
		RemoteRevisionID: "rev-remote-2",
		RemoteMD5:        "md5-remote-2",
		WebViewLink:      "https://drive.google.com/file/d/new",
	})
	if err != nil {
		t.Fatalf("remote UpsertNode on dirty node: %v", err)
	}

	if updated.ParentID == nil || *updated.ParentID != RootNodeID {
		t.Fatalf("dirty node ParentID changed to %v, want %d", updated.ParentID, RootNodeID)
	}
	if updated.DriveName != "notes.txt" || updated.LocalName != "notes-local.txt" {
		t.Fatalf("dirty node names overwritten: drive=%q local=%q", updated.DriveName, updated.LocalName)
	}
	if updated.Size != 250 || updated.MTime != 2000 {
		t.Fatalf("dirty node size/mtime overwritten: size=%d mtime=%d", updated.Size, updated.MTime)
	}
	if updated.BaseRevisionID != "rev-base" || updated.BaseMD5 != "md5-base" {
		t.Fatalf("dirty node base_* overwritten: rev=%q md5=%q", updated.BaseRevisionID, updated.BaseMD5)
	}
	if !updated.Dirty || !updated.RemoteChanged {
		t.Fatalf("expected Dirty=true and RemoteChanged=true, got dirty=%v remoteChanged=%v", updated.Dirty, updated.RemoteChanged)
	}
	if updated.RemoteRevisionID != "rev-remote-2" || updated.RemoteMD5 != "md5-remote-2" {
		t.Fatalf("remote_* not updated: rev=%q md5=%q", updated.RemoteRevisionID, updated.RemoteMD5)
	}
	if updated.CanEdit || updated.CanTrash || updated.WebViewLink != "https://drive.google.com/file/d/new" {
		t.Fatalf("capabilities/link not updated on dirty node: %+v", updated)
	}
}

func TestINV_STORE_02_CloseWaitsForInFlightFlush(t *testing.T) {
	t.Run("first_flush_commits_after_barrier", func(t *testing.T) {
		ctx := context.Background()
		st, dbPath := openTestStore(t)

		node, err := st.UpsertNode(ctx, Node{
			ParentID:    intPtr(RootNodeID),
			DriveID:     strPtr("barrier-commit"),
			DriveName:   "barrier1.bin",
			Size:        100,
			CanEdit:     true,
			CanDownload: true,
			CanTrash:    true,
		})
		if err != nil {
			t.Fatalf("UpsertNode: %v", err)
		}

		const wantTS int64 = 424242
		st.TouchAccess(node.NodeID, wantTS)

		detached := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		defer releaseOnce.Do(func() { close(release) })

		st.flushBeforeWriteHook = func(context.Context) error {
			close(detached)
			<-release
			return nil
		}

		closeEntered := make(chan struct{})
		st.closeBeforeWaitHook = func() {
			close(closeEntered)
		}

		flushErrCh := make(chan error, 1)
		go func() {
			flushErrCh <- st.FlushAccessTimes(ctx)
		}()

		select {
		case <-detached:
		case err := <-flushErrCh:
			t.Fatalf("FlushAccessTimes returned before barrier: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for FlushAccessTimes to reach barrier")
		}

		closeErrCh := make(chan error, 1)
		go func() {
			closeErrCh <- st.Close()
		}()

		select {
		case <-closeEntered:
		case err := <-closeErrCh:
			t.Fatalf("Close returned before reaching flushGate wait: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for Close to reach flushGate wait")
		}

		select {
		case err := <-closeErrCh:
			t.Fatalf("Close returned prematurely while flush held gate: %v", err)
		case <-time.After(15 * time.Millisecond):
		}

		releaseOnce.Do(func() { close(release) })
		if err := <-flushErrCh; err != nil {
			t.Fatalf("FlushAccessTimes: %v", err)
		}
		if err := <-closeErrCh; err != nil {
			t.Fatalf("Close: %v", err)
		}

		reopened, err := Open(dbPath)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer func() { _ = reopened.Close() }()
		got, err := reopened.GetNode(ctx, node.NodeID)
		if err != nil {
			t.Fatalf("GetNode: %v", err)
		}
		if got.LastAccessed != wantTS {
			t.Fatalf("LastAccessed = %d, want %d", got.LastAccessed, wantTS)
		}
	})

	t.Run("failed_in_flight_flush_restores_for_close", func(t *testing.T) {
		ctx := context.Background()
		st, dbPath := openTestStore(t)

		node, err := st.UpsertNode(ctx, Node{
			ParentID:    intPtr(RootNodeID),
			DriveID:     strPtr("barrier-fail-restore"),
			DriveName:   "barrier2.bin",
			Size:        100,
			CanEdit:     true,
			CanDownload: true,
			CanTrash:    true,
		})
		if err != nil {
			t.Fatalf("UpsertNode: %v", err)
		}

		const wantTS int64 = 737373
		st.TouchAccess(node.NodeID, wantTS)

		detached := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		defer releaseOnce.Do(func() { close(release) })

		var once sync.Once
		simulatedErr := errors.New("simulated writer error")
		st.flushBeforeWriteHook = func(context.Context) error {
			triggered := false
			once.Do(func() {
				triggered = true
				close(detached)
				<-release
			})
			if triggered {
				return simulatedErr
			}
			return nil
		}

		closeEntered := make(chan struct{})
		st.closeBeforeWaitHook = func() {
			close(closeEntered)
		}

		flushErrCh := make(chan error, 1)
		go func() {
			flushErrCh <- st.FlushAccessTimes(ctx)
		}()

		select {
		case <-detached:
		case err := <-flushErrCh:
			t.Fatalf("FlushAccessTimes returned before barrier: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for FlushAccessTimes to reach barrier")
		}

		closeErrCh := make(chan error, 1)
		go func() {
			closeErrCh <- st.Close()
		}()

		select {
		case <-closeEntered:
		case err := <-closeErrCh:
			t.Fatalf("Close returned before reaching flushGate wait: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for Close to reach flushGate wait")
		}

		select {
		case err := <-closeErrCh:
			t.Fatalf("Close returned prematurely while failing flush held gate: %v", err)
		case <-time.After(15 * time.Millisecond):
		}

		releaseOnce.Do(func() { close(release) })
		if err := <-flushErrCh; !errors.Is(err, simulatedErr) {
			t.Fatalf("FlushAccessTimes err = %v, want %v", err, simulatedErr)
		}
		if err := <-closeErrCh; err != nil {
			t.Fatalf("Close: %v", err)
		}

		reopened, err := Open(dbPath)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer func() { _ = reopened.Close() }()
		got, err := reopened.GetNode(ctx, node.NodeID)
		if err != nil {
			t.Fatalf("GetNode: %v", err)
		}
		if got.LastAccessed != wantTS {
			t.Fatalf("LastAccessed = %d, want %d", got.LastAccessed, wantTS)
		}
	})

	t.Run("waiting_flush_honors_canceled_context", func(t *testing.T) {
		ctx := context.Background()
		st, dbPath := openTestStore(t)

		node, err := st.UpsertNode(ctx, Node{
			ParentID:    intPtr(RootNodeID),
			DriveID:     strPtr("barrier-ctx-cancel"),
			DriveName:   "barrier3.bin",
			Size:        100,
			CanEdit:     true,
			CanDownload: true,
			CanTrash:    true,
		})
		if err != nil {
			t.Fatalf("UpsertNode: %v", err)
		}

		st.TouchAccess(node.NodeID, 1001)
		detached := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		defer releaseOnce.Do(func() { close(release) })

		var once sync.Once
		st.flushBeforeWriteHook = func(context.Context) error {
			once.Do(func() {
				close(detached)
				<-release
			})
			return nil
		}

		flush1ErrCh := make(chan error, 1)
		go func() {
			flush1ErrCh <- st.FlushAccessTimes(ctx)
		}()

		select {
		case <-detached:
		case err := <-flush1ErrCh:
			t.Fatalf("flush 1 returned before barrier: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for flush 1 barrier")
		}

		// Queue a newer access timestamp while flush 1 holds flushGate.
		const newerTS int64 = 9009
		st.TouchAccess(node.NodeID, newerTS)

		waitEntered := make(chan struct{})
		var waitOnce sync.Once
		st.flushBeforeGateWaitHook = func() {
			waitOnce.Do(func() { close(waitEntered) })
		}

		waitCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		waitErrCh := make(chan error, 1)
		go func() {
			waitErrCh <- st.FlushAccessTimes(waitCtx)
		}()

		select {
		case <-waitEntered:
		case err := <-waitErrCh:
			t.Fatalf("waiting FlushAccessTimes exited before blocking on flushGate: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for second FlushAccessTimes to block on flushGate")
		}

		cancel()
		select {
		case err := <-waitErrCh:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("waiting FlushAccessTimes err = %v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("waiting FlushAccessTimes did not return promptly on context cancellation")
		}

		// Releasing flush 1 and closing must flush untouched newerTS.
		st.flushBeforeGateWaitHook = nil
		releaseOnce.Do(func() { close(release) })
		if err := <-flush1ErrCh; err != nil {
			t.Fatalf("flush 1: %v", err)
		}
		if err := st.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		reopened, err := Open(dbPath)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer func() { _ = reopened.Close() }()
		got, err := reopened.GetNode(ctx, node.NodeID)
		if err != nil {
			t.Fatalf("GetNode: %v", err)
		}
		if got.LastAccessed != newerTS {
			t.Fatalf("LastAccessed = %d, want %d (canceled waiting flush must not drain pending)", got.LastAccessed, newerTS)
		}
	})

	t.Run("close_times_out_then_retries_cleanly", func(t *testing.T) {
		ctx := context.Background()
		st, dbPath := openTestStore(t)

		node, err := st.UpsertNode(ctx, Node{
			ParentID:    intPtr(RootNodeID),
			DriveID:     strPtr("close-timeout-retry"),
			DriveName:   "barrier4.bin",
			Size:        100,
			CanEdit:     true,
			CanDownload: true,
			CanTrash:    true,
		})
		if err != nil {
			t.Fatalf("UpsertNode: %v", err)
		}

		st.closeTimeout = 25 * time.Millisecond
		st.TouchAccess(node.NodeID, 1001)

		detached := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		defer releaseOnce.Do(func() { close(release) })

		var once sync.Once
		st.flushBeforeWriteHook = func(context.Context) error {
			once.Do(func() {
				close(detached)
				<-release
			})
			return nil
		}

		flush1ErrCh := make(chan error, 1)
		go func() {
			flush1ErrCh <- st.FlushAccessTimes(ctx)
		}()

		select {
		case <-detached:
		case err := <-flush1ErrCh:
			t.Fatalf("flush 1 returned before barrier: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for flush 1 barrier")
		}

		const finalTS int64 = 8080
		st.TouchAccess(node.NodeID, finalTS)

		close1ErrCh := make(chan error, 1)
		go func() {
			close1ErrCh <- st.Close()
		}()
		select {
		case closeErr := <-close1ErrCh:
			if !errors.Is(closeErr, context.DeadlineExceeded) {
				t.Fatalf("timed-out Close err = %v, want context.DeadlineExceeded", closeErr)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("contended Close blocked instead of timing out")
		}

		// Pools MUST remain open after Close gate timeout.
		if _, gErr := st.GetNode(ctx, node.NodeID); gErr != nil {
			t.Fatalf("GetNode failed after Close gate timeout: %v", gErr)
		}

		releaseOnce.Do(func() { close(release) })
		if err := <-flush1ErrCh; err != nil {
			t.Fatalf("flush 1: %v", err)
		}

		st.closeTimeout = 5 * time.Second
		origReader := st.Reader()
		origWriter := st.Writer()

		if err := st.Close(); err != nil {
			t.Fatalf("retry Close: %v", err)
		}
		if err := st.Close(); err != nil {
			t.Fatalf("idempotent third Close: %v", err)
		}
		for _, pair := range []struct {
			name string
			err  error
		}{
			{"reader", origReader.Ping()},
			{"writer", origWriter.Ping()},
		} {
			if pair.err == nil || pair.err.Error() != "sql: database is closed" {
				t.Fatalf("%s.Ping() after Close = %v, want %q", pair.name, pair.err, "sql: database is closed")
			}
		}

		reopened, err := Open(dbPath)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer func() { _ = reopened.Close() }()
		got, err := reopened.GetNode(ctx, node.NodeID)
		if err != nil {
			t.Fatalf("GetNode: %v", err)
		}
		if got.LastAccessed != finalTS {
			t.Fatalf("LastAccessed = %d, want %d", got.LastAccessed, finalTS)
		}
	})

	t.Run("deadline_expired_during_final_flush_keeps_pools_open_and_retryable", func(t *testing.T) {
		ctx := context.Background()
		st, dbPath := openTestStore(t)

		node, err := st.UpsertNode(ctx, Node{
			ParentID:    intPtr(RootNodeID),
			DriveID:     strPtr("close-final-flush-timeout"),
			DriveName:   "barrier-final.bin",
			Size:        100,
			CanEdit:     true,
			CanDownload: true,
			CanTrash:    true,
		})
		if err != nil {
			t.Fatalf("UpsertNode: %v", err)
		}

		const wantTS int64 = 6060
		st.closeTimeout = 25 * time.Millisecond
		st.TouchAccess(node.NodeID, wantTS)
		st.flushBeforeWriteHook = func(hCtx context.Context) error {
			<-hCtx.Done()
			return hCtx.Err()
		}

		origReader := st.Reader()
		origWriter := st.Writer()

		closeErrCh := make(chan error, 1)
		go func() {
			closeErrCh <- st.Close()
		}()
		select {
		case closeErr := <-closeErrCh:
			if !errors.Is(closeErr, context.DeadlineExceeded) {
				t.Fatalf("Close with expired final flush err = %v, want context.DeadlineExceeded", closeErr)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Close blocked waiting for final flush hook")
		}

		// Original pools must remain open and usable, and batch must be restored.
		st.accessMu.Lock()
		restoredTS, hasPending := st.pendingAccess[node.NodeID]
		st.accessMu.Unlock()
		if !hasPending || restoredTS != wantTS {
			t.Fatalf("pendingAccess[%d] = (%d, %v), want (%d, true)", node.NodeID, restoredTS, hasPending, wantTS)
		}
		if pErr := origReader.Ping(); pErr != nil {
			t.Fatalf("origReader.Ping() failed after final-flush timeout: %v", pErr)
		}
		if pErr := origWriter.Ping(); pErr != nil {
			t.Fatalf("origWriter.Ping() failed after final-flush timeout: %v", pErr)
		}
		if _, gErr := st.GetNode(ctx, node.NodeID); gErr != nil {
			t.Fatalf("GetNode failed after final-flush timeout: %v", gErr)
		}

		st.flushBeforeWriteHook = nil
		st.closeTimeout = 5 * time.Second
		if err := st.Close(); err != nil {
			t.Fatalf("retry Close: %v", err)
		}
		for _, pair := range []struct {
			name string
			err  error
		}{
			{"reader", origReader.Ping()},
			{"writer", origWriter.Ping()},
		} {
			if pair.err == nil || pair.err.Error() != "sql: database is closed" {
				t.Fatalf("%s.Ping() after retry Close = %v, want %q", pair.name, pair.err, "sql: database is closed")
			}
		}

		reopened, err := Open(dbPath)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer func() { _ = reopened.Close() }()
		got, err := reopened.GetNode(ctx, node.NodeID)
		if err != nil {
			t.Fatalf("GetNode: %v", err)
		}
		if got.LastAccessed != wantTS {
			t.Fatalf("LastAccessed = %d, want %d (restored batch must persist on retry Close)", got.LastAccessed, wantTS)
		}
	})

	t.Run("concurrent_close_shares_timeout_bound", func(t *testing.T) {
		ctx := context.Background()
		st, _ := openTestStore(t)

		node, err := st.UpsertNode(ctx, Node{
			ParentID:    intPtr(RootNodeID),
			DriveID:     strPtr("concurrent-close-timeout"),
			DriveName:   "barrier5.bin",
			Size:        100,
			CanEdit:     true,
			CanDownload: true,
			CanTrash:    true,
		})
		if err != nil {
			t.Fatalf("UpsertNode: %v", err)
		}

		const closeTimeout = 100 * time.Millisecond
		st.closeTimeout = closeTimeout
		st.TouchAccess(node.NodeID, 1001)

		detached := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		defer releaseOnce.Do(func() { close(release) })

		var once sync.Once
		st.flushBeforeWriteHook = func(context.Context) error {
			once.Do(func() {
				close(detached)
				<-release
			})
			return nil
		}

		flushErrCh := make(chan error, 1)
		go func() {
			flushErrCh <- st.FlushAccessTimes(ctx)
		}()

		select {
		case <-detached:
		case err := <-flushErrCh:
			t.Fatalf("flush returned before barrier: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for flush barrier")
		}

		close1Entered := make(chan struct{})
		var c1Once sync.Once
		st.closeBeforeWaitHook = func() {
			c1Once.Do(func() { close(close1Entered) })
		}

		close1ErrCh := make(chan error, 1)
		go func() {
			close1ErrCh <- st.Close()
		}()

		select {
		case <-close1Entered:
		case err := <-close1ErrCh:
			t.Fatalf("Close #1 returned before flushGate wait: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for Close #1 to acquire closeGate")
		}

		start2 := time.Now()
		close2ErrCh := make(chan error, 1)
		go func() {
			close2ErrCh <- st.Close()
		}()

		select {
		case err2 := <-close2ErrCh:
			elapsed2 := time.Since(start2)
			if !errors.Is(err2, context.DeadlineExceeded) {
				t.Fatalf("concurrent Close #2 err = %v, want context.DeadlineExceeded", err2)
			}
			// Must bound Close #2 from its own entry (not wait closeTimeout for #1 + closeTimeout for #2).
			if elapsed2 >= 2*closeTimeout {
				t.Fatalf("concurrent Close #2 took %v (>= 2 * %v)", elapsed2, closeTimeout)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("concurrent Close #2 did not return within bounded timeout")
		}

		if err1 := <-close1ErrCh; !errors.Is(err1, context.DeadlineExceeded) {
			t.Fatalf("Close #1 err = %v, want context.DeadlineExceeded", err1)
		}

		releaseOnce.Do(func() { close(release) })
		if err := <-flushErrCh; err != nil {
			t.Fatalf("flush: %v", err)
		}
		st.closeTimeout = 5 * time.Second
		origReader := st.Reader()
		origWriter := st.Writer()
		if err := st.Close(); err != nil {
			t.Fatalf("retry Close after timeouts: %v", err)
		}
		for _, pair := range []struct {
			name string
			err  error
		}{
			{"reader", origReader.Ping()},
			{"writer", origWriter.Ping()},
		} {
			if pair.err == nil || pair.err.Error() != "sql: database is closed" {
				t.Fatalf("%s.Ping() after Close = %v, want %q", pair.name, pair.err, "sql: database is closed")
			}
		}
	})

	t.Run("subsequent_close_returns_recorded_terminal_error", func(t *testing.T) {
		ctx := context.Background()
		st, _ := openTestStore(t)

		node, err := st.UpsertNode(ctx, Node{
			ParentID:    intPtr(RootNodeID),
			DriveID:     strPtr("terminal-close-err"),
			DriveName:   "barrier6.bin",
			Size:        100,
			CanEdit:     true,
			CanDownload: true,
			CanTrash:    true,
		})
		if err != nil {
			t.Fatalf("UpsertNode: %v", err)
		}

		st.TouchAccess(node.NodeID, 555)
		simulatedErr := errors.New("terminal flush failure on close")
		st.flushBeforeWriteHook = func(context.Context) error {
			return simulatedErr
		}

		if err1 := st.Close(); !errors.Is(err1, simulatedErr) {
			t.Fatalf("first Close err = %v, want %v", err1, simulatedErr)
		}
		if err2 := st.Close(); !errors.Is(err2, simulatedErr) {
			t.Fatalf("second Close err = %v, want cached terminal %v", err2, simulatedErr)
		}
	})
}

func TestINV_STORE_02_ConcurrentFlushAccessAndClose(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openTestStore(t)

	node, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("race-close-flush"),
		DriveName:   "access-race.bin",
		Size:        100,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for i := 0; i < 20; i++ {
				st.TouchAccess(node.NodeID, int64(id*100+i+10))
				_ = st.FlushAccessTimes(ctx)
			}
		}(g)
	}
	wg.Add(1)
	var closeErr error
	go func() {
		defer wg.Done()
		<-start
		time.Sleep(time.Millisecond)
		closeErr = st.Close()
	}()
	close(start)
	wg.Wait()

	if closeErr != nil {
		t.Fatalf("concurrent Close failed: %v", closeErr)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}

	reopened, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen after concurrent Close: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	got, err := reopened.GetNode(ctx, node.NodeID)
	if err != nil {
		t.Fatalf("GetNode after reopen: %v", err)
	}
	if got.LastAccessed <= 0 {
		t.Fatalf("expected persisted LastAccessed > 0, got %d", got.LastAccessed)
	}
}

func TestINV_STORE_02_UpsertRemoteContentInvalidatesChunks(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)

	fileNode, err := st.UpsertNode(ctx, Node{
		ParentID:         intPtr(RootNodeID),
		DriveID:          strPtr("chunk-inv-file"),
		DriveName:        "video.bin",
		MimeType:         "application/octet-stream",
		Size:             ChunkSize + 10,
		CanEdit:          true,
		CanDownload:      true,
		CanTrash:         true,
		BaseRevisionID:   "rev-1",
		BaseMD5:          "md5-1",
		RemoteRevisionID: "rev-1",
		RemoteMD5:        "md5-1",
	})
	if err != nil {
		t.Fatalf("initial UpsertNode: %v", err)
	}

	writePair := func() {
		t.Helper()
		if err := bs.WriteChunk(ctx, fileNode.NodeID, 0, []byte("slot0")); err != nil {
			t.Fatalf("WriteChunk 0: %v", err)
		}
		if err := bs.WriteChunk(ctx, fileNode.NodeID, 1, []byte("slot1")); err != nil {
			t.Fatalf("WriteChunk 1: %v", err)
		}
	}
	writePair()

	// Metadata-only update preserves cached chunks.
	if _, err := st.UpsertNode(ctx, Node{
		ParentID:         intPtr(RootNodeID),
		DriveID:          strPtr("chunk-inv-file"),
		DriveName:        "video-renamed.bin",
		MimeType:         "application/octet-stream",
		Size:             ChunkSize + 10,
		MTime:            12345,
		CanEdit:          false,
		CanDownload:      true,
		CanTrash:         true,
		BaseRevisionID:   "rev-1",
		BaseMD5:          "md5-1",
		RemoteRevisionID: "rev-1",
		RemoteMD5:        "md5-1",
		WebViewLink:      "https://example.com/v",
	}); err != nil {
		t.Fatalf("metadata-only UpsertNode: %v", err)
	}
	for _, idx := range []int64{0, 1} {
		if has, err := bs.HasChunk(ctx, fileNode.NodeID, idx); err != nil || !has {
			t.Fatalf("metadata-only update invalidated chunk %d: (%v, %v)", idx, has, err)
		}
	}

	// Changing RemoteRevisionID invalidates chunks.
	if _, err := st.UpsertNode(ctx, Node{
		ParentID:         intPtr(RootNodeID),
		DriveID:          strPtr("chunk-inv-file"),
		DriveName:        "video-renamed.bin",
		MimeType:         "application/octet-stream",
		Size:             ChunkSize + 10,
		CanEdit:          true,
		CanDownload:      true,
		CanTrash:         true,
		RemoteRevisionID: "rev-2",
		RemoteMD5:        "md5-1",
	}); err != nil {
		t.Fatalf("rev change UpsertNode: %v", err)
	}
	for _, idx := range []int64{0, 1} {
		if has, err := bs.HasChunk(ctx, fileNode.NodeID, idx); err != nil || has {
			t.Fatalf("chunk %d survived RemoteRevisionID change: (%v, %v)", idx, has, err)
		}
	}

	// Changing RemoteMD5 invalidates chunks.
	writePair()
	if _, err := st.UpsertNode(ctx, Node{
		ParentID:         intPtr(RootNodeID),
		DriveID:          strPtr("chunk-inv-file"),
		DriveName:        "video-renamed.bin",
		MimeType:         "application/octet-stream",
		Size:             ChunkSize + 10,
		CanEdit:          true,
		CanDownload:      true,
		CanTrash:         true,
		RemoteRevisionID: "rev-2",
		RemoteMD5:        "md5-2",
	}); err != nil {
		t.Fatalf("md5 change UpsertNode: %v", err)
	}
	if has, err := bs.HasChunk(ctx, fileNode.NodeID, 0); err != nil || has {
		t.Fatalf("chunk 0 survived RemoteMD5 change: (%v, %v)", has, err)
	}

	// Changing regular file Size invalidates chunks.
	writePair()
	if _, err := st.UpsertNode(ctx, Node{
		ParentID:         intPtr(RootNodeID),
		DriveID:          strPtr("chunk-inv-file"),
		DriveName:        "video-renamed.bin",
		MimeType:         "application/octet-stream",
		Size:             ChunkSize + 25,
		CanEdit:          true,
		CanDownload:      true,
		CanTrash:         true,
		RemoteRevisionID: "rev-2",
		RemoteMD5:        "md5-2",
	}); err != nil {
		t.Fatalf("size change UpsertNode: %v", err)
	}
	if has, err := bs.HasChunk(ctx, fileNode.NodeID, 0); err != nil || has {
		t.Fatalf("chunk 0 survived Size change: (%v, %v)", has, err)
	}
}

func TestINV_STORE_02_UpsertRejectsDirectoryCycle(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	dirA, err := st.UpsertNode(ctx, Node{
		ParentID:  intPtr(RootNodeID),
		DriveID:   strPtr("cycle-a"),
		DriveName: "dirA",
		IsDir:     true,
	})
	if err != nil {
		t.Fatalf("upsert dirA: %v", err)
	}
	dirB, err := st.UpsertNode(ctx, Node{
		ParentID:  intPtr(dirA.NodeID),
		DriveID:   strPtr("cycle-b"),
		DriveName: "dirB",
		IsDir:     true,
	})
	if err != nil {
		t.Fatalf("upsert dirB: %v", err)
	}
	dirC, err := st.UpsertNode(ctx, Node{
		ParentID:  intPtr(dirB.NodeID),
		DriveID:   strPtr("cycle-c"),
		DriveName: "dirC",
		IsDir:     true,
	})
	if err != nil {
		t.Fatalf("upsert dirC: %v", err)
	}

	if _, err := st.UpsertNode(ctx, Node{
		ParentID:  intPtr(dirA.NodeID),
		DriveID:   strPtr("cycle-a"),
		DriveName: "dirA",
		IsDir:     true,
	}); err == nil {
		t.Fatal("UpsertNode allowed moving dirA under itself")
	}
	if _, err := st.UpsertNode(ctx, Node{
		ParentID:  intPtr(dirC.NodeID),
		DriveID:   strPtr("cycle-a"),
		DriveName: "dirA",
		IsDir:     true,
	}); err == nil {
		t.Fatal("UpsertNode allowed moving dirA under descendant dirC")
	}

	gotA, err := st.GetNode(ctx, dirA.NodeID)
	if err != nil {
		t.Fatalf("GetNode(dirA): %v", err)
	}
	if gotA.ParentID == nil || *gotA.ParentID != RootNodeID {
		t.Fatalf("dirA ParentID = %v, want %d", gotA.ParentID, RootNodeID)
	}
}

func TestINV_STORE_02_DirectoryParentAndNonDirGuards(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	regFile, err := st.UpsertNode(ctx, Node{
		ParentID:  intPtr(RootNodeID),
		DriveID:   strPtr("regular-parent"),
		DriveName: "file.txt",
		Size:      10,
	})
	if err != nil {
		t.Fatalf("upsert regFile: %v", err)
	}
	folder, err := st.UpsertNode(ctx, Node{
		ParentID:  intPtr(RootNodeID),
		DriveID:   strPtr("nonempty-dir"),
		DriveName: "folder",
		IsDir:     true,
	})
	if err != nil {
		t.Fatalf("upsert folder: %v", err)
	}
	if _, err := st.UpsertNode(ctx, Node{
		ParentID:  intPtr(folder.NodeID),
		DriveID:   strPtr("folder-child"),
		DriveName: "child.txt",
		Size:      5,
	}); err != nil {
		t.Fatalf("upsert folder child: %v", err)
	}

	// Missing parent must fail in both InsertLocalNode and UpsertNode.
	if _, err := st.InsertLocalNode(ctx, Node{
		ParentID:  intPtr(99999),
		LocalName: "orphan.txt",
	}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("InsertLocalNode missing parent err = %v, want ErrNotFound", err)
	}
	if _, err := st.UpsertNode(ctx, Node{
		ParentID:  intPtr(99999),
		DriveID:   strPtr("missing-parent-drv"),
		DriveName: "orphan.txt",
	}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("UpsertNode missing parent err = %v, want ErrNotFound", err)
	}

	// Non-directory parent must fail in both InsertLocalNode and UpsertNode.
	if _, err := st.InsertLocalNode(ctx, Node{
		ParentID:  intPtr(regFile.NodeID),
		LocalName: "under-file.txt",
	}); err == nil {
		t.Fatal("InsertLocalNode allowed non-directory parent")
	}
	if _, err := st.UpsertNode(ctx, Node{
		ParentID:  intPtr(regFile.NodeID),
		DriveID:   strPtr("under-file-drv"),
		DriveName: "under-file.txt",
	}); err == nil {
		t.Fatal("UpsertNode allowed non-directory parent")
	}

	// Converting a populated directory into a non-directory must fail.
	if _, err := st.UpsertNode(ctx, Node{
		ParentID:  intPtr(RootNodeID),
		DriveID:   strPtr("nonempty-dir"),
		DriveName: "folder",
		IsDir:     false,
	}); err == nil {
		t.Fatal("UpsertNode allowed converting directory with children to non-directory")
	}
	gotFolder, err := st.GetNode(ctx, folder.NodeID)
	if err != nil {
		t.Fatalf("GetNode(folder): %v", err)
	}
	if !gotFolder.IsDir {
		t.Fatal("folder IsDir became false after rejected conversion")
	}
}

func TestINV_STORE_02_UpdateSyncStateMonotonicOverwrite(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	initial, err := st.GetSyncState(ctx)
	if err != nil {
		t.Fatalf("GetSyncState: %v", err)
	}

	updated1, err := st.UpdateSyncState(ctx, func(ss *SyncState) error {
		*ss = SyncState{RootDriveID: "root-new", StateGen: 0}
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateSyncState zeroing StateGen: %v", err)
	}
	if updated1.StateGen != initial.StateGen+1 {
		t.Fatalf("StateGen after zeroing = %d, want %d", updated1.StateGen, initial.StateGen+1)
	}

	updated2, err := st.UpdateSyncState(ctx, func(ss *SyncState) error {
		ss.StateGen = 999
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateSyncState jumping StateGen: %v", err)
	}
	if updated2.StateGen != updated1.StateGen+1 {
		t.Fatalf("StateGen after jump = %d, want %d", updated2.StateGen, updated1.StateGen+1)
	}
}

func TestINV_STORE_02_SetRootDriveIDAndUpsertGuard(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openTestStore(t)

	// Empty and whitespace-only root Drive IDs must be rejected.
	for _, bad := range []string{"", "   ", "\t\n"} {
		if err := st.SetRootDriveID(ctx, bad); err == nil {
			t.Fatalf("SetRootDriveID(%q) unexpectedly succeeded", bad)
		}
	}

	initialState, err := st.GetSyncState(ctx)
	if err != nil {
		t.Fatalf("GetSyncState: %v", err)
	}

	// Bind root Drive ID (with surrounding whitespace trimmed cleanly).
	const rootDriveID = "0AJRootDrive123"
	if err := st.SetRootDriveID(ctx, " "+rootDriveID+" "); err != nil {
		t.Fatalf("SetRootDriveID initial bind: %v", err)
	}

	rootNode, err := st.GetNode(ctx, RootNodeID)
	if err != nil {
		t.Fatalf("GetNode(RootNodeID): %v", err)
	}
	if rootNode.DriveID == nil || *rootNode.DriveID != rootDriveID {
		t.Fatalf("root DriveID = %v, want %q", rootNode.DriveID, rootDriveID)
	}
	if rootNode.ParentID != nil || !rootNode.IsDir || rootNode.LocalName != "" {
		t.Fatalf("root properties mutated unexpectedly: %+v", rootNode)
	}

	boundState, err := st.GetSyncState(ctx)
	if err != nil {
		t.Fatalf("GetSyncState after bind: %v", err)
	}
	if boundState.RootDriveID != rootDriveID {
		t.Fatalf("sync_state.RootDriveID = %q, want %q", boundState.RootDriveID, rootDriveID)
	}
	if boundState.StateGen != initialState.StateGen+1 {
		t.Fatalf("StateGen = %d, want %d", boundState.StateGen, initialState.StateGen+1)
	}

	// Idempotent re-bind with the same root Drive ID succeeds without bumping state_gen.
	if err := st.SetRootDriveID(ctx, rootDriveID); err != nil {
		t.Fatalf("SetRootDriveID idempotent re-bind: %v", err)
	}
	reboundState, err := st.GetSyncState(ctx)
	if err != nil {
		t.Fatalf("GetSyncState after idempotent re-bind: %v", err)
	}
	if reboundState.StateGen != boundState.StateGen {
		t.Fatalf("idempotent SetRootDriveID bumped StateGen from %d to %d", boundState.StateGen, reboundState.StateGen)
	}

	// Conflicting root Drive ID must be rejected without mutating existing binding.
	if err := st.SetRootDriveID(ctx, "0AJDifferentRoot999"); err == nil {
		t.Fatal("SetRootDriveID unexpectedly overwrote existing root binding")
	}

	// UpsertNode targeting root's DriveID must fail without modifying node_id = 1.
	if _, err := st.UpsertNode(ctx, Node{
		ParentID:  intPtr(RootNodeID),
		DriveID:   strPtr(rootDriveID),
		DriveName: "HijackedRoot",
		IsDir:     true,
	}); err == nil {
		t.Fatal("UpsertNode unexpectedly allowed overwriting root node")
	}

	// Also verify UpsertNode rejects root_drive_id even if only sync_state recorded it.
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	st2, _ := openTestStore(t)
	if _, err := st2.UpdateSyncState(ctx, func(ss *SyncState) error {
		ss.RootDriveID = "sync-only-root"
		return nil
	}); err != nil {
		t.Fatalf("UpdateSyncState: %v", err)
	}
	if err := st2.SetRootDriveID(ctx, "other-root"); err == nil {
		t.Fatal("SetRootDriveID allowed conflicting sync_state.root_drive_id")
	}
	if _, err := st2.UpsertNode(ctx, Node{
		ParentID:  intPtr(RootNodeID),
		DriveID:   strPtr("sync-only-root"),
		DriveName: "My Drive",
		IsDir:     true,
	}); err == nil {
		t.Fatal("UpsertNode allowed inserting sync_state.root_drive_id")
	}

	// Confirm original DB persisted root binding across reopen.
	reopened, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	persistedRoot, err := reopened.GetByDriveID(ctx, rootDriveID)
	if err != nil {
		t.Fatalf("GetByDriveID(rootDriveID): %v", err)
	}
	if persistedRoot.NodeID != RootNodeID || persistedRoot.ParentID != nil {
		t.Fatalf("reopened root mismatch: %+v", persistedRoot)
	}
}

func TestINV_STORE_02_MigrateV1ToV2AndShortcutTargetID(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "migrate.db")

	// Seed a genuine v1 schema database matching origin/main (before shortcut_target_id existed).
	const rootID = "root-v1-id"
	seedStmts := []string{
		`UPDATE nodes SET drive_id = 'root-v1-id' WHERE node_id = 1`,
		`UPDATE sync_state SET root_drive_id = 'root-v1-id', start_page_token = 'tok-v1-42', paused = 1, state_gen = 2 WHERE id = 1`,
		`INSERT INTO nodes (
			node_id, parent_id, drive_id, drive_name, local_name, mime_type,
			can_edit, can_download, can_trash, is_dir, direct_pin, generation
		) VALUES (
			2, 1, 'fld-v1', 'Docs', 'Docs', 'application/vnd.google-apps.folder',
			1, 1, 1, 1, 1, 1
		)`,
		`INSERT INTO nodes (
			node_id, parent_id, drive_id, drive_name, local_name, mime_type,
			size, mtime, can_edit, can_download, can_trash,
			base_revision_id, base_md5, remote_revision_id, remote_md5, generation
		) VALUES (
			3, 2, 'file-v1', 'readme.txt', 'readme.txt', 'text/plain',
			512, 123456789, 1, 1, 1,
			'rev-1', 'md5-1', 'rev-1', 'md5-1', 1
		)`,
		`INSERT INTO nodes (
			node_id, parent_id, drive_id, drive_name, local_name, mime_type,
			size, is_workspace_stub, web_view_link, generation
		) VALUES (
			4, 1, 'stub-v1', 'Notes', 'Notes.gdoc', 'application/vnd.google-apps.document',
			99, 1, 'https://docs.google.com/document/d/stub-v1/edit', 1
		)`,
	}
	if err := seedLegacyV1DBForTest(ctx, dbPath, seedStmts); err != nil {
		t.Fatalf("seedLegacyV1DBForTest: %v", err)
	}

	upgraded, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open upgrade v1->v2: %v", err)
	}
	defer func() { _ = upgraded.Close() }()

	var ver int
	if err := upgraded.Reader().QueryRowContext(ctx, `PRAGMA user_version`).Scan(&ver); err != nil {
		t.Fatalf("read user_version: %v", err)
	}
	if ver != SchemaVersion {
		t.Fatalf("upgraded user_version = %d, want %d", ver, SchemaVersion)
	}

	gotState, err := upgraded.GetSyncState(ctx)
	if err != nil {
		t.Fatalf("GetSyncState after upgrade: %v", err)
	}
	if gotState.RootDriveID != rootID || gotState.StartPageToken != "tok-v1-42" || !gotState.Paused {
		t.Fatalf("sync_state lost across migration: %+v", gotState)
	}
	gotRoot, err := upgraded.GetNode(ctx, RootNodeID)
	if err != nil || gotRoot.DriveID == nil || *gotRoot.DriveID != rootID {
		t.Fatalf("root node lost across migration: (%+v, %v)", gotRoot, err)
	}
	gotFolder, err := upgraded.GetByDriveID(ctx, "fld-v1")
	if err != nil || !gotFolder.IsDir || !gotFolder.DirectPin || gotFolder.ShortcutTargetID != "" {
		t.Fatalf("folder node mismatch after migration: (%+v, %v)", gotFolder, err)
	}
	gotFile, err := upgraded.GetByDriveID(ctx, "file-v1")
	if err != nil || gotFile.NodeID != 3 || gotFile.Size != 512 || gotFile.BaseMD5 != "md5-1" || gotFile.ShortcutTargetID != "" {
		t.Fatalf("file node mismatch after migration: (%+v, %v)", gotFile, err)
	}
	gotStub, err := upgraded.GetByDriveID(ctx, "stub-v1")
	if err != nil || gotStub.NodeID != 4 || !gotStub.IsWorkspaceStub || gotStub.LocalName != "Notes.gdoc" || gotStub.ShortcutTargetID != "" {
		t.Fatalf("stub node mismatch after migration: (%+v, %v)", gotStub, err)
	}

	sc, err := upgraded.UpsertNode(ctx, Node{
		ParentID:         intPtr(RootNodeID),
		DriveID:          strPtr("shortcut-v2"),
		DriveName:        "FolderLink",
		MimeType:         "application/vnd.google-apps.shortcut",
		IsWorkspaceStub:  true,
		WebViewLink:      "https://drive.google.com/open?id=target-folder-xyz",
		ShortcutTargetID: "target-folder-xyz",
	})
	if err != nil {
		t.Fatalf("UpsertNode shortcut: %v", err)
	}
	if sc.ShortcutTargetID != "target-folder-xyz" {
		t.Fatalf("ShortcutTargetID = %q, want target-folder-xyz", sc.ShortcutTargetID)
	}
}

func TestINV_DATA_03_ApplyInitialCrawlAtomicAndReconciliation(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	// 1. Failing entry inside ApplyInitialCrawl rolls back root binding, nodes, and start_page_token.
	badEntries := []CrawlEntry{
		{
			ParentDriveID: "root-tx",
			Node: Node{
				DriveID:   strPtr("ok-dir"),
				DriveName: "OKDir",
				IsDir:     true,
			},
		},
		{
			ParentDriveID: "missing-parent-dir",
			Node: Node{
				DriveID:   strPtr("bad-leaf"),
				DriveName: "bad.txt",
			},
		},
	}
	if _, err := st.ApplyInitialCrawl(ctx, "root-tx", "tok-bad", badEntries); err == nil {
		t.Fatal("expected ApplyInitialCrawl to fail on missing topological parent")
	}
	rootNode, err := st.GetNode(ctx, RootNodeID)
	if err != nil || rootNode.DriveID != nil {
		t.Fatalf("root DriveID mutated on rolled-back ApplyInitialCrawl: %+v, err=%v", rootNode, err)
	}
	ss, err := st.GetSyncState(ctx)
	if err != nil || ss.RootDriveID != "" || ss.StartPageToken != "" {
		t.Fatalf("sync_state mutated on rolled-back ApplyInitialCrawl: %+v, err=%v", ss, err)
	}
	if _, err := st.GetByDriveID(ctx, "ok-dir"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("partial entry ok-dir survived rolled-back ApplyInitialCrawl: err=%v", err)
	}

	// 2. Seed initial tree including nested clean folders, a dirty subtree, a pinned subtree, and a replaced filename.
	if _, err := st.ApplyInitialCrawl(ctx, "root-tx", "tok-1", []CrawlEntry{
		{ParentDriveID: "root-tx", Node: Node{DriveID: strPtr("stale-outer"), DriveName: "StaleOuter", IsDir: true}},
		{ParentDriveID: "stale-outer", Node: Node{DriveID: strPtr("stale-inner"), DriveName: "StaleInner", IsDir: true}},
		{ParentDriveID: "stale-inner", Node: Node{DriveID: strPtr("stale-leaf"), DriveName: "clean.bin", Size: 100}},
		{ParentDriveID: "root-tx", Node: Node{DriveID: strPtr("replaced-old"), DriveName: "Report.txt", Size: 50}},
		{ParentDriveID: "root-tx", Node: Node{DriveID: strPtr("dirty-parent"), DriveName: "DirtyParent", IsDir: true}},
		{ParentDriveID: "dirty-parent", Node: Node{DriveID: strPtr("dirty-child"), DriveName: "local_edit.txt", Size: 64}},
		{ParentDriveID: "root-tx", Node: Node{DriveID: strPtr("pin-parent"), DriveName: "PinParent", IsDir: true}},
		{ParentDriveID: "pin-parent", Node: Node{DriveID: strPtr("pin-sub"), DriveName: "PinnedSub", IsDir: true}},
		{ParentDriveID: "pin-sub", Node: Node{DriveID: strPtr("clean-under-pin"), DriveName: "stale_under_pin.txt", Size: 12}},
	}); err != nil {
		t.Fatalf("ApplyInitialCrawl pass 1: %v", err)
	}

	dirtyChild, err := st.GetByDriveID(ctx, "dirty-child")
	if err != nil {
		t.Fatalf("GetByDriveID dirty-child: %v", err)
	}
	if err := st.SetDirty(ctx, dirtyChild.NodeID, true); err != nil {
		t.Fatalf("SetDirty dirty-child: %v", err)
	}
	pinSub, err := st.GetByDriveID(ctx, "pin-sub")
	if err != nil {
		t.Fatalf("GetByDriveID pin-sub: %v", err)
	}
	if err := st.SetDirectPin(ctx, pinSub.NodeID, true); err != nil {
		t.Fatalf("SetDirectPin pin-sub: %v", err)
	}

	// Reconcile with pass 2 containing only replaced-new (same name Report.txt) + fresh.txt.
	res2, err := st.ApplyInitialCrawl(ctx, "root-tx", "tok-2", []CrawlEntry{
		{ParentDriveID: "root-tx", Node: Node{DriveID: strPtr("replaced-new"), DriveName: "Report.txt", Size: 99}},
		{ParentDriveID: "root-tx", Node: Node{DriveID: strPtr("fresh-id"), DriveName: "Fresh.txt", Size: 10}},
	})
	if err != nil {
		t.Fatalf("ApplyInitialCrawl pass 2: %v", err)
	}
	if !res2.Committed || res2.Applied != 2 || res2.CheckpointErr != nil {
		t.Fatalf("ApplyInitialCrawl pass 2 res = %+v, want Committed=true Applied=2 CheckpointErr=nil", res2)
	}

	// Stale clean unpinned folders and files must be deleted.
	for _, deletedID := range []string{"stale-outer", "stale-inner", "stale-leaf", "replaced-old"} {
		if _, err := st.GetByDriveID(ctx, deletedID); !errors.Is(err, ErrNotFound) {
			t.Fatalf("stale clean node %q survived ApplyInitialCrawl reconciliation: err=%v", deletedID, err)
		}
	}

	// Replaced file reclaims canonical Report.txt without suffix collision.
	repNew, err := st.LookupChild(ctx, RootNodeID, "Report.txt")
	if err != nil || repNew.DriveID == nil || *repNew.DriveID != "replaced-new" {
		t.Fatalf("replaced file LookupChild(Report.txt) = (%+v, %v)", repNew, err)
	}

	// Dirty item + ancestor chain AND active effectively pinned subtree + ancestor chain remain intact (INV-DATA-02, INV-DATA-03).
	for _, keptID := range []string{"dirty-parent", "dirty-child", "pin-parent", "pin-sub", "clean-under-pin", "fresh-id"} {
		if _, err := st.GetByDriveID(ctx, keptID); err != nil {
			t.Fatalf("preserved node %q missing after reconciliation: %v", keptID, err)
		}
	}

	ssAfter, err := st.GetSyncState(ctx)
	if err != nil || ssAfter.StartPageToken != "tok-2" {
		t.Fatalf("sync_state after pass 2 = (%+v, %v), want tok-2", ssAfter, err)
	}
}

func TestINV_DATA_03_ApplyInitialCrawlBusyCheckpointCommitsTree(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	// Seed an initial tree with a chunked stale file so pass 2 pruning triggers WAL checkpoint.
	if res, err := st.ApplyInitialCrawl(ctx, "root-busy", "tok-1", []CrawlEntry{
		{ParentDriveID: "root-busy", Node: Node{DriveID: strPtr("chunked-stale"), DriveName: "stale.bin", Size: 4096}},
	}); err != nil || !res.Committed {
		t.Fatalf("seed ApplyInitialCrawl = (%+v, %v)", res, err)
	}
	staleNode, err := st.GetByDriveID(ctx, "chunked-stale")
	if err != nil {
		t.Fatalf("GetByDriveID chunked-stale: %v", err)
	}
	if _, err := st.Writer().ExecContext(
		ctx,
		`INSERT INTO chunks (node_id, chunk_index, byte_len, last_accessed) VALUES (?, 0, 4096, 1)`,
		staleNode.NodeID,
	); err != nil {
		t.Fatalf("insert chunk row: %v", err)
	}

	if _, err := st.Writer().ExecContext(ctx, `PRAGMA busy_timeout = 10`); err != nil {
		t.Fatalf("set short busy_timeout: %v", err)
	}
	defer func() {
		_, _ = st.Writer().ExecContext(context.Background(), `PRAGMA busy_timeout = 5000`)
	}()

	// Hold an active reader WAL snapshot across ApplyInitialCrawl so PRAGMA wal_checkpoint(FULL) returns busy.
	rtx, err := st.Reader().BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("Reader().BeginTx: %v", err)
	}
	defer func() { _ = rtx.Rollback() }()
	var readerSeen int
	if err := rtx.QueryRowContext(ctx, `SELECT COUNT(*) FROM nodes`).Scan(&readerSeen); err != nil {
		t.Fatalf("reader snapshot query: %v", err)
	}

	res2, err := st.ApplyInitialCrawl(ctx, "root-busy", "tok-busy-committed", []CrawlEntry{
		{ParentDriveID: "root-busy", Node: Node{DriveID: strPtr("new-committed"), DriveName: "fresh.txt", Size: 12}},
	})
	if err != nil {
		t.Fatalf("ApplyInitialCrawl returned err = %v despite commit succeeding", err)
	}
	if !res2.Committed || res2.Applied != 1 {
		t.Fatalf("ApplyCrawlResult = %+v, want Committed=true Applied=1", res2)
	}
	if res2.CheckpointErr == nil || !strings.Contains(strings.ToLower(res2.CheckpointErr.Error()), "busy") {
		t.Fatalf("CheckpointErr = %v, want non-nil SQLite busy error", res2.CheckpointErr)
	}

	// Verify the new tree and start_page_token are already durably committed and readable.
	_ = rtx.Rollback()
	if _, gErr := st.GetByDriveID(ctx, "chunked-stale"); !errors.Is(gErr, ErrNotFound) {
		t.Fatalf("chunked-stale still present after committed ApplyInitialCrawl: err=%v", gErr)
	}
	if fresh, gErr := st.GetByDriveID(ctx, "new-committed"); gErr != nil || fresh.LocalName != "fresh.txt" {
		t.Fatalf("new-committed = (%+v, %v)", fresh, gErr)
	}
	ss, err := st.GetSyncState(ctx)
	if err != nil || ss.StartPageToken != "tok-busy-committed" {
		t.Fatalf("sync_state after committed crawl = (%+v, %v)", ss, err)
	}
}

func TestINV_DATA_03_ApplyInitialCrawlReclaimsFreedAncestorName(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	// Pass 1: dir-old ("Reports") holds pinned file-1, alongside surviving duplicate siblings dup-1 ("Dup") and dup-2 ("Dup (2)").
	if _, err := st.ApplyInitialCrawl(ctx, "root-reclaim", "tok-1", []CrawlEntry{
		{ParentDriveID: "root-reclaim", Node: Node{DriveID: strPtr("dir-old"), DriveName: "Reports", IsDir: true}},
		{ParentDriveID: "dir-old", Node: Node{DriveID: strPtr("file-1"), DriveName: "pinned.txt", Size: 16}},
		{ParentDriveID: "root-reclaim", Node: Node{DriveID: strPtr("dup-1"), DriveName: "Dup", Size: 8}},
		{ParentDriveID: "root-reclaim", Node: Node{DriveID: strPtr("dup-2"), DriveName: "Dup", Size: 8}},
	}); err != nil {
		t.Fatalf("ApplyInitialCrawl pass 1: %v", err)
	}

	pinnedFile, err := st.GetByDriveID(ctx, "file-1")
	if err != nil {
		t.Fatalf("GetByDriveID file-1: %v", err)
	}
	if err := st.SetDirectPin(ctx, pinnedFile.NodeID, true); err != nil {
		t.Fatalf("SetDirectPin file-1: %v", err)
	}

	// Pass 2: pinned file-1 moves to Archive, freeing old folder dir-old ONLY after upsert,
	// while new folder dir-new named "Reports" appears under root and surviving dup-1/dup-2 remain.
	pass2Entries := []CrawlEntry{
		{ParentDriveID: "root-reclaim", Node: Node{DriveID: strPtr("arch-dir"), DriveName: "Archive", IsDir: true}},
		{ParentDriveID: "arch-dir", Node: Node{DriveID: strPtr("file-1"), DriveName: "pinned.txt", Size: 16}},
		{ParentDriveID: "root-reclaim", Node: Node{DriveID: strPtr("dir-new"), DriveName: "Reports", IsDir: true}},
		{ParentDriveID: "root-reclaim", Node: Node{DriveID: strPtr("dup-1"), DriveName: "Dup", Size: 8}},
		{ParentDriveID: "root-reclaim", Node: Node{DriveID: strPtr("dup-2"), DriveName: "Dup", Size: 8}},
	}
	res2, err := st.ApplyInitialCrawl(ctx, "root-reclaim", "tok-2", pass2Entries)
	if err != nil || !res2.Committed {
		t.Fatalf("ApplyInitialCrawl pass 2 = (%+v, %v)", res2, err)
	}

	if _, gErr := st.GetByDriveID(ctx, "dir-old"); !errors.Is(gErr, ErrNotFound) {
		t.Fatalf("dir-old survived post-upsert pruning: err=%v", gErr)
	}
	dirNew, err := st.LookupChild(ctx, RootNodeID, "Reports")
	if err != nil || dirNew.DriveID == nil || *dirNew.DriveID != "dir-new" {
		t.Fatalf("LookupChild(RootNodeID, Reports) = (%+v, %v), want dir-new", dirNew, err)
	}

	d1, err := st.GetByDriveID(ctx, "dup-1")
	if err != nil || d1.LocalName != "Dup" {
		t.Fatalf("dup-1 after pass 2 = (%+v, %v), want LocalName=Dup", d1, err)
	}
	d2, err := st.GetByDriveID(ctx, "dup-2")
	if err != nil || d2.LocalName != "Dup (2)" {
		t.Fatalf("dup-2 after pass 2 = (%+v, %v), want LocalName='Dup (2)'", d2, err)
	}

	// Pass 3: repeat crawl leaves dir-new at "Reports" and keeps dup-1 / dup-2 intact.
	res3, err := st.ApplyInitialCrawl(ctx, "root-reclaim", "tok-3", pass2Entries)
	if err != nil || !res3.Committed {
		t.Fatalf("ApplyInitialCrawl pass 3 = (%+v, %v)", res3, err)
	}
	dirNewRepeat, err := st.LookupChild(ctx, RootNodeID, "Reports")
	if err != nil || dirNewRepeat.DriveID == nil || *dirNewRepeat.DriveID != "dir-new" {
		t.Fatalf("LookupChild(RootNodeID, Reports) after repeat = (%+v, %v), want dir-new", dirNewRepeat, err)
	}
	d1Repeat, err := st.GetByDriveID(ctx, "dup-1")
	if err != nil || d1Repeat.LocalName != "Dup" {
		t.Fatalf("dup-1 after repeat = (%+v, %v), want Dup", d1Repeat, err)
	}
	d2Repeat, err := st.GetByDriveID(ctx, "dup-2")
	if err != nil || d2Repeat.LocalName != "Dup (2)" {
		t.Fatalf("dup-2 after repeat = (%+v, %v), want 'Dup (2)'", d2Repeat, err)
	}
}

func TestINV_DATA_02_ApplyInitialCrawlPreservesPinnedSubtrees(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)

	const rootID = "root-pin-subtree"
	// Seed:
	// (a) Active pinned folder A -> active clean cached child F (chunks present)
	//     and A -> trashed subfolder SubT -> clean omitted child UnderSubT
	//     vs unpinned sibling folder U -> stale clean cached child X (chunks present)
	// (b) Trashed folders with direct_pin = 1 (clean T and dirty TDirty) -> clean omitted children C and CDirty
	if res, err := st.ApplyInitialCrawl(ctx, rootID, "tok-1", []CrawlEntry{
		{ParentDriveID: rootID, Node: Node{DriveID: strPtr("folder-A"), DriveName: "PinnedA", IsDir: true}},
		{ParentDriveID: "folder-A", Node: Node{DriveID: strPtr("file-F"), DriveName: "cached.bin", Size: 4096}},
		{ParentDriveID: "folder-A", Node: Node{DriveID: strPtr("sub-trashed"), DriveName: "SubTrashed", IsDir: true}},
		{ParentDriveID: "sub-trashed", Node: Node{DriveID: strPtr("under-sub-trashed"), DriveName: "not_inherited.txt", Size: 512}},
		{ParentDriveID: rootID, Node: Node{DriveID: strPtr("folder-U"), DriveName: "UnpinnedU", IsDir: true}},
		{ParentDriveID: "folder-U", Node: Node{DriveID: strPtr("file-X"), DriveName: "stale.bin", Size: 4096}},
		{ParentDriveID: rootID, Node: Node{DriveID: strPtr("folder-T"), DriveName: "TrashedPinned", IsDir: true}},
		{ParentDriveID: "folder-T", Node: Node{DriveID: strPtr("file-C"), DriveName: "omitted_clean.bin", Size: 1024}},
		{ParentDriveID: rootID, Node: Node{DriveID: strPtr("folder-T-dirty"), DriveName: "TrashedPinnedDirty", IsDir: true}},
		{ParentDriveID: "folder-T-dirty", Node: Node{DriveID: strPtr("file-C-dirty"), DriveName: "omitted_under_dirty_trashed.bin", Size: 1024}},
	}); err != nil || !res.Committed {
		t.Fatalf("seed ApplyInitialCrawl = (%+v, %v)", res, err)
	}

	mustGet := func(driveID string) Node {
		t.Helper()
		n, err := st.GetByDriveID(ctx, driveID)
		if err != nil {
			t.Fatalf("GetByDriveID(%q): %v", driveID, err)
		}
		return n
	}

	nodeA := mustGet("folder-A")
	nodeF := mustGet("file-F")
	nodeSubT := mustGet("sub-trashed")
	nodeX := mustGet("file-X")
	nodeT := mustGet("folder-T")
	nodeC := mustGet("file-C")
	nodeTDirty := mustGet("folder-T-dirty")
	nodeCDirty := mustGet("file-C-dirty")

	for _, id := range []int64{nodeA.NodeID, nodeT.NodeID, nodeTDirty.NodeID} {
		if err := st.SetDirectPin(ctx, id, true); err != nil {
			t.Fatalf("SetDirectPin(%d): %v", id, err)
		}
	}
	if err := st.SetDirty(ctx, nodeTDirty.NodeID, true); err != nil {
		t.Fatalf("SetDirty(nodeTDirty): %v", err)
	}

	for _, id := range []int64{nodeF.NodeID, nodeX.NodeID, nodeC.NodeID, nodeCDirty.NodeID} {
		if err := bs.WriteChunk(ctx, id, 0, []byte("cached-payload")); err != nil {
			t.Fatalf("WriteChunk(%d): %v", id, err)
		}
	}

	// Mark SubTrashed, folder-T, and folder-T-dirty as trashed=1 while preserving direct_pin=1.
	if _, err := st.Writer().ExecContext(
		ctx,
		`UPDATE nodes SET trashed = 1 WHERE node_id IN (?, ?, ?)`,
		nodeSubT.NodeID, nodeT.NodeID, nodeTDirty.NodeID,
	); err != nil {
		t.Fatalf("mark folders trashed: %v", err)
	}

	// Pass 2 omits A, F, U, X, T, C, TDirty, CDirty, SubTrashed, UnderSubTrashed.
	res2, err := st.ApplyInitialCrawl(ctx, rootID, "tok-2", []CrawlEntry{
		{ParentDriveID: rootID, Node: Node{DriveID: strPtr("fresh-survivor"), DriveName: "Fresh.txt", Size: 16}},
	})
	if err != nil || !res2.Committed || res2.CheckpointErr != nil {
		t.Fatalf("ApplyInitialCrawl pass 2 = (%+v, %v)", res2, err)
	}

	// (a) Active pinned folder A keeps clean omitted descendant F and its chunks intact (INV-DATA-02).
	for _, keptID := range []string{"folder-A", "file-F", "folder-T-dirty", "fresh-survivor"} {
		if _, err := st.GetByDriveID(ctx, keptID); err != nil {
			t.Fatalf("expected node %q preserved after ApplyInitialCrawl: %v", keptID, err)
		}
	}
	if has, err := bs.HasChunk(ctx, nodeF.NodeID, 0); err != nil || !has {
		t.Fatalf("HasChunk(file-F, 0) = (%v, %v), want true", has, err)
	}
	var fChunks int
	if err := st.Reader().QueryRowContext(ctx, `SELECT COUNT(*) FROM chunks WHERE node_id = ?`, nodeF.NodeID).Scan(&fChunks); err != nil || fChunks != 1 {
		t.Fatalf("file-F chunk count = (%d, %v), want 1", fChunks, err)
	}

	// Unpinned sibling U and its stale clean child X are pruned, along with X's chunks.
	// (b) Trashed direct_pin=1 folders never propagate pin immunity to clean omitted descendants
	// (nor through a trashed subfolder under an active pinned folder).
	for _, pruned := range []struct {
		driveID string
		nodeID  int64
	}{
		{"folder-U", 0},
		{"file-X", nodeX.NodeID},
		{"folder-T", 0},
		{"file-C", nodeC.NodeID},
		{"file-C-dirty", nodeCDirty.NodeID},
		{"sub-trashed", 0},
		{"under-sub-trashed", 0},
	} {
		if _, err := st.GetByDriveID(ctx, pruned.driveID); !errors.Is(err, ErrNotFound) {
			t.Fatalf("expected node %q pruned during ApplyInitialCrawl: err=%v", pruned.driveID, err)
		}
		if pruned.nodeID != 0 {
			var cnt int
			if err := st.Reader().QueryRowContext(ctx, `SELECT COUNT(*) FROM chunks WHERE node_id = ?`, pruned.nodeID).Scan(&cnt); err != nil || cnt != 0 {
				t.Fatalf("pruned node %q chunk count = (%d, %v), want 0", pruned.driveID, cnt, err)
			}
		}
	}
}

func TestBlobStore_WriteChunkExpectedStaleRevision(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)

	upsertRev := func(rev, md5 string) (Node, error) {
		return st.UpsertNode(ctx, Node{
			ParentID:         intPtr(RootNodeID),
			DriveID:          strPtr("stale-write-drv"),
			DriveName:        "payload.bin",
			Size:             4096,
			CanEdit:          true,
			CanDownload:      true,
			CanTrash:         true,
			RemoteRevisionID: rev,
			RemoteMD5:        md5,
		})
	}
	nodeA, err := upsertRev("rev-A", "md5-A")
	if err != nil {
		t.Fatalf("UpsertNode rev-A: %v", err)
	}

	bs.faultBeforeCommit = func(nodeID, _ int64) error {
		if nodeID != nodeA.NodeID {
			return nil
		}
		_, upErr := upsertRev("rev-B", "md5-B")
		return upErr
	}

	expectA := ChunkWriteExpectation{
		Generation:       nodeA.Generation,
		RemoteRevisionID: "rev-A",
		RemoteMD5:        "md5-A",
		Size:             4096,
		DriveID:          "stale-write-drv",
	}
	err = bs.WriteChunkExpected(ctx, nodeA.NodeID, 0, bytes.Repeat([]byte("A"), 4096), expectA)
	bs.faultBeforeCommit = nil
	if !errors.Is(err, ErrStaleNodeVersion) {
		t.Fatalf("WriteChunkExpected err = %v, want ErrStaleNodeVersion", err)
	}

	var chunkCount int
	if qErr := st.Reader().QueryRowContext(ctx, `SELECT COUNT(*) FROM chunks WHERE node_id = ?`, nodeA.NodeID).Scan(&chunkCount); qErr != nil || chunkCount != 0 {
		t.Fatalf("chunks rows = (%d, %v), want 0 after stale abort", chunkCount, qErr)
	}
}

func TestBlobStore_ReadChunkRange(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)

	node, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("range-read-drv"),
		DriveName:   "range.bin",
		Size:        32,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}

	payload := []byte("0123456789abcdefghijklmnopqrstuv")
	if err := bs.WriteChunk(ctx, node.NodeID, 0, payload); err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}

	// Sub-slice read from middle of chunk.
	sub, err := bs.ReadChunkRange(ctx, node.NodeID, 0, 10, 6)
	if err != nil || string(sub) != "abcdef" {
		t.Fatalf("ReadChunkRange mid = (%q, %v), want %q", string(sub), err, "abcdef")
	}

	// Reading past recorded byte_len or zero length returns empty slice cleanly.
	if empty, eErr := bs.ReadChunkRange(ctx, node.NodeID, 0, 32, 8); eErr != nil || len(empty) != 0 {
		t.Fatalf("ReadChunkRange at byteLen = (%d, %v), want (0, nil)", len(empty), eErr)
	}
	if zero, zErr := bs.ReadChunkRange(ctx, node.NodeID, 0, 5, 0); zErr != nil || len(zero) != 0 {
		t.Fatalf("ReadChunkRange len=0 = (%d, %v), want (0, nil)", len(zero), zErr)
	}

	// Bounds checks reject invalid offsets and lengths.
	for _, tc := range []struct {
		off, length int64
	}{
		{-1, 4},
		{ChunkSize + 1, 4},
		{0, -1},
		{0, ChunkSize + 1},
	} {
		if _, bErr := bs.ReadChunkRange(ctx, node.NodeID, 0, tc.off, tc.length); bErr == nil {
			t.Fatalf("ReadChunkRange(%d, %d) expected bounds error", tc.off, tc.length)
		}
	}

	// Truncated backing blob fails with io.ErrUnexpectedEOF even on ReadChunkRange.
	blobPath, err := bs.blobPath(node.NodeID)
	if err != nil {
		t.Fatalf("blobPath: %v", err)
	}
	if err := os.Truncate(blobPath, 8); err != nil {
		t.Fatalf("Truncate: %v", err)
	}
	if _, tErr := bs.ReadChunkRange(ctx, node.NodeID, 0, 2, 4); !errors.Is(tErr, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated ReadChunkRange err = %v, want io.ErrUnexpectedEOF", tErr)
	}
}

func TestBlobStore_ReadChunkRangeExpected(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)

	seed := func(rev, md5 string, size int64) Node {
		t.Helper()
		n, err := st.UpsertNode(ctx, Node{
			ParentID:         intPtr(RootNodeID),
			DriveID:          strPtr("exp-read-drv"),
			DriveName:        "multi.bin",
			Size:             size,
			CanEdit:          true,
			CanDownload:      true,
			CanTrash:         true,
			RemoteRevisionID: rev,
			RemoteMD5:        md5,
		})
		if err != nil {
			t.Fatalf("UpsertNode(%s): %v", rev, err)
		}
		return n
	}

	nodeA := seed("rev-A", "md5-A", ChunkSize+64)
	if err := bs.WriteChunk(ctx, nodeA.NodeID, 0, bytes.Repeat([]byte("A"), int(ChunkSize))); err != nil {
		t.Fatalf("WriteChunk(0): %v", err)
	}
	expectA := ChunkWriteExpectation{
		Generation:       nodeA.Generation,
		RemoteRevisionID: "rev-A",
		RemoteMD5:        "md5-A",
		Size:             ChunkSize + 64,
		DriveID:          "exp-read-drv",
	}

	got, err := bs.ReadChunkRangeExpected(ctx, nodeA.NodeID, 0, 4, 8, expectA)
	if err != nil || string(got) != "AAAAAAAA" {
		t.Fatalf("matching ReadChunkRangeExpected = (%q, %v), want AAAAAAAA", string(got), err)
	}
	// Missing cached chunk 1 while node still matches expectA must report ErrChunkNotCached.
	if _, err := bs.ReadChunkRangeExpected(ctx, nodeA.NodeID, 1, 0, 16, expectA); !errors.Is(err, ErrChunkNotCached) {
		t.Fatalf("uncached matching chunk err = %v, want ErrChunkNotCached", err)
	}

	// Once rev-B commits, even uncached chunk 1 under expectA must fail with ErrStaleNodeVersion.
	nodeB := seed("rev-B", "md5-B", ChunkSize+64)
	if err := bs.WriteChunk(ctx, nodeB.NodeID, 0, bytes.Repeat([]byte("B"), int(ChunkSize))); err != nil {
		t.Fatalf("WriteChunk(rev-B, 0): %v", err)
	}
	for _, chunkIdx := range []int64{0, 1} {
		if _, err := bs.ReadChunkRangeExpected(ctx, nodeA.NodeID, chunkIdx, 0, 16, expectA); !errors.Is(err, ErrStaleNodeVersion) {
			t.Fatalf("stale chunk %d err = %v, want ErrStaleNodeVersion", chunkIdx, err)
		}
	}

	expectB := ChunkWriteExpectation{
		Generation:       nodeB.Generation,
		RemoteRevisionID: "rev-B",
		RemoteMD5:        "md5-B",
		Size:             ChunkSize + 64,
		DriveID:          "exp-read-drv",
	}
	// Marking dirty or trashed or deleting node must reject subsequent expected reads.
	if err := st.SetDirty(ctx, nodeB.NodeID, true); err != nil {
		t.Fatalf("SetDirty: %v", err)
	}
	if _, err := bs.ReadChunkRangeExpected(ctx, nodeB.NodeID, 0, 0, 8, expectB); !errors.Is(err, ErrStaleNodeVersion) {
		t.Fatalf("dirty node expected read err = %v, want ErrStaleNodeVersion", err)
	}
	if _, err := st.Writer().ExecContext(ctx, `DELETE FROM nodes WHERE node_id = ?`, nodeB.NodeID); err != nil {
		t.Fatalf("DELETE FROM nodes: %v", err)
	}
	if _, err := bs.ReadChunkRangeExpected(ctx, nodeB.NodeID, 0, 0, 8, expectB); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted node expected read err = %v, want ErrNotFound", err)
	}
}

func seedEvictTestFile(t *testing.T, st *Store, bs *BlobStore, parentID int64, driveID, name string, size int64, directPin bool) Node {
	t.Helper()
	n, err := st.UpsertNode(context.Background(), Node{
		ParentID:    intPtr(parentID),
		DriveID:     strPtr(driveID),
		DriveName:   name,
		Size:        size,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
		DirectPin:   directPin,
	})
	if err != nil {
		t.Fatalf("UpsertNode(%s): %v", driveID, err)
	}
	if bs != nil && size > 0 {
		if err := bs.WriteChunk(context.Background(), n.NodeID, 0, bytes.Repeat([]byte("X"), min(int(size), 4096))); err != nil {
			t.Fatalf("WriteChunk(%s): %v", driveID, err)
		}
	}
	return n
}

func TestINV_DATA_02_EvictCleanBlob(t *testing.T) {
	ctx := context.Background()
	st, bs, blobsDir := openTestBlobStore(t)

	var nilCtx context.Context
	if _, _, err := bs.EvictCleanBlob(nilCtx, 2); err == nil {
		t.Fatal("EvictCleanBlob(nil ctx) expected error")
	}
	for _, invalidID := range []int64{0, RootNodeID, 99999} {
		freed, evicted, err := bs.EvictCleanBlob(ctx, invalidID)
		if err != nil || evicted || freed != 0 {
			t.Fatalf("EvictCleanBlob(%d) = (%d, %v, %v), want (0, false, nil)", invalidID, freed, evicted, err)
		}
	}

	pinnedDir, err := st.UpsertNode(ctx, Node{
		ParentID:    intPtr(RootNodeID),
		DriveID:     strPtr("evict-pin-dir"),
		DriveName:   "PinnedDir",
		IsDir:       true,
		DirectPin:   true,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("UpsertNode pinnedDir: %v", err)
	}

	cleanUnpinned := seedEvictTestFile(t, st, bs, RootNodeID, "evict-clean", "clean.bin", 4096, false)
	trashQueued := seedEvictTestFile(t, st, bs, RootNodeID, "evict-trashq", "trashq.bin", 4096, false)
	if _, err := st.Writer().ExecContext(ctx, `INSERT INTO upload_queue (op_type, node_id, created_at) VALUES ('trash', ?, 1)`, trashQueued.NodeID); err != nil {
		t.Fatalf("insert trash op: %v", err)
	}

	directPinned := seedEvictTestFile(t, st, bs, RootNodeID, "evict-direct-pin", "direct.bin", 4096, true)
	inheritedPinned := seedEvictTestFile(t, st, bs, pinnedDir.NodeID, "evict-inh-pin", "inh.bin", 4096, false)
	dirtyNode := seedEvictTestFile(t, st, bs, RootNodeID, "evict-dirty", "dirty.bin", 4096, false)
	if err := st.SetDirty(ctx, dirtyNode.NodeID, true); err != nil {
		t.Fatalf("SetDirty: %v", err)
	}
	updateQueued := seedEvictTestFile(t, st, bs, RootNodeID, "evict-updateq", "updateq.bin", 4096, false)
	if _, err := st.Writer().ExecContext(ctx, `INSERT INTO upload_queue (op_type, node_id, created_at) VALUES ('update', ?, 1)`, updateQueued.NodeID); err != nil {
		t.Fatalf("insert update op: %v", err)
	}
	stubNode, err := st.UpsertNode(ctx, Node{
		ParentID:        intPtr(RootNodeID),
		DriveID:         strPtr("evict-stub"),
		DriveName:       "Doc",
		MimeType:        "application/vnd.google-apps.document",
		Size:            64,
		IsWorkspaceStub: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode stub: %v", err)
	}

	for _, tc := range []struct {
		name        string
		nodeID      int64
		wantEvicted bool
	}{
		{"clean_unpinned", cleanUnpinned.NodeID, true},
		{"trash_queued_only", trashQueued.NodeID, true},
		{"direct_pinned", directPinned.NodeID, false},
		{"inherited_pinned", inheritedPinned.NodeID, false},
		{"dirty", dirtyNode.NodeID, false},
		{"pending_update", updateQueued.NodeID, false},
		{"dir", pinnedDir.NodeID, false},
		{"stub", stubNode.NodeID, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			beforeAlloc, aErr := bs.AllocatedBytes(tc.nodeID)
			if aErr != nil {
				t.Fatalf("AllocatedBytes(%d): %v", tc.nodeID, aErr)
			}
			freed, evicted, evErr := bs.EvictCleanBlob(ctx, tc.nodeID)
			if evErr != nil {
				t.Fatalf("EvictCleanBlob(%d): %v", tc.nodeID, evErr)
			}
			if evicted != tc.wantEvicted {
				t.Fatalf("evicted = %v, want %v", evicted, tc.wantEvicted)
			}
			if tc.wantEvicted {
				if freed != beforeAlloc || freed <= 0 {
					t.Fatalf("freed = %d, want %d (>0)", freed, beforeAlloc)
				}
				if has, hErr := bs.HasChunk(ctx, tc.nodeID, 0); hErr != nil || has {
					t.Fatalf("chunk survived EvictCleanBlob: (%v, %v)", has, hErr)
				}
				if _, stErr := os.Lstat(filepath.Join(blobsDir, fmt.Sprintf("%d", tc.nodeID))); !errors.Is(stErr, os.ErrNotExist) {
					t.Fatalf("blob still exists after EvictCleanBlob: %v", stErr)
				}
			} else if freed != 0 {
				t.Fatalf("protected node freed = %d, want 0", freed)
			}
		})
	}

	// Evicting again when blob is ENOENT succeeds idempotently with 0 freed bytes.
	if freed, evicted, err := bs.EvictCleanBlob(ctx, cleanUnpinned.NodeID); err != nil || !evicted || freed != 0 {
		t.Fatalf("EvictCleanBlob(ENOENT) = (%d, %v, %v), want (0, true, nil)", freed, evicted, err)
	}

	// Symlink blob path must fail with ErrBlobSymlink.
	symTarget := seedEvictTestFile(t, st, nil, RootNodeID, "evict-sym", "sym.bin", 64, false)
	if err := os.Symlink("/etc/hosts", filepath.Join(blobsDir, fmt.Sprintf("%d", symTarget.NodeID))); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	if _, _, err := bs.EvictCleanBlob(ctx, symTarget.NodeID); !errors.Is(err, ErrBlobSymlink) {
		t.Fatalf("EvictCleanBlob(symlink) err = %v, want ErrBlobSymlink", err)
	}

	// PunchHole must refuse clean unpinned node with pending non-trash upload_queue row.
	if err := bs.PunchHole(ctx, updateQueued.NodeID, 0); !errors.Is(err, ErrPendingUpload) {
		t.Fatalf("PunchHole(pending upload) err = %v, want ErrPendingUpload", err)
	}
	if has, hErr := bs.HasChunk(ctx, updateQueued.NodeID, 0); hErr != nil || !has {
		t.Fatalf("pending upload chunk lost after refused PunchHole: (%v, %v)", has, hErr)
	}

	// EvictCleanBlobIf must abort cleanly inside writer tx if allowEvict returns false.
	guardNode := seedEvictTestFile(t, st, bs, RootNodeID, "evict-if", "guard.bin", 4096, false)
	if freed, evicted, gErr := bs.EvictCleanBlobIf(ctx, guardNode.NodeID, func() bool { return false }); gErr != nil || evicted || freed != 0 {
		t.Fatalf("EvictCleanBlobIf(deny) = (%d, %v, %v), want (0, false, nil)", freed, evicted, gErr)
	}
	if has, hErr := bs.HasChunk(ctx, guardNode.NodeID, 0); hErr != nil || !has {
		t.Fatalf("chunk lost after EvictCleanBlobIf(deny): (%v, %v)", has, hErr)
	}
	if freed, evicted, gErr := bs.EvictCleanBlobIf(ctx, guardNode.NodeID, func() bool { return true }); gErr != nil || !evicted || freed <= 0 {
		t.Fatalf("EvictCleanBlobIf(allow) = (%d, %v, %v), want (>0, true, nil)", freed, evicted, gErr)
	}
}

func TestStore_TouchChunkAccessAndFlush(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "index.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	bs, err := NewBlobStore(filepath.Join(t.TempDir(), "blobs"), st)
	if err != nil {
		t.Fatalf("NewBlobStore: %v", err)
	}

	node := seedEvictTestFile(t, st, bs, RootNodeID, "touch-chunk", "chunks.bin", 2*ChunkSize, false)
	if err := bs.WriteChunk(ctx, node.NodeID, 1, bytes.Repeat([]byte("Y"), 4096)); err != nil {
		t.Fatalf("WriteChunk 1: %v", err)
	}

	readChunkAccess := func(storeRef *Store, chunkIdx int64) int64 {
		t.Helper()
		var ts int64
		if err := storeRef.Reader().QueryRowContext(ctx, `SELECT last_accessed FROM chunks WHERE node_id = ? AND chunk_index = ?`, node.NodeID, chunkIdx).Scan(&ts); err != nil {
			t.Fatalf("query chunk %d last_accessed: %v", chunkIdx, err)
		}
		return ts
	}

	c0Orig := readChunkAccess(st, 0)
	c1Orig := readChunkAccess(st, 1)

	// Older timestamp must not regress chunk 0; newer timestamp advances chunk 0.
	st.TouchChunkAccess(node.NodeID, 0, c0Orig-1000)
	c0Target := c0Orig + 5_000_000
	st.TouchChunkAccess(node.NodeID, 0, c0Target)
	st.TouchChunkAccess(RootNodeID, 0, c0Target)
	st.TouchChunkAccess(node.NodeID, -1, c0Target)

	if err := st.FlushAccessTimes(ctx); err != nil {
		t.Fatalf("FlushAccessTimes: %v", err)
	}
	if got := readChunkAccess(st, 0); got != c0Target {
		t.Fatalf("chunk 0 last_accessed = %d, want %d", got, c0Target)
	}
	if got := readChunkAccess(st, 1); got != c1Orig {
		t.Fatalf("chunk 1 last_accessed changed unexpectedly from %d to %d", c1Orig, got)
	}

	// Unflushed TouchChunkAccess is persisted by Store.Close across reopen.
	c1Target := c1Orig + 9_000_000
	st.TouchChunkAccess(node.NodeID, 1, c1Target)
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	if got := readChunkAccess(reopened, 1); got != c1Target {
		t.Fatalf("chunk 1 last_accessed after reopen = %d, want %d", got, c1Target)
	}
}

func TestStore_EvictionQueriesSubtreeAndMissingChunks(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)

	mkDir := func(parent int64, did, name string, pinned, trashed bool) Node {
		n, uErr := st.UpsertNode(ctx, Node{
			ParentID:  intPtr(parent),
			DriveID:   strPtr(did),
			DriveName: name,
			IsDir:     true,
			DirectPin: pinned,
			Trashed:   trashed,
		})
		if uErr != nil {
			t.Fatalf("upsert %s: %v", name, uErr)
		}
		return n
	}
	pinDir := mkDir(RootNodeID, "q-pin-dir", "PinDir", true, false)
	subDir := mkDir(pinDir.NodeID, "q-sub-dir", "SubDir", false, false)
	pinnedChild := seedEvictTestFile(t, st, bs, subDir.NodeID, "q-pinned", "pinned.bin", 4096, false)
	trashedDir := mkDir(pinDir.NodeID, "q-trashed-dir", "TrashedDir", false, true)
	underTrashed := seedEvictTestFile(t, st, bs, trashedDir.NodeID, "q-under-trashed", "under.bin", 4096, false)
	if _, err := st.Writer().ExecContext(ctx, `UPDATE nodes SET trashed = 1 WHERE node_id = ?`, underTrashed.NodeID); err != nil {
		t.Fatalf("mark underTrashed trashed: %v", err)
	}

	fOld := seedEvictTestFile(t, st, bs, RootNodeID, "q-old", "old.bin", 2*ChunkSize+128, false)
	if err := bs.WriteChunk(ctx, fOld.NodeID, 2, []byte("tail")); err != nil {
		t.Fatalf("WriteChunk fOld chunk 2: %v", err)
	}
	fNew := seedEvictTestFile(t, st, bs, RootNodeID, "q-new", "new.bin", 4096, false)
	fDirty := seedEvictTestFile(t, st, bs, RootNodeID, "q-dirty", "dirty.bin", 4096, false)
	if err := st.SetDirty(ctx, fDirty.NodeID, true); err != nil {
		t.Fatalf("SetDirty: %v", err)
	}
	fQueued := seedEvictTestFile(t, st, bs, RootNodeID, "q-queued", "queued.bin", 4096, false)
	if _, err := st.Writer().ExecContext(ctx, `INSERT INTO upload_queue (op_type, node_id, created_at) VALUES ('update', ?, 1)`, fQueued.NodeID); err != nil {
		t.Fatalf("insert upload_queue: %v", err)
	}

	st.TouchAccess(fOld.NodeID, 100)
	st.TouchAccess(fNew.NodeID, 200)
	if err := st.FlushAccessTimes(ctx); err != nil {
		t.Fatalf("FlushAccessTimes nodes: %v", err)
	}
	if _, err := st.Writer().ExecContext(ctx, `UPDATE chunks SET last_accessed = 10 WHERE node_id = ? AND chunk_index = 2`, fOld.NodeID); err != nil {
		t.Fatalf("update chunk 2 ts: %v", err)
	}
	if _, err := st.Writer().ExecContext(ctx, `UPDATE chunks SET last_accessed = 20 WHERE node_id = ? AND chunk_index = 0`, fNew.NodeID); err != nil {
		t.Fatalf("update fNew chunk ts: %v", err)
	}
	if _, err := st.Writer().ExecContext(ctx, `UPDATE chunks SET last_accessed = 30 WHERE node_id = ? AND chunk_index = 0`, fOld.NodeID); err != nil {
		t.Fatalf("update fOld chunk 0 ts: %v", err)
	}

	fUncached := seedEvictTestFile(t, st, nil, RootNodeID, "q-uncached", "uncached.bin", 4096, false)

	cleanIDs, err := st.ListCleanUnpinnedCachedNodeIDs(ctx)
	if err != nil {
		t.Fatalf("ListCleanUnpinnedCachedNodeIDs: %v", err)
	}
	if len(cleanIDs) != 3 {
		t.Fatalf("ListCleanUnpinnedCachedNodeIDs = %v, want 3 clean unpinned cached nodes", cleanIDs)
	}

	allClean, err := st.ListCleanUnpinnedNodes(ctx)
	if err != nil {
		t.Fatalf("ListCleanUnpinnedNodes: %v", err)
	}
	if len(allClean) != 4 {
		t.Fatalf("ListCleanUnpinnedNodes len = %d, want 4 (including uncached %d)", len(allClean), fUncached.NodeID)
	}

	blobSizes, err := bs.AllocatedBlobSizes()
	if err != nil {
		t.Fatalf("AllocatedBlobSizes: %v", err)
	}
	if _, hasUncached := blobSizes[fUncached.NodeID]; hasUncached || blobSizes[fOld.NodeID] <= 0 {
		t.Fatalf("AllocatedBlobSizes unexpected map: %v (fOld=%d fUncached=%d)", blobSizes, fOld.NodeID, fUncached.NodeID)
	}

	nodeCands, err := st.ListEvictableCleanUnpinnedNodes(ctx)
	if err != nil {
		t.Fatalf("ListEvictableCleanUnpinnedNodes: %v", err)
	}
	if len(nodeCands) != 3 || nodeCands[0].NodeID != fUncached.NodeID || nodeCands[1].NodeID != fOld.NodeID || nodeCands[2].NodeID != fNew.NodeID {
		t.Fatalf("ListEvictableCleanUnpinnedNodes = %+v, want [fUncached(%d), fOld(%d), fNew(%d)]", nodeCands, fUncached.NodeID, fOld.NodeID, fNew.NodeID)
	}

	chunkCands, err := st.ListEvictableCleanUnpinnedChunks(ctx)
	if err != nil {
		t.Fatalf("ListEvictableCleanUnpinnedChunks: %v", err)
	}
	if len(chunkCands) != 3 ||
		chunkCands[0].NodeID != fOld.NodeID || chunkCands[0].ChunkIndex != 2 ||
		chunkCands[1].NodeID != fNew.NodeID || chunkCands[1].ChunkIndex != 0 ||
		chunkCands[2].NodeID != fOld.NodeID || chunkCands[2].ChunkIndex != 0 {
		t.Fatalf("ListEvictableCleanUnpinnedChunks = %+v, want [(fOld,2), (fNew,0), (fOld,0)]", chunkCands)
	}

	// Missing chunks check: fOld has 3 expected chunks (0,1,2) and cached (0,2) -> missing [1].
	missing, err := bs.ListMissingChunkIndices(ctx, fOld.NodeID, fOld.Size)
	if err != nil || len(missing) != 1 || missing[0] != 1 {
		t.Fatalf("ListMissingChunkIndices(fOld) = (%v, %v), want [1]", missing, err)
	}
	zeroMissing, err := bs.ListMissingChunkIndices(ctx, fNew.NodeID, 0)
	if err != nil || len(zeroMissing) != 0 {
		t.Fatalf("ListMissingChunkIndices(size=0) = (%v, %v), want empty", zeroMissing, err)
	}
	var nilCtx context.Context
	if _, err := bs.ListMissingChunkIndices(nilCtx, fNew.NodeID, 10); err == nil {
		t.Fatal("ListMissingChunkIndices(nil ctx) expected error")
	}
	if _, err := bs.ListMissingChunkIndices(ctx, fNew.NodeID, -1); err == nil {
		t.Fatal("ListMissingChunkIndices(negative size) expected error")
	}

	// Subtree check: inclusive of pinDir, skips trashedDir, survives injected cycle.
	if _, err := st.Writer().ExecContext(ctx, `UPDATE nodes SET parent_id = ? WHERE node_id = ?`, subDir.NodeID, pinDir.NodeID); err != nil {
		t.Fatalf("inject cycle: %v", err)
	}
	subtree, err := st.ListSubtreeNodes(ctx, pinDir.NodeID)
	if err != nil {
		t.Fatalf("ListSubtreeNodes: %v", err)
	}
	if len(subtree) != 3 || subtree[0].NodeID != pinDir.NodeID || subtree[1].NodeID != subDir.NodeID || subtree[2].NodeID != pinnedChild.NodeID {
		t.Fatalf("ListSubtreeNodes = %+v, want [pinDir, subDir, pinnedChild]", subtree)
	}

	// Simulate WAL checkpoint failure after deleting fOld chunks: zero chunks remain,
	// blob still exists on disk in AllocatedBlobSizes and remains evictable on retry.
	simErr := errors.New("simulated checkpoint failure")
	bs.SetEvictCheckpointHookForTest(func(id int64) error {
		if id == fOld.NodeID {
			return simErr
		}
		return nil
	})
	if _, evicted, evErr := bs.EvictCleanBlob(ctx, fOld.NodeID); !errors.Is(evErr, simErr) || evicted {
		t.Fatalf("EvictCleanBlob(hook) = (evicted=%v, err=%v), want (false, simErr)", evicted, evErr)
	}
	bs.SetEvictCheckpointHookForTest(nil)
	if has0, _ := bs.HasChunk(ctx, fOld.NodeID, 0); has0 {
		t.Fatal("expected fOld chunks rows deleted after committed tx")
	}
	if sizesAfter, _ := bs.AllocatedBlobSizes(); sizesAfter[fOld.NodeID] <= 0 {
		t.Fatalf("expected leftover fOld blob on disk in AllocatedBlobSizes, got %v", sizesAfter)
	}
	if freed, evicted, evErr := bs.EvictCleanBlob(ctx, fOld.NodeID); evErr != nil || !evicted || freed <= 0 {
		t.Fatalf("retry EvictCleanBlob(leftover) = (%d, %v, %v), want (>0, true, nil)", freed, evicted, evErr)
	}
}

func TestINV_DATA_04_WriteChunkNewBlobCleanupOnFailure(t *testing.T) {
	ctx := context.Background()
	st, bs, blobsDir := openTestBlobStore(t)

	newFile := seedEvictTestFile(t, st, nil, RootNodeID, "enospc-new", "newfail.bin", ChunkSize, false)
	bs.writeAtFn = func(f *os.File, data []byte, offset int64) error {
		_, _ = f.WriteAt(data[:min(len(data), 4096)], offset)
		return syscall.ENOSPC
	}
	err := bs.WriteChunk(ctx, newFile.NodeID, 0, bytes.Repeat([]byte("E"), 8192))
	bs.writeAtFn = nil
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("WriteChunk partial failure err = %v, want ENOSPC", err)
	}
	if _, stErr := os.Lstat(filepath.Join(blobsDir, fmt.Sprintf("%d", newFile.NodeID))); !errors.Is(stErr, os.ErrNotExist) {
		t.Fatalf("newly created failing blob was not removed: %v", stErr)
	}
	if has, hErr := bs.HasChunk(ctx, newFile.NodeID, 0); hErr != nil || has {
		t.Fatalf("chunks row present after failed WriteChunk: (%v, %v)", has, hErr)
	}

	// faultBeforeWriteSync also cleans up newly created blob.
	bs.SetWriteFailureHookForTest(func(int64, int64) error { return syscall.ENOSPC })
	err = bs.WriteChunk(ctx, newFile.NodeID, 0, []byte("hook-fail"))
	bs.SetWriteFailureHookForTest(nil)
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("WriteChunk hook failure err = %v, want ENOSPC", err)
	}
	if _, stErr := os.Lstat(filepath.Join(blobsDir, fmt.Sprintf("%d", newFile.NodeID))); !errors.Is(stErr, os.ErrNotExist) {
		t.Fatalf("newly created hook-failing blob was not removed: %v", stErr)
	}

	// Pre-existing blob (newlyCreated == false) must preserve existing chunk 0 when chunk 1 fails.
	existing := seedEvictTestFile(t, st, bs, RootNodeID, "enospc-existing", "exist.bin", 2*ChunkSize, false)
	bs.SetWriteFailureHookForTest(func(int64, int64) error { return syscall.ENOSPC })
	err = bs.WriteChunk(ctx, existing.NodeID, 1, []byte("chunk1-fail"))
	bs.SetWriteFailureHookForTest(nil)
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("WriteChunk chunk 1 on existing blob err = %v, want ENOSPC", err)
	}
	if has0, hErr := bs.HasChunk(ctx, existing.NodeID, 0); hErr != nil || !has0 {
		t.Fatalf("existing chunk 0 lost after chunk 1 ENOSPC: (%v, %v)", has0, hErr)
	}
}

func TestBlobStore_ReclaimCleanZeroChunkBlob(t *testing.T) {
	ctx := context.Background()
	st, bs, blobsDir := openTestBlobStore(t)

	var nilCtx context.Context
	if _, _, err := bs.ReclaimCleanZeroChunkBlob(nilCtx, 2); err == nil {
		t.Fatal("ReclaimCleanZeroChunkBlob(nil ctx) expected error")
	}
	for _, invalidID := range []int64{0, RootNodeID, 99999} {
		freed, ok, err := bs.ReclaimCleanZeroChunkBlob(ctx, invalidID)
		if err != nil || ok || freed != 0 {
			t.Fatalf("ReclaimCleanZeroChunkBlob(%d) = (%d, %v, %v), want (0, false, nil)", invalidID, freed, ok, err)
		}
	}

	// Clean unpinned blob with cached chunk row must NOT be truncated.
	withChunk := seedEvictTestFile(t, st, bs, RootNodeID, "rec-with-chunk", "with-chunk.bin", 4096, false)
	withChunkBefore, err := bs.AllocatedBytes(withChunk.NodeID)
	if err != nil || withChunkBefore <= 0 {
		t.Fatalf("AllocatedBytes(withChunk) = (%d, %v)", withChunkBefore, err)
	}
	if freed, ok, rErr := bs.ReclaimCleanZeroChunkBlob(ctx, withChunk.NodeID); rErr != nil || ok || freed != 0 {
		t.Fatalf("ReclaimCleanZeroChunkBlob(withChunk) = (%d, %v, %v), want (0, false, nil)", freed, ok, rErr)
	}
	if has0, hErr := bs.HasChunk(ctx, withChunk.NodeID, 0); hErr != nil || !has0 {
		t.Fatalf("withChunk chunk 0 missing: (%v, %v)", has0, hErr)
	}

	// Pinned, dirty, and pending non-trash upload zero-chunk blobs remain immune (INV-DATA-02).
	protectedCases := []struct {
		name      string
		driveID   string
		pinned    bool
		markDirty bool
		enqueueOp string
	}{
		{name: "pinned", driveID: "rec-pinned", pinned: true},
		{name: "dirty", driveID: "rec-dirty", markDirty: true},
		{name: "pending_upload", driveID: "rec-queued", enqueueOp: "update"},
	}
	for _, tc := range protectedCases {
		n := seedEvictTestFile(t, st, bs, RootNodeID, tc.driveID, tc.name+".bin", 4096, tc.pinned)
		if _, dErr := st.Writer().ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ?`, n.NodeID); dErr != nil {
			t.Fatalf("%s delete chunks: %v", tc.name, dErr)
		}
		if tc.markDirty {
			if err := st.SetDirty(ctx, n.NodeID, true); err != nil {
				t.Fatalf("%s SetDirty: %v", tc.name, err)
			}
		}
		if tc.enqueueOp != "" {
			if _, err := st.Writer().ExecContext(ctx, `INSERT INTO upload_queue (op_type, node_id, created_at) VALUES (?, ?, 1)`, tc.enqueueOp, n.NodeID); err != nil {
				t.Fatalf("%s enqueue: %v", tc.name, err)
			}
		}
		beforeAlloc, aErr := bs.AllocatedBytes(n.NodeID)
		if aErr != nil || beforeAlloc <= 0 {
			t.Fatalf("%s AllocatedBytes = (%d, %v)", tc.name, beforeAlloc, aErr)
		}
		if freed, ok, rErr := bs.ReclaimCleanZeroChunkBlob(ctx, n.NodeID); rErr != nil || ok || freed != 0 {
			t.Fatalf("%s ReclaimCleanZeroChunkBlob = (%d, %v, %v), want (0, false, nil)", tc.name, freed, ok, rErr)
		}
		if afterAlloc, _ := bs.AllocatedBytes(n.NodeID); afterAlloc != beforeAlloc {
			t.Fatalf("%s AllocatedBytes changed from %d to %d", tc.name, beforeAlloc, afterAlloc)
		}
	}

	// Clean unpinned zero-chunk leftover blob is truncated in-place without unlinking the path.
	leftover := seedEvictTestFile(t, st, bs, RootNodeID, "rec-leftover", "leftover.bin", 4096, false)
	if _, err := st.Writer().ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ?`, leftover.NodeID); err != nil {
		t.Fatalf("leftover delete chunks: %v", err)
	}
	leftoverBefore, err := bs.AllocatedBytes(leftover.NodeID)
	if err != nil || leftoverBefore <= 0 {
		t.Fatalf("AllocatedBytes(leftover) = (%d, %v)", leftoverBefore, err)
	}
	freed, ok, err := bs.ReclaimCleanZeroChunkBlob(ctx, leftover.NodeID)
	if err != nil || !ok || freed != leftoverBefore {
		t.Fatalf("ReclaimCleanZeroChunkBlob(leftover) = (%d, %v, %v), want (%d, true, nil)", freed, ok, err, leftoverBefore)
	}
	if after, aErr := bs.AllocatedBytes(leftover.NodeID); aErr != nil || after != 0 {
		t.Fatalf("AllocatedBytes(leftover after reclaim) = (%d, %v), want 0", after, aErr)
	}
	if fi, stErr := os.Lstat(filepath.Join(blobsDir, fmt.Sprintf("%d", leftover.NodeID))); stErr != nil || fi.Size() != 0 {
		t.Fatalf("leftover blob post-truncate lstat = (%v, err=%v), want regular 0-byte file", fi, stErr)
	}
	if freed2, ok2, rErr2 := bs.ReclaimCleanZeroChunkBlob(ctx, leftover.NodeID); rErr2 != nil || ok2 || freed2 != 0 {
		t.Fatalf("second ReclaimCleanZeroChunkBlob(leftover) = (%d, %v, %v), want (0, false, nil)", freed2, ok2, rErr2)
	}

	// INV-STORE-01: ReclaimCleanZeroChunkBlob checkpoints WAL before truncating and aborts cleanly if WAL checkpoint is busy.
	if _, err := st.Writer().ExecContext(ctx, `PRAGMA busy_timeout = 10`); err != nil {
		t.Fatalf("PRAGMA busy_timeout=10: %v", err)
	}
	defer func() { _, _ = st.Writer().ExecContext(context.Background(), `PRAGMA busy_timeout = 5000`) }()

	rtx, err := st.Reader().BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("Reader().BeginTx: %v", err)
	}
	defer func() { _ = rtx.Rollback() }()
	var snapCount int
	if err := rtx.QueryRowContext(ctx, `SELECT COUNT(*) FROM chunks`).Scan(&snapCount); err != nil {
		t.Fatalf("snapshot query: %v", err)
	}

	walNode := seedEvictTestFile(t, st, bs, RootNodeID, "rec-wal", "wal-leftover.bin", 4096, false)
	if _, err := st.Writer().ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ?`, walNode.NodeID); err != nil {
		t.Fatalf("delete chunks(walNode): %v", err)
	}
	walAllocBefore, err := bs.AllocatedBytes(walNode.NodeID)
	if err != nil || walAllocBefore <= 0 {
		t.Fatalf("AllocatedBytes(walNode) = (%d, %v)", walAllocBefore, err)
	}
	if _, reclaimed, cpErr := bs.ReclaimCleanZeroChunkBlob(ctx, walNode.NodeID); cpErr == nil || reclaimed {
		t.Fatalf("ReclaimCleanZeroChunkBlob under pinned WAL snapshot = (reclaimed=%v, err=%v), want checkpoint busy error", reclaimed, cpErr)
	}
	if intactAlloc, _ := bs.AllocatedBytes(walNode.NodeID); intactAlloc != walAllocBefore {
		t.Fatalf("walNode blob truncated despite failed WAL checkpoint: got %d, want %d", intactAlloc, walAllocBefore)
	}

	_ = rtx.Rollback()
	freedWAL, okWAL, errWAL := bs.ReclaimCleanZeroChunkBlob(ctx, walNode.NodeID)
	if errWAL != nil || !okWAL || freedWAL != walAllocBefore {
		t.Fatalf("retry ReclaimCleanZeroChunkBlob(walNode) = (%d, %v, %v), want (%d, true, nil)", freedWAL, okWAL, errWAL, walAllocBefore)
	}
	var busy, logFrames, checkpointed int
	if err := st.Writer().QueryRowContext(ctx, `PRAGMA wal_checkpoint(PASSIVE)`).Scan(&busy, &logFrames, &checkpointed); err != nil || busy != 0 || checkpointed != logFrames {
		t.Fatalf("post-reclaim WAL checkpoint state = (busy=%d log=%d checkpointed=%d, err=%v), want all frames checkpointed", busy, logFrames, checkpointed, err)
	}
}

func seedPinTestDir(t *testing.T, st *Store, parentID int64, driveID, name string, directPin bool) Node {
	t.Helper()
	n, err := st.UpsertNode(context.Background(), Node{
		ParentID:    intPtr(parentID),
		DriveID:     strPtr(driveID),
		DriveName:   name,
		IsDir:       true,
		DirectPin:   directPin,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
	})
	if err != nil {
		t.Fatalf("UpsertNode dir %q: %v", name, err)
	}
	return n
}

func TestStore_FindNearestPinnedAncestorAndCycleProtection(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	var nilCtx context.Context
	if _, _, err := st.FindNearestPinnedAncestor(nilCtx, RootNodeID); err == nil {
		t.Fatal("expected error for nil context")
	}
	if _, _, err := st.FindNearestPinnedAncestor(ctx, 0); err == nil {
		t.Fatal("expected error for invalid node_id 0")
	}
	if _, found, err := st.FindNearestPinnedAncestor(ctx, 99999); !errors.Is(err, ErrNotFound) || found {
		t.Fatalf("missing node = (found=%v, err=%v), want ErrNotFound", found, err)
	}

	dirA := seedPinTestDir(t, st, RootNodeID, "near-a", "A", true)
	dirB := seedPinTestDir(t, st, dirA.NodeID, "near-b", "B", true)
	leaf := seedEvictTestFile(t, st, nil, dirB.NodeID, "near-leaf", "leaf.bin", 128, false)
	trashedLeaf := seedEvictTestFile(t, st, nil, dirB.NodeID, "near-tr", "tr.bin", 128, false)
	if _, err := st.Writer().ExecContext(ctx, `UPDATE nodes SET trashed = 1 WHERE node_id = ?`, trashedLeaf.NodeID); err != nil {
		t.Fatalf("trash node: %v", err)
	}

	if anc, found, err := st.FindNearestPinnedAncestor(ctx, trashedLeaf.NodeID); err != nil || found || anc.NodeID != 0 {
		t.Fatalf("trashed target = (%+v, %v, %v), want (zero, false, nil)", anc, found, err)
	}

	// Nearest pinned ancestor at depth 1 must win over grandparent at depth 2.
	anc, found, err := st.FindNearestPinnedAncestor(ctx, leaf.NodeID)
	if err != nil || !found || anc.NodeID != dirB.NodeID || anc.LocalName != "B" {
		t.Fatalf("FindNearestPinnedAncestor(leaf) = (id=%d name=%q found=%v err=%v), want B(%d)", anc.NodeID, anc.LocalName, found, err, dirB.NodeID)
	}

	// Unpinning B reveals A at depth 2.
	if err := st.SetDirectPin(ctx, dirB.NodeID, false); err != nil {
		t.Fatalf("unpin B: %v", err)
	}
	anc, found, err = st.FindNearestPinnedAncestor(ctx, leaf.NodeID)
	if err != nil || !found || anc.NodeID != dirA.NodeID || anc.LocalName != "A" {
		t.Fatalf("after unpin B: got (id=%d found=%v err=%v), want A(%d)", anc.NodeID, found, err, dirA.NodeID)
	}

	// Trashed intermediate directory cuts off ancestor pin inheritance.
	if _, err := st.Writer().ExecContext(ctx, `UPDATE nodes SET trashed = 1 WHERE node_id = ?`, dirB.NodeID); err != nil {
		t.Fatalf("trash B: %v", err)
	}
	if anc, found, err := st.FindNearestPinnedAncestor(ctx, leaf.NodeID); err != nil || found || anc.NodeID != 0 {
		t.Fatalf("across trashed B = (%+v, %v, %v), want false", anc, found, err)
	}

	// Cycle protection: cyc1 <-> cyc2 terminates and cyc1 does not treat itself as its own ancestor.
	cyc1 := seedPinTestDir(t, st, RootNodeID, "cyc-1", "Cyc1", true)
	cyc2 := seedPinTestDir(t, st, cyc1.NodeID, "cyc-2", "Cyc2", false)
	cycLeaf := seedEvictTestFile(t, st, nil, cyc2.NodeID, "cyc-leaf", "c.bin", 64, false)
	if _, err := st.Writer().ExecContext(ctx, `UPDATE nodes SET parent_id = ? WHERE node_id = ?`, cyc2.NodeID, cyc1.NodeID); err != nil {
		t.Fatalf("inject cycle: %v", err)
	}
	if _, found, err := st.FindNearestPinnedAncestor(ctx, cyc1.NodeID); err != nil || found {
		t.Fatalf("FindNearestPinnedAncestor(cyc1) = (found=%v, err=%v), want (false, nil)", found, err)
	}
	ancCyc, found, err := st.FindNearestPinnedAncestor(ctx, cycLeaf.NodeID)
	if err != nil || !found || ancCyc.NodeID != cyc1.NodeID {
		t.Fatalf("FindNearestPinnedAncestor(cycLeaf) = (id=%d found=%v err=%v), want cyc1(%d)", ancCyc.NodeID, found, err, cyc1.NodeID)
	}
}

func TestStore_EstimateRemainingPinBytes(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)

	var nilCtx context.Context
	if _, err := st.EstimateRemainingPinBytes(nilCtx, RootNodeID); err == nil {
		t.Fatal("expected error for nil context")
	}
	if _, err := st.EstimateRemainingPinBytes(ctx, 0); err == nil {
		t.Fatal("expected error for invalid node_id 0")
	}
	if _, err := st.EstimateRemainingPinBytes(ctx, 99999); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing node err = %v, want ErrNotFound", err)
	}

	dir := seedPinTestDir(t, st, RootNodeID, "est-dir", "Est", false)
	sub := seedPinTestDir(t, st, dir.NodeID, "est-sub", "Sub", false)

	// Partial file: size 10000 with 4096 cached -> 5904 remaining.
	partial := seedEvictTestFile(t, st, bs, dir.NodeID, "est-partial", "partial.bin", 10000, false)
	// Full file: size 4096 with 4096 cached -> 0 remaining.
	_ = seedEvictTestFile(t, st, bs, sub.NodeID, "est-full", "full.bin", 4096, false)
	// Uncached file in subdir: size 2500 -> 2500 remaining.
	_ = seedEvictTestFile(t, st, nil, sub.NodeID, "est-uncached", "uncached.bin", 2500, false)
	// Dirty, stub, download-disabled, local-only (missing/empty drive_id), and trashed files must be excluded.
	dirty := seedEvictTestFile(t, st, nil, dir.NodeID, "est-dirty", "dirty.bin", 8192, false)
	if err := st.SetDirty(ctx, dirty.NodeID, true); err != nil {
		t.Fatalf("SetDirty: %v", err)
	}
	if _, err := st.UpsertNode(ctx, Node{
		ParentID: intPtr(dir.NodeID), DriveID: strPtr("est-stub"), DriveName: "Doc",
		MimeType: "application/vnd.google-apps.document", Size: 512, IsWorkspaceStub: true,
	}); err != nil {
		t.Fatalf("UpsertNode stub: %v", err)
	}
	if _, err := st.UpsertNode(ctx, Node{
		ParentID: intPtr(dir.NodeID), DriveID: strPtr("est-nodl"), DriveName: "no-download.bin",
		Size: 7000, CanDownload: false,
	}); err != nil {
		t.Fatalf("UpsertNode can_download=0: %v", err)
	}
	if _, err := st.Writer().ExecContext(
		ctx,
		`INSERT INTO nodes (parent_id, drive_id, drive_name, local_name, mime_type, size, can_download)
		VALUES (?, NULL, 'local.bin', 'local.bin', 'application/octet-stream', 6000, 1),
		       (?, '', 'empty-id.bin', 'empty-id.bin', 'application/octet-stream', 5000, 1)`,
		dir.NodeID, dir.NodeID,
	); err != nil {
		t.Fatalf("insert local-only/empty-drive-id rows: %v", err)
	}
	trashed := seedEvictTestFile(t, st, nil, dir.NodeID, "est-trashed", "tr.bin", 9000, false)
	if _, err := st.Writer().ExecContext(ctx, `UPDATE nodes SET trashed = 1 WHERE node_id = ?`, trashed.NodeID); err != nil {
		t.Fatalf("trash file: %v", err)
	}
	if _, err := st.EstimateRemainingPinBytes(ctx, trashed.NodeID); err == nil {
		t.Fatal("expected error estimating trashed node")
	}

	gotDir, err := st.EstimateRemainingPinBytes(ctx, dir.NodeID)
	if err != nil || gotDir != 5904+2500 {
		t.Fatalf("EstimateRemainingPinBytes(dir) = (%d, %v), want 8404", gotDir, err)
	}
	gotSingle, err := st.EstimateRemainingPinBytes(ctx, partial.NodeID)
	if err != nil || gotSingle != 5904 {
		t.Fatalf("EstimateRemainingPinBytes(partial) = (%d, %v), want 5904", gotSingle, err)
	}
}

func TestStore_EstimatePendingPinBytesWithTarget(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)

	var nilCtx context.Context
	if _, _, err := st.EstimatePendingPinBytesWithTarget(nilCtx, RootNodeID); err == nil {
		t.Fatal("expected error for nil context")
	}
	if _, _, err := st.EstimatePendingPinBytesWithTarget(ctx, 0); err == nil {
		t.Fatal("expected error for invalid node_id 0")
	}
	if _, _, err := st.EstimatePendingPinBytesWithTarget(ctx, 99999); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing node err = %v, want ErrNotFound", err)
	}

	pinnedExt := seedEvictTestFile(t, st, nil, RootNodeID, "pend-ext", "ext.bin", 6000, true)
	// Download-disabled pinned file must not contribute to pending bytes.
	if _, err := st.UpsertNode(ctx, Node{
		ParentID: intPtr(RootNodeID), DriveID: strPtr("pend-nodl"), DriveName: "nodl.bin",
		Size: 9999, CanDownload: false, DirectPin: true,
	}); err != nil {
		t.Fatalf("UpsertNode pend-nodl: %v", err)
	}

	targetDir := seedPinTestDir(t, st, RootNodeID, "pend-dir", "TargetDir", false)
	// Already directly pinned file inside targetDir tests deduplication between pinned_subtree and subtree(targetDir).
	_ = seedEvictTestFile(t, st, nil, targetDir.NodeID, "pend-inside", "inside.bin", 3000, true)
	targetPartial := seedEvictTestFile(t, st, bs, targetDir.NodeID, "pend-partial", "partial.bin", 10000, false)
	_ = seedEvictTestFile(t, st, nil, targetDir.NodeID, "pend-uncached", "uncached.bin", 2500, false)
	if _, err := st.UpsertNode(ctx, Node{
		ParentID: intPtr(targetDir.NodeID), DriveID: strPtr("pend-dir-nodl"), DriveName: "dir-nodl.bin",
		Size: 7777, CanDownload: false,
	}); err != nil {
		t.Fatalf("UpsertNode pend-dir-nodl: %v", err)
	}

	trashed := seedEvictTestFile(t, st, nil, RootNodeID, "pend-trashed", "tr.bin", 4096, false)
	if _, err := st.Writer().ExecContext(ctx, `UPDATE nodes SET trashed = 1 WHERE node_id = ?`, trashed.NodeID); err != nil {
		t.Fatalf("trash node: %v", err)
	}
	if _, _, err := st.EstimatePendingPinBytesWithTarget(ctx, trashed.NodeID); err == nil {
		t.Fatal("expected error for trashed node")
	}

	// targetDir remaining = 3000 (inside) + 5904 (partial) + 2500 (uncached) = 11404.
	// total remaining = 6000 (pinnedExt) + 11404 (deduplicated) = 17404 (NOT 20404).
	targetRem, totalRem, err := st.EstimatePendingPinBytesWithTarget(ctx, targetDir.NodeID)
	if err != nil || targetRem != 11404 || totalRem != 17404 {
		t.Fatalf("EstimatePendingPinBytesWithTarget(targetDir) = (target=%d, total=%d, err=%v), want (11404, 17404, nil)", targetRem, totalRem, err)
	}

	// Targeting a single unpinned file adds only that file on top of pinnedExt(6000) + inside(3000) = 9000.
	singleTarget, singleTotal, err := st.EstimatePendingPinBytesWithTarget(ctx, targetPartial.NodeID)
	if err != nil || singleTarget != 5904 || singleTotal != 9000+5904 {
		t.Fatalf("EstimatePendingPinBytesWithTarget(targetPartial) = (target=%d, total=%d, err=%v), want (5904, 14904, nil)", singleTarget, singleTotal, err)
	}

	// Targeting a child inside an already-pinned ancestor deduplicates against pinned_subtree.
	pinnedAnc := seedPinTestDir(t, st, RootNodeID, "pend-anc", "PinnedAnc", true)
	ancChild := seedEvictTestFile(t, st, nil, pinnedAnc.NodeID, "pend-anc-child", "child.bin", 1200, false)
	_ = seedEvictTestFile(t, st, nil, pinnedAnc.NodeID, "pend-anc-sib", "sib.bin", 1800, false)
	childTarget, childTotal, err := st.EstimatePendingPinBytesWithTarget(ctx, ancChild.NodeID)
	if err != nil || childTarget != 1200 || childTotal != 9000+1200+1800 {
		t.Fatalf("EstimatePendingPinBytesWithTarget(ancChild) = (target=%d, total=%d, err=%v), want (1200, 12000, nil)", childTarget, childTotal, err)
	}

	// Hydrating 2000 bytes of pinnedExt reduces totalRemaining by 2000; unpinning pinnedExt drops the rest.
	if err := bs.WriteChunk(ctx, pinnedExt.NodeID, 0, bytes.Repeat([]byte("P"), 2000)); err != nil {
		t.Fatalf("WriteChunk pinnedExt: %v", err)
	}
	_, totalAfterChunk, err := st.EstimatePendingPinBytesWithTarget(ctx, ancChild.NodeID)
	if err != nil || totalAfterChunk != 10000 {
		t.Fatalf("totalRemaining after partial write = (%d, %v), want 10000", totalAfterChunk, err)
	}
	if err := st.SetDirectPin(ctx, pinnedExt.NodeID, false); err != nil {
		t.Fatalf("unpin pinnedExt: %v", err)
	}
	_, totalAfterUnpin, err := st.EstimatePendingPinBytesWithTarget(ctx, ancChild.NodeID)
	if err != nil || totalAfterUnpin != 6000 {
		t.Fatalf("totalRemaining after unpinning pinnedExt = (%d, %v), want 6000", totalAfterUnpin, err)
	}
}

func TestStore_PrepareUnpinSingleAndNestedFolders(t *testing.T) {
	ctx := context.Background()
	st, bs, _ := openTestBlobStore(t)

	// Nested directly pinned folders A -> A/B alongside clean, dirty, pending-upload, and direct files.
	dirA := seedPinTestDir(t, st, RootNodeID, "prep-a", "A", true)
	dirB := seedPinTestDir(t, st, dirA.NodeID, "prep-b", "B", true)

	alpha := seedEvictTestFile(t, st, bs, dirA.NodeID, "prep-alpha", "alpha.bin", 4096, false)
	directInA := seedEvictTestFile(t, st, bs, dirA.NodeID, "prep-direct-a", "direct-a.bin", 4096, true)
	dirtyInA := seedEvictTestFile(t, st, bs, dirA.NodeID, "prep-dirty-a", "dirty-a.bin", 4096, false)
	if err := st.SetDirty(ctx, dirtyInA.NodeID, true); err != nil {
		t.Fatalf("SetDirty: %v", err)
	}
	pendingInA := seedEvictTestFile(t, st, bs, dirA.NodeID, "prep-pend-a", "pend-a.bin", 4096, false)
	if _, err := st.Writer().ExecContext(ctx, `INSERT INTO upload_queue (op_type, node_id, created_at) VALUES ('update', ?, 1)`, pendingInA.NodeID); err != nil {
		t.Fatalf("enqueue update: %v", err)
	}
	beta := seedEvictTestFile(t, st, bs, dirB.NodeID, "prep-beta", "beta.bin", 4096, false)
	if _, err := st.UpsertNode(ctx, Node{
		ParentID: intPtr(dirA.NodeID), DriveID: strPtr("prep-stub"), DriveName: "Notes",
		MimeType: "application/vnd.google-apps.document", Size: 99, IsWorkspaceStub: true,
	}); err != nil {
		t.Fatalf("UpsertNode stub: %v", err)
	}

	// Single-file and folder unpin inside pinned ancestor A must fail with *PinnedByAncestorError naming A.
	for _, blockedID := range []int64{alpha.NodeID, dirB.NodeID} {
		var uErr error
		if blockedID == dirB.NodeID {
			_, uErr = st.PrepareFolderUnpin(ctx, blockedID)
		} else {
			_, _, uErr = st.PrepareSingleFileUnpin(ctx, blockedID)
		}
		var pErr *PinnedByAncestorError
		if !errors.Is(uErr, ErrPinnedByAncestor) || !errors.As(uErr, &pErr) || pErr.AncestorID != dirA.NodeID || pErr.AncestorName != "A" {
			t.Fatalf("blocked unpin(%d) err = %v, want *PinnedByAncestorError(A)", blockedID, uErr)
		}
		if !strings.Contains(uErr.Error(), "A") {
			t.Fatalf("PinnedByAncestorError message %q missing ancestor name A", uErr.Error())
		}
	}

	// Verify B stayed directly pinned after refused unpin.
	if gotB, err := st.GetNode(ctx, dirB.NodeID); err != nil || !gotB.DirectPin {
		t.Fatalf("dirB lost direct_pin after refused unpin: (%+v, %v)", gotB, err)
	}

	// PrepareFolderUnpin(A) clears ONLY A's direct_pin and classifies all non-dir non-stub descendants.
	descs, err := st.PrepareFolderUnpin(ctx, dirA.NodeID)
	if err != nil {
		t.Fatalf("PrepareFolderUnpin(A): %v", err)
	}
	gotA, _ := st.GetNode(ctx, dirA.NodeID)
	gotB, _ := st.GetNode(ctx, dirB.NodeID)
	if gotA.DirectPin || !gotB.DirectPin {
		t.Fatalf("expected A.DirectPin=false and B.DirectPin=true, got A=%v B=%v", gotA.DirectPin, gotB.DirectPin)
	}
	byID := make(map[int64]UnpinDescendant, len(descs))
	for _, d := range descs {
		byID[d.NodeID] = d
	}
	if len(byID) != 5 {
		t.Fatalf("descendant count = %d, want 5: %+v", len(byID), descs)
	}
	if byID[alpha.NodeID] != (UnpinDescendant{NodeID: alpha.NodeID, HasChunks: true}) {
		t.Fatalf("alpha classification = %+v", byID[alpha.NodeID])
	}
	if !byID[dirtyInA.NodeID].DirtyOrPending || !byID[pendingInA.NodeID].DirtyOrPending {
		t.Fatalf("dirty/pending not marked: dirty=%+v pending=%+v", byID[dirtyInA.NodeID], byID[pendingInA.NodeID])
	}
	if !byID[directInA.NodeID].StillPinned || !byID[beta.NodeID].StillPinned {
		t.Fatalf("direct/nested pins not preserved: directInA=%+v beta=%+v", byID[directInA.NodeID], byID[beta.NodeID])
	}

	// Subtree summary on A matches: 5 non-stub files (2 still pinned, 3 unpinned), 1 pinned subdir B, 2 directly pinned descendants (B + directInA).
	sum, err := st.InspectSubtreePinState(ctx, dirA.NodeID)
	if err != nil || sum.NonStubFiles != 5 || sum.PinnedNonStubFiles != 2 || sum.UnpinnedFiles != 3 || sum.PinnedSubdirs != 1 || sum.DirectPinnedDescendants != 2 {
		t.Fatalf("InspectSubtreePinState(A) = (%+v, %v)", sum, err)
	}
	// B itself is directly pinned, while beta only inherits B's pin -> DirectPinnedDescendants == 0.
	sumB, err := st.InspectSubtreePinState(ctx, dirB.NodeID)
	if err != nil || sumB.NonStubFiles != 1 || sumB.PinnedNonStubFiles != 1 || sumB.UnpinnedFiles != 0 || sumB.PinnedSubdirs != 0 || sumB.DirectPinnedDescendants != 0 {
		t.Fatalf("InspectSubtreePinState(B) = (%+v, %v)", sumB, err)
	}

	// Single-file unpin rejects dirty/pending without clearing direct_pin, and clears clean direct_pin.
	dirtyRoot := seedEvictTestFile(t, st, bs, RootNodeID, "prep-dirty-root", "droot.bin", 4096, true)
	if err := st.SetDirty(ctx, dirtyRoot.NodeID, true); err != nil {
		t.Fatalf("SetDirty dirtyRoot: %v", err)
	}
	if _, _, err := st.PrepareSingleFileUnpin(ctx, dirtyRoot.NodeID); !errors.Is(err, ErrUnsyncedChanges) {
		t.Fatalf("PrepareSingleFileUnpin(dirty) err = %v, want ErrUnsyncedChanges", err)
	}
	if gotDirty, _ := st.GetNode(ctx, dirtyRoot.NodeID); !gotDirty.DirectPin {
		t.Fatal("dirtyRoot lost direct_pin after refused unpin")
	}

	cleanRoot := seedEvictTestFile(t, st, bs, RootNodeID, "prep-clean-root", "croot.bin", 4096, true)
	prepNode, hasChunks, err := st.PrepareSingleFileUnpin(ctx, cleanRoot.NodeID)
	if err != nil || prepNode.DirectPin || !hasChunks {
		t.Fatalf("PrepareSingleFileUnpin(clean) = (%+v, hasChunks=%v, err=%v)", prepNode, hasChunks, err)
	}
	if gotClean, _ := st.GetNode(ctx, cleanRoot.NodeID); gotClean.DirectPin {
		t.Fatal("cleanRoot kept direct_pin after PrepareSingleFileUnpin")
	}
}

func TestBlobStore_WriteChunkCanceledAfterLockCleansNewBlob(t *testing.T) {
	ctx := context.Background()
	st, bs, blobsDir := openTestBlobStore(t)

	// 1. Context canceled while waiting on node lock aborts before creating any blob file.
	lockedFile := seedEvictTestFile(t, st, nil, RootNodeID, "cancel-wait-lock", "waitlock.bin", 4096, false)
	unlock := st.LockNode(lockedFile.NodeID)
	waitCtx, cancelWait := context.WithCancel(ctx)
	writeDone := make(chan error, 1)
	go func() {
		writeDone <- bs.WriteChunk(waitCtx, lockedFile.NodeID, 0, bytes.Repeat([]byte("W"), 4096))
	}()
	time.Sleep(20 * time.Millisecond)
	cancelWait()
	unlock()

	if err := <-writeDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("WriteChunk canceled while waiting on lock err = %v, want context.Canceled", err)
	}
	lockedBlobPath := filepath.Join(blobsDir, fmt.Sprintf("%d", lockedFile.NodeID))
	if _, stErr := os.Stat(lockedBlobPath); !errors.Is(stErr, os.ErrNotExist) {
		t.Fatalf("canceled locked WriteChunk created blob: %v", stErr)
	}
	if alloc, aErr := bs.AllocatedBytes(lockedFile.NodeID); aErr != nil || alloc != 0 {
		t.Fatalf("AllocatedBytes(lockedFile) = (%d, %v), want (0, nil)", alloc, aErr)
	}

	// 2. Context canceled after writeAtFull (before BeginTx) removes the newly created orphan blob.
	newFile := seedEvictTestFile(t, st, nil, RootNodeID, "cancel-before-tx", "orphan.bin", 4096, false)
	txCtx, cancelTx := context.WithCancel(ctx)
	bs.SetWriteFailureHookForTest(func(int64, int64) error {
		cancelTx()
		return nil
	})
	err := bs.WriteChunk(txCtx, newFile.NodeID, 0, bytes.Repeat([]byte("O"), 4096))
	bs.SetWriteFailureHookForTest(nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("WriteChunk canceled before BeginTx err = %v, want context.Canceled", err)
	}
	newBlobPath := filepath.Join(blobsDir, fmt.Sprintf("%d", newFile.NodeID))
	if _, stErr := os.Stat(newBlobPath); !errors.Is(stErr, os.ErrNotExist) {
		t.Fatalf("orphan blob left on disk after canceled BeginTx: %v", stErr)
	}
	if alloc, aErr := bs.AllocatedBytes(newFile.NodeID); aErr != nil || alloc != 0 {
		t.Fatalf("AllocatedBytes(newFile) = (%d, %v), want (0, nil)", alloc, aErr)
	}
	if bs.isBlobDurable(newFile.NodeID) {
		t.Fatal("durableBlobs entry not cleared after orphan cleanup")
	}

	// 3. Pre-existing blob (newlyCreated == false) preserves chunk 0 when chunk 1 BeginTx is canceled.
	existing := seedEvictTestFile(t, st, bs, RootNodeID, "cancel-existing", "keep0.bin", 2*ChunkSize, false)
	txCtx2, cancelTx2 := context.WithCancel(ctx)
	bs.SetWriteFailureHookForTest(func(int64, int64) error {
		cancelTx2()
		return nil
	})
	err = bs.WriteChunk(txCtx2, existing.NodeID, 1, bytes.Repeat([]byte("K"), 4096))
	bs.SetWriteFailureHookForTest(nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("WriteChunk chunk 1 canceled before BeginTx err = %v, want context.Canceled", err)
	}
	if has0, hErr := bs.HasChunk(ctx, existing.NodeID, 0); hErr != nil || !has0 {
		t.Fatalf("existing chunk 0 lost after chunk 1 cancel: (%v, %v)", has0, hErr)
	}
	if has1, hErr := bs.HasChunk(ctx, existing.NodeID, 1); hErr != nil || has1 {
		t.Fatalf("chunk 1 unexpectedly recorded after cancel: (%v, %v)", has1, hErr)
	}

	// 4. VerifyFullHydrationMD5 with already-canceled ctx returns context.Canceled cleanly without purging chunks.
	md5File := seedEvictTestFile(t, st, bs, RootNodeID, "cancel-md5", "md5.bin", 4096, false)
	canceledCtx, cancelNow := context.WithCancel(ctx)
	cancelNow()
	if err := bs.VerifyFullHydrationMD5(canceledCtx, md5File.NodeID, "d41d8cd98f00b204e9800998ecf8427e"); !errors.Is(err, context.Canceled) {
		t.Fatalf("VerifyFullHydrationMD5(canceled) err = %v, want context.Canceled", err)
	}
	if has0, hErr := bs.HasChunk(ctx, md5File.NodeID, 0); hErr != nil || !has0 {
		t.Fatalf("canceled VerifyFullHydrationMD5 purged chunk 0: (%v, %v)", has0, hErr)
	}
	var buf [16]byte
	if n, rErr := (ctxReader{ctx: canceledCtx, r: bytes.NewReader([]byte("hello"))}).Read(buf[:]); n != 0 || !errors.Is(rErr, context.Canceled) {
		t.Fatalf("ctxReader.Read(canceled) = (%d, %v), want (0, context.Canceled)", n, rErr)
	}
}

func TestStore_MoveNodeParentDisambiguationAndCycleRejection(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	if _, err := st.HasPinnedAncestor(nil, RootNodeID); err == nil { //nolint:staticcheck // intentional nil ctx check
		t.Fatal("expected HasPinnedAncestor(nil) error")
	}
	if _, _, err := st.MoveNodeParent(ctx, RootNodeID, RootNodeID); err == nil {
		t.Fatal("expected MoveNodeParent to reject moving RootNodeID")
	}

	srcDir := seedPinTestDir(t, st, RootNodeID, "mv-src", "Src", false)
	dstDir := seedPinTestDir(t, st, RootNodeID, "mv-dst", "Dst", false)
	pinnedSrc := seedPinTestDir(t, st, RootNodeID, "mv-pinned-src", "PinnedSrc", true)
	childDir := seedPinTestDir(t, st, srcDir.NodeID, "mv-child-dir", "Sub", false)

	// Pre-populate collision in dstDir so moving Src/report.txt resolves to "report (2).txt".
	_ = seedEvictTestFile(t, st, nil, dstDir.NodeID, "mv-existing", "report.txt", 10, false)
	movingFile := seedEvictTestFile(t, st, nil, srcDir.NodeID, "mv-file", "report.txt", 20, false)

	moved, wasPinned, err := st.MoveNodeParent(ctx, movingFile.NodeID, dstDir.NodeID)
	if err != nil {
		t.Fatalf("MoveNodeParent(file): %v", err)
	}
	if wasPinned || moved.ParentID == nil || *moved.ParentID != dstDir.NodeID || moved.LocalName != "report (2).txt" {
		t.Fatalf("moved file = (parent=%v name=%q wasPinned=%v), want (%d, %q, false)", moved.ParentID, moved.LocalName, wasPinned, dstDir.NodeID, "report (2).txt")
	}

	// Moving a file out of a pinned parent reports wasPinned=true atomically.
	pinnedChild := seedEvictTestFile(t, st, nil, pinnedSrc.NodeID, "mv-pinned-child", "inside.txt", 30, false)
	movedOut, wasPinnedOut, err := st.MoveNodeParent(ctx, pinnedChild.NodeID, dstDir.NodeID)
	if err != nil || !wasPinnedOut || movedOut.ParentID == nil || *movedOut.ParentID != dstDir.NodeID {
		t.Fatalf("MoveNodeParent(out of pinned) = (%+v, wasPinned=%v, err=%v)", movedOut, wasPinnedOut, err)
	}

	// Directory cycle checks: cannot move srcDir under itself or under childDir.
	if _, _, err := st.MoveNodeParent(ctx, srcDir.NodeID, srcDir.NodeID); err == nil {
		t.Fatal("expected cycle error moving dir under itself")
	}
	if _, _, err := st.MoveNodeParent(ctx, srcDir.NodeID, childDir.NodeID); err == nil {
		t.Fatal("expected cycle error moving dir under descendant")
	}

	// Moving under non-directory or trashed directory must fail.
	if _, _, err := st.MoveNodeParent(ctx, movingFile.NodeID, movingFile.NodeID); err == nil {
		t.Fatal("expected error moving under non-directory")
	}
	trashedDir := seedPinTestDir(t, st, RootNodeID, "mv-tr-dir", "Trashed", false)
	if _, err := st.Writer().ExecContext(ctx, `UPDATE nodes SET trashed = 1 WHERE node_id = ?`, trashedDir.NodeID); err != nil {
		t.Fatalf("trash dir: %v", err)
	}
	if _, _, err := st.MoveNodeParent(ctx, movingFile.NodeID, trashedDir.NodeID); err == nil {
		t.Fatal("expected error moving under trashed directory")
	}
}

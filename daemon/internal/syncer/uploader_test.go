package syncer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/devmarkpro/omagrive/daemon/internal/auth"
	"github.com/devmarkpro/omagrive/daemon/internal/cache"
	"github.com/devmarkpro/omagrive/daemon/internal/drive"
	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

type mockDriveWriter struct {
	mu          sync.Mutex
	calls       []string
	genIDFn     func(ctx context.Context) (string, error)
	createDirFn func(ctx context.Context, parentDriveID, name string, mtime int64, pregeneratedID string) (drive.FileMeta, error)
	createFn    func(ctx context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error)
	updateFn    func(ctx context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error)
	patchFn     func(ctx context.Context, driveID string, patch drive.MetadataPatch) (drive.FileMeta, error)
	getMetaFn   func(ctx context.Context, driveID string) (drive.FileMeta, error)
}

func (m *mockDriveWriter) record(s string) {
	m.mu.Lock()
	m.calls = append(m.calls, s)
	m.mu.Unlock()
}

func (m *mockDriveWriter) GenerateFileID(ctx context.Context) (string, error) {
	if m.genIDFn != nil {
		m.record("genid")
		return m.genIDFn(ctx)
	}
	return "", nil
}

func (m *mockDriveWriter) CreateFolder(ctx context.Context, parentDriveID, name string, modifiedTimeNano int64, pregeneratedID string) (drive.FileMeta, error) {
	m.record("mkdir:" + parentDriveID + ":" + name)
	if m.createDirFn != nil {
		return m.createDirFn(ctx, parentDriveID, name, modifiedTimeNano, pregeneratedID)
	}
	id := pregeneratedID
	if id == "" {
		id = "drv-dir-" + name
	}
	return drive.FileMeta{
		ID:                   id,
		Name:                 name,
		MimeType:             drive.MimeTypeFolder,
		ModifiedTimeUnixNano: modifiedTimeNano,
	}, nil
}

func (m *mockDriveWriter) CreateFileResumable(ctx context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error) {
	m.record("create:" + req.ParentDriveID + ":" + req.Name)
	if m.createFn != nil {
		return m.createFn(ctx, req)
	}
	return drive.FileMeta{
		ID:                   "drv-file-" + req.Name,
		Name:                 req.Name,
		Size:                 req.Size,
		HeadRevisionID:       "rev-1",
		MD5Checksum:          "md5-1",
		ModifiedTimeUnixNano: req.ModifiedTime,
	}, nil
}

func (m *mockDriveWriter) UpdateFileResumable(ctx context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error) {
	m.record("update:" + req.DriveID + ":" + req.ExistingURI)
	if m.updateFn != nil {
		return m.updateFn(ctx, req)
	}
	return drive.FileMeta{
		ID:                   req.DriveID,
		Size:                 req.Size,
		HeadRevisionID:       "rev-updated",
		MD5Checksum:          "md5-updated",
		ModifiedTimeUnixNano: req.ModifiedTime,
	}, nil
}

func (m *mockDriveWriter) PatchFileMetadata(ctx context.Context, driveID string, patch drive.MetadataPatch) (drive.FileMeta, error) {
	m.record("patch:" + driveID)
	if m.patchFn != nil {
		return m.patchFn(ctx, driveID, patch)
	}
	return drive.FileMeta{ID: driveID}, nil
}

func (m *mockDriveWriter) GetFileMeta(ctx context.Context, driveID string) (drive.FileMeta, error) {
	m.record("get:" + driveID)
	if m.getMetaFn != nil {
		return m.getMetaFn(ctx, driveID)
	}
	return drive.FileMeta{}, nil
}

func (m *mockDriveWriter) HasNonTrashedChildren(context.Context, string) (bool, error) {
	return false, nil
}

type mockEvictor struct {
	count atomic.Int32
}

func (e *mockEvictor) Trigger(...cache.ChunkRef) {
	e.count.Add(1)
}

func setupUploaderHarness(t *testing.T, writer DriveWriter, opts ...func(*UploaderOptions)) (*store.Store, *store.BlobStore, *Uploader, *mockEvictor) {
	t.Helper()
	base := t.TempDir()
	st, stErr := store.Open(filepath.Join(base, "index.db"))
	blobs, blobErr := store.NewBlobStore(filepath.Join(base, "blobs"), st)
	if stErr != nil || blobErr != nil {
		t.Fatalf("init uploader harness storage: store=%v blobs=%v", stErr, blobErr)
	}
	t.Cleanup(func() { _ = st.Close() })
	ev := &mockEvictor{}
	uOpts := UploaderOptions{
		Store:       st,
		Blobs:       blobs,
		Drive:       writer,
		Evictor:     ev,
		BaseBackoff: 5 * time.Millisecond,
		MaxBackoff:  25 * time.Millisecond,
	}
	for _, fn := range opts {
		fn(&uOpts)
	}
	u, err := NewUploader(uOpts)
	if err != nil {
		t.Fatalf("NewUploader: %v", err)
	}
	return st, blobs, u, ev
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(3 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestUploaderParentBeforeChildAndDebouncedUpdate(t *testing.T) {
	ctx := context.Background()
	dw := &mockDriveWriter{}
	st, blobs, u, ev := setupUploaderHarness(t, dw)

	var updateAttempts atomic.Int32
	dw.updateFn = func(ctx context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error) {
		attempt := updateAttempts.Add(1)
		if attempt == 1 {
			if err := req.OnURI("https://www.googleapis.com/upload/session-u1"); err != nil {
				return drive.FileMeta{}, err
			}
			return drive.FileMeta{}, errors.New("transient 503")
		}
		body, _ := io.ReadAll(req.Content)
		if string(body) != "updated-v2" {
			return drive.FileMeta{}, fmt.Errorf("unexpected upload body %q", body)
		}
		return drive.FileMeta{
			ID:                   req.DriveID,
			Size:                 int64(len(body)),
			HeadRevisionID:       "rev-2",
			MD5Checksum:          "md5-2",
			ModifiedTimeUnixNano: req.ModifiedTime,
		}, nil
	}

	if err := u.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer u.Stop()

	// Create folder + child file -> parent folder must upload before child file.
	dirNode, err := st.CreateLocalNode(ctx, store.RootNodeID, "proj", true, 1000, true)
	if err != nil {
		t.Fatalf("CreateLocalNode dir: %v", err)
	}
	fileNode, err := st.CreateLocalNode(ctx, dirNode.NodeID, "notes.txt", false, 1100, false)
	if err != nil {
		t.Fatalf("CreateLocalNode file: %v", err)
	}
	_, fileNode, err = blobs.WriteLocalAt(ctx, fileNode.NodeID, []byte("initial"), 0, 1200)
	if err != nil {
		t.Fatalf("WriteLocalAt: %v", err)
	}
	if err := u.ScheduleNode(ctx, fileNode.NodeID, 0); err != nil {
		t.Fatalf("ScheduleNode create: %v", err)
	}

	waitUntil(t, 3*time.Second, func() bool {
		cnt, err := st.CountPendingUploads(ctx)
		return err == nil && cnt == 0 && ev.count.Load() >= 1
	}, "initial folder+file upload")

	dw.mu.Lock()
	calls := append([]string(nil), dw.calls...)
	dw.mu.Unlock()
	if len(calls) != 2 || calls[0] != "mkdir:root:proj" || calls[1] != "create:drv-dir-proj:notes.txt" {
		t.Fatalf("unexpected call order: %v", calls)
	}

	// Update file with debounce delay, simulate one transient failure preserving ExistingURI then succeed.
	_, fileNode, err = blobs.WriteLocalAt(ctx, fileNode.NodeID, []byte("updated-v2"), 0, 2000)
	if err != nil {
		t.Fatalf("WriteLocalAt update: %v", err)
	}
	if err := u.ScheduleNode(ctx, fileNode.NodeID, 15*time.Millisecond); err != nil {
		t.Fatalf("ScheduleNode update: %v", err)
	}

	waitUntil(t, 3*time.Second, func() bool {
		cnt, err := st.CountPendingUploads(ctx)
		return err == nil && cnt == 0 && ev.count.Load() >= 2
	}, "resumable update retry with preserved URI")

	dw.mu.Lock()
	lastCall := dw.calls[len(dw.calls)-1]
	dw.mu.Unlock()
	if lastCall != "update:drv-file-notes.txt:https://www.googleapis.com/upload/session-u1" {
		t.Fatalf("expected second update attempt to reuse saved ExistingURI, got %q", lastCall)
	}
	got, err := st.GetNode(ctx, fileNode.NodeID)
	if err != nil || got.Dirty || got.RemoteRevisionID != "rev-2" {
		t.Fatalf("node after update = (%+v, %v)", got, err)
	}
}

func TestUploaderAuthPauseTerminal403UtimensTrashAndRenameMove(t *testing.T) {
	ctx := context.Background()
	dw := &mockDriveWriter{}
	var authCalls atomic.Int32
	st, blobs, u, _ := setupUploaderHarness(t, dw, func(o *UploaderOptions) {
		o.OnAuthError = func(error) { authCalls.Add(1) }
	})

	// Seed Drive-backed clean file for utimens, rename, move, and trash.
	drvID := "drv-meta"
	rootID := store.RootNodeID
	cleanFile, err := st.UpsertNode(ctx, store.Node{
		ParentID:    &rootID,
		DriveID:     &drvID,
		DriveName:   "a.txt",
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
		MTime:       100,
	})
	if err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}
	if _, err := st.UpdateNodeMTime(ctx, cleanFile.NodeID, 5555, true); err != nil {
		t.Fatalf("UpdateNodeMTime: %v", err)
	}

	var authBlockedOnce atomic.Bool
	authBlockedOnce.Store(true)
	var sawUtimens, sawTrash, sawRename, sawMove atomic.Bool
	dw.patchFn = func(ctx context.Context, driveID string, patch drive.MetadataPatch) (drive.FileMeta, error) {
		if authBlockedOnce.Swap(false) {
			return drive.FileMeta{}, auth.ErrAuthRequired
		}
		if driveID == "drv-meta" && patch.ModifiedTime != nil && *patch.ModifiedTime == 5555 {
			sawUtimens.Store(true)
		}
		if patch.Trashed != nil && *patch.Trashed && driveID == "drv-orphan" {
			sawTrash.Store(true)
		}
		if patch.Name != nil && *patch.Name == "b.txt" {
			sawRename.Store(true)
		}
		if len(patch.AddParents) == 1 && patch.AddParents[0] == "drv-dst" &&
			len(patch.RemoveParents) == 1 && patch.RemoveParents[0] == "root" {
			sawMove.Store(true)
		}
		return drive.FileMeta{ID: driveID}, nil
	}

	if err := u.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer u.Stop()

	waitUntil(t, 2*time.Second, func() bool {
		return u.Status(ctx).AuthBlocked && authCalls.Load() == 1
	}, "auth block pause")

	// Enqueue detached trash, rename, move, and a terminal storageQuotaExceeded create.
	orphan := "drv-orphan"
	if _, err := st.EnqueueUploadOp(ctx, store.UploadOp{OpType: store.UploadOpTrash, TargetDriveID: &orphan}); err != nil {
		t.Fatalf("EnqueueUploadOp trash: %v", err)
	}
	newName := "b.txt"
	payloadBytes, _ := json.Marshal(metadataOpPayload{Name: &newName})
	if _, err := st.EnqueueUploadOp(ctx, store.UploadOp{OpType: store.UploadOpRename, NodeID: &cleanFile.NodeID, PayloadJSON: string(payloadBytes)}); err != nil {
		t.Fatalf("EnqueueUploadOp rename: %v", err)
	}
	dstFolder, err := st.UpsertNode(ctx, store.Node{
		ParentID:  &rootID,
		DriveID:   strPtr("drv-dst"),
		DriveName: "dst",
		IsDir:     true,
		CanEdit:   true,
	})
	if err != nil {
		t.Fatalf("UpsertNode dstFolder: %v", err)
	}
	movePayload, _ := json.Marshal(metadataOpPayload{
		NewParentNodeID: &dstFolder.NodeID,
		OldParentNodeID: &rootID,
	})
	if _, err := st.EnqueueUploadOp(ctx, store.UploadOp{OpType: store.UploadOpMove, NodeID: &cleanFile.NodeID, PayloadJSON: string(movePayload)}); err != nil {
		t.Fatalf("EnqueueUploadOp move: %v", err)
	}

	badFile, err := st.CreateLocalNode(ctx, store.RootNodeID, "quota.bin", false, 100, false)
	if err != nil {
		t.Fatalf("CreateLocalNode badFile: %v", err)
	}
	if err := blobs.CreateEmptyDirtyBlob(ctx, badFile.NodeID); err != nil {
		t.Fatalf("CreateEmptyDirtyBlob: %v", err)
	}
	dw.createFn = func(context.Context, drive.ResumableUploadRequest) (drive.FileMeta, error) {
		return drive.FileMeta{}, drive.ErrStorageQuotaExceeded
	}
	if err := u.ScheduleNode(ctx, badFile.NodeID, 0); err != nil {
		t.Fatalf("ScheduleNode badFile: %v", err)
	}

	// Still blocked until SetPaused(false).
	if sawTrash.Load() || sawRename.Load() || sawMove.Load() {
		t.Fatal("expected ops to remain paused while AuthBlocked")
	}

	u.SetPaused(false)

	// Valid utimens, detached trash, rename, and move drain while terminal quota error parks cleanly (PendingCount == 1).
	waitUntil(t, 3*time.Second, func() bool {
		ops, err := st.ListPendingUploadOps(ctx)
		return err == nil && len(ops) == 1 && ops[0].Attempts == 1 &&
			sawUtimens.Load() && sawTrash.Load() && sawRename.Load() && sawMove.Load()
	}, "valid ops drain and terminal quota op parks")

	ops, err := st.ListPendingUploadOps(ctx)
	if err != nil || len(ops) != 1 || ops[0].RetryAfter < 1<<62 {
		t.Fatalf("expected parked terminal op with MaxInt64 retry_after, got %+v (err=%v)", ops, err)
	}
}

func strPtr(s string) *string { return &s }

func TestUploaderReviewSecurityOrphanMoveAndCanceledCommit(t *testing.T) {
	ctx := context.Background()
	dw := &mockDriveWriter{}
	st, blobs, u, _ := setupUploaderHarness(t, dw)
	rootID := store.RootNodeID

	// (a) INV-SEC-02: Bearer / query tokens are redacted from upload_queue.last_error and UploadStatus.LastError.
	secFile, err := st.CreateLocalNode(ctx, rootID, "sec.txt", false, 100, false)
	if err != nil {
		t.Fatalf("CreateLocalNode secFile: %v", err)
	}
	if err := blobs.CreateEmptyDirtyBlob(ctx, secFile.NodeID); err != nil {
		t.Fatalf("CreateEmptyDirtyBlob secFile: %v", err)
	}
	secOpID, err := st.EnqueueOrCoalesceContentUpload(ctx, secFile.NodeID, 0)
	if err != nil {
		t.Fatalf("enqueue secFile: %v", err)
	}
	dw.createFn = func(context.Context, drive.ResumableUploadRequest) (drive.FileMeta, error) {
		return drive.FileMeta{}, errors.New("POST failed Bearer ya29.supersecret?access_token=tok123")
	}
	u.step(ctx)
	pendingSec, _ := st.ListPendingUploadOps(ctx)
	statusErr := u.Status(ctx).LastError
	if len(pendingSec) != 1 || pendingSec[0].LastError == "" || statusErr == "" {
		t.Fatalf("expected recorded sanitized error, ops=%+v statusErr=%q", pendingSec, statusErr)
	}
	for _, msg := range []string{pendingSec[0].LastError, statusErr} {
		if strings.Contains(msg, "ya29.supersecret") || strings.Contains(msg, "tok123") {
			t.Fatalf("INV-SEC-02 secret leaked in error: %q", msg)
		}
	}
	_ = st.CompleteUploadOp(ctx, secOpID)
	dw.createFn = nil

	// (b) Orphaned child 'create' under trashed local folder is yielded by ListReadyUploadOps and retired cleanly.
	deadDir, err := st.CreateLocalNode(ctx, rootID, "dead-dir", true, 100, false)
	if err != nil {
		t.Fatalf("CreateLocalNode deadDir: %v", err)
	}
	orphanFile, err := st.CreateLocalNode(ctx, deadDir.NodeID, "orphan.txt", false, 110, false)
	if err != nil {
		t.Fatalf("CreateLocalNode orphanFile: %v", err)
	}
	orphanOpID, _ := st.EnqueueOrCoalesceContentUpload(ctx, orphanFile.NodeID, 0)
	if _, err := st.Writer().ExecContext(ctx, `UPDATE nodes SET trashed = 1 WHERE node_id = ?`, deadDir.NodeID); err != nil {
		t.Fatalf("trash deadDir: %v", err)
	}
	readyOrphan, err := st.ListReadyUploadOps(ctx, time.Now().Add(time.Minute).UnixNano(), 10)
	if err != nil || len(readyOrphan) != 1 || readyOrphan[0].OpID != orphanOpID {
		t.Fatalf("ListReadyUploadOps orphan = (%+v, %v), want op %d", readyOrphan, err, orphanOpID)
	}
	u.step(ctx)
	if n, err := st.CountPendingUploads(ctx); err != nil || n != 0 {
		t.Fatalf("orphan create not retired cleanly: count=%d err=%v", n, err)
	}

	// (c) UploadOpMove targeting local folder without drive_id retries and succeeds after CreateFolder completes.
	dstLocal, err := st.CreateLocalNode(ctx, rootID, "pending-dst", true, 200, false)
	if err != nil {
		t.Fatalf("CreateLocalNode dstLocal: %v", err)
	}
	mvFile, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-mv"), DriveName: "mv.txt", CanEdit: true, CanDownload: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode mvFile: %v", err)
	}
	mvPayload, _ := json.Marshal(metadataOpPayload{NewParentNodeID: &dstLocal.NodeID, OldParentNodeID: &rootID})
	mvOpID, err := st.EnqueueUploadOp(ctx, store.UploadOp{OpType: store.UploadOpMove, NodeID: &mvFile.NodeID, PayloadJSON: string(mvPayload)})
	if err != nil {
		t.Fatalf("EnqueueUploadOp move: %v", err)
	}
	var moved atomic.Bool
	dw.patchFn = func(_ context.Context, id string, patch drive.MetadataPatch) (drive.FileMeta, error) {
		if id == "drv-mv" && len(patch.AddParents) == 1 && patch.AddParents[0] == "drv-dir-pending-dst" &&
			len(patch.RemoveParents) == 1 && patch.RemoveParents[0] == "root" {
			moved.Store(true)
		}
		return drive.FileMeta{ID: id}, nil
	}
	u.step(ctx)
	pendingMv, _ := st.ListPendingUploadOps(ctx)
	if len(pendingMv) != 1 || pendingMv[0].OpID != mvOpID || pendingMv[0].Attempts != 1 || moved.Load() {
		t.Fatalf("expected move to retry (not drop) while target parent lacks drive_id: %+v moved=%v", pendingMv, moved.Load())
	}
	if _, err := st.EnqueueUploadOp(ctx, store.UploadOp{OpType: store.UploadOpCreate, NodeID: &dstLocal.NodeID}); err != nil {
		t.Fatalf("enqueue dstLocal create: %v", err)
	}
	if _, err := st.Writer().ExecContext(ctx, `UPDATE upload_queue SET retry_after = 0 WHERE op_id = ?`, mvOpID); err != nil {
		t.Fatalf("reset move retry_after: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		delay, _ := u.step(ctx)
		if count, cErr := st.CountPendingUploads(ctx); cErr == nil && count == 0 && moved.Load() {
			break
		}
		if delay > 0 {
			time.Sleep(delay + time.Millisecond)
		}
	}
	if n, err := st.CountPendingUploads(ctx); err != nil || n != 0 || !moved.Load() {
		t.Fatalf("expected parent create + move to succeed: pending=%d err=%v moved=%v", n, err, moved.Load())
	}
	dw.patchFn = nil

	// (d) processCreateOp persists ApplyUploadCreateResult even when ctx cancels during upload before SQLite commit.
	cFile, err := st.CreateLocalNode(ctx, rootID, "cancel-commit.txt", false, 300, false)
	if err != nil {
		t.Fatalf("CreateLocalNode cFile: %v", err)
	}
	if _, _, err := blobs.WriteLocalAt(ctx, cFile.NodeID, []byte("hello"), 0, 300); err != nil {
		t.Fatalf("WriteLocalAt cFile: %v", err)
	}
	if _, err := st.EnqueueOrCoalesceContentUpload(ctx, cFile.NodeID, 0); err != nil {
		t.Fatalf("enqueue cFile: %v", err)
	}
	opsCancel, _ := st.ListPendingUploadOps(ctx)
	if len(opsCancel) != 1 {
		t.Fatalf("expected 1 pending op for cFile, got %+v", opsCancel)
	}
	uploadCtx, cancelUpload := context.WithCancel(ctx)
	dw.createFn = func(_ context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error) {
		cancelUpload()
		return drive.FileMeta{
			ID: "drv-canceled-ok", Name: req.Name, Size: 5, HeadRevisionID: "rev-c", MD5Checksum: "md5-c", ModifiedTimeUnixNano: 300,
		}, nil
	}
	if err := u.processOp(uploadCtx, opsCancel[0]); err != nil {
		t.Fatalf("processOp with canceled ctx post-upload: %v", err)
	}
	gotC, err := st.GetNode(ctx, cFile.NodeID)
	if err != nil || gotC.DriveID == nil || *gotC.DriveID != "drv-canceled-ok" || gotC.Dirty {
		t.Fatalf("expected ApplyUploadCreateResult committed despite ctx cancel: node=%+v err=%v", gotC, err)
	}
	if n, err := st.CountPendingUploads(ctx); err != nil || n != 0 {
		t.Fatalf("expected empty queue after canceled-ctx commit: count=%d err=%v", n, err)
	}
}

func TestUploaderPregeneratedFolderIDConflictReconcile(t *testing.T) {
	ctx := context.Background()
	dw := &mockDriveWriter{}
	st, _, u, _ := setupUploaderHarness(t, dw)

	var genCalls, dirCalls atomic.Int32
	dw.genIDFn = func(context.Context) (string, error) {
		return fmt.Sprintf("pregen-dir-%d", genCalls.Add(1)), nil
	}
	dw.createDirFn = func(_ context.Context, _, name string, _ int64, pregeneratedID string) (drive.FileMeta, error) {
		n := dirCalls.Add(1)
		if pregeneratedID != "pregen-dir-1" {
			t.Errorf("attempt %d got pregeneratedID=%q, want pregen-dir-1", n, pregeneratedID)
		}
		if n == 1 {
			return drive.FileMeta{}, errors.New("connection reset after folder create")
		}
		return drive.FileMeta{}, drive.ErrConflict
	}
	dw.getMetaFn = func(_ context.Context, id string) (drive.FileMeta, error) {
		if id != "pregen-dir-1" {
			return drive.FileMeta{}, fmt.Errorf("unexpected GetFileMeta id %q", id)
		}
		return drive.FileMeta{
			ID:                   id,
			Name:                 "FolderA",
			MimeType:             drive.MimeTypeFolder,
			ModifiedTimeUnixNano: 400,
		}, nil
	}

	dirNode, err := st.CreateLocalNode(ctx, store.RootNodeID, "FolderA", true, 400, false)
	if err != nil {
		t.Fatalf("CreateLocalNode FolderA: %v", err)
	}
	opID, err := st.EnqueueUploadOp(ctx, store.UploadOp{OpType: store.UploadOpCreate, NodeID: &dirNode.NodeID, OpGeneration: dirNode.Generation})
	if err != nil {
		t.Fatalf("EnqueueUploadOp dirNode: %v", err)
	}
	u.step(ctx) // Attempt 1 fails after persisting pregenerated_id.
	if _, err := st.Writer().ExecContext(ctx, `UPDATE upload_queue SET retry_after = 0 WHERE op_id = ?`, opID); err != nil {
		t.Fatalf("reset retry_after: %v", err)
	}
	u.step(ctx) // Attempt 2 reuses pregen-dir-1, hits 409, reconciles via GetFileMeta.

	got, err := st.GetNode(ctx, dirNode.NodeID)
	if err != nil || got.DriveID == nil || *got.DriveID != "pregen-dir-1" || got.Dirty {
		t.Fatalf("folder reconcile node = (%+v, %v)", got, err)
	}
	if n, err := st.CountPendingUploads(ctx); err != nil || n != 0 || genCalls.Load() != 1 || dirCalls.Load() != 2 {
		t.Fatalf("unexpected state: pending=%d err=%v genCalls=%d dirCalls=%d", n, err, genCalls.Load(), dirCalls.Load())
	}

	// Non-folder conflict target must be rejected instead of bound to the folder node.
	badDir, err := st.CreateLocalNode(ctx, store.RootNodeID, "FolderBad", true, 410, false)
	if err != nil {
		t.Fatalf("CreateLocalNode FolderBad: %v", err)
	}
	if _, err := st.EnqueueUploadOp(ctx, store.UploadOp{OpType: store.UploadOpCreate, NodeID: &badDir.NodeID, OpGeneration: badDir.Generation}); err != nil {
		t.Fatalf("enqueue badDir: %v", err)
	}
	dw.createDirFn = func(_ context.Context, _, _ string, _ int64, pregeneratedID string) (drive.FileMeta, error) {
		return drive.FileMeta{}, drive.ErrConflict
	}
	dw.getMetaFn = func(_ context.Context, id string) (drive.FileMeta, error) {
		return drive.FileMeta{ID: id, Name: "not-a-folder", MimeType: "text/plain"}, nil
	}
	u.step(ctx)
	gotBad, _ := st.GetNode(ctx, badDir.NodeID)
	badOps, _ := st.ListPendingUploadOps(ctx)
	if gotBad.DriveID != nil || len(badOps) != 1 || badOps[0].LastError == "" {
		t.Fatalf("non-folder 409 must keep DriveID nil and retain failed op: node=%+v ops=%+v", gotBad, badOps)
	}
}

func TestUploaderSnapshotIsolationUpdateOmitNameAndConcurrentUtimens(t *testing.T) {
	ctx := context.Background()
	dw := &mockDriveWriter{}
	st, blobs, u, _ := setupUploaderHarness(t, dw)
	rootID := store.RootNodeID

	// (b) CR Thread 5: Overwriting live blob mid-upload sends pure gen1 then pure gen2 without tearing.
	snapNode, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-snap"), DriveName: "snap.bin", CanEdit: true, CanDownload: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode snapNode: %v", err)
	}
	_, snapGen1, err := blobs.WriteLocalAt(ctx, snapNode.NodeID, []byte("AAAAAAAA"), 0, 1000)
	if err != nil {
		t.Fatalf("WriteLocalAt gen1: %v", err)
	}
	if _, err := st.EnqueueOrCoalesceContentUpload(ctx, snapNode.NodeID, 0); err != nil {
		t.Fatalf("enqueue snapNode: %v", err)
	}
	var uploadedBodies []string
	var attempt atomic.Int32
	dw.updateFn = func(opCtx context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error) {
		cur := attempt.Add(1)
		if cur == 1 {
			first := make([]byte, 4)
			if _, err := io.ReadFull(req.Content, first); err != nil {
				t.Fatalf("read first half: %v", err)
			}
			if _, _, err := blobs.WriteLocalAt(opCtx, snapNode.NodeID, []byte("BBBBBBBB"), 0, 2000); err != nil {
				t.Fatalf("overwrite gen2 mid-upload: %v", err)
			}
			if _, err := st.EnqueueOrCoalesceContentUpload(opCtx, snapNode.NodeID, 0); err != nil {
				t.Fatalf("coalesce gen2 mid-upload: %v", err)
			}
			rest, err := io.ReadAll(req.Content)
			if err != nil {
				t.Fatalf("read second half: %v", err)
			}
			uploadedBodies = append(uploadedBodies, string(first)+string(rest))
		} else {
			all, err := io.ReadAll(req.Content)
			if err != nil {
				t.Fatalf("read gen2: %v", err)
			}
			uploadedBodies = append(uploadedBodies, string(all))
		}
		return drive.FileMeta{ID: req.DriveID, Size: req.Size, HeadRevisionID: fmt.Sprintf("r-%d", cur), ModifiedTimeUnixNano: req.ModifiedTime}, nil
	}
	u.step(ctx) // Uploads gen1 cleanly from snapshot; ApplyUploadUpdateResult preserves gen2 dirty state.
	midNode, _ := st.GetNode(ctx, snapNode.NodeID)
	if !midNode.Dirty || midNode.Generation != snapGen1.Generation+1 {
		t.Fatalf("expected node still dirty at gen %d after concurrent overwrite, got %+v", snapGen1.Generation+1, midNode)
	}
	u.step(ctx) // Uploads gen2 cleanly.
	if len(uploadedBodies) != 2 || uploadedBodies[0] != "AAAAAAAA" || uploadedBodies[1] != "BBBBBBBB" {
		t.Fatalf("snapshot isolation mismatch: uploaded=%v", uploadedBodies)
	}
	cleanSnap, _ := st.GetNode(ctx, snapNode.NodeID)
	if cleanSnap.Dirty {
		t.Fatalf("expected snapNode clean after gen2 upload, got %+v", cleanSnap)
	}

	// (c) CR Thread 15: UpdateFileResumable omits Name even when LocalName differs from DriveName.
	slashNode, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-slash"), DriveName: "Q1/Report.txt", LocalName: "Q1\u2215Report.txt", CanEdit: true, CanDownload: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode slashNode: %v", err)
	}
	if _, _, err := blobs.WriteLocalAt(ctx, slashNode.NodeID, []byte("v2"), 0, 1500); err != nil {
		t.Fatalf("WriteLocalAt slashNode: %v", err)
	}
	if _, err := st.EnqueueOrCoalesceContentUpload(ctx, slashNode.NodeID, 0); err != nil {
		t.Fatalf("enqueue slashNode: %v", err)
	}
	var gotUpdateName string
	sawUpdate := false
	dw.updateFn = func(_ context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error) {
		sawUpdate = true
		gotUpdateName = req.Name
		return drive.FileMeta{ID: req.DriveID, Size: req.Size, HeadRevisionID: "r-slash", ModifiedTimeUnixNano: req.ModifiedTime}, nil
	}
	u.step(ctx)
	if !sawUpdate || gotUpdateName != "" {
		t.Fatalf("expected UpdateFileResumable to omit Name, sawUpdate=%v name=%q", sawUpdate, gotUpdateName)
	}

	// (d) CR Thread 8: Concurrent UpdateNodeMTime(T2) during PatchFileMetadata(T1) preserves T2 for next PATCH.
	utNode, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-ut"), DriveName: "ut.txt", CanEdit: true, MTime: 100,
	})
	if err != nil {
		t.Fatalf("UpsertNode utNode: %v", err)
	}
	if _, err := st.UpdateNodeMTime(ctx, utNode.NodeID, 1000, true); err != nil {
		t.Fatalf("UpdateNodeMTime T1: %v", err)
	}
	var sentTimes []int64
	patchStarted := make(chan struct{})
	releasePatch := make(chan struct{})
	var patchCount atomic.Int32
	dw.patchFn = func(_ context.Context, id string, patch drive.MetadataPatch) (drive.FileMeta, error) {
		if patch.ModifiedTime != nil {
			sentTimes = append(sentTimes, *patch.ModifiedTime)
		}
		if patchCount.Add(1) == 1 {
			close(patchStarted)
			<-releasePatch
		}
		return drive.FileMeta{ID: id}, nil
	}
	stepDone := make(chan struct{})
	go func() {
		u.step(ctx)
		close(stepDone)
	}()
	<-patchStarted
	if _, err := st.UpdateNodeMTime(ctx, utNode.NodeID, 2000, true); err != nil {
		t.Fatalf("UpdateNodeMTime T2: %v", err)
	}
	close(releasePatch)
	<-stepDone
	u.step(ctx)
	if len(sentTimes) != 2 || sentTimes[0] != 1000 || sentTimes[1] != 2000 {
		t.Fatalf("expected utimens sequence [1000 2000], got %v", sentTimes)
	}
}

func TestUploaderStoreErrorHandlingAndStopStartRace(t *testing.T) {
	ctx := context.Background()

	// (e) CR Thread 11: NextUploadRetryAt failure sets LastError and returns baseBackoff.
	dwErr := &mockDriveWriter{}
	stErr, _, uErr, _ := setupUploaderHarness(t, dwErr)
	uErr.onAfterEmptyListReady = func() {
		_ = stErr.Close()
	}
	delay, idle := uErr.step(ctx)
	if delay != uErr.baseBackoff || !idle || uErr.Status(ctx).LastError == "" {
		t.Fatalf("NextUploadRetryAt error handling = (delay=%v idle=%v err=%q)", delay, idle, uErr.Status(ctx).LastError)
	}

	// (f) CR Thread 12: RecordUploadFailure ErrNotFound is obsolete (false,0), store error returns (true, baseBackoff).
	dwF := &mockDriveWriter{}
	stF, _, uF, _ := setupUploaderHarness(t, dwF)
	missingOp := store.UploadOp{OpID: 999999, OpType: store.UploadOpCreate}
	if stopBatch, waitDur := uF.handleOpError(ctx, missingOp, drive.ErrStorageQuotaExceeded); stopBatch || waitDur != 0 {
		t.Fatalf("missing terminal op handleOpError = (%v, %v), want (false, 0)", stopBatch, waitDur)
	}
	if stopBatch, waitDur := uF.handleOpError(ctx, missingOp, errors.New("transient")); stopBatch || waitDur != 0 {
		t.Fatalf("missing transient op handleOpError = (%v, %v), want (false, 0)", stopBatch, waitDur)
	}
	_ = stF.Close()
	if stopBatch, waitDur := uF.handleOpError(ctx, missingOp, drive.ErrStorageQuotaExceeded); !stopBatch || waitDur != uF.baseBackoff {
		t.Fatalf("closed store terminal handleOpError = (%v, %v), want (true, %v)", stopBatch, waitDur, uF.baseBackoff)
	}
	if stopBatch, waitDur := uF.handleOpError(ctx, missingOp, errors.New("transient")); !stopBatch || waitDur != uF.baseBackoff {
		t.Fatalf("closed store transient handleOpError = (%v, %v), want (true, %v)", stopBatch, waitDur, uF.baseBackoff)
	}

	// (g) CR Thread 10: Stop waits only on Run 1's done channel and does not block on subsequent Start.
	dwRace := &mockDriveWriter{}
	stRace, blobsRace, uRace, _ := setupUploaderHarness(t, dwRace)
	f1, err := stRace.CreateLocalNode(ctx, store.RootNodeID, "stop1.txt", false, 100, false)
	if err != nil {
		t.Fatalf("CreateLocalNode stop1: %v", err)
	}
	if err := blobsRace.CreateEmptyDirtyBlob(ctx, f1.NodeID); err != nil {
		t.Fatalf("CreateEmptyDirtyBlob stop1: %v", err)
	}
	if _, err := stRace.EnqueueOrCoalesceContentUpload(ctx, f1.NodeID, 0); err != nil {
		t.Fatalf("enqueue stop1: %v", err)
	}

	entered1 := make(chan struct{})
	entered2 := make(chan struct{})
	release2 := make(chan struct{})
	var run atomic.Int32
	dwRace.createFn = func(opCtx context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error) {
		if run.Add(1) == 1 {
			close(entered1)
			<-opCtx.Done()
			return drive.FileMeta{}, opCtx.Err()
		}
		close(entered2)
		<-release2
		return drive.FileMeta{ID: "drv-" + req.Name, Name: req.Name}, nil
	}
	if err := uRace.Start(ctx); err != nil {
		t.Fatalf("Start run1: %v", err)
	}
	<-entered1

	stop1Done := make(chan struct{})
	go func() {
		uRace.Stop()
		close(stop1Done)
	}()
	for uRace.Start(ctx) != nil {
		time.Sleep(time.Millisecond)
	}
	<-entered2

	select {
	case <-stop1Done:
	case <-time.After(500 * time.Millisecond):
		close(release2)
		uRace.Stop()
		t.Fatal("first Stop() blocked on subsequent Start() run")
	}
	close(release2)
	uRace.Stop()
}

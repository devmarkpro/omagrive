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
	mu             sync.Mutex
	calls          []string
	files          map[string]drive.FileMeta
	genIDFn        func(ctx context.Context) (string, error)
	createDirFn    func(ctx context.Context, parentDriveID, name string, mtime int64, pregeneratedID string) (drive.FileMeta, error)
	createFn       func(ctx context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error)
	updateFn       func(ctx context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error)
	probeUploadFn  func(ctx context.Context, sessionURI string, totalSize int64) (*drive.FileMeta, bool, error)
	patchFn        func(ctx context.Context, driveID string, patch drive.MetadataPatch) (drive.FileMeta, error)
	getMetaFn      func(ctx context.Context, driveID string) (drive.FileMeta, error)
	hasChildrenFn  func(ctx context.Context, folderDriveID string) (bool, error)
	listChildrenFn func(ctx context.Context, folderDriveID, pageToken string) (*drive.FileListPage, error)
}

func (m *mockDriveWriter) record(s string) {
	m.mu.Lock()
	m.calls = append(m.calls, s)
	m.mu.Unlock()
}

func (m *mockDriveWriter) rememberMeta(meta drive.FileMeta) drive.FileMeta {
	if meta.ID != "" {
		m.mu.Lock()
		if m.files == nil {
			m.files = make(map[string]drive.FileMeta)
		}
		m.files[meta.ID] = meta
		m.mu.Unlock()
	}
	return meta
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
		meta, err := m.createDirFn(ctx, parentDriveID, name, modifiedTimeNano, pregeneratedID)
		if err == nil {
			m.rememberMeta(meta)
		}
		return meta, err
	}
	id := pregeneratedID
	if id == "" {
		id = "drv-dir-" + name
	}
	return m.rememberMeta(drive.FileMeta{
		ID:                   id,
		Name:                 name,
		MimeType:             drive.MimeTypeFolder,
		ModifiedTimeUnixNano: modifiedTimeNano,
	}), nil
}

func (m *mockDriveWriter) CreateFileResumable(ctx context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error) {
	m.record("create:" + req.ParentDriveID + ":" + req.Name)
	if m.createFn != nil {
		meta, err := m.createFn(ctx, req)
		if err == nil {
			m.rememberMeta(meta)
		}
		return meta, err
	}
	return m.rememberMeta(drive.FileMeta{
		ID:                   "drv-file-" + req.Name,
		Name:                 req.Name,
		Size:                 req.Size,
		HeadRevisionID:       "rev-1",
		MD5Checksum:          "md5-1",
		ModifiedTimeUnixNano: req.ModifiedTime,
	}), nil
}

func (m *mockDriveWriter) UpdateFileResumable(ctx context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error) {
	m.record("update:" + req.DriveID + ":" + req.ExistingURI)
	if m.updateFn != nil {
		meta, err := m.updateFn(ctx, req)
		if err == nil {
			m.rememberMeta(meta)
		}
		return meta, err
	}
	return m.rememberMeta(drive.FileMeta{
		ID:                   req.DriveID,
		Size:                 req.Size,
		HeadRevisionID:       "rev-updated",
		MD5Checksum:          "md5-updated",
		ModifiedTimeUnixNano: req.ModifiedTime,
	}), nil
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
	m.mu.Lock()
	meta, ok := m.files[driveID]
	m.mu.Unlock()
	if ok {
		return meta, nil
	}
	return drive.FileMeta{ID: driveID}, nil
}

func (m *mockDriveWriter) ProbeResumableUpload(ctx context.Context, sessionURI string, totalSize int64) (*drive.FileMeta, bool, error) {
	m.record("probe:" + sessionURI)
	if m.probeUploadFn != nil {
		return m.probeUploadFn(ctx, sessionURI, totalSize)
	}
	return nil, false, nil
}

func (m *mockDriveWriter) HasNonTrashedChildren(ctx context.Context, folderDriveID string) (bool, error) {
	m.record("has_children:" + folderDriveID)
	if m.hasChildrenFn != nil {
		return m.hasChildrenFn(ctx, folderDriveID)
	}
	return false, nil
}

func (m *mockDriveWriter) ListFolderChildrenPage(ctx context.Context, folderDriveID, pageToken string) (*drive.FileListPage, error) {
	m.record("list_children:" + folderDriveID)
	if m.listChildrenFn != nil {
		return m.listChildrenFn(ctx, folderDriveID, pageToken)
	}
	return &drive.FileListPage{}, nil
}

type mockEvictor struct {
	count atomic.Int32
}

func (e *mockEvictor) Trigger(...cache.ChunkRef) {
	e.count.Add(1)
}

type mockHydrator struct {
	count atomic.Int32
}

func (h *mockHydrator) Wake() {
	h.count.Add(1)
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

func TestUploaderCrawlBlockedAnd409GetErr(t *testing.T) {
	ctx := context.Background()
	dw := &mockDriveWriter{}
	st, blobs, u, _ := setupUploaderHarness(t, dw)

	// (a) CR Thread 1: SetCrawlBlocked(true) gates Uploader independently of SetPaused until cleared.
	var createCalled atomic.Int32
	dw.createFn = func(_ context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error) {
		createCalled.Add(1)
		return drive.FileMeta{ID: "drv-" + req.Name, Name: req.Name, Size: req.Size, HeadRevisionID: "r1", MD5Checksum: "m1"}, nil
	}
	u.SetCrawlBlocked(true)
	if !u.Status(ctx).CrawlBlocked || u.Status(ctx).Paused {
		t.Fatalf("unexpected status while crawl blocked: %+v", u.Status(ctx))
	}
	f, err := st.CreateLocalNode(ctx, store.RootNodeID, "gated.txt", false, 100, false)
	if err != nil {
		t.Fatalf("CreateLocalNode gated: %v", err)
	}
	if err := blobs.CreateEmptyDirtyBlob(ctx, f.NodeID); err != nil {
		t.Fatalf("CreateEmptyDirtyBlob gated: %v", err)
	}
	if err := u.ScheduleNode(ctx, f.NodeID, 0); err != nil {
		t.Fatalf("ScheduleNode gated: %v", err)
	}
	if err := u.Start(ctx); err != nil {
		t.Fatalf("Start gated: %v", err)
	}
	defer u.Stop()
	time.Sleep(30 * time.Millisecond)
	if createCalled.Load() != 0 {
		t.Fatalf("expected 0 Drive calls while CrawlBlocked=true, got %d", createCalled.Load())
	}

	u.SetCrawlBlocked(false)
	waitUntil(t, 2*time.Second, func() bool {
		n, err := st.CountPendingUploads(ctx)
		return err == nil && n == 0 && createCalled.Load() == 1 && !u.Status(ctx).CrawlBlocked
	}, "gated upload drains once SetCrawlBlocked(false) called")

	// (b) CR Thread 11: GetFileMeta error on 409 folder conflict propagates directly (not masked as ErrConflict).
	dwErr := &mockDriveWriter{}
	stErr, _, uErr, _ := setupUploaderHarness(t, dwErr)
	dwErr.genIDFn = func(context.Context) (string, error) { return "pregen-409-err", nil }
	dwErr.createDirFn = func(context.Context, string, string, int64, string) (drive.FileMeta, error) {
		return drive.FileMeta{}, drive.ErrConflict
	}
	dwErr.getMetaFn = func(context.Context, string) (drive.FileMeta, error) {
		return drive.FileMeta{}, errors.New("503 get folder transient")
	}
	dirErrNode, err := stErr.CreateLocalNode(ctx, store.RootNodeID, "Folder503", true, 100, true)
	if err != nil {
		t.Fatalf("CreateLocalNode Folder503: %v", err)
	}
	_ = dirErrNode
	uErr.step(ctx)
	pendingErrOps, _ := stErr.ListPendingUploadOps(ctx)
	if len(pendingErrOps) != 1 || !strings.Contains(pendingErrOps[0].LastError, "503 get folder transient") {
		t.Fatalf("expected transient GetFileMeta error recorded, got %+v", pendingErrOps)
	}
}

func TestUploaderRemoteConflictForkAndRefresh(t *testing.T) {
	ctx := context.Background()
	fixedNow := time.Date(2099, 5, 2, 14, 5, 0, 0, time.UTC)

	// Validate dotfile stem/extension naming directly.
	if got := buildConflictFileName(".env", fixedNow); got != ".env (conflict 2099-05-02 1405)" {
		t.Fatalf("dotfile conflict name = %q", got)
	}
	if got := buildConflictFileName("report.txt", fixedNow); got != "report (conflict 2099-05-02 1405).txt" {
		t.Fatalf("report conflict name = %q", got)
	}

	dw := &mockDriveWriter{}
	st, blobs, u, ev := setupUploaderHarness(t, dw, func(o *UploaderOptions) {
		o.Now = func() time.Time { return fixedNow }
	})
	rootID := store.RootNodeID

	// 1. Matching HeadRevisionID & MD5 proceeds with normal UpdateFileResumable (no conflict fork).
	matchNode, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-match"), DriveName: "match.txt",
		BaseRevisionID: "rev-m1", BaseMD5: "md5-m1", RemoteRevisionID: "rev-m1", RemoteMD5: "md5-m1",
		CanEdit: true, CanDownload: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode matchNode: %v", err)
	}
	if _, _, err := blobs.WriteLocalAt(ctx, matchNode.NodeID, []byte("ok-match"), 0, 1000); err != nil {
		t.Fatalf("WriteLocalAt match: %v", err)
	}
	if _, err := st.EnqueueOrCoalesceContentUpload(ctx, matchNode.NodeID, 0); err != nil {
		t.Fatalf("enqueue match: %v", err)
	}
	dw.getMetaFn = func(_ context.Context, id string) (drive.FileMeta, error) {
		if id == "drv-match" {
			return drive.FileMeta{ID: id, Name: "match.txt", HeadRevisionID: "rev-m1", MD5Checksum: "md5-m1"}, nil
		}
		return drive.FileMeta{ID: id}, nil
	}
	var forks, updates atomic.Int32
	dw.createFn = func(_ context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error) {
		forks.Add(1)
		body, _ := io.ReadAll(req.Content)
		return drive.FileMeta{
			ID: "drv-fork-" + req.Name, Name: req.Name, Size: int64(len(body)),
			HeadRevisionID: "rev-fork-1", MD5Checksum: "md5-fork-1", ModifiedTimeUnixNano: req.ModifiedTime,
		}, nil
	}
	dw.updateFn = func(_ context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error) {
		updates.Add(1)
		return drive.FileMeta{ID: req.DriveID, Size: req.Size, HeadRevisionID: "rev-m2", MD5Checksum: "md5-m2"}, nil
	}
	u.step(ctx)
	if updates.Load() != 1 || forks.Load() != 0 {
		t.Fatalf("matching head expected normal update, got updates=%d forks=%d", updates.Load(), forks.Load())
	}

	// 2. HeadRevisionID mismatch creates conflict fork, refreshes original from remote, and clears old dirty blob.
	revNode, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-rev-conf"), DriveName: "doc.txt", MimeType: "text/plain",
		BaseRevisionID: "rev-base", BaseMD5: "md5-base", RemoteRevisionID: "rev-base", RemoteMD5: "md5-base",
		Size: 4, MTime: 500, CanEdit: true, CanDownload: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode revNode: %v", err)
	}
	if err := blobs.WriteChunk(ctx, revNode.NodeID, 0, []byte("base")); err != nil {
		t.Fatalf("WriteChunk revNode: %v", err)
	}
	if _, _, err := blobs.WriteLocalAt(ctx, revNode.NodeID, []byte("LOCAL-DIRTY"), 0, 1500); err != nil {
		t.Fatalf("WriteLocalAt revNode: %v", err)
	}
	if _, err := st.EnqueueOrCoalesceContentUpload(ctx, revNode.NodeID, 0); err != nil {
		t.Fatalf("enqueue revNode: %v", err)
	}
	dw.getMetaFn = func(_ context.Context, id string) (drive.FileMeta, error) {
		switch id {
		case "drv-rev-conf":
			return drive.FileMeta{
				ID: id, Name: "doc.txt", MimeType: "text/plain", Size: 99,
				ModifiedTimeUnixNano: 2500, HeadRevisionID: "rev-remote-new", MD5Checksum: "md5-remote-new",
			}, nil
		case "drv-md5-conf":
			return drive.FileMeta{
				ID: id, Name: ".env", Size: 55, ModifiedTimeUnixNano: 3500, MD5Checksum: "md5-different",
			}, nil
		default:
			return drive.FileMeta{ID: id}, nil
		}
	}
	evBefore := ev.count.Load()
	u.step(ctx)
	refreshed, _ := st.GetNode(ctx, revNode.NodeID)
	if refreshed.Dirty || refreshed.RemoteChanged || refreshed.BaseRevisionID != "rev-remote-new" || refreshed.Size != 99 {
		t.Fatalf("expected original node refreshed clean from remote, got %+v", refreshed)
	}
	if _, _, exists, _ := blobs.StatLocalBlob(revNode.NodeID); exists {
		t.Fatal("expected old dirty local blob cleared after conflict resolution")
	}
	forkNode, err := st.GetByDriveID(ctx, "drv-fork-doc (conflict 2099-05-02 1405).txt")
	if err != nil || forkNode.Dirty || forkNode.Size != int64(len("LOCAL-DIRTY")) {
		t.Fatalf("expected clean conflict fork node in SQLite, got (%+v, %v)", forkNode, err)
	}
	if ev.count.Load() <= evBefore {
		t.Fatal("expected evictor Trigger after conflict fork commit")
	}

	// 3. MD5 mismatch (even without HeadRevisionID) also triggers conflict fork cleanly.
	md5Node, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-md5-conf"), DriveName: ".env",
		BaseMD5: "md5-orig", RemoteMD5: "md5-orig", CanEdit: true, CanDownload: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode md5Node: %v", err)
	}
	if _, _, err := blobs.WriteLocalAt(ctx, md5Node.NodeID, []byte("SECRET=local"), 0, 1800); err != nil {
		t.Fatalf("WriteLocalAt md5Node: %v", err)
	}
	if _, err := st.EnqueueOrCoalesceContentUpload(ctx, md5Node.NodeID, 0); err != nil {
		t.Fatalf("enqueue md5Node: %v", err)
	}
	u.step(ctx)
	if _, err := st.GetByDriveID(ctx, "drv-fork-.env (conflict 2099-05-02 1405)"); err != nil {
		t.Fatalf("expected dotfile MD5 conflict fork node, err=%v", err)
	}

	// 4. Concurrent local write during conflict fork upload queues detached trash (INV-DATA-01) and retries cleanly.
	raceNode, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-race-conf"), DriveName: "race.txt",
		BaseRevisionID: "r-old", RemoteRevisionID: "r-old", CanEdit: true, CanDownload: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode raceNode: %v", err)
	}
	if _, _, err := blobs.WriteLocalAt(ctx, raceNode.NodeID, []byte("GEN1"), 0, 1000); err != nil {
		t.Fatalf("WriteLocalAt raceNode: %v", err)
	}
	if _, err := st.EnqueueOrCoalesceContentUpload(ctx, raceNode.NodeID, 0); err != nil {
		t.Fatalf("enqueue raceNode: %v", err)
	}
	dw.getMetaFn = func(_ context.Context, id string) (drive.FileMeta, error) {
		return drive.FileMeta{ID: id, Name: "race.txt", HeadRevisionID: "r-remote-v2", MD5Checksum: "md5-v2", Size: 10}, nil
	}
	var raceAttempt atomic.Int32
	dw.createFn = func(opCtx context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error) {
		cur := raceAttempt.Add(1)
		if cur == 1 {
			if _, _, wErr := blobs.WriteLocalAt(opCtx, raceNode.NodeID, []byte("GEN2-LATEST"), 0, 2000); wErr != nil {
				t.Fatalf("concurrent write mid-conflict-upload: %v", wErr)
			}
		}
		body, _ := io.ReadAll(req.Content)
		return drive.FileMeta{
			ID: fmt.Sprintf("drv-race-fork-%d", cur), Name: req.Name, Size: int64(len(body)),
			HeadRevisionID: "rf", MD5Checksum: "mf",
		}, nil
	}
	u.step(ctx) // Attempt 1 superseded -> queues UploadOpTrash for drv-race-fork-1 & resets update op to gen 3.
	opsAfterRace, _ := st.ListPendingUploadOps(ctx)
	var sawDetachedTrash, sawResetUpdate bool
	for _, op := range opsAfterRace {
		if op.OpType == store.UploadOpTrash && op.TargetDriveID != nil && *op.TargetDriveID == "drv-race-fork-1" {
			sawDetachedTrash = true
		}
		if op.OpType == store.UploadOpUpdate && op.NodeID != nil && *op.NodeID == raceNode.NodeID {
			sawResetUpdate = true
		}
	}
	if !sawDetachedTrash || !sawResetUpdate {
		t.Fatalf("expected detached trash + reset update op after mid-conflict edit, got %+v", opsAfterRace)
	}
	u.step(ctx) // Drains retry (drv-race-fork-2 + detached trash for drv-race-fork-1).
	finalRaceFork, err := st.GetByDriveID(ctx, "drv-race-fork-2")
	if err != nil || finalRaceFork.Size != int64(len("GEN2-LATEST")) {
		t.Fatalf("expected retried conflict fork with GEN2-LATEST, got (%+v, %v)", finalRaceFork, err)
	}
	if cnt, err := st.CountPendingUploads(ctx); err != nil || cnt != 0 {
		t.Fatalf("expected all conflict/trash ops drained, pending=%d err=%v", cnt, err)
	}
}

func TestUploaderConflictUtimensSupersededLineageAndIdempotentRecovery(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2099, 6, 15, 11, 22, 0, 0, time.UTC)

	dw := &mockDriveWriter{}
	st, blobs, u, _ := setupUploaderHarness(t, dw, func(o *UploaderOptions) {
		o.Now = func() time.Time { return curNow }
	})
	rootID := store.RootNodeID

	// 1. Concurrent utimens(T2) during conflict upload (T1) preserves T2 on conflict copy & queues PATCH.
	nodeU, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-cu"), DriveName: "note.txt", MimeType: "text/plain",
		BaseRevisionID: "r1", BaseMD5: "m1", RemoteRevisionID: "r1", RemoteMD5: "m1",
		Size: 4, MTime: 1000, CanEdit: true, CanDownload: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode nodeU: %v", err)
	}
	if err := blobs.WriteChunk(ctx, nodeU.NodeID, 0, []byte("seed")); err != nil {
		t.Fatalf("WriteChunk nodeU: %v", err)
	}
	if _, _, err := blobs.WriteLocalAt(ctx, nodeU.NodeID, []byte("local-T1"), 0, 1000); err != nil {
		t.Fatalf("WriteLocalAt nodeU: %v", err)
	}
	if _, err := st.EnqueueOrCoalesceContentUpload(ctx, nodeU.NodeID, 0); err != nil {
		t.Fatalf("enqueue nodeU: %v", err)
	}
	dw.getMetaFn = func(_ context.Context, id string) (drive.FileMeta, error) {
		if id == "drv-cu" {
			return drive.FileMeta{ID: id, Name: "note.txt", HeadRevisionID: "r-remote", MD5Checksum: "m-remote", Size: 12, ModifiedTimeUnixNano: 1500}, nil
		}
		return drive.FileMeta{ID: id}, nil
	}
	const wantMTimeT2 int64 = 99887766
	dw.createFn = func(opCtx context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error) {
		if _, uErr := blobs.UpdateNodeMTimeSynced(opCtx, nodeU.NodeID, wantMTimeT2, false); uErr != nil {
			t.Fatalf("concurrent UpdateNodeMTimeSynced(T2): %v", uErr)
		}
		return drive.FileMeta{
			ID: "drv-cu-fork", Name: req.Name, Size: req.Size,
			HeadRevisionID: "rc1", MD5Checksum: "mc1", ModifiedTimeUnixNano: 1000,
		}, nil
	}
	var forkPatchMTime int64
	dw.patchFn = func(_ context.Context, id string, patch drive.MetadataPatch) (drive.FileMeta, error) {
		if id == "drv-cu-fork" && patch.ModifiedTime != nil {
			forkPatchMTime = *patch.ModifiedTime
		}
		return drive.FileMeta{ID: id}, nil
	}
	u.step(ctx) // Runs conflict upload -> queues UploadOpUtimens on conflict copy.
	forkCopy, err := st.GetByDriveID(ctx, "drv-cu-fork")
	if err != nil || forkCopy.MTime != wantMTimeT2 {
		t.Fatalf("expected conflict copy node mtime=%d, got (%+v, %v)", wantMTimeT2, forkCopy, err)
	}
	u.step(ctx) // Drains queued UploadOpUtimens for drv-cu-fork.
	if forkPatchMTime != wantMTimeT2 {
		t.Fatalf("expected conflict copy Drive utimens PATCH %d, got %d", wantMTimeT2, forkPatchMTime)
	}

	// 2. Superseded same-lineage update advances base revision/MD5 so G2 uploads to original without self-conflict.
	nodeL, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-lin"), DriveName: "lin.txt",
		BaseRevisionID: "r1", BaseMD5: "m1", RemoteRevisionID: "r1", RemoteMD5: "m1",
		Size: 4, MTime: 100, CanEdit: true, CanDownload: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode nodeL: %v", err)
	}
	if err := blobs.WriteChunk(ctx, nodeL.NodeID, 0, []byte("seed")); err != nil {
		t.Fatalf("WriteChunk nodeL: %v", err)
	}
	if _, _, err := blobs.WriteLocalAt(ctx, nodeL.NodeID, []byte("GEN1"), 0, 200); err != nil {
		t.Fatalf("WriteLocalAt GEN1: %v", err)
	}
	if _, err := st.EnqueueOrCoalesceContentUpload(ctx, nodeL.NodeID, 0); err != nil {
		t.Fatalf("enqueue GEN1: %v", err)
	}
	remoteHead := "r1"
	remoteMD5 := "m1"
	var lineageCreates, lineageUpdates atomic.Int32
	dw.getMetaFn = func(_ context.Context, id string) (drive.FileMeta, error) {
		if id == "drv-lin" {
			return drive.FileMeta{ID: id, Name: "lin.txt", HeadRevisionID: remoteHead, MD5Checksum: remoteMD5, Size: 8}, nil
		}
		dw.mu.Lock()
		m, ok := dw.files[id]
		dw.mu.Unlock()
		if ok {
			return m, nil
		}
		return drive.FileMeta{ID: id}, nil
	}
	dw.createFn = func(_ context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error) {
		lineageCreates.Add(1)
		return drive.FileMeta{ID: "drv-lin-fork", Name: req.Name, Size: req.Size, HeadRevisionID: "rf", MD5Checksum: "mf"}, nil
	}
	var linAttempt atomic.Int32
	dw.updateFn = func(opCtx context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error) {
		lineageUpdates.Add(1)
		cur := linAttempt.Add(1)
		if cur == 1 {
			if _, _, wErr := blobs.WriteLocalAt(opCtx, nodeL.NodeID, []byte("GEN2-DATA"), 0, 300); wErr != nil {
				t.Fatalf("concurrent write GEN2: %v", wErr)
			}
			remoteHead, remoteMD5 = "r2", "m2"
			return drive.FileMeta{ID: "drv-lin", Size: req.Size, HeadRevisionID: "r2", MD5Checksum: "m2"}, nil
		}
		remoteHead, remoteMD5 = "r3", "m3"
		return drive.FileMeta{ID: "drv-lin", Size: req.Size, HeadRevisionID: "r3", MD5Checksum: "m3"}, nil
	}
	u.step(ctx) // Attempt 1 superseded by GEN2 -> advances base_revision_id=r2, base_md5=m2 while keeping GEN2 dirty.
	midL, _ := st.GetNode(ctx, nodeL.NodeID)
	if !midL.Dirty || midL.BaseRevisionID != "r2" || midL.BaseMD5 != "m2" || midL.Size != int64(len("GEN2-DATA")) {
		t.Fatalf("expected superseded GEN2 base advanced to (r2, m2) with local edit kept, got %+v", midL)
	}
	u.step(ctx) // GEN2 compares r2 vs r2 -> normal update to r3 without conflict fork.
	afterL, _ := st.GetNode(ctx, nodeL.NodeID)
	if afterL.Dirty || afterL.BaseRevisionID != "r3" || lineageCreates.Load() != 0 || lineageUpdates.Load() != 2 {
		t.Fatalf("expected clean G2 upload after lineage base advance, got node=%+v creates=%d updates=%d", afterL, lineageCreates.Load(), lineageUpdates.Load())
	}
	// Subsequent external remote edit (r4 != r3) still triggers INV-DATA-03 conflict fork.
	if _, _, err := blobs.WriteLocalAt(ctx, nodeL.NodeID, []byte("GEN3-CONFLICT"), 0, 400); err != nil {
		t.Fatalf("WriteLocalAt GEN3: %v", err)
	}
	if _, err := st.EnqueueOrCoalesceContentUpload(ctx, nodeL.NodeID, 0); err != nil {
		t.Fatalf("enqueue GEN3: %v", err)
	}
	remoteHead, remoteMD5 = "r4", "m4"
	u.step(ctx)
	if lineageCreates.Load() != 1 {
		t.Fatalf("expected external edit r4 to trigger INV-DATA-03 conflict fork, got creates=%d", lineageCreates.Load())
	}

	// 3. Idempotent conflict-copy creation recovers after dropped response (409) AND ApplyUploadConflictResult failure with only 1 Drive create.
	nodeI, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-idem"), DriveName: "idem.txt",
		BaseRevisionID: "ri-1", BaseMD5: "mi-1", RemoteRevisionID: "ri-1", RemoteMD5: "mi-1",
		Size: 4, MTime: 100, CanEdit: true, CanDownload: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode nodeI: %v", err)
	}
	if err := blobs.WriteChunk(ctx, nodeI.NodeID, 0, []byte("seed")); err != nil {
		t.Fatalf("WriteChunk nodeI: %v", err)
	}
	if _, _, err := blobs.WriteLocalAt(ctx, nodeI.NodeID, []byte("IDEM-LOCAL"), 0, 500); err != nil {
		t.Fatalf("WriteLocalAt nodeI: %v", err)
	}
	idemOpID, err := st.EnqueueOrCoalesceContentUpload(ctx, nodeI.NodeID, 0)
	if err != nil {
		t.Fatalf("enqueue nodeI: %v", err)
	}
	if err := st.UpdateUploadResumableURI(ctx, idemOpID, "https://upload.example.com/orig-session"); err != nil {
		t.Fatalf("seed orig resumable_uri: %v", err)
	}
	dw.genIDFn = func(context.Context) (string, error) {
		return "pregen-conflict-1", nil
	}
	var conflictCreates atomic.Int32
	dw.createFn = func(_ context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error) {
		attempt := conflictCreates.Add(1)
		if req.PreGeneratedID != "pregen-conflict-1" {
			t.Fatalf("expected PreGeneratedID=pregen-conflict-1, got %q", req.PreGeneratedID)
		}
		if attempt == 1 {
			if req.OnURI != nil {
				if uriErr := req.OnURI("https://upload.example.com/conflict-session"); uriErr != nil {
					t.Fatalf("OnURI conflict session: %v", uriErr)
				}
			}
			dw.rememberMeta(drive.FileMeta{
				ID: "pregen-conflict-1", Name: req.Name, Size: req.Size,
				HeadRevisionID: "rc-idem", MD5Checksum: "mc-idem", ModifiedTimeUnixNano: req.ModifiedTime,
			})
			return drive.FileMeta{}, errors.New("503 dropped after conflict copy created")
		}
		if req.ExistingURI != "https://upload.example.com/conflict-session" {
			t.Fatalf("expected persisted conflict ExistingURI on retry, got %q", req.ExistingURI)
		}
		return drive.FileMeta{}, drive.ErrConflict
	}
	dw.getMetaFn = func(_ context.Context, id string) (drive.FileMeta, error) {
		if id == "drv-idem" {
			return drive.FileMeta{ID: id, Name: "idem.txt", HeadRevisionID: "ri-remote", MD5Checksum: "mi-remote", Size: 20}, nil
		}
		dw.mu.Lock()
		m, ok := dw.files[id]
		dw.mu.Unlock()
		if ok {
			return m, nil
		}
		return drive.FileMeta{}, drive.ErrOffline
	}
	u.step(ctx) // Attempt 1: persists pregen-conflict-1 + conflict session URI and fails before response returns.
	opsMid, _ := st.ListPendingUploadOps(ctx)
	if len(opsMid) != 1 || opsMid[0].ResumableURI != "https://upload.example.com/orig-session" || !strings.Contains(opsMid[0].PayloadJSON, "pregen-conflict-1") {
		t.Fatalf("expected original resumable_uri preserved and conflict payload persisted, got %+v", opsMid)
	}

	// Force ApplyUploadConflictResult to fail once after 409 + GetFileMeta recovers conflictMeta.
	blobs.SetApplyConflictErrForTest(func() error {
		blobs.SetApplyConflictErrForTest(nil)
		return errors.New("transient sqlite error on conflict commit")
	})
	curNow = curNow.Add(time.Minute)
	u.step(ctx) // Attempt 2: hits 409 -> GetFileMeta recovers conflictMeta -> persists ConflictCreatedID -> Apply fails once.

	curNow = curNow.Add(time.Minute)
	u.step(ctx) // Attempt 3: sees ConflictCreatedID -> GetFileMeta recovers directly without calling CreateFileResumable!
	if gotCalls := conflictCreates.Load(); gotCalls != 2 {
		t.Fatalf("expected CreateFileResumable stopped before 3rd attempt (recovered via ConflictCreatedID), calls=%d", gotCalls)
	}
	if _, err := st.GetByDriveID(ctx, "pregen-conflict-1"); err != nil {
		t.Fatalf("expected exactly pregen-conflict-1 committed cleanly, err=%v", err)
	}
	if cnt, err := st.CountPendingUploads(ctx); err != nil || cnt != 0 {
		t.Fatalf("expected all ops drained after idempotent conflict recovery, pending=%d err=%v", cnt, err)
	}
}

func TestUploaderConflictForkMissingCreatedIDRegeneratesAndRecovers(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2099, 4, 2, 10, 0, 0, 0, time.UTC)
	md := &mockDriveWriter{files: make(map[string]drive.FileMeta)}
	st, blobs, u, _ := setupUploaderHarness(t, md, func(o *UploaderOptions) {
		o.Now = func() time.Time { return curNow }
	})

	origRev := "rev-1"
	rootID := store.RootNodeID
	n, err := st.UpsertNode(ctx, store.Node{
		ParentID:         &rootID,
		DriveID:          strPtr("drv-orig-404"),
		DriveName:        "notes.txt",
		MimeType:         "text/plain",
		Size:             4,
		MTime:            1000,
		BaseRevisionID:   origRev,
		RemoteRevisionID: origRev,
		CanEdit:          true,
		CanDownload:      true,
		CanTrash:         true,
	})
	if err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}
	if err := blobs.WriteChunk(ctx, n.NodeID, 0, []byte("seed")); err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}
	if _, _, err := blobs.WriteLocalAt(ctx, n.NodeID, []byte("mine"), 0, 2000); err != nil {
		t.Fatalf("WriteLocalAt: %v", err)
	}
	dirtyNode, err := st.GetNode(ctx, n.NodeID)
	if err != nil {
		t.Fatalf("GetNode: %v", err)
	}
	opID, err := st.EnqueueOrCoalesceContentUpload(ctx, dirtyNode.NodeID, 0)
	if err != nil {
		t.Fatalf("EnqueueOrCoalesceContentUpload: %v", err)
	}
	md.files["drv-orig-404"] = drive.FileMeta{
		ID:                   "drv-orig-404",
		Name:                 "notes.txt",
		MimeType:             "text/plain",
		Size:                 4,
		HeadRevisionID:       "rev-2",
		MD5Checksum:          "remotemd5",
		ModifiedTimeUnixNano: 3000,
		CanEdit:              true,
		CanDownload:          true,
		CanTrash:             true,
	}

	var (
		genSeq  atomic.Int32
		eventMu sync.Mutex
		events  []string
	)
	recordEvent := func(ev string) {
		eventMu.Lock()
		events = append(events, ev)
		eventMu.Unlock()
	}
	md.genIDFn = func(context.Context) (string, error) {
		id := fmt.Sprintf("fresh-conflict-%d", genSeq.Add(1))
		recordEvent("genid:" + id)
		return id, nil
	}
	stalePayload, err := json.Marshal(conflictUploadPayload{
		ConflictID:        "gone-conflict-id",
		ConflictCreatedID: "gone-conflict-id",
		ConflictName:      "notes.conflicted.txt",
		ConflictGen:       dirtyNode.Generation,
	})
	if err != nil {
		t.Fatalf("Marshal payload: %v", err)
	}
	if err := st.UpdateUploadPayloadJSON(ctx, opID, string(stalePayload)); err != nil {
		t.Fatalf("UpdateUploadPayloadJSON: %v", err)
	}

	md.getMetaFn = func(_ context.Context, driveID string) (drive.FileMeta, error) {
		if driveID == "gone-conflict-id" {
			recordEvent("get-404:" + driveID)
			return drive.FileMeta{}, fmt.Errorf("%w: gone on Drive", drive.ErrNotFound)
		}
		md.mu.Lock()
		defer md.mu.Unlock()
		return md.files[driveID], nil
	}
	var createdWithID string
	md.createFn = func(_ context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error) {
		createdWithID = req.PreGeneratedID
		meta := drive.FileMeta{
			ID:                   req.PreGeneratedID,
			Name:                 req.Name,
			MimeType:             req.MimeType,
			Size:                 req.Size,
			HeadRevisionID:       "rev-conflict-new",
			MD5Checksum:          "conflictmd5",
			ModifiedTimeUnixNano: req.ModifiedTime,
			CanEdit:              true,
			CanDownload:          true,
			CanTrash:             true,
		}
		md.mu.Lock()
		md.files[meta.ID] = meta
		md.mu.Unlock()
		return meta, nil
	}

	u.step(ctx)

	eventMu.Lock()
	gotEvents := append([]string(nil), events...)
	eventMu.Unlock()
	getIdx, genIdx := -1, -1
	for i, ev := range gotEvents {
		if ev == "get-404:gone-conflict-id" && getIdx == -1 {
			getIdx = i
		}
		if ev == "genid:fresh-conflict-1" && genIdx == -1 {
			genIdx = i
		}
	}
	if getIdx < 0 || genIdx < 0 || getIdx > genIdx {
		t.Fatalf("expected GetFileMeta(gone-conflict-id) 404 before GenerateFileID(fresh-conflict-1), events=%v", gotEvents)
	}
	if createdWithID != "fresh-conflict-1" {
		t.Fatalf("expected regenerated ConflictID fresh-conflict-1 on 404, got %q", createdWithID)
	}
	if cnt, err := st.CountPendingUploads(ctx); err != nil || cnt != 0 {
		t.Fatalf("expected conflict op completed after regenerating 404 ConflictCreatedID, pending=%d err=%v", cnt, err)
	}
	if _, err := st.GetByDriveID(ctx, "fresh-conflict-1"); err != nil {
		t.Fatalf("expected fresh-conflict-1 committed locally, err=%v", err)
	}
}

func TestUploaderCleanNodeReleaseRaceNoENOENTAndPreservesUtimens(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2099, 5, 1, 12, 0, 0, 0, time.UTC)
	md := &mockDriveWriter{files: make(map[string]drive.FileMeta)}
	st, blobs, u, _ := setupUploaderHarness(t, md, func(o *UploaderOptions) {
		o.Now = func() time.Time { return curNow }
	})

	rootID := store.RootNodeID
	cleanNode, err := st.UpsertNode(ctx, store.Node{
		ParentID:         &rootID,
		DriveID:          strPtr("drv-clean-race"),
		DriveName:        "clean-race.txt",
		MimeType:         "text/plain",
		Size:             5,
		MTime:            1000,
		BaseRevisionID:   "rev-clean",
		RemoteRevisionID: "rev-clean",
		CanEdit:          true,
		CanDownload:      true,
		CanTrash:         true,
	})
	if err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}

	// Simulate a clean utimens op queued after conflict/eviction removed the disk blob (dirty = 0).
	if _, err := st.UpdateNodeMTime(ctx, cleanNode.NodeID, 9000, true); err != nil {
		t.Fatalf("UpdateNodeMTime(clean): %v", err)
	}

	// Late Release calling EnqueueOrCoalesceContentUpload / ScheduleNode on an already-clean node
	// must return ErrNotDirty (or nil in ScheduleNode) and MUST NOT clobber the clean utimens op.
	if _, err := st.EnqueueOrCoalesceContentUpload(ctx, cleanNode.NodeID, 1500*time.Millisecond); !errors.Is(err, store.ErrNotDirty) {
		t.Fatalf("EnqueueOrCoalesceContentUpload(clean) err = %v, want store.ErrNotDirty", err)
	}
	if err := u.ScheduleNode(ctx, cleanNode.NodeID, 1500*time.Millisecond); err != nil {
		t.Fatalf("ScheduleNode(clean) err = %v, want nil", err)
	}
	ops, err := st.ListPendingUploadOps(ctx)
	if err != nil || len(ops) != 1 || ops[0].OpType != store.UploadOpUtimens {
		t.Fatalf("expected clean utimens op preserved, got ops=%+v err=%v", ops, err)
	}

	// Direct OpenLocalBlobForUpload on a clean node must reject with ErrStaleNodeVersion rather than ENOENT.
	if _, _, err := blobs.OpenLocalBlobForUpload(ctx, cleanNode.NodeID, 1, cleanNode.Generation); !errors.Is(err, store.ErrStaleNodeVersion) {
		t.Fatalf("OpenLocalBlobForUpload(clean) err = %v, want store.ErrStaleNodeVersion", err)
	}

	// Even if a pre-existing UploadOpUpdate row exists on a clean blob-less node, u.step retries 0 times and retires it cleanly,
	// while the preserved utimens op reaches Drive with ModifiedTime == 9000.
	type patchRecord struct {
		driveID string
		mtime   int64
		hasMT   bool
	}
	var (
		patchMu sync.Mutex
		patches []patchRecord
	)
	md.patchFn = func(_ context.Context, driveID string, patch drive.MetadataPatch) (drive.FileMeta, error) {
		rec := patchRecord{driveID: driveID}
		if patch.ModifiedTime != nil {
			rec.mtime = *patch.ModifiedTime
			rec.hasMT = true
		}
		patchMu.Lock()
		patches = append(patches, rec)
		patchMu.Unlock()
		return drive.FileMeta{ID: driveID, Name: "clean-race.txt", ModifiedTimeUnixNano: 9000}, nil
	}
	var updatesCalled atomic.Int32
	md.updateFn = func(_ context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error) {
		updatesCalled.Add(1)
		return drive.FileMeta{ID: req.DriveID}, nil
	}
	if _, err := st.Writer().ExecContext(
		ctx,
		`INSERT INTO upload_queue (op_type, node_id, op_generation, created_at, retry_after) VALUES ('update', ?, ?, 0, 0)`,
		cleanNode.NodeID, cleanNode.Generation,
	); err != nil {
		t.Fatalf("seed stale update op on clean node: %v", err)
	}

	u.step(ctx) // Drains both utimens and stale clean update without UpdateFileResumable or ENOENT.
	patchMu.Lock()
	gotPatches := append([]patchRecord(nil), patches...)
	patchMu.Unlock()
	if len(gotPatches) != 1 || gotPatches[0].driveID != "drv-clean-race" || !gotPatches[0].hasMT || gotPatches[0].mtime != 9000 {
		t.Fatalf("expected 1 PatchFileMetadata(drv-clean-race, ModifiedTime=9000), got %+v", gotPatches)
	}
	if updatesCalled.Load() != 0 {
		t.Fatalf("expected 0 UpdateFileResumable calls on clean node, got %d", updatesCalled.Load())
	}
	if status := u.Status(ctx); status.LastError != "" || status.PendingCount != 0 {
		t.Fatalf("expected empty LastError and PendingCount=0, got %+v", status)
	}
}

func TestUploaderReconcilesCompletedUpdateSessionBeforeConflictCheck(t *testing.T) {
	ctx := context.Background()
	md := &mockDriveWriter{files: make(map[string]drive.FileMeta)}
	st, blobs, u, _ := setupUploaderHarness(t, md)

	rootID := store.RootNodeID
	node, err := st.UpsertNode(ctx, store.Node{
		ParentID:         &rootID,
		DriveID:          strPtr("drv-done-sess"),
		DriveName:        "resumable.txt",
		MimeType:         "text/plain",
		Size:             4,
		MTime:            1000,
		BaseRevisionID:   "rev-1",
		BaseMD5:          "md5-1",
		RemoteRevisionID: "rev-1",
		RemoteMD5:        "md5-1",
		CanEdit:          true,
		CanDownload:      true,
		CanTrash:         true,
	})
	if err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}
	if err := blobs.WriteChunk(ctx, node.NodeID, 0, []byte("old!")); err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}
	_, updated, err := blobs.WriteLocalAt(ctx, node.NodeID, []byte("new!"), 0, 2000)
	if err != nil {
		t.Fatalf("WriteLocalAt: %v", err)
	}
	opID, err := st.EnqueueOrCoalesceContentUpload(ctx, node.NodeID, 0)
	if err != nil {
		t.Fatalf("EnqueueOrCoalesceContentUpload: %v", err)
	}
	const savedURI = "https://www.googleapis.com/upload/drive/v3/files/drv-done-sess?uploadType=resumable&upload_id=already-committed"
	if err := st.UpdateUploadResumableURI(ctx, opID, savedURI); err != nil {
		t.Fatalf("UpdateUploadResumableURI: %v", err)
	}

	// Simulate remote already reflecting rev-2 from our own completed upload before ApplyUploadUpdateResult ran.
	var metaCalls, updateCalls, createCalls atomic.Int32
	md.getMetaFn = func(context.Context, string) (drive.FileMeta, error) {
		metaCalls.Add(1)
		return drive.FileMeta{ID: "drv-done-sess", HeadRevisionID: "rev-2", MD5Checksum: "md5-new"}, nil
	}
	md.updateFn = func(context.Context, drive.ResumableUploadRequest) (drive.FileMeta, error) {
		updateCalls.Add(1)
		return drive.FileMeta{}, nil
	}
	md.createFn = func(context.Context, drive.ResumableUploadRequest) (drive.FileMeta, error) {
		createCalls.Add(1)
		return drive.FileMeta{}, nil
	}
	md.probeUploadFn = func(_ context.Context, uri string, sz int64) (*drive.FileMeta, bool, error) {
		if uri != savedURI || sz != 4 {
			return nil, false, fmt.Errorf("unexpected probe args (%q, %d)", uri, sz)
		}
		return &drive.FileMeta{
			ID:                   "drv-done-sess",
			Name:                 "resumable.txt",
			Size:                 4,
			HeadRevisionID:       "rev-2",
			MD5Checksum:          "md5-new",
			ModifiedTimeUnixNano: updated.MTime,
			CanEdit:              true,
			CanDownload:          true,
			CanTrash:             true,
		}, false, nil
	}

	u.step(ctx)

	if metaCalls.Load() != 0 || updateCalls.Load() != 0 || createCalls.Load() != 0 {
		t.Fatalf("expected probe reconciliation without GetFileMeta/Update/Create, got meta=%d upd=%d create=%d",
			metaCalls.Load(), updateCalls.Load(), createCalls.Load())
	}
	finalNode, err := st.GetNode(ctx, node.NodeID)
	if err != nil || finalNode.Dirty || finalNode.RemoteRevisionID != "rev-2" || finalNode.BaseRevisionID != "rev-2" {
		t.Fatalf("unexpected final node after probe reconciliation: (%+v, %v)", finalNode, err)
	}
	if pending, _ := st.CountPendingUploads(ctx); pending != 0 {
		t.Fatalf("expected 0 pending uploads, got %d", pending)
	}
}

func TestUploaderConflictWakesHydratorForPinnedOriginalOnly(t *testing.T) {
	ctx := context.Background()

	runCase := func(name string, directPin, inheritParentPin, remoteTrashed bool, wantWake int32) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			md := &mockDriveWriter{files: make(map[string]drive.FileMeta)}
			hy := &mockHydrator{}
			st, blobs, u, ev := setupUploaderHarness(t, md, func(o *UploaderOptions) {
				o.Hydrator = hy
			})

			parentID := store.RootNodeID
			if inheritParentPin {
				dir, err := st.UpsertNode(ctx, store.Node{
					ParentID: &parentID, DriveID: strPtr("drv-pin-dir"), DriveName: "PinnedDir",
					MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanDownload: true, CanTrash: true,
				})
				if err != nil {
					t.Fatalf("UpsertNode dir: %v", err)
				}
				if err := st.SetDirectPin(ctx, dir.NodeID, true); err != nil {
					t.Fatalf("SetDirectPin dir: %v", err)
				}
				parentID = dir.NodeID
			}
			node, err := st.UpsertNode(ctx, store.Node{
				ParentID: &parentID, DriveID: strPtr("drv-orig-pin"), DriveName: "pin.txt",
				MimeType: "text/plain", Size: 4, MTime: 1000,
				BaseRevisionID: "rev-1", RemoteRevisionID: "rev-1",
				CanEdit: true, CanDownload: true, CanTrash: true,
			})
			if err != nil {
				t.Fatalf("UpsertNode file: %v", err)
			}
			if directPin {
				if err := st.SetDirectPin(ctx, node.NodeID, true); err != nil {
					t.Fatalf("SetDirectPin file: %v", err)
				}
			}
			if err := blobs.WriteChunk(ctx, node.NodeID, 0, []byte("orig")); err != nil {
				t.Fatalf("WriteChunk: %v", err)
			}
			if _, _, err := blobs.WriteLocalAt(ctx, node.NodeID, []byte("mine"), 0, 2000); err != nil {
				t.Fatalf("WriteLocalAt: %v", err)
			}
			if _, err := st.EnqueueOrCoalesceContentUpload(ctx, node.NodeID, 0); err != nil {
				t.Fatalf("Enqueue: %v", err)
			}

			md.genIDFn = func(context.Context) (string, error) { return "drv-conflict-copy", nil }
			md.getMetaFn = func(context.Context, string) (drive.FileMeta, error) {
				return drive.FileMeta{
					ID: "drv-orig-pin", Name: "pin.txt", MimeType: "text/plain", Size: 5,
					HeadRevisionID: "rev-remote", Trashed: remoteTrashed, ModifiedTimeUnixNano: 3000,
					CanEdit: true, CanDownload: true, CanTrash: true,
				}, nil
			}
			md.createFn = func(_ context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error) {
				return drive.FileMeta{
					ID: req.PreGeneratedID, Name: req.Name, MimeType: req.MimeType, Size: req.Size,
					HeadRevisionID: "rev-fork", MD5Checksum: "md5-fork", ModifiedTimeUnixNano: req.ModifiedTime,
					CanEdit: true, CanDownload: true, CanTrash: true,
				}, nil
			}

			u.step(ctx)

			if ev.count.Load() != 1 {
				t.Fatalf("evictor Trigger count = %d, want 1", ev.count.Load())
			}
			if got := hy.count.Load(); got != wantWake {
				t.Fatalf("hydrator Wake count = %d, want %d", got, wantWake)
			}
		})
	}

	runCase("direct-pin-nontrashed", true, false, false, 1)
	runCase("inherited-pin-nontrashed", false, true, false, 1)
	runCase("direct-pin-trashed", true, false, true, 0)
	runCase("unpinned", false, false, false, 0)
}

func TestUploaderConflictAndUtimensEpochZeroMTime(t *testing.T) {
	ctx := context.Background()
	md := &mockDriveWriter{files: make(map[string]drive.FileMeta)}
	st, blobs, u, _ := setupUploaderHarness(t, md)

	rootID := store.RootNodeID
	node, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-orig-ez"), DriveName: "epoch.txt",
		MimeType: "text/plain", Size: 4, MTime: 1000,
		BaseRevisionID: "rev-1", RemoteRevisionID: "rev-1",
		CanEdit: true, CanDownload: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}
	if err := blobs.WriteChunk(ctx, node.NodeID, 0, []byte("seed")); err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}
	if _, _, err := blobs.WriteLocalAt(ctx, node.NodeID, []byte("edit"), 0, 5000); err != nil {
		t.Fatalf("WriteLocalAt: %v", err)
	}
	if _, err := st.EnqueueOrCoalesceContentUpload(ctx, node.NodeID, 0); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	md.genIDFn = func(context.Context) (string, error) { return "drv-fork-ez", nil }
	md.getMetaFn = func(context.Context, string) (drive.FileMeta, error) {
		return drive.FileMeta{
			ID: "drv-orig-ez", Name: "epoch.txt", MimeType: "text/plain", Size: 4,
			HeadRevisionID: "rev-2", ModifiedTimeUnixNano: 9000,
			CanEdit: true, CanDownload: true, CanTrash: true,
		}, nil
	}
	md.createFn = func(_ context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error) {
		// Concurrent utimens to Unix epoch 0 while conflict create runs.
		if _, uErr := blobs.UpdateNodeMTimeSynced(ctx, node.NodeID, 0, true); uErr != nil {
			return drive.FileMeta{}, uErr
		}
		return drive.FileMeta{
			ID: req.PreGeneratedID, Name: req.Name, MimeType: req.MimeType, Size: req.Size,
			HeadRevisionID: "rev-fork", ModifiedTimeUnixNano: 5000,
			CanEdit: true, CanDownload: true, CanTrash: true,
		}, nil
	}
	var patchedZero bool
	md.patchFn = func(_ context.Context, driveID string, patch drive.MetadataPatch) (drive.FileMeta, error) {
		if driveID == "drv-fork-ez" && patch.ModifiedTime != nil && *patch.ModifiedTime == 0 {
			patchedZero = true
		}
		return drive.FileMeta{ID: driveID, ModifiedTimeUnixNano: 0}, nil
	}

	u.step(ctx) // conflict fork -> queues utimens {"mtime":0}, or next step drains it.
	u.step(ctx)

	if !patchedZero {
		t.Fatal("expected PatchFileMetadata with ModifiedTime == 0 for conflict fork epoch-0 utimens")
	}
	fork, err := st.GetByDriveID(ctx, "drv-fork-ez")
	if err != nil || fork.MTime != 0 {
		t.Fatalf("conflict fork = (%+v, %v), want MTime == 0", fork, err)
	}
}

func TestUploader_DetachedTargetDriveIDTrashRetriesAnd404Idempotent(t *testing.T) {
	ctx := context.Background()
	var attempts atomic.Int32
	var curTime atomic.Int64
	curTime.Store(1_700_000_000_000_000_000)

	md := &mockDriveWriter{files: make(map[string]drive.FileMeta)}
	md.patchFn = func(_ context.Context, driveID string, patch drive.MetadataPatch) (drive.FileMeta, error) {
		n := attempts.Add(1)
		if driveID == "drv-detached-retry" && patch.Trashed != nil && *patch.Trashed {
			if n == 1 {
				return drive.FileMeta{}, errors.New("transient 503")
			}
			return drive.FileMeta{ID: driveID, Trashed: true}, nil
		}
		if driveID == "drv-detached-404" && patch.Trashed != nil && *patch.Trashed {
			return drive.FileMeta{}, drive.ErrNotFound
		}
		return drive.FileMeta{ID: driveID}, nil
	}

	st, _, u, _ := setupUploaderHarness(t, md, func(o *UploaderOptions) {
		o.BaseBackoff = 10 * time.Millisecond
		o.Now = func() time.Time { return time.Unix(0, curTime.Load()) }
	})

	idRetry := "drv-detached-retry"
	if _, err := st.EnqueueUploadOp(ctx, store.UploadOp{
		OpType:        store.UploadOpTrash,
		NodeID:        nil,
		TargetDriveID: &idRetry,
		RetryAfter:    curTime.Load(),
	}); err != nil {
		t.Fatalf("EnqueueUploadOp retry: %v", err)
	}
	id404 := "drv-detached-404"
	if _, err := st.EnqueueUploadOp(ctx, store.UploadOp{
		OpType:        store.UploadOpTrash,
		NodeID:        nil,
		TargetDriveID: &id404,
		RetryAfter:    curTime.Load(),
	}); err != nil {
		t.Fatalf("EnqueueUploadOp 404: %v", err)
	}

	u.step(ctx) // op 1 fails transiently -> retry_after set; op 2 returns ErrNotFound -> completes idempotently.
	pending, err := st.ListPendingUploadOps(ctx)
	if err != nil || len(pending) != 1 || *pending[0].TargetDriveID != idRetry {
		t.Fatalf("after first step pending = (%+v, %v), want only %q", pending, err, idRetry)
	}

	curTime.Add(int64(time.Minute))
	u.step(ctx)
	pending, err = st.ListPendingUploadOps(ctx)
	if err != nil || len(pending) != 0 {
		t.Fatalf("after retry step pending = (%+v, %v), want 0", pending, err)
	}
}

func TestUploader_DirOverwriteEmptyTrashesDst(t *testing.T) {
	ctx := context.Background()
	var calls []string
	var mu sync.Mutex
	recordCall := func(s string) {
		mu.Lock()
		calls = append(calls, s)
		mu.Unlock()
	}

	md := &mockDriveWriter{files: make(map[string]drive.FileMeta)}
	md.hasChildrenFn = func(_ context.Context, folderDriveID string) (bool, error) {
		recordCall("has_children:" + folderDriveID)
		return false, nil
	}
	md.patchFn = func(_ context.Context, driveID string, patch drive.MetadataPatch) (drive.FileMeta, error) {
		if patch.Trashed != nil && *patch.Trashed {
			recordCall("trash:" + driveID)
		} else if patch.Name != nil {
			recordCall("rename:" + driveID + ":" + *patch.Name)
		}
		return drive.FileMeta{ID: driveID}, nil
	}

	st, blobs, u, _ := setupUploaderHarness(t, md)
	rootID := store.RootNodeID
	srcDir, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-src-dir"), DriveName: "Src",
		MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode srcDir: %v", err)
	}
	_, err = st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-dst-empty"), DriveName: "Dst",
		MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode dstDir: %v", err)
	}

	if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
		OldParentID: rootID, OldName: "Src", NewParentID: rootID, NewName: "Dst", NowNano: 1000,
	}); err != nil {
		t.Fatalf("RenameLocal: %v", err)
	}

	u.step(ctx)
	if cnt, err := st.CountPendingUploads(ctx); err != nil || cnt != 0 {
		t.Fatalf("CountPendingUploads = (%d, %v), want 0 (src=%d)", cnt, err, srcDir.NodeID)
	}
	mu.Lock()
	gotCalls := append([]string(nil), calls...)
	mu.Unlock()
	if len(gotCalls) != 3 || gotCalls[0] != "rename:drv-src-dir:Dst" || gotCalls[1] != "has_children:drv-dst-empty" || gotCalls[2] != "trash:drv-dst-empty" {
		t.Fatalf("calls = %v, want [rename has_children trash]", gotCalls)
	}
}

func TestUploader_DirOverwriteRemotelyPopulatedConflictResync(t *testing.T) {
	ctx := context.Background()
	fixedNow := time.Date(2026, 12, 15, 14, 30, 0, 0, time.UTC)

	var trashedDst atomic.Bool
	var renamedSrcTo string
	md := &mockDriveWriter{files: make(map[string]drive.FileMeta)}
	md.hasChildrenFn = func(_ context.Context, folderDriveID string) (bool, error) {
		return folderDriveID == "drv-dst-busy", nil
	}
	md.getMetaFn = func(_ context.Context, driveID string) (drive.FileMeta, error) {
		if driveID == "drv-dst-busy" {
			return drive.FileMeta{
				ID: "drv-dst-busy", Name: "Work", MimeType: drive.MimeTypeFolder,
				CanEdit: true, CanDownload: true, CanTrash: true,
			}, nil
		}
		return drive.FileMeta{ID: driveID}, nil
	}
	md.listChildrenFn = func(_ context.Context, folderDriveID, _ string) (*drive.FileListPage, error) {
		if folderDriveID == "drv-dst-busy" {
			return &drive.FileListPage{
				Files: []drive.RemoteFile{
					{
						ID: "drv-remote-kid", Name: "remote-only.txt", MimeType: "text/plain",
						Size: 7, Parents: []string{"drv-dst-busy"}, HeadRevisionID: "r-kid", MD5Checksum: "m-kid",
						CanEdit: true, CanDownload: true, CanTrash: true,
					},
				},
			}, nil
		}
		return &drive.FileListPage{}, nil
	}
	md.patchFn = func(_ context.Context, driveID string, patch drive.MetadataPatch) (drive.FileMeta, error) {
		if driveID == "drv-dst-busy" && patch.Trashed != nil && *patch.Trashed {
			trashedDst.Store(true)
		}
		if driveID == "drv-src-busy" && patch.Name != nil {
			renamedSrcTo = *patch.Name
		}
		return drive.FileMeta{ID: driveID}, nil
	}

	var notices []ConflictNotice
	hydrator := &mockHydrator{}
	st, blobs, u, _ := setupUploaderHarness(t, md, func(o *UploaderOptions) {
		o.Hydrator = hydrator
		o.Now = func() time.Time { return fixedNow }
		o.OnConflictNotice = func(n ConflictNotice) { notices = append(notices, n) }
	})

	rootID := store.RootNodeID
	srcDir, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-src-busy"), DriveName: "Src",
		MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode srcDir: %v", err)
	}
	dstDir, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-dst-busy"), DriveName: "Work",
		MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanTrash: true, DirectPin: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode dstDir: %v", err)
	}

	if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
		OldParentID: rootID, OldName: "Src", NewParentID: rootID, NewName: "Work", NowNano: 1000,
	}); err != nil {
		t.Fatalf("RenameLocal: %v", err)
	}

	u.step(ctx)

	if trashedDst.Load() {
		t.Fatal("remotely populated dst directory must NEVER be trashed")
	}
	wantConflict := "Work (conflict 2026-12-15 1430)"
	if renamedSrcTo != wantConflict {
		t.Fatalf("remote src rename = %q, want %q", renamedSrcTo, wantConflict)
	}
	gotSrc, err := st.GetNode(ctx, srcDir.NodeID)
	if err != nil || gotSrc.LocalName != wantConflict {
		t.Fatalf("local src after conflict = (%+v, %v), want name %q", gotSrc, err, wantConflict)
	}
	gotDst, err := st.GetNode(ctx, dstDir.NodeID)
	if err != nil || gotDst.Trashed || gotDst.LocalName != "Work" {
		t.Fatalf("restored dst = (%+v, %v), want active Work", gotDst, err)
	}
	kid, err := st.LookupChild(ctx, dstDir.NodeID, "remote-only.txt")
	if err != nil || kid.DriveID == nil || *kid.DriveID != "drv-remote-kid" {
		t.Fatalf("synced remote child under Work = (%+v, %v)", kid, err)
	}
	if len(notices) != 1 || notices[0].ConflictName != wantConflict {
		t.Fatalf("ConflictNotices = %+v, want 1 conflict notice", notices)
	}
	if st := u.Status(ctx); st.ConflictCount != 1 || st.LastConflict == nil {
		t.Fatalf("UploadStatus conflict fields = %+v", st)
	}
	if hydrator.count.Load() == 0 {
		t.Fatal("expected Hydrator woken when restored pinned dst gained remote child")
	}
}

func TestUploader_MoveOutOfTrashedOldParentPreservesRemoveParents(t *testing.T) {
	ctx := context.Background()
	var gotAdd, gotRemove []string
	md := &mockDriveWriter{files: make(map[string]drive.FileMeta)}
	md.patchFn = func(_ context.Context, driveID string, patch drive.MetadataPatch) (drive.FileMeta, error) {
		if driveID == "drv-moved-file" {
			gotAdd = append([]string(nil), patch.AddParents...)
			gotRemove = append([]string(nil), patch.RemoveParents...)
		}
		return drive.FileMeta{ID: driveID}, nil
	}

	st, _, u, _ := setupUploaderHarness(t, md)
	rootID := store.RootNodeID
	if err := st.SetRootDriveID(ctx, "drv-root-id"); err != nil {
		t.Fatalf("SetRootDriveID: %v", err)
	}
	oldFolder, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-old-folder"), DriveName: "OldFolder",
		MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanTrash: true, Trashed: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode oldFolder: %v", err)
	}
	fileNode, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-moved-file"), DriveName: "note.txt",
		MimeType: "text/plain", Size: 4, CanEdit: true, CanDownload: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode fileNode: %v", err)
	}
	payloadRaw := fmt.Sprintf(`{"name":"note.txt","new_parent_node_id":1,"old_parent_node_id":%d}`, oldFolder.NodeID)
	nid := fileNode.NodeID
	if _, err := st.EnqueueUploadOp(ctx, store.UploadOp{
		OpType:      store.UploadOpMove,
		NodeID:      &nid,
		PayloadJSON: payloadRaw,
	}); err != nil {
		t.Fatalf("EnqueueUploadOp move: %v", err)
	}

	u.step(ctx)
	if len(gotAdd) != 1 || gotAdd[0] != "drv-root-id" || len(gotRemove) != 1 || gotRemove[0] != "drv-old-folder" {
		t.Fatalf("move Patch parents = (add=%v remove=%v), want ([drv-root-id] [drv-old-folder])", gotAdd, gotRemove)
	}
}

func TestUploader_NonOpErrNotFoundUsesBackoffAndNotLivelock(t *testing.T) {
	ctx := context.Background()
	md := &mockDriveWriter{files: make(map[string]drive.FileMeta)}
	st, _, u, _ := setupUploaderHarness(t, md)

	did := "drv-livelock-check"
	opID, err := st.EnqueueUploadOp(ctx, store.UploadOp{
		OpType:        store.UploadOpTrash,
		TargetDriveID: &did,
		PayloadJSON:   "{}",
	})
	if err != nil {
		t.Fatalf("EnqueueUploadOp: %v", err)
	}
	opsBefore, err := st.ListPendingUploadOps(ctx)
	if err != nil || len(opsBefore) != 1 || opsBefore[0].OpID != opID {
		t.Fatalf("ListPendingUploadOps = (%+v, %v)", opsBefore, err)
	}
	op := opsBefore[0]

	stopBatch, _ := u.handleOpError(ctx, op, fmt.Errorf("apply parent lookup: %w", store.ErrNotFound))
	if stopBatch {
		t.Fatal("expected single-op non-auth error not to stop batch permanently")
	}
	ops, err := st.ListPendingUploadOps(ctx)
	if err != nil || len(ops) != 1 || ops[0].Attempts != 1 || ops[0].RetryAfter <= op.RetryAfter {
		t.Fatalf("expected op backoff recorded on non-op ErrNotFound (not livelock), got (%+v, %v)", ops, err)
	}

	stopOpMissing, waitDur := u.handleOpError(ctx, op, store.ErrUploadOpNotFound)
	if stopOpMissing || waitDur != 0 {
		t.Fatalf("ErrUploadOpNotFound = (%v, %v), want (false, 0)", stopOpMissing, waitDur)
	}
}

func TestUploader_InFlightLocalDirCreateSupersededByRenameReCreatesAtNewName(t *testing.T) {
	ctx := context.Background()
	startedFirst := make(chan struct{})
	releaseFirst := make(chan struct{})
	var calls atomic.Int32
	var createdNames []string
	var mu sync.Mutex
	var trashedIDs []string

	md := &mockDriveWriter{
		files: make(map[string]drive.FileMeta),
		genIDFn: func(_ context.Context) (string, error) {
			return fmt.Sprintf("pregen-%d", calls.Load()+1), nil
		},
		createDirFn: func(_ context.Context, _ string, name string, mtime int64, pregenID string) (drive.FileMeta, error) {
			n := calls.Add(1)
			mu.Lock()
			createdNames = append(createdNames, name)
			mu.Unlock()
			if n == 1 {
				close(startedFirst)
				<-releaseFirst
			}
			return drive.FileMeta{
				ID:                   pregenID,
				Name:                 name,
				MimeType:             drive.MimeTypeFolder,
				ModifiedTimeUnixNano: mtime,
			}, nil
		},
		patchFn: func(_ context.Context, driveID string, patch drive.MetadataPatch) (drive.FileMeta, error) {
			if patch.Trashed != nil && *patch.Trashed {
				mu.Lock()
				trashedIDs = append(trashedIDs, driveID)
				mu.Unlock()
			}
			return drive.FileMeta{ID: driveID}, nil
		},
	}

	st, blobs, u, _ := setupUploaderHarness(t, md)
	if err := st.SetRootDriveID(ctx, "drv-root-id"); err != nil {
		t.Fatalf("SetRootDriveID: %v", err)
	}
	localDir, err := st.CreateLocalNode(ctx, store.RootNodeID, "DraftDir", true, 1000, true)
	if err != nil {
		t.Fatalf("CreateLocalNode DraftDir: %v", err)
	}

	stepDone := make(chan struct{})
	go func() {
		u.step(ctx)
		close(stepDone)
	}()

	<-startedFirst
	if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
		OldParentID: store.RootNodeID,
		OldName:     "DraftDir",
		NewParentID: store.RootNodeID,
		NewName:     "FinalDir",
		NowNano:     2000,
	}); err != nil {
		close(releaseFirst)
		t.Fatalf("RenameLocal DraftDir->FinalDir: %v", err)
	}
	close(releaseFirst)
	<-stepDone

	// Run one more step to process detached trash of stray DraftDir and recreate FinalDir.
	for range 3 {
		u.step(ctx)
	}

	gotDir, err := st.GetNode(ctx, localDir.NodeID)
	if err != nil || gotDir.DriveID == nil || *gotDir.DriveID != "pregen-2" || gotDir.LocalName != "FinalDir" {
		t.Fatalf("dir after supersede = (%+v, %v), want DriveID=pregen-2 LocalName=FinalDir", gotDir, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(createdNames) != 2 || createdNames[0] != "DraftDir" || createdNames[1] != "FinalDir" {
		t.Fatalf("createdNames = %v, want [DraftDir FinalDir]", createdNames)
	}
	if len(trashedIDs) != 1 || trashedIDs[0] != "pregen-1" {
		t.Fatalf("trashedIDs = %v, want [pregen-1]", trashedIDs)
	}
}

func TestUploader_RefreshStaleNodeOpHandlesErrIgnoredTemp(t *testing.T) {
	ctx := context.Background()
	md := &mockDriveWriter{files: make(map[string]drive.FileMeta)}
	st, _, u, _ := setupUploaderHarness(t, md)

	n, err := st.CreateLocalNode(ctx, store.RootNodeID, "ignored.txt~", false, 1000, false)
	if err != nil {
		t.Fatalf("CreateLocalNode: %v", err)
	}
	nid := n.NodeID
	opID, err := st.EnqueueUploadOp(ctx, store.UploadOp{
		OpType:       store.UploadOpUpdate,
		NodeID:       &nid,
		OpGeneration: n.Generation,
		PayloadJSON:  "{}",
	})
	if err != nil {
		t.Fatalf("EnqueueUploadOp: %v", err)
	}
	if err := u.refreshOrCompleteStaleNodeOp(ctx, n.NodeID, opID); err != nil {
		t.Fatalf("refreshOrCompleteStaleNodeOp on ignored name = %v, want nil", err)
	}
	if ops, _ := st.ListPendingUploadOps(ctx); len(ops) != 0 {
		t.Fatalf("expected stale ignored op removed cleanly, got %+v", ops)
	}
}

func TestUploader_BatchReloadSkipsCoalescedDeletedMoveOp(t *testing.T) {
	ctx := context.Background()
	startedOp0 := make(chan struct{})
	releaseOp0 := make(chan struct{})
	var mu sync.Mutex
	var movedAddParents []string

	md := &mockDriveWriter{
		files: make(map[string]drive.FileMeta),
		patchFn: func(_ context.Context, driveID string, patch drive.MetadataPatch) (drive.FileMeta, error) {
			if driveID == "drv-op0" {
				close(startedOp0)
				<-releaseOp0
			}
			if driveID == "drv-mv-batch" {
				mu.Lock()
				movedAddParents = append(movedAddParents, patch.AddParents...)
				mu.Unlock()
			}
			return drive.FileMeta{ID: driveID}, nil
		},
	}

	st, blobs, u, _ := setupUploaderHarness(t, md)
	rootID := store.RootNodeID
	if err := st.SetRootDriveID(ctx, "drv-root-id"); err != nil {
		t.Fatalf("SetRootDriveID: %v", err)
	}
	dirA, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-dirA"), DriveName: "DirA",
		MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode dirA: %v", err)
	}
	dirB, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-dirB"), DriveName: "DirB",
		MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode dirB: %v", err)
	}
	_, err = st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-op0"), DriveName: "other.txt",
		MimeType: "text/plain", Size: 4, CanEdit: true, CanDownload: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode other: %v", err)
	}
	mvFile, err := st.UpsertNode(ctx, store.Node{
		ParentID: &dirA.NodeID, DriveID: strPtr("drv-mv-batch"), DriveName: "item.txt",
		MimeType: "text/plain", Size: 4, CanEdit: true, CanDownload: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode mvFile: %v", err)
	}

	// op0 executes first in the batch while op1 waits in the fetched batch slice.
	if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
		OldParentID: rootID, OldName: "other.txt", NewParentID: rootID, NewName: "other-new.txt", NowNano: 1000,
	}); err != nil {
		t.Fatalf("RenameLocal op0: %v", err)
	}
	if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
		OldParentID: dirA.NodeID, OldName: "item.txt", NewParentID: dirB.NodeID, NewName: "item.txt", NowNano: 2000,
	}); err != nil {
		t.Fatalf("RenameLocal op1 A->B: %v", err)
	}

	stepDone := make(chan struct{})
	go func() {
		u.step(ctx)
		close(stepDone)
	}()

	<-startedOp0
	// While op0 is in-flight, user moves item.txt back B->A, coalescing and deleting op1.
	if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
		OldParentID: dirB.NodeID, OldName: "item.txt", NewParentID: dirA.NodeID, NewName: "item.txt", NowNano: 3000,
	}); err != nil {
		close(releaseOp0)
		t.Fatalf("RenameLocal B->A: %v", err)
	}
	close(releaseOp0)
	<-stepDone

	u.step(ctx)
	if ops, _ := st.ListPendingUploadOps(ctx); len(ops) != 0 {
		t.Fatalf("expected all ops settled, got %+v", ops)
	}
	gotMV, err := st.GetNode(ctx, mvFile.NodeID)
	if err != nil || gotMV.ParentID == nil || *gotMV.ParentID != dirA.NodeID {
		t.Fatalf("mvFile parent = (%+v, %v), want dirA %d", gotMV, err, dirA.NodeID)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(movedAddParents) != 0 {
		t.Fatalf("coalesced deleted move op must NEVER execute on Drive, got addParents=%v", movedAddParents)
	}
}

func TestUploader_BatchReloadPicksUpReparentedDstMoveOp(t *testing.T) {
	ctx := context.Background()
	startedOp0 := make(chan struct{})
	releaseOp0 := make(chan struct{})
	var mu sync.Mutex
	var gotAddParents, gotRemoveParents []string

	md := &mockDriveWriter{
		files: make(map[string]drive.FileMeta),
		patchFn: func(_ context.Context, driveID string, patch drive.MetadataPatch) (drive.FileMeta, error) {
			if driveID == "drv-op0-rep" {
				close(startedOp0)
				<-releaseOp0
			}
			if driveID == "drv-dst-rep" {
				mu.Lock()
				gotAddParents = append(gotAddParents, patch.AddParents...)
				gotRemoveParents = append(gotRemoveParents, patch.RemoveParents...)
				mu.Unlock()
			}
			return drive.FileMeta{ID: driveID}, nil
		},
	}

	st, blobs, u, _ := setupUploaderHarness(t, md)
	rootID := store.RootNodeID
	if err := st.SetRootDriveID(ctx, "drv-root-id"); err != nil {
		t.Fatalf("SetRootDriveID: %v", err)
	}
	dirA, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-dirA-rep"), DriveName: "DirA",
		MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode dirA: %v", err)
	}
	_, err = st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-op0-rep"), DriveName: "first.txt",
		MimeType: "text/plain", Size: 4, CanEdit: true, CanDownload: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode op0: %v", err)
	}
	_, err = st.UpsertNode(ctx, store.Node{
		ParentID: &dirA.NodeID, DriveID: strPtr("drv-dst-rep"), DriveName: "doc.txt",
		MimeType: "text/plain", Size: 4, CanEdit: true, CanDownload: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode dst: %v", err)
	}

	// Queue op0 first, then op1 (move doc.txt from DirA to Root).
	if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
		OldParentID: rootID, OldName: "first.txt", NewParentID: rootID, NewName: "first-new.txt", NowNano: 1000,
	}); err != nil {
		t.Fatalf("RenameLocal op0: %v", err)
	}
	if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
		OldParentID: dirA.NodeID, OldName: "doc.txt", NewParentID: rootID, NewName: "doc.txt", NowNano: 2000,
	}); err != nil {
		t.Fatalf("RenameLocal op1 move: %v", err)
	}

	stepDone := make(chan struct{})
	go func() {
		u.step(ctx)
		close(stepDone)
	}()

	<-startedOp0
	// While op0 executes, atomic save (Outcome B) creates temp src and overwrites doc.txt,
	// marking dst trashed and reparenting op1 onto src.NodeID.
	src, err := st.CreateLocalNode(ctx, rootID, ".goutputstream-REP1", false, 3000, false)
	if err != nil {
		close(releaseOp0)
		t.Fatalf("CreateLocalNode src: %v", err)
	}
	if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
		OldParentID: rootID, OldName: ".goutputstream-REP1", NewParentID: rootID, NewName: "doc.txt", NowNano: 3500,
	}); err != nil {
		close(releaseOp0)
		t.Fatalf("RenameLocal Outcome B: %v", err)
	}
	close(releaseOp0)
	<-stepDone

	mu.Lock()
	add := append([]string(nil), gotAddParents...)
	rem := append([]string(nil), gotRemoveParents...)
	mu.Unlock()
	if len(add) != 1 || add[0] != "drv-root-id" || len(rem) != 1 || rem[0] != "drv-dirA-rep" {
		t.Fatalf("reparented dst move op in batch got add=%v remove=%v, want ([drv-root-id] [drv-dirA-rep]) (src=%d)", add, rem, src.NodeID)
	}
}

func TestUploader_OutcomeBCanceledSrcRenameNeverPatchesDstDriveID(t *testing.T) {
	ctx := context.Background()
	startedOp0 := make(chan struct{})
	releaseOp0 := make(chan struct{})
	var mu sync.Mutex
	patchedIDs := make(map[string][]string)

	md := &mockDriveWriter{
		files: make(map[string]drive.FileMeta),
		patchFn: func(_ context.Context, driveID string, patch drive.MetadataPatch) (drive.FileMeta, error) {
			if driveID == "drv-op0-cancel" {
				close(startedOp0)
				<-releaseOp0
			}
			mu.Lock()
			var nm string
			if patch.Name != nil {
				nm = *patch.Name
			}
			patchedIDs[driveID] = append(patchedIDs[driveID], nm)
			mu.Unlock()
			return drive.FileMeta{ID: driveID}, nil
		},
	}

	st, blobs, u, _ := setupUploaderHarness(t, md)
	rootID := store.RootNodeID
	_, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-op0-cancel"), DriveName: "first.txt",
		MimeType: "text/plain", Size: 4, CanEdit: true, CanDownload: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode op0: %v", err)
	}
	src, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-src-cancel"), DriveName: "src.txt",
		MimeType: "text/plain", Size: 4, CanEdit: true, CanDownload: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode src: %v", err)
	}
	if err := blobs.WriteChunk(ctx, src.NodeID, 0, []byte("src1")); err != nil {
		t.Fatalf("WriteChunk src: %v", err)
	}
	_, err = st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-dst-cancel"), DriveName: "dst.txt",
		MimeType: "text/plain", Size: 4, CanEdit: true, CanDownload: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode dst: %v", err)
	}

	// Queue op0 first, then op1 (rename src.txt -> src-renamed.txt).
	if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
		OldParentID: rootID, OldName: "first.txt", NewParentID: rootID, NewName: "first-2.txt", NowNano: 1000,
	}); err != nil {
		t.Fatalf("RenameLocal op0: %v", err)
	}
	if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
		OldParentID: rootID, OldName: "src.txt", NewParentID: rootID, NewName: "src-renamed.txt", NowNano: 2000,
	}); err != nil {
		t.Fatalf("RenameLocal op1 src: %v", err)
	}

	stepDone := make(chan struct{})
	go func() {
		u.step(ctx)
		close(stepDone)
	}()

	<-startedOp0
	// Outcome B: src-renamed.txt overwrites dst.txt, canceling op1 and transferring drv-dst-cancel onto src.NodeID.
	if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
		OldParentID: rootID, OldName: "src-renamed.txt", NewParentID: rootID, NewName: "dst.txt", NowNano: 3000,
	}); err != nil {
		close(releaseOp0)
		t.Fatalf("RenameLocal Outcome B: %v", err)
	}
	close(releaseOp0)
	<-stepDone

	mu.Lock()
	dstPatches := append([]string(nil), patchedIDs["drv-dst-cancel"]...)
	mu.Unlock()
	for _, nm := range dstPatches {
		if nm == "src-renamed.txt" {
			t.Fatalf("canceled src rename corrupted drv-dst-cancel name to %q", nm)
		}
	}

	// Direct TargetDriveID mismatch check on LoadUploadOpWithNode + processRenameOrMoveOp.
	nid := src.NodeID
	mismatchOpID, err := st.EnqueueUploadOp(ctx, store.UploadOp{
		OpType:        store.UploadOpRename,
		NodeID:        &nid,
		TargetDriveID: strPtr("drv-stale-other"),
		PayloadJSON:   `{"name":"stale-name.txt"}`,
	})
	if err != nil {
		t.Fatalf("EnqueueUploadOp mismatch: %v", err)
	}
	loadedOp, loadedNode, opExists, nodeExists, err := st.LoadUploadOpWithNode(ctx, mismatchOpID)
	if err != nil || !opExists || !nodeExists {
		t.Fatalf("LoadUploadOpWithNode = (%+v, %+v, %v, %v, %v)", loadedOp, loadedNode, opExists, nodeExists, err)
	}
	if err := u.processRenameOrMoveOp(ctx, loadedOp, loadedNode, nodeExists, true); err != nil {
		t.Fatalf("processRenameOrMoveOp mismatch = %v, want nil", err)
	}
	mu.Lock()
	dstAfterMismatch := append([]string(nil), patchedIDs["drv-dst-cancel"]...)
	mu.Unlock()
	for _, nm := range dstAfterMismatch {
		if nm == "stale-name.txt" {
			t.Fatalf("TargetDriveID mismatch still patched drv-dst-cancel with %q", nm)
		}
	}
}

func TestUploader_DirOverwriteCheckEmptyWaitsForChildTrashBackoffAndBlockedMove(t *testing.T) {
	ctx := context.Background()

	t.Run("waits_for_backed_off_child_trash_in_same_step", func(t *testing.T) {
		var childTrashAttempt atomic.Int32
		var hasChildrenCalls atomic.Int32
		var dstTrashed atomic.Bool

		md := &mockDriveWriter{
			files: map[string]drive.FileMeta{
				"drv-c1":     {ID: "drv-c1", Name: "c1.txt", Parents: []string{"drv-dstdir"}},
				"drv-dstdir": {ID: "drv-dstdir", Name: "Work", MimeType: drive.MimeTypeFolder, Parents: []string{"root"}},
				"drv-srcdir": {ID: "drv-srcdir", Name: "NewWork", MimeType: drive.MimeTypeFolder, Parents: []string{"root"}},
			},
			patchFn: func(_ context.Context, driveID string, patch drive.MetadataPatch) (drive.FileMeta, error) {
				if driveID == "drv-c1" && patch.Trashed != nil && *patch.Trashed {
					if childTrashAttempt.Add(1) == 1 {
						return drive.FileMeta{}, errors.New("transient 500 deleting child")
					}
				}
				if driveID == "drv-dstdir" && patch.Trashed != nil && *patch.Trashed {
					dstTrashed.Store(true)
				}
				return drive.FileMeta{ID: driveID}, nil
			},
			hasChildrenFn: func(_ context.Context, folderID string) (bool, error) {
				hasChildrenCalls.Add(1)
				if childTrashAttempt.Load() < 2 {
					return true, nil
				}
				return false, nil
			},
		}

		var fakeClock atomic.Int64
		fakeClock.Store(time.Now().Add(time.Second).UnixNano())
		st, blobs, u, _ := setupUploaderHarness(t, md, func(o *UploaderOptions) {
			o.BaseBackoff = 10 * time.Millisecond
			o.MaxBackoff = 10 * time.Millisecond
			o.Now = func() time.Time { return time.Unix(0, fakeClock.Load()) }
		})
		rootID := store.RootNodeID
		if err := st.SetRootDriveID(ctx, "root"); err != nil {
			t.Fatalf("SetRootDriveID: %v", err)
		}
		dstDir, _ := st.UpsertNode(ctx, store.Node{
			ParentID: &rootID, DriveID: strPtr("drv-dstdir"), DriveName: "Work",
			MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanTrash: true,
		})
		c1, _ := st.UpsertNode(ctx, store.Node{
			ParentID: &dstDir.NodeID, DriveID: strPtr("drv-c1"), DriveName: "c1.txt",
			MimeType: "text/plain", Size: 4, CanEdit: true, CanDownload: true, CanTrash: true,
		})
		_, _ = st.UpsertNode(ctx, store.Node{
			ParentID: &rootID, DriveID: strPtr("drv-srcdir"), DriveName: "NewWork",
			MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanTrash: true,
		})

		if _, err := blobs.TrashOrDeleteLocalChild(ctx, dstDir.NodeID, "c1.txt", false); err != nil {
			t.Fatalf("TrashOrDeleteLocalChild c1: %v", err)
		}
		if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
			OldParentID: rootID, OldName: "NewWork", NewParentID: rootID, NewName: "Work", NowNano: 1000,
		}); err != nil {
			t.Fatalf("RenameLocal overwrite dir: %v", err)
		}

		// Step 1: c1 trash fails transiently; CheckEmpty MUST wait instead of calling HasNonTrashedChildren and resurrecting c1.
		u.step(ctx)
		if hasChildrenCalls.Load() != 0 {
			t.Fatalf("HasNonTrashedChildren called %d times while child trash pending", hasChildrenCalls.Load())
		}
		if gotC1, _ := st.GetNode(ctx, c1.NodeID); !gotC1.Trashed {
			t.Fatalf("c1 resurrected while trash pending: %+v", gotC1)
		}

		fakeClock.Add(int64(time.Second))
		u.step(ctx)
		if !dstTrashed.Load() {
			t.Fatal("expected dstDir cleanly trashed once child trash succeeded")
		}
		if ops, _ := st.ListPendingUploadOps(ctx); len(ops) != 0 {
			t.Fatalf("expected queue drained cleanly, got %+v", ops)
		}
	})

	t.Run("waits_for_blocked_child_move_to_uncreated_local_folder", func(t *testing.T) {
		var moveDone atomic.Bool
		var hasChildrenCalls atomic.Int32
		var dstTrashed atomic.Bool
		var mu sync.Mutex
		localCreated := false

		md := &mockDriveWriter{
			files: make(map[string]drive.FileMeta),
			genIDFn: func(_ context.Context) (string, error) {
				return "drv-local-dst", nil
			},
			createDirFn: func(_ context.Context, _ string, name string, mtime int64, pregenID string) (drive.FileMeta, error) {
				mu.Lock()
				localCreated = true
				mu.Unlock()
				return drive.FileMeta{ID: pregenID, Name: name, MimeType: drive.MimeTypeFolder, ModifiedTimeUnixNano: mtime}, nil
			},
			patchFn: func(_ context.Context, driveID string, patch drive.MetadataPatch) (drive.FileMeta, error) {
				if driveID == "drv-c2" && len(patch.RemoveParents) > 0 {
					moveDone.Store(true)
				}
				if driveID == "drv-dstdir2" && patch.Trashed != nil && *patch.Trashed {
					dstTrashed.Store(true)
				}
				return drive.FileMeta{ID: driveID}, nil
			},
			hasChildrenFn: func(_ context.Context, _ string) (bool, error) {
				hasChildrenCalls.Add(1)
				return !moveDone.Load(), nil
			},
		}

		st, blobs, u, _ := setupUploaderHarness(t, md)
		rootID := store.RootNodeID
		if err := st.SetRootDriveID(ctx, "root"); err != nil {
			t.Fatalf("SetRootDriveID: %v", err)
		}
		dstDir, _ := st.UpsertNode(ctx, store.Node{
			ParentID: &rootID, DriveID: strPtr("drv-dstdir2"), DriveName: "Work2",
			MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanTrash: true,
		})
		c2, _ := st.UpsertNode(ctx, store.Node{
			ParentID: &dstDir.NodeID, DriveID: strPtr("drv-c2"), DriveName: "c2.txt",
			MimeType: "text/plain", Size: 4, CanEdit: true, CanDownload: true, CanTrash: true,
		})
		_, _ = st.UpsertNode(ctx, store.Node{
			ParentID: &rootID, DriveID: strPtr("drv-srcdir2"), DriveName: "NewWork2",
			MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanTrash: true,
		})
		// Create LocalTarget WITHOUT queuing UploadOpCreate yet so move c2 -> LocalTarget stays blocked in batch 1.
		localTarget, err := st.CreateLocalNode(ctx, rootID, "LocalTarget", true, 1000, false)
		if err != nil {
			t.Fatalf("CreateLocalNode LocalTarget: %v", err)
		}
		if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
			OldParentID: dstDir.NodeID, OldName: "c2.txt", NewParentID: localTarget.NodeID, NewName: "c2.txt", NowNano: 2000,
		}); err != nil {
			t.Fatalf("RenameLocal move c2->LocalTarget: %v", err)
		}
		if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
			OldParentID: rootID, OldName: "NewWork2", NewParentID: rootID, NewName: "Work2", NowNano: 3000,
		}); err != nil {
			t.Fatalf("RenameLocal overwrite dir2: %v", err)
		}

		u.step(ctx)
		if hasChildrenCalls.Load() != 0 {
			t.Fatalf("HasNonTrashedChildren ran prematurely (%d calls) while child move blocked on LocalTarget", hasChildrenCalls.Load())
		}

		// Now queue LocalTarget creation so parent gets created, child moves out, and CheckEmpty runs cleanly.
		ltID := localTarget.NodeID
		if _, err := st.EnqueueUploadOp(ctx, store.UploadOp{
			OpType:       store.UploadOpCreate,
			NodeID:       &ltID,
			OpGeneration: localTarget.Generation,
			PayloadJSON:  "{}",
		}); err != nil {
			t.Fatalf("EnqueueUploadOp LocalTarget: %v", err)
		}
		for range 4 {
			u.step(ctx)
		}
		mu.Lock()
		created := localCreated
		mu.Unlock()
		if !created || !moveDone.Load() || !dstTrashed.Load() {
			t.Fatalf("created=%v moveDone=%v dstTrashed=%v, want all true", created, moveDone.Load(), dstTrashed.Load())
		}
		if gotC2, _ := st.GetNode(ctx, c2.NodeID); gotC2.ParentID == nil || *gotC2.ParentID != localTarget.NodeID || gotC2.Trashed {
			t.Fatalf("c2 after move & dir overwrite = (%+v), want under LocalTarget untrashed", gotC2)
		}
	})

	t.Run("waits_for_coalesced_child_move_with_higher_op_id", func(t *testing.T) {
		var moveDone atomic.Bool
		var hasChildrenCalls atomic.Int32
		var dstTrashed atomic.Bool

		md := &mockDriveWriter{
			files: map[string]drive.FileMeta{
				"drv-c3":      {ID: "drv-c3", Name: "c3.txt", Parents: []string{"drv-dstdir3"}},
				"drv-dstdir3": {ID: "drv-dstdir3", Name: "Work3", MimeType: drive.MimeTypeFolder, Parents: []string{"root"}},
				"drv-srcdir3": {ID: "drv-srcdir3", Name: "NewWork3", MimeType: drive.MimeTypeFolder, Parents: []string{"root"}},
				"drv-dirA3":   {ID: "drv-dirA3", Name: "DirA3", MimeType: drive.MimeTypeFolder, Parents: []string{"root"}},
				"drv-dirB3":   {ID: "drv-dirB3", Name: "DirB3", MimeType: drive.MimeTypeFolder, Parents: []string{"root"}},
			},
			patchFn: func(_ context.Context, driveID string, patch drive.MetadataPatch) (drive.FileMeta, error) {
				if driveID == "drv-c3" && len(patch.RemoveParents) > 0 {
					moveDone.Store(true)
				}
				if driveID == "drv-dstdir3" && patch.Trashed != nil && *patch.Trashed {
					dstTrashed.Store(true)
				}
				return drive.FileMeta{ID: driveID}, nil
			},
			hasChildrenFn: func(_ context.Context, _ string) (bool, error) {
				hasChildrenCalls.Add(1)
				return !moveDone.Load(), nil
			},
		}

		var fakeClock atomic.Int64
		fakeClock.Store(time.Now().Add(time.Second).UnixNano())
		st, blobs, u, _ := setupUploaderHarness(t, md, func(o *UploaderOptions) {
			o.BaseBackoff = 10 * time.Millisecond
			o.MaxBackoff = 10 * time.Millisecond
			o.Now = func() time.Time { return time.Unix(0, fakeClock.Load()) }
		})
		rootID := store.RootNodeID
		if err := st.SetRootDriveID(ctx, "root"); err != nil {
			t.Fatalf("SetRootDriveID: %v", err)
		}
		dstDir, _ := st.UpsertNode(ctx, store.Node{
			ParentID: &rootID, DriveID: strPtr("drv-dstdir3"), DriveName: "Work3",
			MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanTrash: true,
		})
		c3, _ := st.UpsertNode(ctx, store.Node{
			ParentID: &dstDir.NodeID, DriveID: strPtr("drv-c3"), DriveName: "c3.txt",
			MimeType: "text/plain", Size: 4, CanEdit: true, CanDownload: true, CanTrash: true,
		})
		_, _ = st.UpsertNode(ctx, store.Node{
			ParentID: &rootID, DriveID: strPtr("drv-srcdir3"), DriveName: "NewWork3",
			MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanTrash: true,
		})
		dirA, _ := st.UpsertNode(ctx, store.Node{
			ParentID: &rootID, DriveID: strPtr("drv-dirA3"), DriveName: "DirA3",
			MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanTrash: true,
		})
		dirB, _ := st.UpsertNode(ctx, store.Node{
			ParentID: &rootID, DriveID: strPtr("drv-dirB3"), DriveName: "DirB3",
			MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanTrash: true,
		})

		// 1) Move c3 dstDir -> dirA; 2) Overwrite dstDir (CheckEmpty op2); 3) Move c3 dirA -> dirB (coalesces op1 -> op3 with op_id > op2).
		if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
			OldParentID: dstDir.NodeID, OldName: "c3.txt", NewParentID: dirA.NodeID, NewName: "c3.txt", NowNano: 1000,
		}); err != nil {
			t.Fatalf("RenameLocal c3 dst->A: %v", err)
		}
		if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
			OldParentID: rootID, OldName: "NewWork3", NewParentID: rootID, NewName: "Work3", NowNano: 2000,
		}); err != nil {
			t.Fatalf("RenameLocal overwrite dir3: %v", err)
		}
		if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
			OldParentID: dirA.NodeID, OldName: "c3.txt", NewParentID: dirB.NodeID, NewName: "c3.txt", NowNano: 3000,
		}); err != nil {
			t.Fatalf("RenameLocal c3 A->B (coalesced): %v", err)
		}

		// Step 1: CheckEmpty MUST wait instead of checking HasNonTrashedChildren before op3 executes.
		u.step(ctx)
		if hasChildrenCalls.Load() != 0 {
			t.Fatalf("HasNonTrashedChildren called %d times before coalesced child move op3 completed", hasChildrenCalls.Load())
		}
		if !moveDone.Load() {
			t.Fatal("expected coalesced move op3 to execute during step 1")
		}
		if gotC3, _ := st.GetNode(ctx, c3.NodeID); gotC3.ParentID == nil || *gotC3.ParentID != dirB.NodeID || gotC3.Trashed {
			t.Fatalf("c3 after step 1 = %+v, want under DirB3 untrashed", gotC3)
		}

		fakeClock.Add(int64(time.Second))
		u.step(ctx)
		if !dstTrashed.Load() {
			t.Fatal("expected dstDir cleanly trashed once coalesced child move completed")
		}
		if ops, _ := st.ListPendingUploadOps(ctx); len(ops) != 0 {
			t.Fatalf("expected empty queue, got %+v", ops)
		}
	})

	t.Run("waits_for_higher_op_id_detached_trash_after_moved_child_unlinked", func(t *testing.T) {
		var childTrashed atomic.Bool
		var hasChildrenCalls atomic.Int32
		var dstTrashed atomic.Bool

		md := &mockDriveWriter{
			files: map[string]drive.FileMeta{
				"drv-c4":      {ID: "drv-c4", Name: "c4.txt", Parents: []string{"drv-dstdir4"}},
				"drv-dstdir4": {ID: "drv-dstdir4", Name: "Work4", MimeType: drive.MimeTypeFolder, Parents: []string{"root"}},
				"drv-srcdir4": {ID: "drv-srcdir4", Name: "NewWork4", MimeType: drive.MimeTypeFolder, Parents: []string{"root"}},
				"drv-other4":  {ID: "drv-other4", Name: "Other4", MimeType: drive.MimeTypeFolder, Parents: []string{"root"}},
			},
			patchFn: func(_ context.Context, driveID string, patch drive.MetadataPatch) (drive.FileMeta, error) {
				if driveID == "drv-c4" && patch.Trashed != nil && *patch.Trashed {
					childTrashed.Store(true)
				}
				if driveID == "drv-dstdir4" && patch.Trashed != nil && *patch.Trashed {
					dstTrashed.Store(true)
				}
				return drive.FileMeta{ID: driveID}, nil
			},
			hasChildrenFn: func(_ context.Context, _ string) (bool, error) {
				hasChildrenCalls.Add(1)
				return !childTrashed.Load(), nil
			},
		}

		var fakeClock atomic.Int64
		st, blobs, u, _ := setupUploaderHarness(t, md, func(o *UploaderOptions) {
			o.BaseBackoff = 25 * time.Millisecond
			o.MaxBackoff = 25 * time.Millisecond
			o.Now = func() time.Time { return time.Unix(0, fakeClock.Load()) }
		})
		rootID := store.RootNodeID
		if err := st.SetRootDriveID(ctx, "root"); err != nil {
			t.Fatalf("SetRootDriveID: %v", err)
		}
		dstDir, _ := st.UpsertNode(ctx, store.Node{
			ParentID: &rootID, DriveID: strPtr("drv-dstdir4"), DriveName: "Work4",
			MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanTrash: true,
		})
		_, _ = st.UpsertNode(ctx, store.Node{
			ParentID: &dstDir.NodeID, DriveID: strPtr("drv-c4"), DriveName: "c4.txt",
			MimeType: "text/plain", Size: 4, CanEdit: true, CanDownload: true, CanTrash: true,
		})
		_, _ = st.UpsertNode(ctx, store.Node{
			ParentID: &rootID, DriveID: strPtr("drv-srcdir4"), DriveName: "NewWork4",
			MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanTrash: true,
		})
		otherDir, _ := st.UpsertNode(ctx, store.Node{
			ParentID: &rootID, DriveID: strPtr("drv-other4"), DriveName: "Other4",
			MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanTrash: true,
		})

		// 1) Move c4 dstDir -> otherDir (op1); 2) Overwrite dstDir (CheckEmpty op2); 3) Unlink c4 (deletes op1, queues detached trash op3 with op_id > op2).
		if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
			OldParentID: dstDir.NodeID, OldName: "c4.txt", NewParentID: otherDir.NodeID, NewName: "c4.txt", NowNano: 1000,
		}); err != nil {
			t.Fatalf("RenameLocal c4 dst->other: %v", err)
		}
		if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
			OldParentID: rootID, OldName: "NewWork4", NewParentID: rootID, NewName: "Work4", NowNano: 2000,
		}); err != nil {
			t.Fatalf("RenameLocal overwrite dir4: %v", err)
		}
		if _, err := blobs.TrashOrDeleteLocalChild(ctx, otherDir.NodeID, "c4.txt", false); err != nil {
			t.Fatalf("TrashOrDeleteLocalChild c4: %v", err)
		}
		fakeClock.Store(time.Now().Add(time.Second).UnixNano())

		// Step 1: CheckEmpty MUST defer cleanly without error pollution or premature HasNonTrashedChildren, while detached trash op3 runs.
		u.step(ctx)
		if hasChildrenCalls.Load() != 0 {
			t.Fatalf("HasNonTrashedChildren called %d times before higher-op_id detached trash op3 ran", hasChildrenCalls.Load())
		}
		if !childTrashed.Load() {
			t.Fatal("expected detached trash op3 for c4 to run during step 1")
		}
		if lastErr := u.Status(ctx).LastError; lastErr != "" {
			t.Fatalf("expected empty LastError on non-error defer, got %q", lastErr)
		}
		opsMid, _ := st.ListPendingUploadOps(ctx)
		if len(opsMid) != 1 || opsMid[0].OpType != store.UploadOpTrash || opsMid[0].Attempts != 0 || opsMid[0].LastError != "" {
			t.Fatalf("expected single clean deferred CheckEmpty op (Attempts=0, LastError=''), got %+v", opsMid)
		}

		fakeClock.Add(int64(time.Second))
		u.step(ctx)
		if !dstTrashed.Load() {
			t.Fatal("expected dstDir cleanly trashed once higher-op_id detached trash op3 finished")
		}
		if opsEnd, _ := st.ListPendingUploadOps(ctx); len(opsEnd) != 0 {
			t.Fatalf("expected empty queue, got %+v", opsEnd)
		}
	})
}

func TestUploader_MidDispatchRenameToIgnoredTempNeverUploadsTempFile(t *testing.T) {
	ctx := context.Background()
	startedOp0 := make(chan struct{})
	releaseOp0 := make(chan struct{})
	var mu sync.Mutex
	var createdNames []string

	md := &mockDriveWriter{
		files: make(map[string]drive.FileMeta),
		patchFn: func(_ context.Context, driveID string, _ drive.MetadataPatch) (drive.FileMeta, error) {
			if driveID == "drv-op0-tmp" {
				close(startedOp0)
				<-releaseOp0
			}
			return drive.FileMeta{ID: driveID}, nil
		},
		createFn: func(_ context.Context, req drive.ResumableUploadRequest) (drive.FileMeta, error) {
			mu.Lock()
			createdNames = append(createdNames, req.Name)
			mu.Unlock()
			return drive.FileMeta{ID: "drv-stray-temp", Name: req.Name, Size: req.Size}, nil
		},
	}

	st, blobs, u, _ := setupUploaderHarness(t, md)
	rootID := store.RootNodeID
	if err := st.SetRootDriveID(ctx, "root"); err != nil {
		t.Fatalf("SetRootDriveID: %v", err)
	}
	_, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-op0-tmp"), DriveName: "first.txt",
		MimeType: "text/plain", Size: 4, CanEdit: true, CanDownload: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode op0: %v", err)
	}
	if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
		OldParentID: rootID, OldName: "first.txt", NewParentID: rootID, NewName: "first-2.txt", NowNano: 1000,
	}); err != nil {
		t.Fatalf("RenameLocal op0: %v", err)
	}

	localFile, err := st.CreateLocalNode(ctx, rootID, "local.txt", false, 1000, false)
	if err != nil {
		t.Fatalf("CreateLocalNode local.txt: %v", err)
	}
	if err := blobs.CreateEmptyDirtyBlob(ctx, localFile.NodeID); err != nil {
		t.Fatalf("CreateEmptyDirtyBlob local.txt: %v", err)
	}
	if _, _, err := blobs.WriteLocalAt(ctx, localFile.NodeID, []byte("draft"), 0, 2000); err != nil {
		t.Fatalf("WriteLocalAt local.txt: %v", err)
	}
	createOpID, err := st.EnqueueOrCoalesceContentUpload(ctx, localFile.NodeID, 0)
	if err != nil {
		t.Fatalf("EnqueueOrCoalesceContentUpload: %v", err)
	}
	preRename, err := st.GetNode(ctx, localFile.NodeID)
	if err != nil {
		t.Fatalf("GetNode preRename: %v", err)
	}

	stepDone := make(chan struct{})
	go func() {
		u.step(ctx)
		close(stepDone)
	}()

	<-startedOp0
	if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
		OldParentID: rootID, OldName: "local.txt", NewParentID: rootID, NewName: "local.txt~", NowNano: 3000,
	}); err != nil {
		close(releaseOp0)
		t.Fatalf("RenameLocal local.txt -> local.txt~: %v", err)
	}
	close(releaseOp0)
	<-stepDone

	mu.Lock()
	names := append([]string(nil), createdNames...)
	mu.Unlock()
	if len(names) != 0 {
		t.Fatalf("expected 0 CreateFile uploads after rename to ignored temp, got %v", names)
	}
	gotLocal, err := st.GetNode(ctx, localFile.NodeID)
	if err != nil || gotLocal.DriveID != nil || gotLocal.Generation != preRename.Generation+1 {
		t.Fatalf("ignored temp node after rename = (%+v, %v), want nil drive_id and gen=%d", gotLocal, err, preRename.Generation+1)
	}

	// If an upload had already started concurrently before rename to local.txt~, stale generation causes ApplyUploadCreateResult to supersede & trash stray ID.
	superseded, err := st.ApplyUploadCreateResult(ctx, localFile.NodeID, createOpID, preRename.Generation, "drv-stray-race", "r1", "m1", "", 5, 2000, 5, 2000, false)
	if err != nil || !superseded {
		t.Fatalf("ApplyUploadCreateResult after local->ignored rename = (superseded=%v, err=%v), want true,nil", superseded, err)
	}
	opsAfterCreate, err := st.ListPendingUploadOps(ctx)
	if err != nil {
		t.Fatalf("ListPendingUploadOps: %v", err)
	}
	if len(opsAfterCreate) != 1 || opsAfterCreate[0].OpType != store.UploadOpTrash ||
		opsAfterCreate[0].TargetDriveID == nil || *opsAfterCreate[0].TargetDriveID != "drv-stray-race" {
		t.Fatalf("expected only detached trash op for drv-stray-race after ignored-temp create supersede, got %+v", opsAfterCreate)
	}
}

func TestUploader_RetriedRenameOrMoveBlocksNewerSameNodeRenameOrMove(t *testing.T) {
	ctx := context.Background()
	startedOp1 := make(chan struct{})
	releaseOp1 := make(chan struct{})
	var attempt1 atomic.Int32
	var mu sync.Mutex
	var patchOrder []string

	md := &mockDriveWriter{
		files: map[string]drive.FileMeta{
			"drv-mv-order": {ID: "drv-mv-order", Name: "a.txt", Parents: []string{"drv-dirA"}},
			"drv-dirA":     {ID: "drv-dirA", Name: "DirA", MimeType: drive.MimeTypeFolder, Parents: []string{"root"}},
			"drv-dirB":     {ID: "drv-dirB", Name: "DirB", MimeType: drive.MimeTypeFolder, Parents: []string{"root"}},
			"drv-dirC":     {ID: "drv-dirC", Name: "DirC", MimeType: drive.MimeTypeFolder, Parents: []string{"root"}},
		},
		patchFn: func(_ context.Context, driveID string, patch drive.MetadataPatch) (drive.FileMeta, error) {
			if driveID != "drv-mv-order" {
				return drive.FileMeta{ID: driveID}, nil
			}
			targetName := ""
			if patch.Name != nil {
				targetName = *patch.Name
			}
			if targetName == "b.txt" && attempt1.Add(1) == 1 {
				close(startedOp1)
				<-releaseOp1
				return drive.FileMeta{}, errors.New("transient 503 during op1")
			}
			mu.Lock()
			patchOrder = append(patchOrder, targetName)
			mu.Unlock()
			return drive.FileMeta{ID: driveID, Name: targetName, Parents: patch.AddParents}, nil
		},
	}

	var fakeClock atomic.Int64
	baseTime := time.Date(2026, 12, 16, 1, 0, 0, 0, time.UTC)
	fakeClock.Store(baseTime.UnixNano())
	st, blobs, u, _ := setupUploaderHarness(t, md, func(o *UploaderOptions) {
		o.BaseBackoff = 50 * time.Millisecond
		o.MaxBackoff = 50 * time.Millisecond
		o.Now = func() time.Time { return time.Unix(0, fakeClock.Load()) }
	})
	rootID := store.RootNodeID
	if err := st.SetRootDriveID(ctx, "root"); err != nil {
		t.Fatalf("SetRootDriveID: %v", err)
	}
	dirA, _ := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-dirA"), DriveName: "DirA",
		MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanTrash: true,
	})
	dirB, _ := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-dirB"), DriveName: "DirB",
		MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanTrash: true,
	})
	dirC, _ := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: strPtr("drv-dirC"), DriveName: "DirC",
		MimeType: drive.MimeTypeFolder, IsDir: true, CanEdit: true, CanTrash: true,
	})
	_, _ = st.UpsertNode(ctx, store.Node{
		ParentID: &dirA.NodeID, DriveID: strPtr("drv-mv-order"), DriveName: "a.txt",
		MimeType: "text/plain", Size: 4, CanEdit: true, CanDownload: true, CanTrash: true,
	})

	// Queue op1 (DirA/a.txt -> DirB/b.txt).
	if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
		OldParentID: dirA.NodeID, OldName: "a.txt", NewParentID: dirB.NodeID, NewName: "b.txt", NowNano: 1000,
	}); err != nil {
		t.Fatalf("RenameLocal op1: %v", err)
	}

	step1Done := make(chan struct{})
	go func() {
		u.step(ctx)
		close(step1Done)
	}()

	// While op1 is in-flight, queue op2 (DirB/b.txt -> DirC/c.txt).
	<-startedOp1
	if _, err := blobs.RenameLocal(ctx, store.RenameLocalRequest{
		OldParentID: dirB.NodeID, OldName: "b.txt", NewParentID: dirC.NodeID, NewName: "c.txt", NowNano: 2000,
	}); err != nil {
		close(releaseOp1)
		t.Fatalf("RenameLocal op2: %v", err)
	}
	close(releaseOp1)
	<-step1Done

	// While op1 is backed off (+50ms), NextUploadRetryAt must report op1's retry time (not ready op2), and stepping MUST NOT run op2 ahead of op1.
	wantRetryAt := baseTime.Add(50 * time.Millisecond).UnixNano()
	nextAt, hasNext, nextErr := st.NextUploadRetryAt(ctx)
	if nextErr != nil || !hasNext || nextAt != wantRetryAt {
		t.Fatalf("NextUploadRetryAt while op1 backed off = (%d, %v, %v), want (%d, true, nil)", nextAt, hasNext, nextErr, wantRetryAt)
	}
	fakeClock.Add(int64(10 * time.Millisecond))
	u.step(ctx)
	mu.Lock()
	midOrder := append([]string(nil), patchOrder...)
	mu.Unlock()
	if len(midOrder) != 0 {
		t.Fatalf("op2 executed ahead of backed-off op1: got patch order %v", midOrder)
	}

	// Once backoff expires, step runs op1 first, then next step runs op2, preserving exact order [b.txt, c.txt].
	fakeClock.Add(int64(100 * time.Millisecond))
	u.step(ctx)
	u.step(ctx)

	mu.Lock()
	finalOrder := append([]string(nil), patchOrder...)
	mu.Unlock()
	if len(finalOrder) != 2 || finalOrder[0] != "b.txt" || finalOrder[1] != "c.txt" {
		t.Fatalf("final patch order = %v, want [b.txt c.txt]", finalOrder)
	}
	if ops, _ := st.ListPendingUploadOps(ctx); len(ops) != 0 {
		t.Fatalf("expected drained queue, got %+v", ops)
	}
}

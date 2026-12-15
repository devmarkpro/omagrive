package fs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofusefs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"

	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

type recordingMoveObserver struct {
	mu    sync.Mutex
	calls []moveCall
}

type moveCall struct {
	nodeID               int64
	wasEffectivelyPinned bool
}

func (o *recordingMoveObserver) OnNodeMoved(_ context.Context, nodeID int64, wasEffectivelyPinned bool) error {
	o.mu.Lock()
	o.calls = append(o.calls, moveCall{nodeID: nodeID, wasEffectivelyPinned: wasEffectivelyPinned})
	o.mu.Unlock()
	return nil
}

func (o *recordingMoveObserver) snapshot() []moveCall {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]moveCall, len(o.calls))
	copy(out, o.calls)
	return out
}

func newAttachedRootNode(state *mountState) *DriveNode {
	root := newDriveNode(store.RootNodeID, state)
	_ = gofusefs.NewNodeFS(root, &gofusefs.Options{})
	return root
}

func setupRenameTrashHarness(
	t *testing.T, reattachWindow, uploadDebounce time.Duration,
) (*store.Store, *store.BlobStore, *mountState, *atomicUploadNotifier, *stubWriteHydrator, *recordingMoveObserver) {
	t.Helper()
	dir := t.TempDir()
	st, stErr := store.Open(filepath.Join(dir, "index.db"))
	if stErr == nil {
		t.Cleanup(func() { _ = st.Close() })
	}
	blobs, blobErr := store.NewBlobStore(filepath.Join(dir, "blobs"), st)
	if stErr != nil || blobErr != nil {
		t.Fatalf("storage setup failed: store=%v blobs=%v", stErr, blobErr)
	}
	notif := &atomicUploadNotifier{ch: make(chan struct{}, 16)}
	hyd := &stubWriteHydrator{}
	moveObs := &recordingMoveObserver{}
	ms, err := newMountState(MountOptions{
		Store:          st,
		Blobs:          blobs,
		Hydrator:       hyd,
		UploadNotifier: notif,
		MoveObserver:   moveObs,
		TrashDir:       filepath.Join(dir, "trash"),
		ReattachWindow: reattachWindow,
		UploadDebounce: uploadDebounce,
	}, nil)
	if err != nil {
		t.Fatalf("newMountState: %v", err)
	}
	t.Cleanup(ms.stop)
	return st, blobs, ms, notif, hyd, moveObs
}

func createAndWriteLocalFile(
	t *testing.T, ctx context.Context, parent *DriveNode, name string, data []byte,
) (*DriveNode, gofusefs.FileHandle, int64) {
	t.Helper()
	var out fuse.EntryOut
	in, fh, _, errno := parent.Create(ctx, name, syscall.O_RDWR|syscall.O_CREAT, 0o600, &out)
	if errno != 0 || in == nil {
		t.Fatalf("Create(%s) = (%v, %v)", name, in, errno)
	}
	dn, ok := in.Operations().(*DriveNode)
	if !ok {
		t.Fatalf("Create(%s) ops = %T, want *DriveNode", name, in.Operations())
	}
	if len(data) > 0 {
		if n, wErrno := dn.Write(ctx, fh, data, 0); wErrno != 0 || int(n) != len(data) {
			t.Fatalf("Write(%s) = (%d, %v)", name, n, wErrno)
		}
	}
	return dn, fh, dn.nodeID
}

func TestINV_FUSE_04_QSaveFileBeforeAndAfterDebouncedCreate(t *testing.T) {
	ctx := context.Background()

	// Case A: debounced create still pending before Rename over dst.
	t.Run("before_debounced_create", func(t *testing.T) {
		st, _, state, notif, _, _ := setupRenameTrashHarness(t, 0, time.Minute)
		dst := insertCleanWritableDriveFile(t, st, "report.txt", "drv-dst-a", 4, 1000)
		root := newAttachedRootNode(state)

		dn, fh, srcID := createAndWriteLocalFile(t, ctx, root, "report.txt.aB3cD4", []byte("qsave-new"))
		if errno := dn.Release(ctx, fh); errno != 0 {
			t.Fatalf("Release temp: %v", errno)
		}
		notifBefore := notif.count.Load()
		if errno := root.Rename(ctx, "report.txt.aB3cD4", root, "report.txt", 0); errno != 0 {
			t.Fatalf("Rename QSaveFile temp: %v", errno)
		}
		if notif.count.Load() <= notifBefore {
			t.Fatal("expected immediate uploader notification after QSaveFile rename")
		}

		surv, err := st.GetNode(ctx, srcID)
		if err != nil || surv.DriveID == nil || *surv.DriveID != "drv-dst-a" || !surv.Dirty {
			t.Fatalf("surviving node = (%+v, %v), want drive_id=drv-dst-a dirty=true", surv, err)
		}
		oldDst, err := st.GetNode(ctx, dst.NodeID)
		if err != nil || !oldDst.Trashed || oldDst.DriveID != nil {
			t.Fatalf("retired dst = (%+v, %v), want trashed and drive_id cleared", oldDst, err)
		}
		ops, err := st.ListPendingUploadOps(ctx)
		if err != nil {
			t.Fatalf("ListPendingUploadOps: %v", err)
		}
		if len(ops) != 1 || ops[0].OpType != store.UploadOpUpdate || ops[0].NodeID == nil || *ops[0].NodeID != srcID {
			t.Fatalf("ops = %+v, want single immediate UploadOpUpdate on %d", ops, srcID)
		}
		if ops[0].RetryAfter > time.Now().Add(time.Second).UnixNano() {
			t.Fatalf("expected immediate retry_after for closed-temp QSaveFile rename, got %d", ops[0].RetryAfter)
		}
	})

	// Case B: debounced create already finished remotely so temp had its own stray Drive ID before Rename.
	t.Run("after_debounced_create", func(t *testing.T) {
		st, _, state, _, _, _ := setupRenameTrashHarness(t, 0, -1)
		_ = insertCleanWritableDriveFile(t, st, "note.txt", "drv-note-dst", 4, 1000)
		root := newAttachedRootNode(state)

		dn, fh, srcID := createAndWriteLocalFile(t, ctx, root, "note.txt.xY9z12", []byte("v2"))
		if errno := dn.Release(ctx, fh); errno != 0 {
			t.Fatalf("Release temp: %v", errno)
		}
		// Simulate debounced create having completed remotely via ApplyUploadCreateResult before QSaveFile renamed temp -> note.txt.
		opsCreate, err := st.ListPendingUploadOps(ctx)
		if err != nil || len(opsCreate) != 1 {
			t.Fatalf("expected 1 pending create op before ApplyUploadCreateResult, got (%+v, %v)", opsCreate, err)
		}
		preNode, err := st.GetNode(ctx, srcID)
		if err != nil {
			t.Fatalf("GetNode src: %v", err)
		}
		if _, err := st.ApplyUploadCreateResult(
			ctx, srcID, opsCreate[0].OpID, opsCreate[0].OpGeneration,
			"drv-stray-tmp", "rev-stray", "md5-stray", "", 2, 1000, 2, preNode.MTime, false,
		); err != nil {
			t.Fatalf("ApplyUploadCreateResult: %v", err)
		}

		if errno := root.Rename(ctx, "note.txt.xY9z12", root, "note.txt", 0); errno != 0 {
			t.Fatalf("Rename QSaveFile after create: %v", errno)
		}
		surv, err := st.GetNode(ctx, srcID)
		if err != nil || surv.DriveID == nil || *surv.DriveID != "drv-note-dst" || !surv.Dirty {
			t.Fatalf("surviving node = (%+v, %v), want drv-note-dst", surv, err)
		}
		ops, err := st.ListPendingUploadOps(ctx)
		if err != nil {
			t.Fatalf("ListPendingUploadOps: %v", err)
		}
		var sawUpdate, sawDetachedTrash bool
		for _, op := range ops {
			if op.OpType == store.UploadOpUpdate && op.NodeID != nil && *op.NodeID == srcID {
				sawUpdate = true
			}
			if op.OpType == store.UploadOpTrash && op.NodeID == nil && op.TargetDriveID != nil && *op.TargetDriveID == "drv-stray-tmp" {
				sawDetachedTrash = true
			}
		}
		if !sawUpdate || !sawDetachedTrash {
			t.Fatalf("ops = %+v, want update on %d and detached trash of drv-stray-tmp", ops, srcID)
		}
	})
}

func TestINV_FUSE_04_VimRenameAwayReattachUnlinkExpiryAndRollback(t *testing.T) {
	ctx := context.Background()

	t.Run("happy_path_preserves_drive_id_and_pin_and_ignored_backup_unlink_no_trash", func(t *testing.T) {
		st, blobs, state, _, _, _ := setupRenameTrashHarness(t, 10*time.Second, -1)
		rootID := store.RootNodeID
		orig, err := st.UpsertNode(ctx, store.Node{
			ParentID: &rootID, DriveID: ptrString("drv-vim-1"), DriveName: "code.go",
			MimeType: "text/plain", Size: 5, MTime: 1000, CanEdit: true, CanDownload: true, CanTrash: true,
			DirectPin: true, BaseRevisionID: "rev-v1", BaseMD5: "md5-v1", WebViewLink: "https://example.com/v1",
		})
		if err != nil {
			t.Fatalf("UpsertNode orig: %v", err)
		}
		if err := blobs.WriteChunk(ctx, orig.NodeID, 0, []byte("old-1")); err != nil {
			t.Fatalf("WriteChunk orig: %v", err)
		}
		root := newAttachedRootNode(state)

		if errno := root.Rename(ctx, "code.go", root, "code.go~", 0); errno != 0 {
			t.Fatalf("Rename code.go -> code.go~: %v", errno)
		}
		backupNode, bErr := st.GetNode(ctx, orig.NodeID)
		if bErr != nil || backupNode.DriveID != nil || backupNode.DirectPin {
			t.Fatalf("backup node after rename-away = (%+v, %v), want local-only", backupNode, bErr)
		}

		newDN, newFH, newID := createAndWriteLocalFile(t, ctx, root, "code.go", []byte("package p\n"))
		if newID == orig.NodeID {
			t.Fatalf("expected fresh SQLite row created for code.go, got same nodeID %d", newID)
		}
		if errno := newDN.Release(ctx, newFH); errno != 0 {
			t.Fatalf("Release new code.go: %v", errno)
		}

		reattached, err := st.GetNode(ctx, newID)
		if err != nil || reattached.DriveID == nil || *reattached.DriveID != "drv-vim-1" || !reattached.DirectPin || !reattached.Dirty {
			t.Fatalf("reattached node = (%+v, %v), want drv-vim-1 + DirectPin + Dirty", reattached, err)
		}

		// Removing local backup code.go~ must NEVER enqueue a remote Drive trash.
		if errno := root.Unlink(ctx, "code.go~"); errno != 0 {
			t.Fatalf("Unlink(code.go~) = %v", errno)
		}
		ops, err := st.ListPendingUploadOps(ctx)
		if err != nil {
			t.Fatalf("ListPendingUploadOps: %v", err)
		}
		for _, op := range ops {
			if op.OpType == store.UploadOpTrash {
				t.Fatalf("unexpected Drive trash op after vim save: %+v", op)
			}
		}
	})

	t.Run("ordinary_unlink_then_create_stays_distinct", func(t *testing.T) {
		st, _, state, _, _, _ := setupRenameTrashHarness(t, 10*time.Second, -1)
		orig := insertCleanWritableDriveFile(t, st, "rmfile.txt", "drv-rm-1", 4, 1000)
		root := newAttachedRootNode(state)

		if errno := root.Unlink(ctx, "rmfile.txt"); errno != 0 {
			t.Fatalf("Unlink: %v", errno)
		}
		_, fh, newID := createAndWriteLocalFile(t, ctx, root, "rmfile.txt", []byte("brand-new"))
		_ = root.Release(ctx, fh)

		newNode, err := st.GetNode(ctx, newID)
		if err != nil || newNode.DriveID != nil || newID == orig.NodeID {
			t.Fatalf("after rm+create new node = (%+v, %v), want distinct local-only row", newNode, err)
		}
		ops, err := st.ListPendingUploadOps(ctx)
		if err != nil {
			t.Fatalf("ListPendingUploadOps: %v", err)
		}
		var sawTrash, sawCreate bool
		for _, op := range ops {
			if op.OpType == store.UploadOpTrash && op.TargetDriveID != nil && *op.TargetDriveID == "drv-rm-1" {
				sawTrash = true
			}
			if op.OpType == store.UploadOpCreate && op.NodeID != nil && *op.NodeID == newID {
				sawCreate = true
			}
		}
		if !sawTrash || !sawCreate {
			t.Fatalf("ops = %+v, want detached trash(drv-rm-1) and create(%d)", ops, newID)
		}
	})

	t.Run("reattach_expiry_and_stop_drain_queue_detached_trash", func(t *testing.T) {
		st, blobs, state, notif, _, _ := setupRenameTrashHarness(t, 25*time.Millisecond, -1)
		expNode := insertCleanWritableDriveFile(t, st, "exp.txt", "drv-exp-1", 4, 1000)
		if err := blobs.WriteChunk(ctx, expNode.NodeID, 0, []byte("exp1")); err != nil {
			t.Fatalf("WriteChunk exp.txt: %v", err)
		}
		root := newAttachedRootNode(state)

		if errno := root.Rename(ctx, "exp.txt", root, "exp.txt~", 0); errno != 0 {
			t.Fatalf("Rename to backup: %v", errno)
		}
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			ops, _ := st.ListPendingUploadOps(ctx)
			if len(ops) == 1 && ops[0].OpType == store.UploadOpTrash && ops[0].TargetDriveID != nil && *ops[0].TargetDriveID == "drv-exp-1" {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		ops, err := st.ListPendingUploadOps(ctx)
		if err != nil || len(ops) != 1 || ops[0].TargetDriveID == nil || *ops[0].TargetDriveID != "drv-exp-1" {
			t.Fatalf("expired reattach ops = (%+v, %v), want single detached trash for drv-exp-1", ops, err)
		}
		if notif.count.Load() == 0 {
			t.Fatal("expected notifier woken on reattach expiry")
		}

		// Creating exp.txt after expiry yields a new Drive file, not drv-exp-1.
		_, fh, newID := createAndWriteLocalFile(t, ctx, root, "exp.txt", []byte("after-exp"))
		_ = root.Release(ctx, fh)
		after, err := st.GetNode(ctx, newID)
		if err != nil || after.DriveID != nil {
			t.Fatalf("node created after expiry = (%+v, %v), want nil drive_id", after, err)
		}

		// Also verify stop() drains unconsumed entries into detached trash immediately.
		st2, blobs2, state2, _, _, _ := setupRenameTrashHarness(t, time.Hour, -1)
		stopNode := insertCleanWritableDriveFile(t, st2, "stop.txt", "drv-stop-1", 4, 1000)
		if err := blobs2.WriteChunk(ctx, stopNode.NodeID, 0, []byte("stp1")); err != nil {
			t.Fatalf("WriteChunk stop.txt: %v", err)
		}
		if errno := newDriveNode(store.RootNodeID, state2).Rename(ctx, "stop.txt", newDriveNode(store.RootNodeID, state2), "stop.txt~", 0); errno != 0 {
			t.Fatalf("Rename stop.txt: %v", errno)
		}
		state2.stop()
		ops2, err := st2.ListPendingUploadOps(ctx)
		if err != nil || len(ops2) != 1 || ops2[0].OpType != store.UploadOpTrash || ops2[0].TargetDriveID == nil || *ops2[0].TargetDriveID != "drv-stop-1" {
			t.Fatalf("stop() drain ops = (%+v, %v), want detached trash drv-stop-1", ops2, err)
		}
	})

	t.Run("save_rollback_backup_to_target_restores_drive_id", func(t *testing.T) {
		st, blobs, state, _, _, _ := setupRenameTrashHarness(t, 10*time.Second, -1)
		orig := insertCleanWritableDriveFile(t, st, "roll.txt", "drv-roll-1", 4, 1000)
		if err := blobs.WriteChunk(ctx, orig.NodeID, 0, []byte("roll")); err != nil {
			t.Fatalf("WriteChunk roll.txt: %v", err)
		}
		root := newAttachedRootNode(state)

		if errno := root.Rename(ctx, "roll.txt", root, "roll.txt~", 0); errno != 0 {
			t.Fatalf("Rename to roll.txt~: %v", errno)
		}
		if errno := root.Rename(ctx, "roll.txt~", root, "roll.txt", 0); errno != 0 {
			t.Fatalf("Rollback Rename roll.txt~ -> roll.txt: %v", errno)
		}
		restored, err := st.GetNode(ctx, orig.NodeID)
		if err != nil || restored.DriveID == nil || *restored.DriveID != "drv-roll-1" {
			t.Fatalf("restored node = (%+v, %v), want drv-roll-1", restored, err)
		}
	})
}

func TestINV_FUSE_04_GioSaveProbeOpenRenameAndConcurrentReleaseRace(t *testing.T) {
	ctx := context.Background()
	st, blobs, state, notif, hyd, _ := setupRenameTrashHarness(t, 10*time.Second, -1)
	dst := insertCleanWritableDriveFile(t, st, "doc.txt", "drv-gio-doc", 5, 1000)
	root := newAttachedRootNode(state)
	dstDN := newDriveNode(dst.NodeID, state)

	// 1. GLib writability probe: Open(O_WRONLY) -> Flush -> Release must leave zero dirty state or hydration.
	probeFH, _, errno := dstDN.Open(ctx, syscall.O_WRONLY)
	if errno != 0 {
		t.Fatalf("Open probe: %v", errno)
	}
	if errno := dstDN.Flush(ctx, probeFH); errno != 0 {
		t.Fatalf("Flush probe: %v", errno)
	}
	if errno := dstDN.Release(ctx, probeFH); errno != 0 {
		t.Fatalf("Release probe: %v", errno)
	}
	gotDst, _ := st.GetNode(ctx, dst.NodeID)
	if hyd.calls != 0 || gotDst.Dirty || notif.count.Load() != 0 {
		t.Fatalf("probe violated Spike S04: hyd=%d dirty=%v notif=%d", hyd.calls, gotDst.Dirty, notif.count.Load())
	}

	// 2. .goutputstream-* create -> write -> Rename while handle STILL OPEN -> Release enqueues update.
	tmpDN, tmpFH, tmpID := createAndWriteLocalFile(t, ctx, root, ".goutputstream-ABC123", []byte("gio-saved-body"))
	if errno := root.Rename(ctx, ".goutputstream-ABC123", root, "doc.txt", 0); errno != 0 {
		t.Fatalf("Rename open goutputstream: %v", errno)
	}
	if ops, _ := st.ListPendingUploadOps(ctx); len(ops) != 0 {
		t.Fatalf("expected 0 upload ops while open write handle still active, got %+v", ops)
	}
	if errno := tmpDN.Release(ctx, tmpFH); errno != 0 {
		t.Fatalf("Release renamed goutputstream: %v", errno)
	}
	surv, err := st.GetNode(ctx, tmpID)
	if err != nil || surv.DriveID == nil || *surv.DriveID != "drv-gio-doc" {
		t.Fatalf("surviving goutputstream = (%+v, %v)", surv, err)
	}
	ops, err := st.ListPendingUploadOps(ctx)
	if err != nil || len(ops) != 1 || ops[0].OpType != store.UploadOpUpdate || ops[0].NodeID == nil || *ops[0].NodeID != tmpID {
		t.Fatalf("ops after Release = (%+v, %v), want single UploadOpUpdate on %d", ops, err, tmpID)
	}

	// 3. Exercise root.Rename directly against a concurrent Release during Outcome B where
	// src also has a prior drive_id (so QueuedUpload is true for detached trash while QueuedContentUpload is false).
	srcRace := insertCleanWritableDriveFile(t, st, "src-race.txt", "drv-src-race", 5, 1000)
	if err := blobs.WriteChunk(ctx, srcRace.NodeID, 0, []byte("hello")); err != nil {
		t.Fatalf("WriteChunk src-race: %v", err)
	}
	if srcRace.NodeID <= tmpID {
		t.Fatalf("expected srcRace.NodeID (%d) > tmpID (%d) for deterministic lock ordering", srcRace.NodeID, tmpID)
	}
	srcDN := newDriveNode(srcRace.NodeID, state)
	srcFH, _, openErrno := srcDN.Open(ctx, syscall.O_RDWR)
	if openErrno != 0 {
		t.Fatalf("Open src-race: %v", openErrno)
	}
	if n, wErrno := srcDN.Write(ctx, srcFH, []byte("world"), 0); wErrno != 0 || n != 5 {
		t.Fatalf("Write src-race = (%d, %v)", n, wErrno)
	}

	unlockDst := st.LockNode(tmpID)
	renameDone := make(chan syscall.Errno, 1)
	go func() {
		renameDone <- root.Rename(ctx, "src-race.txt", root, "doc.txt", 0)
	}()

	// Wait until root.Rename marks pendingDirtyUpload (just before entering RenameLocal/LockNodes).
	waitStart := time.Now()
	for time.Since(waitStart) < 2*time.Second {
		state.openWriteMu.Lock()
		pending := state.pendingDirtyUpload[srcRace.NodeID]
		state.openWriteMu.Unlock()
		if pending {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if errno := srcDN.Release(ctx, srcFH); errno != 0 {
		unlockDst()
		t.Fatalf("concurrent Release src-race: %v", errno)
	}
	unlockDst()
	if rErrno := <-renameDone; rErrno != 0 {
		t.Fatalf("root.Rename src-race -> doc.txt: %v", rErrno)
	}

	ops2, err := st.ListPendingUploadOps(ctx)
	if err != nil {
		t.Fatalf("ListPendingUploadOps race: %v", err)
	}
	var foundRaceUpdate, foundRaceTrash bool
	for _, op := range ops2 {
		if op.OpType == store.UploadOpUpdate && op.NodeID != nil && *op.NodeID == srcRace.NodeID {
			foundRaceUpdate = true
		}
		if op.OpType == store.UploadOpTrash && op.TargetDriveID != nil && *op.TargetDriveID == "drv-src-race" {
			foundRaceTrash = true
		}
	}
	if !foundRaceUpdate || !foundRaceTrash {
		t.Fatalf("expected post-commit fallback UploadOpUpdate for %d and detached trash(drv-src-race), ops=%+v", srcRace.NodeID, ops2)
	}
}

func TestINV_FUSE_04_FlagsWorkspaceStubsAndMovePinTransitions(t *testing.T) {
	ctx := context.Background()
	st, _, state, _, _, moveObs := setupRenameTrashHarness(t, 10*time.Second, -1)
	rootID := store.RootNodeID
	root := newAttachedRootNode(state)

	_ = insertCleanWritableDriveFile(t, st, "a.txt", "drv-flag-a", 4, 1000)
	_ = insertCleanWritableDriveFile(t, st, "b.txt", "drv-flag-b", 4, 1000)

	if errno := root.Rename(ctx, "a.txt", root, "b.txt", unix.RENAME_NOREPLACE); errno != syscall.EEXIST {
		t.Fatalf("RENAME_NOREPLACE over existing = %v, want EEXIST", errno)
	}
	if errno := root.Rename(ctx, "a.txt", root, "b.txt", unix.RENAME_EXCHANGE); errno != syscall.EINVAL {
		t.Fatalf("RENAME_EXCHANGE = %v, want EINVAL", errno)
	}
	if errno := root.Rename(ctx, "a.txt", root, "b.txt", 1<<30); errno != syscall.EINVAL {
		t.Fatalf("unknown flag = %v, want EINVAL", errno)
	}

	// Workspace stub rename & overwrite & trash capability rules.
	stubEdit, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: ptrString("drv-stub-ed"), DriveName: "Report",
		MimeType: "application/vnd.google-apps.document", Size: 32, IsWorkspaceStub: true,
		CanEdit: true, CanDownload: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode stubEdit: %v", err)
	}
	if errno := root.Rename(ctx, "a.txt", root, "Report.gdoc", 0); errno != syscall.EACCES {
		t.Fatalf("overwrite workspace stub = %v, want EACCES", errno)
	}
	if errno := root.Rename(ctx, "Report.gdoc", root, "Report.docx", 0); errno != syscall.EACCES {
		t.Fatalf("incompatible stub extension = %v, want EACCES", errno)
	}
	if errno := root.Rename(ctx, "Report.gdoc", root, "Renamed.gdoc", 0); errno != 0 {
		t.Fatalf("same-extension stub rename = %v, want 0", errno)
	}
	gotStub, err := st.GetNode(ctx, stubEdit.NodeID)
	if err != nil || gotStub.DriveName != "Renamed" || gotStub.LocalName != "Renamed.gdoc" {
		t.Fatalf("renamed stub = (%+v, %v), want DriveName=Renamed LocalName=Renamed.gdoc", gotStub, err)
	}

	stubNoTrash, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: ptrString("drv-stub-notrash"), DriveName: "Locked",
		MimeType: "application/vnd.google-apps.document", Size: 32, IsWorkspaceStub: true,
		CanEdit: true, CanDownload: true, CanTrash: false,
	})
	if err != nil {
		t.Fatalf("UpsertNode stubNoTrash: %v", err)
	}
	if errno := root.Unlink(ctx, stubNoTrash.LocalName); errno != syscall.EACCES {
		t.Fatalf("Unlink stub can_trash=false = %v, want EACCES", errno)
	}
	if errno := root.Unlink(ctx, "Renamed.gdoc"); errno != 0 {
		t.Fatalf("Unlink stub can_trash=true = %v, want 0", errno)
	}

	// MoveObserver pin transitions: unpinned -> pinned dir, and inherited-pinned -> root.
	pinnedDir, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: ptrString("drv-pin-dir"), DriveName: "Pinned",
		MimeType: "application/vnd.google-apps.folder", IsDir: true, DirectPin: true,
		CanEdit: true, CanDownload: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode pinnedDir: %v", err)
	}
	pinnedDN := newDriveNode(pinnedDir.NodeID, state)
	mover := insertCleanWritableDriveFile(t, st, "mover.bin", "drv-mover", 10, 1000)

	if errno := root.Rename(ctx, "mover.bin", pinnedDN, "mover.bin", 0); errno != 0 {
		t.Fatalf("move into pinnedDir = %v", errno)
	}
	if errno := pinnedDN.Rename(ctx, "mover.bin", root, "mover.bin", 0); errno != 0 {
		t.Fatalf("move out of pinnedDir = %v", errno)
	}
	calls := moveObs.snapshot()
	if len(calls) != 2 ||
		calls[0] != (moveCall{nodeID: mover.NodeID, wasEffectivelyPinned: false}) ||
		calls[1] != (moveCall{nodeID: mover.NodeID, wasEffectivelyPinned: true}) {
		t.Fatalf("MoveObserver calls = %+v, want [{%d false} {%d true}]", calls, mover.NodeID, mover.NodeID)
	}
}

func TestVirtualTrashLifecyclePermissionsAndZeroDownloadEmpty(t *testing.T) {
	ctx := context.Background()
	st, _, state, notif, _, _ := setupRenameTrashHarness(t, 10*time.Second, -1)
	uid := uint32(os.Getuid())
	wantTrashName := fmt.Sprintf(".Trash-%d", uid)
	rootID := store.RootNodeID
	root := newAttachedRootNode(state)

	// RO mount must never expose .Trash-$UID.
	roState, err := newMountState(MountOptions{Store: st}, nil)
	if err != nil {
		t.Fatalf("newMountState RO: %v", err)
	}
	defer roState.stop()
	roRoot := newAttachedRootNode(roState)
	var entryOut fuse.EntryOut
	if _, errno := roRoot.Lookup(ctx, wantTrashName, &entryOut); errno != syscall.ENOENT {
		t.Fatalf("RO Lookup(%s) = %v, want ENOENT", wantTrashName, errno)
	}

	// RW mount exposes .Trash-$UID (0700) with files/ and info/ and keeps .Trash absent.
	if _, errno := root.Lookup(ctx, ".Trash", &entryOut); errno != syscall.ENOENT {
		t.Fatalf("Lookup(.Trash) = %v, want ENOENT", errno)
	}
	trashRootInode, errno := root.Lookup(ctx, wantTrashName, &entryOut)
	if errno != 0 || entryOut.Mode != fuse.S_IFDIR|0o700 {
		t.Fatalf("Lookup(%s) = (%v, mode=%o), want (0, 0040700)", wantTrashName, errno, entryOut.Mode)
	}
	trashRootNode := trashRootInode.Operations().(*trashRootDirNode)
	filesInode, errno := trashRootNode.Lookup(ctx, "files", &entryOut)
	if errno != 0 {
		t.Fatalf("Lookup(files) = %v", errno)
	}
	infoInode, errno := trashRootNode.Lookup(ctx, "info", &entryOut)
	if errno != 0 {
		t.Fatalf("Lookup(info) = %v", errno)
	}
	filesNode := filesInode.Operations().(*trashFilesDirNode)
	infoNode := infoInode.Operations().(*trashInfoDirNode)

	// info/ supports O_RDONLY|O_CREAT|O_EXCL, collision check (EEXIST), temp file, Write, atomic Rename, Read, Unlink.
	_, rdFH, _, errno := infoNode.Create(ctx, "item.trashinfo", syscall.O_RDONLY|syscall.O_CREAT|syscall.O_EXCL, 0o644, &entryOut)
	if errno != 0 {
		t.Fatalf("Create info O_RDONLY|O_CREAT|O_EXCL = %v", errno)
	}
	_ = rdFH.(gofusefs.FileReleaser).Release(ctx)
	if _, _, _, collErrno := infoNode.Create(ctx, "item.trashinfo", syscall.O_RDWR|syscall.O_CREAT|syscall.O_EXCL, 0o600, &entryOut); collErrno != syscall.EEXIST {
		t.Fatalf("Create info O_EXCL collision = %v, want EEXIST", collErrno)
	}
	tmpInfoIn, tmpInfoFH, _, errno := infoNode.Create(ctx, "item.trashinfo.ABC123", syscall.O_RDWR|syscall.O_CREAT|syscall.O_EXCL, 0o600, &entryOut)
	if errno != 0 {
		t.Fatalf("Create info temp = %v", errno)
	}
	tmpInfoOps := tmpInfoIn.Operations().(*trashInfoFileNode)
	payload := "[Trash Info]\nPath=item.bin\nDeletionDate=2026-12-15T20:00:00\n"
	if n, wErr := tmpInfoOps.Write(ctx, tmpInfoFH, []byte(payload), 0); wErr != 0 || int(n) != len(payload) {
		t.Fatalf("Write info temp = (%d, %v)", n, wErr)
	}
	var attrOut fuse.AttrOut
	var modeIn fuse.SetAttrIn
	modeIn.Valid = fuse.FATTR_MODE
	modeIn.Mode = 0o644
	if sErr := tmpInfoOps.Setattr(ctx, tmpInfoFH, &modeIn, &attrOut); sErr != 0 {
		t.Fatalf("Setattr info temp = %v", sErr)
	}
	_ = tmpInfoOps.Flush(ctx, tmpInfoFH)
	_ = tmpInfoOps.Release(ctx, tmpInfoFH)
	if rErr := infoNode.Rename(ctx, "item.trashinfo.ABC123", infoNode, "item.trashinfo", 0); rErr != 0 {
		t.Fatalf("Rename info temp = %v", rErr)
	}
	finalInfoIn, errno := infoNode.Lookup(ctx, "item.trashinfo", &entryOut)
	if errno != 0 || entryOut.Size != uint64(len(payload)) {
		t.Fatalf("Lookup final info = (%v, size=%d), want (0, %d)", errno, entryOut.Size, len(payload))
	}
	finalInfoNode := finalInfoIn.Operations().(*trashInfoFileNode)
	readFH, _, errno := finalInfoNode.Open(ctx, syscall.O_RDONLY)
	if errno != 0 {
		t.Fatalf("Open final info = %v", errno)
	}
	buf := make([]byte, 128)
	resRead, errno := finalInfoNode.Read(ctx, readFH, buf, 0)
	_ = finalInfoNode.Release(ctx, readFH)
	if errno != 0 {
		t.Fatalf("Read final info = %v", errno)
	}
	data, _ := resRead.Bytes(nil)
	if string(data) != payload {
		t.Fatalf("info read = %q, want %q", string(data), payload)
	}

	// Trashing uncached file & folder via Rename into .Trash-$UID/files/ works with zero Drive downloads.
	fTrash := insertCleanWritableDriveFile(t, st, "big.bin", "drv-trash-file", 10*1024*1024, 1000)
	folderTrash, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: ptrString("drv-trash-dir"), DriveName: "Folder",
		MimeType: "application/vnd.google-apps.folder", IsDir: true, CanEdit: true, CanDownload: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode folderTrash: %v", err)
	}
	_, err = st.UpsertNode(ctx, store.Node{
		ParentID: &folderTrash.NodeID, DriveID: ptrString("drv-trash-kid"), DriveName: "inside.bin",
		MimeType: "application/octet-stream", Size: 5 * 1024 * 1024, CanEdit: true, CanDownload: true, CanTrash: true,
	})
	if err != nil {
		t.Fatalf("UpsertNode folder kid: %v", err)
	}
	noTrash, err := st.UpsertNode(ctx, store.Node{
		ParentID: &rootID, DriveID: ptrString("drv-no-trash"), DriveName: "cant-trash.txt",
		MimeType: "text/plain", Size: 10, CanEdit: true, CanDownload: true, CanTrash: false,
	})
	if err != nil {
		t.Fatalf("UpsertNode noTrash: %v", err)
	}
	if errno := root.Rename(ctx, noTrash.LocalName, filesNode, noTrash.LocalName, 0); errno != syscall.EACCES {
		t.Fatalf("Rename can_trash=false to trash files = %v, want EACCES", errno)
	}
	if errno := root.Unlink(ctx, noTrash.LocalName); errno != syscall.EACCES {
		t.Fatalf("Unlink can_trash=false = %v, want EACCES", errno)
	}

	var readerHits atomic.Int32
	state.reader = panicOnReadContentReader{calls: &readerHits}
	notifBefore := notif.count.Load()
	if errno := root.Rename(ctx, "big.bin", filesNode, "big.bin", 0); errno != 0 {
		t.Fatalf("Rename big.bin to trash/files = %v", errno)
	}
	if errno := root.Rename(ctx, "Folder", filesNode, "Folder", 0); errno != 0 {
		t.Fatalf("Rename Folder to trash/files = %v", errno)
	}
	if readerHits.Load() != 0 || notif.count.Load() < notifBefore+2 {
		t.Fatalf("readerHits=%d notif=%d, want 0 downloads and >=2 notifications", readerHits.Load(), notif.count.Load()-notifBefore)
	}

	// Verify RENAME_NOREPLACE reports ENOENT when source is missing even if target exists in .Trash-$UID/files/.
	if errno := root.Rename(ctx, "does-not-exist.txt", filesNode, "item.txt", unix.RENAME_NOREPLACE); errno != syscall.ENOENT {
		t.Fatalf("Rename missing src with RENAME_NOREPLACE into existing trash = %v, want ENOENT", errno)
	}

	// Simulate kernel-relocated *DriveNode for trashed fTrash and folderTrash returning 0-byte / empty stubs.
	movedFileDN := newDriveNode(fTrash.NodeID, state)
	if gErr := movedFileDN.Getattr(ctx, nil, &attrOut); gErr != 0 || attrOut.Size != 0 {
		t.Fatalf("relocated trashed DriveNode Getattr = (%v, size=%d), want (0, 0)", gErr, attrOut.Size)
	}
	trFH, _, oErr := movedFileDN.Open(ctx, syscall.O_RDONLY)
	if oErr != 0 {
		t.Fatalf("relocated trashed DriveNode Open = %v", oErr)
	}
	if fsErrno := movedFileDN.Fsync(ctx, trFH, 0); fsErrno != 0 {
		t.Fatalf("relocated trashed DriveNode Fsync = %v, want 0", fsErrno)
	}
	if _, rErr := movedFileDN.Read(ctx, trFH, make([]byte, 16), 0); rErr != 0 || readerHits.Load() != 0 {
		t.Fatalf("relocated trashed DriveNode Read = %v hits=%d", rErr, readerHits.Load())
	}
	_ = movedFileDN.Release(ctx, trFH)

	movedDirDN := newDriveNode(folderTrash.NodeID, state)
	if dErr := movedDirDN.Opendir(ctx); dErr != 0 {
		t.Fatalf("relocated trashed dir Opendir = %v", dErr)
	}
	if _, rdErr := movedDirDN.Readdir(ctx); rdErr != 0 {
		t.Fatalf("relocated trashed dir Readdir = %v", rdErr)
	}

	// Emptying .Trash-$UID/files forgets locally only without adding/removing upload_queue ops (INV-DATA-01).
	opsBefore, _ := st.ListPendingUploadOps(ctx)
	if errno := filesNode.Unlink(ctx, "big.bin"); errno != 0 {
		t.Fatalf("filesNode.Unlink = %v", errno)
	}
	if errno := filesNode.Rmdir(ctx, "Folder"); errno != 0 {
		t.Fatalf("filesNode.Rmdir = %v", errno)
	}
	if errno := infoNode.Unlink(ctx, "item.trashinfo"); errno != 0 {
		t.Fatalf("infoNode.Unlink = %v", errno)
	}
	opsAfter, _ := st.ListPendingUploadOps(ctx)
	if len(opsAfter) != len(opsBefore) {
		t.Fatalf("Empty Trash mutated upload_queue: before=%d after=%d", len(opsBefore), len(opsAfter))
	}
	for _, op := range opsAfter {
		if op.OpType != store.UploadOpTrash || op.NodeID != nil {
			t.Fatalf("unexpected non-detached-trash op: %+v", op)
		}
		if strings.TrimSpace(op.PayloadJSON) == "" {
			t.Fatalf("unexpected empty payload")
		}
	}
}

type panicOnReadContentReader struct {
	calls *atomic.Int32
}

func (p panicOnReadContentReader) ReadAt(_ context.Context, _ store.Node, _ []byte, _ int64) (int, error) {
	p.calls.Add(1)
	return 0, errors.New("unexpected content download during trash operation")
}

func ptrString(s string) *string {
	return &s
}

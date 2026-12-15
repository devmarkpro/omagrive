package fs

import (
	"context"
	"errors"
	"syscall"
	"time"

	gofusefs "github.com/hanwen/go-fuse/v2/fs"
	"golang.org/x/sys/unix"

	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

// Rename atomically renames or moves files/directories in SQLite/blobs while
// enforcing atomic editor save identity preservation (QSaveFile, vim/nvim, gio
// save), incomplete-blob overwrite safety, directory overwrite conflict queues,
// move pin observation, and zero-download moves into .Trash-$UID/files/ (INV-FUSE-04, INV-DATA-01).
func (d *DriveNode) Rename(ctx context.Context, name string, newParent gofusefs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	if ctx == nil {
		return syscall.EINVAL
	}
	if flags&^uint32(unix.RENAME_NOREPLACE) != 0 {
		return syscall.EINVAL
	}
	if d.state == nil || d.state.blobs == nil {
		return d.renameReadOnlyErrno(ctx, name, newParent, newName, flags)
	}
	if errno := validateFSPOSIXName(name); errno != 0 {
		return errno
	}
	if errno := validateFSPOSIXName(newName); errno != 0 {
		return errno
	}
	if d.nodeID == store.RootNodeID && d.state.trash != nil && name == d.state.trash.dirName() {
		return syscall.EACCES
	}

	switch target := newParent.(type) {
	case *trashFilesDirNode:
		if target == nil || d.state.trash == nil || target.trash != d.state.trash {
			return syscall.EPERM
		}
		if _, lErr := d.state.store.LookupChild(ctx, d.nodeID, name); lErr != nil {
			if errors.Is(lErr, store.ErrNotFound) {
				return syscall.ENOENT
			}
			return mapStoreErrno(ctx, lErr)
		}
		if flags&unix.RENAME_NOREPLACE != 0 && d.state.trash.hasFileEntry(newName) {
			return syscall.EEXIST
		}
		res, err := d.state.blobs.TrashSubtree(ctx, d.nodeID, name)
		if err != nil {
			return mapWriteErrno(ctx, err)
		}
		if _, addErr := d.state.trash.addFileEntry(newName, res.Node.NodeID, res.Node.IsDir, d.state.now().UnixNano()); addErr != nil {
			d.state.logger.Warn("persist virtual trash entry failed", "name", newName, "node_id", res.Node.NodeID, "error", addErr)
		}
		if res.QueuedTrash {
			d.state.notifyUpload()
		}
		return 0

	case *DriveNode:
		if target == nil || target.state != d.state {
			return syscall.EXDEV
		}
		if target.nodeID == store.RootNodeID && d.state.trash != nil && newName == d.state.trash.dirName() {
			if flags&unix.RENAME_NOREPLACE != 0 {
				return syscall.EEXIST
			}
			return syscall.EACCES
		}

		srcPreview, err := d.state.store.LookupChild(ctx, d.nodeID, name)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return syscall.ENOENT
			}
			return mapStoreErrno(ctx, err)
		}
		srcOpen := d.state.hasOpenWriteHandles(srcPreview.NodeID)
		if srcOpen {
			d.state.markPendingDirtyUpload(srcPreview.NodeID)
		}

		var (
			reattachMeta store.ReattachMetadata
			reattachExp  time.Time
			hasReattach  bool
		)
		if store.IsIgnoredEditorTempName(name) && !store.IsIgnoredEditorTempName(newName) {
			reattachMeta, reattachExp, hasReattach = d.state.consumeReattach(target.nodeID, newName)
		}
		var reattachPtr *store.ReattachMetadata
		if hasReattach {
			reattachPtr = &reattachMeta
		}

		res, err := d.state.blobs.RenameLocal(ctx, store.RenameLocalRequest{
			OldParentID:         d.nodeID,
			OldName:             name,
			NewParentID:         target.nodeID,
			NewName:             newName,
			NoReplace:           flags&unix.RENAME_NOREPLACE != 0,
			SrcOpenWriteHandles: srcOpen,
			Reattach:            reattachPtr,
			NowNano:             d.state.now().UnixNano(),
		})
		if err != nil {
			if hasReattach {
				d.state.restoreReattach(target.nodeID, newName, reattachMeta, reattachExp)
			}
			return mapWriteErrno(ctx, err)
		}
		if hasReattach && !res.ConsumedReattach {
			d.state.restoreReattach(target.nodeID, newName, reattachMeta, reattachExp)
		}
		if res.StashedForReattach != nil {
			d.state.putReattach(d.nodeID, name, *res.StashedForReattach)
		}

		// Close any race where the last open write handle released during RenameLocal.
		if !res.SurvivingNode.IsDir && res.SurvivingNode.Dirty && !res.QueuedContentUpload &&
			!store.IsIgnoredEditorTempName(newName) && !d.state.hasOpenWriteHandles(res.SurvivingNode.NodeID) {
			d.state.enqueueImmediateContentUpload(ctx, res.SurvivingNode.NodeID)
		}
		if res.QueuedUpload {
			d.state.notifyUpload()
		}
		if d.state.moveObserver != nil && (res.WasEffectivelyPinned != res.NowEffectivelyPinned || (res.SurvivingNode.IsDir && d.nodeID != target.nodeID)) {
			mCtx, cancel := releaseContext(ctx)
			if mErr := d.state.moveObserver.OnNodeMoved(mCtx, res.SurvivingNode.NodeID, res.WasEffectivelyPinned); mErr != nil {
				d.state.logger.Warn("notify move observer failed", "node_id", res.SurvivingNode.NodeID, "error", mErr)
			}
			cancel()
		}
		return 0

	default:
		return syscall.EPERM
	}
}

func (d *DriveNode) renameReadOnlyErrno(ctx context.Context, name string, newParent gofusefs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	parent, errno := d.loadActiveNode(ctx)
	if errno != 0 {
		return errno
	}
	src, err := d.state.store.LookupChild(ctx, d.nodeID, name)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return syscall.ENOENT
		}
		return mapStoreErrno(ctx, err)
	}
	if !parent.CanEdit || !src.CanEdit {
		return syscall.EACCES
	}
	if np, ok := newParent.(*DriveNode); ok && np != nil {
		dstParent, dstErrno := np.loadActiveNode(ctx)
		if dstErrno != 0 {
			return dstErrno
		}
		if !dstParent.CanEdit {
			return syscall.EACCES
		}
		if dst, dstErr := np.state.store.LookupChild(ctx, np.nodeID, newName); dstErr == nil {
			if flags&unix.RENAME_NOREPLACE != 0 {
				return syscall.EEXIST
			}
			if !dst.CanEdit || dst.IsWorkspaceStub {
				return syscall.EACCES
			}
		}
	}
	return syscall.EROFS
}

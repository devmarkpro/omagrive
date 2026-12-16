package fs

import (
	"context"
	"errors"
	"io"
	"math"
	"os"
	"sync/atomic"
	"syscall"
	"time"

	gofusefs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

// DriveNode backs every FUSE inode in OmaGDrive by querying SQLite metadata
// and routing content reads/writes through store/BlobStore/ContentReader (INV-FUSE-01..03).
type DriveNode struct {
	gofusefs.Inode
	nodeID int64
	state  *mountState
}

var (
	_ gofusefs.NodeGetattrer     = (*DriveNode)(nil)
	_ gofusefs.NodeLookuper      = (*DriveNode)(nil)
	_ gofusefs.NodeReaddirer     = (*DriveNode)(nil)
	_ gofusefs.NodeOpendirer     = (*DriveNode)(nil)
	_ gofusefs.NodeOpener        = (*DriveNode)(nil)
	_ gofusefs.NodeReader        = (*DriveNode)(nil)
	_ gofusefs.NodeFlusher       = (*DriveNode)(nil)
	_ gofusefs.NodeFsyncer       = (*DriveNode)(nil)
	_ gofusefs.NodeReleaser      = (*DriveNode)(nil)
	_ gofusefs.NodeGetxattrer    = (*DriveNode)(nil)
	_ gofusefs.NodeSetxattrer    = (*DriveNode)(nil)
	_ gofusefs.NodeListxattrer   = (*DriveNode)(nil)
	_ gofusefs.NodeRemovexattrer = (*DriveNode)(nil)
	_ gofusefs.NodeCreater       = (*DriveNode)(nil)
	_ gofusefs.NodeMkdirer       = (*DriveNode)(nil)
	_ gofusefs.NodeUnlinker      = (*DriveNode)(nil)
	_ gofusefs.NodeRmdirer       = (*DriveNode)(nil)
	_ gofusefs.NodeRenamer       = (*DriveNode)(nil)
	_ gofusefs.NodeSetattrer     = (*DriveNode)(nil)
	_ gofusefs.NodeWriter        = (*DriveNode)(nil)
	_ gofusefs.NodeSymlinker     = (*DriveNode)(nil)
	_ gofusefs.NodeLinker        = (*DriveNode)(nil)
	_ gofusefs.NodeMknoder       = (*DriveNode)(nil)
)

func newDriveNode(nodeID int64, state *mountState) *DriveNode {
	return &DriveNode{
		nodeID: nodeID,
		state:  state,
	}
}

func currentUIDGID() (uint32, uint32) {
	var uid, gid uint32
	if u := os.Getuid(); u >= 0 && u <= math.MaxUint32 {
		uid = uint32(u)
	}
	if g := os.Getgid(); g >= 0 && g <= math.MaxUint32 {
		gid = uint32(g)
	}
	return uid, gid
}

func childStableMode(n store.Node) uint32 {
	if n.IsDir {
		return fuse.S_IFDIR
	}
	return fuse.S_IFREG
}

func nodeAttrMode(n store.Node) uint32 {
	if n.IsDir {
		if !n.CanEdit {
			return fuse.S_IFDIR | 0o555
		}
		return fuse.S_IFDIR | 0o755
	}
	if !n.CanEdit || n.IsWorkspaceStub {
		return fuse.S_IFREG | 0o444
	}
	return fuse.S_IFREG | 0o644
}

func splitUnixNano(ns int64) (uint64, uint32) {
	sec := ns / int64(time.Second)
	rem := ns % int64(time.Second)
	if rem < 0 {
		sec--
		rem += int64(time.Second)
	}
	// #nosec G115 -- FUSE attr wire format carries signed Unix seconds as two's complement uint64 and rem is normalized to [0, 999999999].
	return uint64(sec), uint32(rem)
}

func fillAttr(n store.Node, out *fuse.Attr) {
	uid, gid := currentUIDGID()
	out.Uid = uid
	out.Gid = gid
	if n.NodeID > 0 {
		out.Ino = uint64(n.NodeID)
	}
	out.Mode = nodeAttrMode(n)
	out.Blksize = 4096

	if n.IsDir {
		out.Nlink = 2
		out.Size = 0
		out.Blocks = 0
	} else {
		out.Nlink = 1
		var size uint64
		if n.Size > 0 {
			size = uint64(n.Size)
			out.Blocks = (size + 511) / 512 // INV-STORE-03: ceil(size/512)
		} else {
			out.Blocks = 0
		}
		out.Size = size
	}

	mtimeSec, mtimeNsec := splitUnixNano(n.MTime)
	out.Mtime = mtimeSec
	out.Mtimensec = mtimeNsec
	out.Ctime = mtimeSec
	out.Ctimensec = mtimeNsec

	if n.LastAccessed > 0 {
		out.Atime, out.Atimensec = splitUnixNano(n.LastAccessed)
	} else {
		out.Atime = mtimeSec
		out.Atimensec = mtimeNsec
	}
}

func writeErrno(n store.Node) syscall.Errno {
	if !n.CanEdit || n.IsWorkspaceStub {
		return syscall.EACCES
	}
	return syscall.EROFS
}

func (d *DriveNode) lookupTrashedEntry() (trashFileEntry, bool) {
	if d == nil || d.state == nil || d.state.trash == nil {
		return trashFileEntry{}, false
	}
	return d.state.trash.lookupByNodeID(d.nodeID)
}

func (d *DriveNode) loadActiveNode(ctx context.Context) (store.Node, syscall.Errno) {
	if ctx == nil {
		return store.Node{}, syscall.EINVAL
	}
	n, err := d.state.store.GetNode(ctx, d.nodeID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return store.Node{}, syscall.ENOENT
		}
		return store.Node{}, mapStoreErrno(ctx, err)
	}
	if n.Trashed {
		return store.Node{}, syscall.ENOENT
	}
	return n, 0
}

// Getattr returns metadata attributes for the node from SQLite, overlaying live
// local blob size and mtime when dirty or local-only (dirty=1 or drive_id IS NULL, INV-STORE-03).
func (d *DriveNode) Getattr(ctx context.Context, _ gofusefs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	n, errno := d.loadActiveNode(ctx)
	if errno != 0 {
		if errno == syscall.ENOENT {
			if entry, ok := d.lookupTrashedEntry(); ok {
				d.state.trash.fillVirtualEntryAttr(entry, &out.Attr)
				return 0
			}
		}
		return errno
	}
	return d.fillNodeAttr(n, &out.Attr)
}

// Lookup resolves a child entry from SQLite and binds its inode with StableAttr.Ino = node_id (INV-FUSE-02).
func (d *DriveNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*gofusefs.Inode, syscall.Errno) {
	if ctx == nil {
		return nil, syscall.EINVAL
	}
	if d.nodeID == store.RootNodeID && d.state.trash != nil && name == d.state.trash.dirName() {
		d.state.trash.fillDirAttr(trashRootIno, &out.Attr)
		out.SetEntryTimeout(time.Second)
		out.SetAttrTimeout(time.Second)
		return d.NewInode(ctx, &trashRootDirNode{trash: d.state.trash}, gofusefs.StableAttr{
			Mode: fuse.S_IFDIR,
			Ino:  trashRootIno,
		}), 0
	}
	child, err := d.state.store.LookupChild(ctx, d.nodeID, name)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, syscall.ENOENT
		}
		return nil, mapStoreErrno(ctx, err)
	}
	if child.NodeID <= store.RootNodeID {
		return nil, syscall.EIO
	}
	if errno := d.fillNodeAttr(child, &out.Attr); errno != 0 {
		return nil, errno
	}
	childOps := newDriveNode(child.NodeID, d.state)
	inode := d.NewInode(ctx, childOps, gofusefs.StableAttr{
		Mode: childStableMode(child),
		Ino:  uint64(child.NodeID),
	})
	return inode, 0
}

// Opendir validates that the node exists and is a directory.
func (d *DriveNode) Opendir(ctx context.Context) syscall.Errno {
	n, errno := d.loadActiveNode(ctx)
	if errno != 0 {
		if errno == syscall.ENOENT {
			if entry, ok := d.lookupTrashedEntry(); ok {
				if !entry.IsDir {
					return syscall.ENOTDIR
				}
				return 0
			}
		}
		return errno
	}
	if !n.IsDir {
		return syscall.ENOTDIR
	}
	return 0
}

// Readdir lists active children of the directory in deterministic SQLite order.
func (d *DriveNode) Readdir(ctx context.Context) (gofusefs.DirStream, syscall.Errno) {
	n, errno := d.loadActiveNode(ctx)
	if errno != 0 {
		if errno == syscall.ENOENT {
			if entry, ok := d.lookupTrashedEntry(); ok {
				if !entry.IsDir {
					return nil, syscall.ENOTDIR
				}
				return gofusefs.NewListDirStream(nil), 0
			}
		}
		return nil, errno
	}
	if !n.IsDir {
		return nil, syscall.ENOTDIR
	}
	children, err := d.state.store.ListChildren(ctx, d.nodeID)
	if err != nil {
		return nil, mapStoreErrno(ctx, err)
	}
	entries := make([]fuse.DirEntry, 0, len(children)+1)
	if d.nodeID == store.RootNodeID && d.state.trash != nil {
		entries = append(entries, fuse.DirEntry{
			Name: d.state.trash.dirName(),
			Ino:  trashRootIno,
			Mode: fuse.S_IFDIR,
		})
	}
	for _, c := range children {
		if c.NodeID <= store.RootNodeID {
			continue
		}
		if d.nodeID == store.RootNodeID && d.state.trash != nil && c.LocalName == d.state.trash.dirName() {
			continue
		}
		entries = append(entries, fuse.DirEntry{
			Name: c.LocalName,
			Ino:  uint64(c.NodeID),
			Mode: childStableMode(c),
		})
	}
	return gofusefs.NewListDirStream(entries), 0
}

type driveFileHandle struct {
	node      *DriveNode
	writeMode bool
	wrote     atomic.Bool
	released  atomic.Bool
}

var (
	_ gofusefs.FileHandle    = (*driveFileHandle)(nil)
	_ gofusefs.FileReader    = (*driveFileHandle)(nil)
	_ gofusefs.FileWriter    = (*driveFileHandle)(nil)
	_ gofusefs.FileFlusher   = (*driveFileHandle)(nil)
	_ gofusefs.FileFsyncer   = (*driveFileHandle)(nil)
	_ gofusefs.FileReleaser  = (*driveFileHandle)(nil)
	_ gofusefs.FileGetattrer = (*driveFileHandle)(nil)
	_ gofusefs.FileSetattrer = (*driveFileHandle)(nil)
)

func (h *driveFileHandle) Read(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	return h.node.Read(ctx, h, dest, off)
}

func (h *driveFileHandle) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	return h.node.Write(ctx, h, data, off)
}

func (h *driveFileHandle) Getattr(ctx context.Context, out *fuse.AttrOut) syscall.Errno {
	return h.node.Getattr(ctx, h, out)
}

func (h *driveFileHandle) Setattr(ctx context.Context, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	return h.node.Setattr(ctx, h, in, out)
}

func (h *driveFileHandle) Flush(ctx context.Context) syscall.Errno {
	if ctx == nil {
		return syscall.EINVAL
	}
	if h.writeMode && h.wrote.Load() && h.node != nil && h.node.state != nil && h.node.state.blobs != nil {
		if err := h.node.state.blobs.SyncLocalBlob(ctx, h.node.nodeID); err != nil {
			return mapWriteErrno(ctx, err)
		}
	}
	return 0
}

func (h *driveFileHandle) Fsync(ctx context.Context, flags uint32) syscall.Errno {
	return h.node.Fsync(ctx, h, flags)
}

func (h *driveFileHandle) Release(ctx context.Context) syscall.Errno {
	if !h.released.CompareAndSwap(false, true) || h.node == nil || h.node.state == nil {
		return 0
	}
	st := h.node.state
	if h.writeMode {
		if st.releaseOpenWrite(h.node.nodeID, h.wrote.Load()) {
			rCtx, cancel := releaseContext(ctx)
			st.scheduleNodeUpload(rCtx, h.node.nodeID)
			cancel()
		}
	}
	if st.handles != nil {
		st.handles.OnRelease(h.node.nodeID)
	}
	return 0
}

// Open permits read-only opens (with page caching for clean files) and writable
// opens when mount blobs are configured. Following Spike S04, Open(O_WRONLY)
// without O_TRUNC performs zero hydration and does not dirty SQLite/blobs until
// data is written or truncated.
func (d *DriveNode) Open(ctx context.Context, flags uint32) (gofusefs.FileHandle, uint32, syscall.Errno) {
	n, errno := d.loadActiveNode(ctx)
	if errno != 0 {
		if errno == syscall.ENOENT {
			if entry, ok := d.lookupTrashedEntry(); ok {
				if entry.IsDir {
					return nil, 0, syscall.EISDIR
				}
				if flags&(syscall.O_WRONLY|syscall.O_RDWR|syscall.O_APPEND|syscall.O_TRUNC) != 0 {
					return nil, 0, syscall.EACCES
				}
				return trashVirtualFileHandle{}, 0, 0
			}
		}
		return nil, 0, errno
	}
	if n.IsDir {
		return nil, 0, syscall.EISDIR
	}
	writeMode := flags&(syscall.O_WRONLY|syscall.O_RDWR|syscall.O_APPEND|syscall.O_TRUNC) != 0
	if writeMode {
		if d.state.blobs == nil || !n.CanEdit || n.IsWorkspaceStub {
			return nil, 0, writeErrno(n)
		}
	}

	fh := &driveFileHandle{node: d, writeMode: writeMode}
	if writeMode && flags&syscall.O_TRUNC != 0 {
		if _, err := d.state.blobs.TruncateLocal(ctx, d.nodeID, 0, time.Now().UnixNano()); err != nil {
			return nil, 0, mapWriteErrno(ctx, err)
		}
		fh.wrote.Store(true)
	}
	if writeMode {
		d.state.incOpenWrite(d.nodeID)
	}
	if d.state.handles != nil {
		d.state.handles.OnOpen(d.nodeID)
	}
	if writeMode || n.Dirty || n.DriveID == nil {
		return fh, 0, 0
	}
	return fh, fuse.FOPEN_KEEP_CACHE, 0
}

// Read serves file bytes or Workspace stub JSON via ContentReader.
func (d *DriveNode) Read(ctx context.Context, _ gofusefs.FileHandle, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	n, errno := d.loadActiveNode(ctx)
	if errno != 0 {
		if errno == syscall.ENOENT {
			if entry, ok := d.lookupTrashedEntry(); ok {
				if entry.IsDir {
					return nil, syscall.EISDIR
				}
				return fuse.ReadResultData(nil), 0
			}
		}
		return nil, errno
	}
	if n.IsDir {
		return nil, syscall.EISDIR
	}
	nr, err := d.state.reader.ReadAt(ctx, n, dest, off)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, mapReadErrno(ctx, err)
	}
	if nr == 0 {
		return fuse.ReadResultData(nil), 0
	}
	return fuse.ReadResultData(dest[:nr]), 0
}

// Flush delegates to FileFlusher on fh.
func (d *DriveNode) Flush(ctx context.Context, fh gofusefs.FileHandle) syscall.Errno {
	if ctx == nil {
		return syscall.EINVAL
	}
	if fl, ok := fh.(gofusefs.FileFlusher); ok {
		return fl.Flush(ctx)
	}
	return 0
}

// Release delegates to FileReleaser on fh so write handles schedule debounced
// uploads and HandleTracker decrements once per handle.
func (d *DriveNode) Release(ctx context.Context, fh gofusefs.FileHandle) syscall.Errno {
	if fr, ok := fh.(gofusefs.FileReleaser); ok {
		return fr.Release(ctx)
	}
	return 0
}

// Getxattr returns ENOTSUP for extended attributes.
func (d *DriveNode) Getxattr(_ context.Context, _ string, _ []byte) (uint32, syscall.Errno) {
	return 0, syscall.ENOTSUP
}

// Setxattr returns ENOTSUP for extended attributes.
func (d *DriveNode) Setxattr(_ context.Context, _ string, _ []byte, _ uint32) syscall.Errno {
	return syscall.ENOTSUP
}

// Listxattr returns ENOTSUP for extended attributes.
func (d *DriveNode) Listxattr(_ context.Context, _ []byte) (uint32, syscall.Errno) {
	return 0, syscall.ENOTSUP
}

// Removexattr returns ENOTSUP for extended attributes.
func (d *DriveNode) Removexattr(_ context.Context, _ string) syscall.Errno {
	return syscall.ENOTSUP
}

// Unlink deletes a local-only file or queues Drive trashed=true (INV-DATA-01).
func (d *DriveNode) Unlink(ctx context.Context, name string) syscall.Errno {
	return d.removeLocalChild(ctx, name, false)
}

// Rmdir removes an empty directory locally or queues Drive trashed=true (INV-DATA-01).
func (d *DriveNode) Rmdir(ctx context.Context, name string) syscall.Errno {
	return d.removeLocalChild(ctx, name, true)
}

func (d *DriveNode) removeLocalChild(ctx context.Context, name string, expectDir bool) syscall.Errno {
	if ctx == nil {
		return syscall.EINVAL
	}
	if d.state == nil || d.state.blobs == nil {
		return d.removeChildErrno(ctx, name)
	}
	if d.nodeID == store.RootNodeID && d.state.trash != nil && name == d.state.trash.dirName() {
		return syscall.EACCES
	}
	if errno := validateFSPOSIXName(name); errno != 0 {
		return errno
	}
	res, err := d.state.blobs.TrashOrDeleteLocalChild(ctx, d.nodeID, name, expectDir)
	if err != nil {
		return mapWriteErrno(ctx, err)
	}
	if res.QueuedTrash {
		d.state.notifyUpload()
	}
	return 0
}

func (d *DriveNode) removeChildErrno(ctx context.Context, name string) syscall.Errno {
	if ctx == nil {
		return syscall.EINVAL
	}
	parent, errno := d.loadActiveNode(ctx)
	if errno != 0 {
		return errno
	}
	child, err := d.state.store.LookupChild(ctx, d.nodeID, name)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return syscall.ENOENT
		}
		return mapStoreErrno(ctx, err)
	}
	if !parent.CanEdit || !child.CanEdit || !child.CanTrash {
		return syscall.EACCES
	}
	return syscall.EROFS
}

// Symlink rejects symlink creation with EPERM.
func (d *DriveNode) Symlink(_ context.Context, _, _ string, _ *fuse.EntryOut) (*gofusefs.Inode, syscall.Errno) {
	return nil, syscall.EPERM
}

// Link rejects hardlink creation with EPERM.
func (d *DriveNode) Link(_ context.Context, _ gofusefs.InodeEmbedder, _ string, _ *fuse.EntryOut) (*gofusefs.Inode, syscall.Errno) {
	return nil, syscall.EPERM
}

// Mknod rejects special device node creation with EPERM.
func (d *DriveNode) Mknod(_ context.Context, _ string, _ uint32, _ uint32, _ *fuse.EntryOut) (*gofusefs.Inode, syscall.Errno) {
	return nil, syscall.EPERM
}

func mapStoreErrno(ctx context.Context, err error) syscall.Errno {
	if ctx != nil && ctx.Err() != nil && errors.Is(ctx.Err(), context.Canceled) {
		return syscall.EINTR
	}
	if errors.Is(err, syscall.EINTR) || errors.Is(err, context.Canceled) {
		return syscall.EINTR
	}
	return syscall.EIO
}

func mapReadErrno(ctx context.Context, err error) syscall.Errno {
	switch {
	case errors.Is(err, syscall.EACCES):
		return syscall.EACCES
	case errors.Is(err, syscall.ENOENT), errors.Is(err, store.ErrNotFound):
		return syscall.ENOENT
	case errors.Is(err, syscall.EINVAL):
		return syscall.EINVAL
	case errors.Is(err, syscall.EISDIR):
		return syscall.EISDIR
	case errors.Is(err, syscall.EINTR):
		return syscall.EINTR
	case ctx != nil && ctx.Err() != nil && errors.Is(ctx.Err(), context.Canceled):
		return syscall.EINTR
	default:
		return syscall.EIO
	}
}

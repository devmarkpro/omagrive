package fs

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"sync"
	"syscall"
	"time"

	gofusefs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/devmarkpro/omagrive/daemon/internal/config"
	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

// DefaultUploadDebounce delays background upload enqueue after handle Release
// to coalesce rapid editor write-close-reopen bursts (design.md §4).
const DefaultUploadDebounce = 1500 * time.Millisecond

// WriteHydrator hydrates full clean Drive-backed files prior to partial local writes.
type WriteHydrator interface {
	HydrateForWrite(ctx context.Context, node store.Node) error
}

// UploadNotifier wakes the background upload worker without coupling fs to syncer/drive.
type UploadNotifier interface {
	Notify()
}

type mountState struct {
	store          *store.Store
	reader         ContentReader
	blobs          *store.BlobStore
	hydrator       WriteHydrator
	handles        OpenHandleTracker
	notifier       UploadNotifier
	uploadDebounce time.Duration
	logger         *slog.Logger

	openWriteMu     sync.Mutex
	openWriteCounts map[int64]int
}

func newMountState(opts MountOptions, logger *slog.Logger) *mountState {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, config.NewLoggerOptions(slog.LevelInfo)))
	}
	hydrator := opts.Hydrator
	if hydrator == nil {
		if h, ok := opts.Reader.(WriteHydrator); ok {
			hydrator = h
		}
	}
	debounce := opts.UploadDebounce
	if debounce == 0 {
		debounce = DefaultUploadDebounce
	} else if debounce < 0 {
		debounce = 0
	}
	return &mountState{
		store:           opts.Store,
		reader:          opts.Reader,
		blobs:           opts.Blobs,
		hydrator:        hydrator,
		handles:         opts.HandleTracker,
		notifier:        opts.UploadNotifier,
		uploadDebounce:  debounce,
		logger:          logger,
		openWriteCounts: make(map[int64]int),
	}
}

func (s *mountState) incOpenWrite(nodeID int64) {
	s.openWriteMu.Lock()
	s.openWriteCounts[nodeID]++
	s.openWriteMu.Unlock()
}

func (s *mountState) decOpenWrite(nodeID int64) {
	s.openWriteMu.Lock()
	if cur := s.openWriteCounts[nodeID]; cur <= 1 {
		delete(s.openWriteCounts, nodeID)
	} else {
		s.openWriteCounts[nodeID] = cur - 1
	}
	s.openWriteMu.Unlock()
}

func (s *mountState) openWriteCount(nodeID int64) int {
	s.openWriteMu.Lock()
	cnt := s.openWriteCounts[nodeID]
	s.openWriteMu.Unlock()
	return cnt
}

func (s *mountState) hasOpenWrite(nodeID int64) bool {
	return s.openWriteCount(nodeID) > 0
}

func (s *mountState) notifyUpload() {
	if s.notifier != nil {
		s.notifier.Notify()
	}
}

func (s *mountState) scheduleNodeUpload(ctx context.Context, nodeID int64) {
	if _, err := s.store.EnqueueOrCoalesceContentUpload(ctx, nodeID, s.uploadDebounce); err != nil {
		if !errors.Is(err, store.ErrNotFound) {
			s.logger.Warn("enqueue debounced upload failed", "node_id", nodeID, "error", err)
		}
		return
	}
	s.notifyUpload()
}

func (s *mountState) hydrateForWrite(ctx context.Context, node store.Node) error {
	if s.hydrator == nil {
		return store.ErrIncompleteHydration
	}
	return s.hydrator.HydrateForWrite(ctx, node)
}

func releaseContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx != nil && ctx.Err() == nil {
		return ctx, func() {}
	}
	return context.WithTimeout(context.Background(), 5*time.Second)
}

func (d *DriveNode) fillNodeAttr(n store.Node, out *fuse.Attr) syscall.Errno {
	fillAttr(n, out)
	if n.IsDir || d.state == nil || d.state.blobs == nil {
		return 0
	}
	if !n.Dirty && n.DriveID != nil && !d.state.hasOpenWrite(n.NodeID) {
		return 0
	}
	sz, blobMTime, exists, err := d.state.blobs.StatLocalBlob(n.NodeID)
	if err != nil {
		if errors.Is(err, store.ErrBlobSymlink) {
			return syscall.EIO
		}
		return syscall.EIO
	}
	if !exists {
		return 0
	}
	if sz > 0 {
		out.Size = uint64(sz)
		out.Blocks = (out.Size + 511) / 512
	} else {
		out.Size = 0
		out.Blocks = 0
	}
	if blobMTime > 0 {
		sec, nsec := splitUnixNano(blobMTime)
		out.Mtime = sec
		out.Mtimensec = nsec
		out.Ctime = sec
		out.Ctimensec = nsec
	}
	return 0
}

func (d *DriveNode) prepareParentMutate(ctx context.Context, name string) (store.Node, syscall.Errno) {
	if ctx == nil {
		return store.Node{}, syscall.EINVAL
	}
	parent, errno := d.loadActiveNode(ctx)
	if errno != 0 {
		return store.Node{}, errno
	}
	if !parent.IsDir {
		return store.Node{}, syscall.ENOTDIR
	}
	if d.state.blobs == nil || !parent.CanEdit || parent.IsWorkspaceStub {
		return store.Node{}, writeErrno(parent)
	}
	if nameErrno := validateFSPOSIXName(name); nameErrno != 0 {
		return store.Node{}, nameErrno
	}
	return parent, 0
}

// Create creates a new local file row + 0600 local blob and returns a writable handle.
func (d *DriveNode) Create(ctx context.Context, name string, _ uint32, _ uint32, out *fuse.EntryOut) (*gofusefs.Inode, gofusefs.FileHandle, uint32, syscall.Errno) {
	if _, errno := d.prepareParentMutate(ctx, name); errno != 0 {
		return nil, nil, 0, errno
	}
	nowNano := time.Now().UnixNano()
	node, err := d.state.store.CreateLocalNode(ctx, d.nodeID, name, false, nowNano, false)
	if err != nil {
		return nil, nil, 0, mapWriteErrno(ctx, err)
	}
	if err := d.state.blobs.CreateEmptyDirtyBlob(ctx, node.NodeID); err != nil {
		_ = d.state.store.DeleteLocalNodeIfUnuploaded(ctx, node.NodeID)
		return nil, nil, 0, mapWriteErrno(ctx, err)
	}
	if node.NodeID <= store.RootNodeID {
		return nil, nil, 0, syscall.EIO
	}
	if errno := d.fillNodeAttr(node, &out.Attr); errno != 0 {
		return nil, nil, 0, errno
	}
	out.SetEntryTimeout(time.Second)
	out.SetAttrTimeout(time.Second)

	childOps := newDriveNode(node.NodeID, d.state)
	inode := d.NewInode(ctx, childOps, gofusefs.StableAttr{
		Mode: childStableMode(node),
		Ino:  uint64(node.NodeID),
	})
	fh := &driveFileHandle{node: childOps, writeMode: true}
	fh.wrote.Store(true)
	d.state.incOpenWrite(node.NodeID)
	if d.state.handles != nil {
		d.state.handles.OnOpen(node.NodeID)
	}
	return inode, fh, 0, 0
}

// Mkdir creates a new local directory row, immediately queues a Drive folder creation,
// and notifies the background Uploader.
func (d *DriveNode) Mkdir(ctx context.Context, name string, _ uint32, out *fuse.EntryOut) (*gofusefs.Inode, syscall.Errno) {
	if _, errno := d.prepareParentMutate(ctx, name); errno != 0 {
		return nil, errno
	}
	node, err := d.state.store.CreateLocalNode(ctx, d.nodeID, name, true, time.Now().UnixNano(), true)
	if err != nil {
		return nil, mapWriteErrno(ctx, err)
	}
	d.state.notifyUpload()

	if node.NodeID <= store.RootNodeID {
		return nil, syscall.EIO
	}
	if errno := d.fillNodeAttr(node, &out.Attr); errno != 0 {
		return nil, errno
	}
	out.SetEntryTimeout(time.Second)
	out.SetAttrTimeout(time.Second)

	childOps := newDriveNode(node.NodeID, d.state)
	inode := d.NewInode(ctx, childOps, gofusefs.StableAttr{
		Mode: childStableMode(node),
		Ino:  uint64(node.NodeID),
	})
	return inode, 0
}

// Write modifies local file content, hydrating uncached clean Drive-backed files
// first before applying partial local edits.
func (d *DriveNode) Write(ctx context.Context, fh gofusefs.FileHandle, data []byte, off int64) (uint32, syscall.Errno) {
	if ctx == nil {
		return 0, syscall.EINVAL
	}
	if h, ok := fh.(*driveFileHandle); ok && !h.writeMode {
		return 0, syscall.EBADF
	}
	node, errno := d.loadActiveNode(ctx)
	if errno != 0 {
		return 0, errno
	}
	if node.IsDir {
		return 0, syscall.EISDIR
	}
	if d.state.blobs == nil || !node.CanEdit || node.IsWorkspaceStub {
		return 0, writeErrno(node)
	}

	nowNano := time.Now().UnixNano()
	written, _, err := d.state.blobs.WriteLocalAt(ctx, node.NodeID, data, off, nowNano)
	if errors.Is(err, store.ErrIncompleteHydration) {
		if hErr := d.state.hydrateForWrite(ctx, node); hErr != nil {
			return 0, mapWriteErrno(ctx, hErr)
		}
		written, _, err = d.state.blobs.WriteLocalAt(ctx, node.NodeID, data, off, nowNano)
	}
	if err != nil {
		return 0, mapWriteErrno(ctx, err)
	}
	if written < 0 || int64(written) > math.MaxUint32 {
		return 0, syscall.EIO
	}
	if h, ok := fh.(*driveFileHandle); ok && h != nil {
		h.wrote.Store(true)
	} else {
		d.state.scheduleNodeUpload(ctx, node.NodeID)
	}
	return uint32(written), 0
}

// Fsync flushes dirty local blob bytes/metadata to disk (INV-STORE-01) without
// waiting on background Drive uploads.
func (d *DriveNode) Fsync(ctx context.Context, _ gofusefs.FileHandle, _ uint32) syscall.Errno {
	if _, errno := d.loadActiveNode(ctx); errno != 0 {
		return errno
	}
	if d.state.blobs == nil {
		return 0
	}
	if err := d.state.blobs.SyncLocalBlob(ctx, d.nodeID); err != nil {
		return mapWriteErrno(ctx, err)
	}
	return 0
}

// Setattr handles truncate (0 without download, >0 with full hydration if needed),
// mtime/utimens updates, and Spike S04 chmod/chown no-ops, returning full AttrOut.
func (d *DriveNode) Setattr(ctx context.Context, fh gofusefs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	if ctx == nil || in == nil {
		return syscall.EINVAL
	}
	node, errno := d.loadActiveNode(ctx)
	if errno != 0 {
		return errno
	}
	if d.state.blobs == nil || !node.CanEdit || node.IsWorkspaceStub {
		return writeErrno(node)
	}

	newSize, hasSize := in.GetSize()
	if hasSize {
		if node.IsDir {
			return syscall.EISDIR
		}
		if newSize > math.MaxInt64 {
			return syscall.EFBIG
		}
		var err error
		node, err = d.truncateNodeForSetattr(ctx, node, int64(newSize))
		if err != nil {
			return mapWriteErrno(ctx, err)
		}
		if h, ok := fh.(*driveFileHandle); ok && h != nil && h.writeMode {
			h.wrote.Store(true)
		} else if d.state.openWriteCount(node.NodeID) == 0 {
			d.state.scheduleNodeUpload(ctx, node.NodeID)
		}
	}

	mtime, hasMTime := in.GetMTime()
	if !hasMTime && in.Valid&fuse.FATTR_MTIME_NOW != 0 {
		mtime = time.Now()
		hasMTime = true
	}
	if hasMTime {
		mtimeNano := mtime.UnixNano()
		updated, err := d.state.store.UpdateNodeMTime(ctx, node.NodeID, mtimeNano, !hasSize)
		if err != nil {
			return mapWriteErrno(ctx, err)
		}
		if err := d.state.blobs.SetLocalBlobMTime(ctx, node.NodeID, mtimeNano); err != nil {
			return mapWriteErrno(ctx, err)
		}
		node = updated
		if !hasSize && node.DriveID != nil && !node.Dirty {
			d.state.notifyUpload()
		}
	}

	// Spike S04: chmod / chown / atime changes are POSIX no-ops on Drive files.
	if errno := d.fillNodeAttr(node, &out.Attr); errno != 0 {
		return errno
	}
	out.SetTimeout(time.Second)
	return 0
}

func (d *DriveNode) truncateNodeForSetattr(ctx context.Context, node store.Node, targetSize int64) (store.Node, error) {
	if targetSize < 0 {
		return store.Node{}, syscall.EINVAL
	}
	nowNano := time.Now().UnixNano()
	updated, err := d.state.blobs.TruncateLocal(ctx, node.NodeID, targetSize, nowNano)
	if errors.Is(err, store.ErrIncompleteHydration) && targetSize > 0 {
		if hErr := d.state.hydrateForWrite(ctx, node); hErr != nil {
			return store.Node{}, hErr
		}
		updated, err = d.state.blobs.TruncateLocal(ctx, node.NodeID, targetSize, nowNano)
	}
	return updated, err
}

func validateFSPOSIXName(name string) syscall.Errno {
	if len(name) > store.MaxPOSIXNameBytes {
		return syscall.ENAMETOOLONG
	}
	if !store.IsValidPOSIXName(name) {
		return syscall.EINVAL
	}
	return 0
}

func mapWriteErrno(ctx context.Context, err error) syscall.Errno {
	switch {
	case err == nil:
		return 0
	case errors.Is(err, store.ErrAlreadyExists):
		return syscall.EEXIST
	case errors.Is(err, store.ErrNotDir):
		return syscall.ENOTDIR
	case errors.Is(err, store.ErrIsDir):
		return syscall.EISDIR
	case errors.Is(err, store.ErrPermission):
		return syscall.EACCES
	case errors.Is(err, store.ErrNotFound):
		return syscall.ENOENT
	case errors.Is(err, store.ErrNotEmpty):
		return syscall.ENOTEMPTY
	case errors.Is(err, store.ErrIncompleteHydration), errors.Is(err, store.ErrBlobSymlink):
		return syscall.EIO
	case errors.Is(err, syscall.ENOSPC):
		return syscall.ENOSPC
	case errors.Is(err, syscall.ENAMETOOLONG):
		return syscall.ENAMETOOLONG
	case errors.Is(err, syscall.EROFS):
		return syscall.EROFS
	default:
		return mapReadErrno(ctx, err)
	}
}

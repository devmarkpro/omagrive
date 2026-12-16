package fs

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"path/filepath"
	"strings"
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

const defaultEnqueueRetryInterval = 250 * time.Millisecond

type mountState struct {
	store          *store.Store
	reader         ContentReader
	blobs          *store.BlobStore
	hydrator       WriteHydrator
	handles        OpenHandleTracker
	notifier       UploadNotifier
	moveObserver   MoveObserver
	trash          *trashManager
	reattach       *reattachTable
	now            func() time.Time
	uploadDebounce time.Duration
	logger         *slog.Logger

	openWriteMu        sync.Mutex
	openWriteCounts    map[int64]int
	pendingDirtyUpload map[int64]bool

	enqueueRetryInterval time.Duration
	retryMu              sync.Mutex
	retryStarted         bool
	retryStopped         bool
	retryStopCh          chan struct{}
	retryWakeCh          chan struct{}
	retryWG              sync.WaitGroup
}

func newMountState(opts MountOptions, logger *slog.Logger) (*mountState, error) {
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
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	st := &mountState{
		store:                opts.Store,
		reader:               opts.Reader,
		blobs:                opts.Blobs,
		hydrator:             hydrator,
		handles:              opts.HandleTracker,
		notifier:             opts.UploadNotifier,
		moveObserver:         opts.MoveObserver,
		now:                  nowFn,
		uploadDebounce:       debounce,
		logger:               logger,
		openWriteCounts:      make(map[int64]int),
		pendingDirtyUpload:   make(map[int64]bool),
		enqueueRetryInterval: defaultEnqueueRetryInterval,
		retryStopCh:          make(chan struct{}),
		retryWakeCh:          make(chan struct{}, 1),
	}
	if opts.Blobs != nil {
		trashDir := strings.TrimSpace(opts.TrashDir)
		if trashDir == "" {
			if blobsDir := opts.Blobs.Dir(); blobsDir != "" {
				trashDir = filepath.Join(filepath.Dir(blobsDir), "trash")
			}
		}
		tm, err := newTrashManager(trashDir, nowFn, logger)
		if err != nil {
			return nil, err
		}
		st.trash = tm
		st.reattach = newReattachTable(opts.ReattachWindow, nowFn, st.onReattachExpired)
	}
	return st, nil
}

func (s *mountState) onReattachExpired(driveID string) {
	if s == nil || s.store == nil || driveID == "" {
		return
	}
	ctx, cancel := newDetachedTimeout(5 * time.Second)
	defer cancel()
	nowNano := s.now().UnixNano()
	did := driveID
	if _, err := s.store.EnqueueUploadOp(ctx, store.UploadOp{
		OpType:        store.UploadOpTrash,
		TargetDriveID: &did,
		PayloadJSON:   "{}",
		CreatedAt:     nowNano,
		RetryAfter:    nowNano,
	}); err != nil {
		s.logger.Debug("enqueue expired reattach trash failed", "drive_id", driveID, "error", err)
		return
	}
	s.notifyUpload()
}

func (s *mountState) stop() {
	if s == nil {
		return
	}
	s.reattach.stop()
	s.retryMu.Lock()
	if s.retryStopped {
		s.retryMu.Unlock()
		return
	}
	s.retryStopped = true
	if s.retryStopCh != nil {
		close(s.retryStopCh)
	}
	s.retryMu.Unlock()
	s.retryWG.Wait()
}

func (s *mountState) incOpenWrite(nodeID int64) {
	s.openWriteMu.Lock()
	s.openWriteCounts[nodeID]++
	s.openWriteMu.Unlock()
}

func (s *mountState) hasOpenWriteHandles(nodeID int64) bool {
	s.openWriteMu.Lock()
	defer s.openWriteMu.Unlock()
	return s.openWriteCounts[nodeID] > 0
}

func (s *mountState) markPendingDirtyUpload(nodeID int64) {
	s.openWriteMu.Lock()
	if s.openWriteCounts[nodeID] > 0 {
		s.pendingDirtyUpload[nodeID] = true
	}
	s.openWriteMu.Unlock()
}

func (s *mountState) releaseOpenWrite(nodeID int64, handleWrote bool) bool {
	s.openWriteMu.Lock()
	defer s.openWriteMu.Unlock()
	if handleWrote {
		s.pendingDirtyUpload[nodeID] = true
	}
	cur := s.openWriteCounts[nodeID]
	if cur <= 1 {
		delete(s.openWriteCounts, nodeID)
		if s.pendingDirtyUpload[nodeID] {
			delete(s.pendingDirtyUpload, nodeID)
			return true
		}
		return false
	}
	s.openWriteCounts[nodeID] = cur - 1
	return false
}

func (s *mountState) markSetattrDirtyAndShouldSchedule(nodeID int64) bool {
	s.openWriteMu.Lock()
	defer s.openWriteMu.Unlock()
	if s.openWriteCounts[nodeID] > 0 {
		s.pendingDirtyUpload[nodeID] = true
		return false
	}
	delete(s.pendingDirtyUpload, nodeID)
	return true
}

func (s *mountState) notifyUpload() {
	if s.notifier != nil {
		s.notifier.Notify()
	}
}

func (s *mountState) putReattach(parentID int64, name string, meta store.ReattachMetadata) {
	s.reattach.put(parentID, name, meta)
}

func (s *mountState) consumeReattach(parentID int64, name string) (store.ReattachMetadata, time.Time, bool) {
	return s.reattach.consume(parentID, name)
}

func (s *mountState) restoreReattach(parentID int64, name string, meta store.ReattachMetadata, expiresAt time.Time) {
	s.reattach.restore(parentID, name, meta, expiresAt)
}

func (s *mountState) ensureEnqueueRetryLoop() {
	s.retryMu.Lock()
	if !s.retryStopped && !s.retryStarted && s.retryStopCh != nil {
		s.retryStarted = true
		s.retryWG.Add(1)
		go s.runEnqueueRetryLoop()
	}
	stopped := s.retryStopped
	s.retryMu.Unlock()
	if !stopped && s.retryWakeCh != nil {
		select {
		case s.retryWakeCh <- struct{}{}:
		default:
		}
	}
}

func (s *mountState) hasPendingRetryNodes() bool {
	s.openWriteMu.Lock()
	defer s.openWriteMu.Unlock()
	for id, dirty := range s.pendingDirtyUpload {
		if dirty && s.openWriteCounts[id] == 0 {
			return true
		}
	}
	return false
}

func (s *mountState) retryPendingEnqueues(ctx context.Context) {
	s.openWriteMu.Lock()
	var ids []int64
	for id, dirty := range s.pendingDirtyUpload {
		if dirty && s.openWriteCounts[id] == 0 {
			delete(s.pendingDirtyUpload, id)
			ids = append(ids, id)
		}
	}
	s.openWriteMu.Unlock()

	for i, id := range ids {
		select {
		case <-s.retryStopCh:
			s.openWriteMu.Lock()
			for _, rem := range ids[i:] {
				s.pendingDirtyUpload[rem] = true
			}
			s.openWriteMu.Unlock()
			return
		default:
		}
		_ = s.enqueueDirtyUpload(ctx, id, false)
	}
}

func (s *mountState) runEnqueueRetryLoop() {
	defer s.retryWG.Done()
	interval := s.enqueueRetryInterval
	if interval <= 0 {
		interval = defaultEnqueueRetryInterval
	}
	for {
		if !s.hasPendingRetryNodes() {
			select {
			case <-s.retryStopCh:
				return
			case <-s.retryWakeCh:
			}
		}
		timer := time.NewTimer(interval)
		select {
		case <-s.retryStopCh:
			timer.Stop()
			return
		case <-timer.C:
		}
		select {
		case <-s.retryStopCh:
			return
		default:
		}
		ctx, cancel := newDetachedTimeout(5 * time.Second)
		s.retryPendingEnqueues(ctx)
		cancel()
	}
}

func (s *mountState) enqueueContentUploadWithDelay(ctx context.Context, nodeID int64, delay time.Duration, wakeRetry bool) bool {
	if s.store == nil {
		return true
	}
	if _, err := s.store.EnqueueOrCoalesceContentUpload(ctx, nodeID, delay); err != nil {
		if errors.Is(err, store.ErrNotFound) || errors.Is(err, store.ErrIsDir) ||
			errors.Is(err, store.ErrPermission) || errors.Is(err, store.ErrNotDirty) ||
			errors.Is(err, store.ErrIgnoredTemp) {
			return true
		}
		s.logger.Warn("enqueue debounced upload failed", "node_id", nodeID, "error", err)
		s.openWriteMu.Lock()
		s.pendingDirtyUpload[nodeID] = true
		s.openWriteMu.Unlock()
		if wakeRetry {
			s.ensureEnqueueRetryLoop()
		}
		return false
	}
	s.notifyUpload()
	return true
}

func (s *mountState) enqueueDirtyUpload(ctx context.Context, nodeID int64, wakeRetry bool) bool {
	return s.enqueueContentUploadWithDelay(ctx, nodeID, s.uploadDebounce, wakeRetry)
}

func (s *mountState) enqueueImmediateContentUpload(ctx context.Context, nodeID int64) {
	uCtx, cancel := releaseContext(ctx)
	_ = s.enqueueContentUploadWithDelay(uCtx, nodeID, 0, true)
	cancel()
}

func (s *mountState) scheduleNodeUpload(ctx context.Context, nodeID int64) bool {
	return s.enqueueDirtyUpload(ctx, nodeID, true)
}

func (s *mountState) hydrateForWrite(ctx context.Context, node store.Node) error {
	if s.hydrator == nil {
		return store.ErrIncompleteHydration
	}
	return s.hydrator.HydrateForWrite(ctx, node)
}

func newDetachedTimeout(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}

func releaseContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx != nil {
		return context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	}
	return newDetachedTimeout(5 * time.Second)
}

func (d *DriveNode) fillNodeAttr(n store.Node, out *fuse.Attr) syscall.Errno {
	fillAttr(n, out)
	if n.IsDir || d.state == nil || d.state.blobs == nil {
		return 0
	}
	if !n.Dirty && n.DriveID != nil {
		return 0
	}
	sz, blobMTime, exists, err := d.state.blobs.StatLocalBlob(n.NodeID)
	if err != nil {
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
	sec, nsec := splitUnixNano(blobMTime)
	out.Mtime = sec
	out.Mtimensec = nsec
	out.Ctime = sec
	out.Ctimensec = nsec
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
	if d.nodeID == store.RootNodeID && d.state.trash != nil && name == d.state.trash.dirName() {
		return store.Node{}, syscall.EEXIST
	}
	return parent, 0
}

// Create creates a new local file row + 0600 local blob and returns a writable handle.
func (d *DriveNode) Create(ctx context.Context, name string, _ uint32, _ uint32, out *fuse.EntryOut) (*gofusefs.Inode, gofusefs.FileHandle, uint32, syscall.Errno) {
	if _, errno := d.prepareParentMutate(ctx, name); errno != 0 {
		return nil, nil, 0, errno
	}
	nowNano := d.state.now().UnixNano()
	reattachMeta, reattachExp, hasReattach := d.state.consumeReattach(d.nodeID, name)

	var (
		node store.Node
		err  error
	)
	if hasReattach {
		node, err = d.state.store.CreateLocalNodeWithReattach(ctx, d.nodeID, name, nowNano, reattachMeta)
		if err != nil {
			d.state.restoreReattach(d.nodeID, name, reattachMeta, reattachExp)
			return nil, nil, 0, mapWriteErrno(ctx, err)
		}
	} else {
		node, err = d.state.store.CreateLocalNode(ctx, d.nodeID, name, false, nowNano, false)
		if err != nil {
			return nil, nil, 0, mapWriteErrno(ctx, err)
		}
	}
	rollbackCreate := func() {
		rCtx, cancel := releaseContext(ctx)
		if hasReattach {
			if d.state.blobs != nil {
				_ = d.state.blobs.RollbackReattachedNode(rCtx, node.NodeID)
			} else {
				_ = d.state.store.RollbackReattachedNode(rCtx, node.NodeID)
			}
			d.state.restoreReattach(d.nodeID, name, reattachMeta, reattachExp)
		} else if d.state.blobs != nil {
			_ = d.state.blobs.DeleteUnuploadedLocalNode(rCtx, node.NodeID)
		} else {
			_ = d.state.store.DeleteLocalNodeIfUnuploaded(rCtx, node.NodeID)
		}
		cancel()
	}
	if node.NodeID <= store.RootNodeID {
		rollbackCreate()
		return nil, nil, 0, syscall.EIO
	}
	if err := d.state.blobs.CreateEmptyDirtyBlob(ctx, node.NodeID); err != nil {
		rollbackCreate()
		return nil, nil, 0, mapWriteErrno(ctx, err)
	}
	if errno := d.fillNodeAttr(node, &out.Attr); errno != 0 {
		rollbackCreate()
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
	if hasReattach && reattachMeta.PendingMetaOpType != "" {
		d.state.notifyUpload()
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

const maxWriteHydrationRetries = 4

func isRetryableWriteErr(err error) bool {
	return errors.Is(err, store.ErrIncompleteHydration) ||
		errors.Is(err, store.ErrDirtyNode) ||
		errors.Is(err, store.ErrStaleNodeVersion)
}

func (d *DriveNode) mutateWithHydrationRetry(
	ctx context.Context,
	allowHydrate bool,
	mutateFn func(node store.Node, nowNano int64) (store.Node, error),
) (store.Node, error) {
	if d.state.handles != nil {
		d.state.handles.OnOpen(d.nodeID)
		defer d.state.handles.OnRelease(d.nodeID)
	}
	var protector WriteHydrationProtector
	var protectedForHydration bool
	if allowHydrate && d.state.handles != nil {
		if wp, ok := d.state.handles.(WriteHydrationProtector); ok {
			protector = wp
			defer func() {
				if protectedForHydration {
					protector.EndWriteHydration(d.nodeID)
				}
			}()
		}
	}
	for attempt := 0; attempt <= maxWriteHydrationRetries; attempt++ {
		node, errno := d.loadActiveNode(ctx)
		if errno != 0 {
			return store.Node{}, errno
		}
		if node.IsDir {
			return store.Node{}, syscall.EISDIR
		}
		if d.state.blobs == nil || !node.CanEdit || node.IsWorkspaceStub {
			return store.Node{}, writeErrno(node)
		}

		updated, err := mutateFn(node, time.Now().UnixNano())
		if err == nil {
			return updated, nil
		}
		if attempt == maxWriteHydrationRetries || !isRetryableWriteErr(err) {
			return store.Node{}, err
		}

		fresh, fErrno := d.loadActiveNode(ctx)
		if fErrno != 0 {
			return store.Node{}, fErrno
		}
		if fresh.IsDir {
			return store.Node{}, syscall.EISDIR
		}
		if !fresh.CanEdit || fresh.IsWorkspaceStub {
			return store.Node{}, syscall.EACCES
		}
		if allowHydrate && !fresh.Dirty && fresh.DriveID != nil {
			if protector != nil && !protectedForHydration {
				protector.BeginWriteHydration(d.nodeID)
				protectedForHydration = true
			}
			if hErr := d.state.hydrateForWrite(ctx, fresh); hErr != nil {
				if !isRetryableWriteErr(hErr) {
					return store.Node{}, hErr
				}
			}
		}
	}
	return store.Node{}, store.ErrIncompleteHydration
}

// Write modifies local file content, hydrating uncached clean Drive-backed files
// first under HandleTracker eviction protection before applying partial local edits.
func (d *DriveNode) Write(ctx context.Context, fh gofusefs.FileHandle, data []byte, off int64) (uint32, syscall.Errno) {
	if ctx == nil {
		return 0, syscall.EINVAL
	}
	if h, ok := fh.(*driveFileHandle); ok && h != nil && !h.writeMode {
		return 0, syscall.EBADF
	}

	var written int
	if _, err := d.mutateWithHydrationRetry(ctx, true, func(node store.Node, nowNano int64) (store.Node, error) {
		n, updated, wErr := d.state.blobs.WriteLocalAt(ctx, node.NodeID, data, off, nowNano)
		if wErr == nil {
			written = n
		}
		return updated, wErr
	}); err != nil {
		return 0, mapWriteErrno(ctx, err)
	}

	if written < 0 || int64(written) > math.MaxUint32 {
		return 0, syscall.EIO
	}
	if h, ok := fh.(*driveFileHandle); ok && h != nil {
		h.wrote.Store(true)
	} else {
		d.state.scheduleNodeUpload(ctx, d.nodeID)
	}
	return uint32(written), 0
}

// Fsync flushes dirty local blob bytes and/or SQLite WAL metadata durability
// barriers to disk (INV-STORE-01) without waiting on background Drive uploads.
func (d *DriveNode) Fsync(ctx context.Context, _ gofusefs.FileHandle, _ uint32) syscall.Errno {
	if _, errno := d.loadActiveNode(ctx); errno != 0 {
		if errno == syscall.ENOENT {
			if _, ok := d.lookupTrashedEntry(); ok {
				return 0
			}
		}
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
		if errno == syscall.ENOENT {
			if entry, ok := d.lookupTrashedEntry(); ok {
				d.state.trash.fillVirtualEntryAttr(entry, &out.Attr)
				out.SetTimeout(time.Second)
				return 0
			}
		}
		return errno
	}
	if d.state.blobs == nil {
		return writeErrno(node)
	}
	editRequested := in.Valid&(fuse.FATTR_SIZE|fuse.FATTR_MTIME|fuse.FATTR_MTIME_NOW) != 0
	if editRequested && (!node.CanEdit || node.IsWorkspaceStub) {
		return writeErrno(node)
	}

	newSize, hasSize := in.GetSize()
	shouldScheduleUpload := false
	defer func() {
		if shouldScheduleUpload {
			d.state.scheduleNodeUpload(ctx, d.nodeID)
		}
	}()
	if hasSize {
		if node.IsDir {
			return syscall.EISDIR
		}
		if newSize > math.MaxInt64 {
			return syscall.EFBIG
		}
		var err error
		node, err = d.truncateNodeForSetattr(ctx, int64(newSize))
		if err != nil {
			return mapWriteErrno(ctx, err)
		}
		if h, ok := fh.(*driveFileHandle); ok && h != nil && h.writeMode {
			h.wrote.Store(true)
		} else {
			shouldScheduleUpload = d.state.markSetattrDirtyAndShouldSchedule(node.NodeID)
		}
	}

	mtime, hasMTime := in.GetMTime()
	if !hasMTime && in.Valid&fuse.FATTR_MTIME_NOW != 0 {
		mtime = time.Now()
		hasMTime = true
	}
	if hasMTime {
		mtimeNano := mtime.UnixNano()
		updated, err := d.state.blobs.UpdateNodeMTimeSynced(ctx, node.NodeID, mtimeNano, !hasSize)
		if err != nil {
			return mapWriteErrno(ctx, err)
		}
		node = updated
	}

	if !shouldScheduleUpload && hasMTime && !hasSize && node.DriveID != nil && !node.Dirty {
		d.state.notifyUpload()
	}

	// Spike S04: chmod / chown / atime changes are POSIX no-ops on Drive files.
	if errno := d.fillNodeAttr(node, &out.Attr); errno != 0 {
		return errno
	}
	out.SetTimeout(time.Second)
	return 0
}

func (d *DriveNode) truncateNodeForSetattr(ctx context.Context, targetSize int64) (store.Node, error) {
	if targetSize < 0 {
		return store.Node{}, syscall.EINVAL
	}
	return d.mutateWithHydrationRetry(ctx, targetSize > 0, func(node store.Node, nowNano int64) (store.Node, error) {
		return d.state.blobs.TruncateLocal(ctx, node.NodeID, targetSize, nowNano)
	})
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
	case errors.Is(err, syscall.EFBIG):
		return syscall.EFBIG
	case errors.Is(err, syscall.ENAMETOOLONG):
		return syscall.ENAMETOOLONG
	case errors.Is(err, syscall.EROFS):
		return syscall.EROFS
	default:
		return mapReadErrno(ctx, err)
	}
}

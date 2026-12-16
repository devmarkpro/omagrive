package fs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	gofusefs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"

	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

const defaultAccessFlushInterval = 15 * time.Second

var (
	// ErrMountpointNotEmpty indicates the target mount directory already contains entries.
	ErrMountpointNotEmpty = errors.New("mountpoint directory is not empty")
	// ErrMountpointBusy indicates a filesystem is already mounted at the target path.
	ErrMountpointBusy = errors.New("mountpoint is already mounted")
	// ErrInvalidMountpoint indicates the mountpoint path is missing, non-directory, or a symlink.
	ErrInvalidMountpoint = errors.New("invalid mountpoint")
)

// ContentReader abstracts file content reads (cached chunks, single-flight
// remote Range fetches, and Workspace stubs) so package fs never imports
// package drive directly (INV-FUSE-03).
type ContentReader interface {
	ReadAt(ctx context.Context, node store.Node, dst []byte, offset int64) (int, error)
}

// OpenHandleTracker observes regular-file open and release transitions so the
// cache evictor preserves active open blobs while still permitting hole-punching (INV-DATA-02).
type OpenHandleTracker interface {
	OnOpen(nodeID int64)
	OnRelease(nodeID int64)
}

// WriteHydrationProtector optionally extends OpenHandleTracker to exempt a
// node from sliding-window chunk hole-punching while a partial write or
// non-zero truncate hydrates an uncached clean file (INV-DATA-02).
type WriteHydrationProtector interface {
	BeginWriteHydration(nodeID int64)
	EndWriteHydration(nodeID int64)
}

// MoveObserver observes node moves/renames after commit so pin hydration or
// eviction decisions can react cleanly without coupling fs to cache/drive (INV-FUSE-03).
type MoveObserver interface {
	OnNodeMoved(ctx context.Context, nodeID int64, wasEffectivelyPinned bool) error
}

// MountOptions configures a live FUSE3 mount for OmaGDrive.
type MountOptions struct {
	Mountpoint          string
	Store               *store.Store
	Reader              ContentReader
	Blobs               *store.BlobStore
	Hydrator            WriteHydrator
	HandleTracker       OpenHandleTracker
	UploadNotifier      UploadNotifier
	MoveObserver        MoveObserver
	TrashDir            string
	ReattachWindow      time.Duration
	Now                 func() time.Time
	UploadDebounce      time.Duration
	AccessFlushInterval time.Duration
	Logger              *slog.Logger
	DebugFUSE           bool
	beforeAttachHook    func()
}

// MountedFS owns a live FUSE3 mount and its background access-time flusher.
type MountedFS struct {
	mountpoint string
	store      *store.Store
	state      *mountState
	server     *fuse.Server
	logger     *slog.Logger

	flushStopOnce sync.Once
	flushStop     chan struct{}
	flushDone     chan struct{}

	unmountMu sync.Mutex
	unmounted bool

	unmountFn func(context.Context, string, *fuse.Server) error
}

func newFlushContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 5*time.Second)
}

type ensureMountDeps struct {
	lstat        func(string) (os.FileInfo, error)
	mkdirAll     func(string, os.FileMode) error
	unmountStale func(context.Context, string) (bool, error)
	findMount    func(string) (MountEntry, bool, error)
	readDir      func(string) ([]os.DirEntry, error)
}

func defaultEnsureMountDeps() ensureMountDeps {
	return ensureMountDeps{
		lstat:        os.Lstat,
		mkdirAll:     os.MkdirAll,
		unmountStale: UnmountStale,
		findMount:    FindMount,
		readDir:      os.ReadDir,
	}
}

// EnsureMountpointEmpty creates mountpoint if absent, lazily detaches stale
// broken fuse.omagdrive mounts (ENOTCONN), and refuses non-empty directories,
// symlinks, non-directories, or paths already mounted.
func EnsureMountpointEmpty(ctx context.Context, mountpoint string) error {
	return ensureMountpointEmptyWith(ctx, mountpoint, defaultEnsureMountDeps())
}

func ensureMountpointEmptyWith(ctx context.Context, mountpoint string, deps ensureMountDeps) error {
	if ctx == nil {
		return errors.New("ensure mountpoint empty: context must not be nil")
	}
	trimmed := strings.TrimSpace(mountpoint)
	if trimmed == "" {
		return fmt.Errorf("%w: mountpoint must not be empty", ErrInvalidMountpoint)
	}
	cleanPath, err := filepath.Abs(trimmed)
	if err != nil {
		return fmt.Errorf("resolve mountpoint %q: %w", mountpoint, err)
	}

	info, err := deps.lstat(cleanPath)
	if err != nil {
		switch {
		case errors.Is(err, os.ErrNotExist):
			if mkErr := deps.mkdirAll(cleanPath, 0o750); mkErr != nil {
				return fmt.Errorf("create mountpoint %q: %w", cleanPath, mkErr)
			}
			info, err = deps.lstat(cleanPath)
			if err != nil {
				return fmt.Errorf("lstat created mountpoint %q: %w", cleanPath, err)
			}
		case errors.Is(err, syscall.ENOTCONN):
			unmounted, uErr := deps.unmountStale(ctx, cleanPath)
			if uErr != nil {
				return fmt.Errorf("recover stale mountpoint %q: %w", cleanPath, uErr)
			}
			if !unmounted {
				return fmt.Errorf("%w: %s is in ENOTCONN state and is not a %s mount", ErrInvalidMountpoint, cleanPath, omaGDriveFSType)
			}
			info, err = deps.lstat(cleanPath)
			if errors.Is(err, os.ErrNotExist) {
				if mkErr := deps.mkdirAll(cleanPath, 0o750); mkErr != nil {
					return fmt.Errorf("create mountpoint %q after stale unmount: %w", cleanPath, mkErr)
				}
				info, err = deps.lstat(cleanPath)
			}
			if err != nil {
				return fmt.Errorf("lstat mountpoint %q after stale unmount: %w", cleanPath, err)
			}
		default:
			return fmt.Errorf("lstat mountpoint %q: %w", cleanPath, err)
		}
	}

	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: %s must not be a symlink", ErrInvalidMountpoint, cleanPath)
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: %s is not a directory", ErrInvalidMountpoint, cleanPath)
	}
	if entry, mounted, mErr := deps.findMount(cleanPath); mErr != nil {
		return fmt.Errorf("check existing mounts at %q: %w", cleanPath, mErr)
	} else if mounted {
		return fmt.Errorf("%w: %s (fstype=%s)", ErrMountpointBusy, cleanPath, entry.FSType)
	}

	entries, err := deps.readDir(cleanPath)
	if err != nil {
		return fmt.Errorf("read mountpoint %q: %w", cleanPath, err)
	}
	if len(entries) > 0 {
		return fmt.Errorf("%w: %s", ErrMountpointNotEmpty, cleanPath)
	}
	return nil
}

// Mount attaches a read-only FUSE3 OmaGDrive filesystem at opts.Mountpoint.
func Mount(ctx context.Context, opts MountOptions) (*MountedFS, error) {
	if ctx == nil {
		return nil, errors.New("mount: context must not be nil")
	}
	if opts.Store == nil {
		return nil, errors.New("mount: Store must not be nil")
	}
	if opts.Reader == nil {
		return nil, errors.New("mount: Reader must not be nil")
	}
	trimmedMount := strings.TrimSpace(opts.Mountpoint)
	if trimmedMount == "" {
		return nil, fmt.Errorf("%w: mountpoint must not be empty", ErrInvalidMountpoint)
	}
	cleanMount, err := filepath.Abs(trimmedMount)
	if err != nil {
		return nil, fmt.Errorf("resolve mountpoint %q: %w", opts.Mountpoint, err)
	}

	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	flushInterval := opts.AccessFlushInterval
	if flushInterval <= 0 {
		flushInterval = defaultAccessFlushInterval
	}

	if _, err := opts.Store.GetNode(ctx, store.RootNodeID); err != nil {
		return nil, fmt.Errorf("load root node: %w", err)
	}
	mState, err := newMountState(opts, logger)
	if err != nil {
		return nil, fmt.Errorf("initialize mount state: %w", err)
	}
	cleanupState := true
	defer func() {
		if cleanupState {
			mState.stop()
		}
	}()
	rootNode := newDriveNode(store.RootNodeID, mState)
	uid, gid := currentUIDGID()
	entryTimeout := time.Second
	attrTimeout := time.Second
	fuseOpts := &gofusefs.Options{
		MountOptions: fuse.MountOptions{
			Name:          "omagdrive",
			FsName:        "omagdrive",
			AllowOther:    false,
			DisableXAttrs: false,
			Debug:         opts.DebugFUSE,
		},
		EntryTimeout:    &entryTimeout,
		AttrTimeout:     &attrTimeout,
		UID:             uid,
		GID:             gid,
		NullPermissions: false,
		RootStableAttr: &gofusefs.StableAttr{
			Mode: fuse.S_IFDIR,
			Ino:  uint64(store.RootNodeID),
		},
	}

	if err := EnsureMountpointEmpty(ctx, cleanMount); err != nil {
		return nil, err
	}

	dirFD, err := unix.Open(cleanMount, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open mountpoint %q: %w", cleanMount, err)
	}
	if dirFD < 0 {
		return nil, fmt.Errorf("open mountpoint %q: invalid file descriptor", cleanMount)
	}
	dirFDClosed := false
	closeDirFD := func() {
		if !dirFDClosed {
			dirFDClosed = true
			_ = unix.Close(dirFD)
		}
	}
	defer closeDirFD()

	empty, emptyErr := checkUnderlyingDirEmpty(dirFD, cleanMount)
	if emptyErr != nil {
		return nil, fmt.Errorf("verify mountpoint %q is empty: %w", cleanMount, emptyErr)
	}
	if !empty {
		return nil, fmt.Errorf("%w: %s", ErrMountpointNotEmpty, cleanMount)
	}
	if opts.beforeAttachHook != nil {
		opts.beforeAttachHook()
	}

	server, err := gofusefs.Mount(cleanMount, rootNode, fuseOpts)
	if err != nil {
		return nil, fmt.Errorf("fuse mount %q: %w", cleanMount, err)
	}

	stillEmpty, postErr := checkUnderlyingDirEmpty(dirFD, cleanMount)
	closeDirFD()
	if postErr != nil || !stillEmpty {
		rollbackErr := unmountServerWithFallback(ctx, cleanMount, server)
		var validationErr error
		if postErr != nil {
			validationErr = fmt.Errorf("verify mountpoint %q after attach: %w", cleanMount, postErr)
		} else {
			validationErr = fmt.Errorf("%w: %s", ErrMountpointNotEmpty, cleanMount)
		}
		if rollbackErr != nil {
			cleanupState = false
			return nil, errors.Join(validationErr, fmt.Errorf("rollback unmount %q: %w", cleanMount, rollbackErr))
		}
		return nil, validationErr
	}

	cleanupState = false
	m := &MountedFS{
		mountpoint: cleanMount,
		store:      opts.Store,
		state:      mState,
		server:     server,
		logger:     logger,
		flushStop:  make(chan struct{}),
		flushDone:  make(chan struct{}),
	}
	go m.runAccessFlusher(flushInterval)
	return m, nil
}

func checkUnderlyingDirEmpty(dirFD int, path string) (bool, error) {
	dupFD, err := unix.FcntlInt(uintptr(dirFD), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return false, err
	}
	if dupFD < 0 {
		return false, fmt.Errorf("dup fd %q: negative fd", path)
	}
	dupFile := os.NewFile(uintptr(dupFD), path)
	defer func() { _ = dupFile.Close() }()

	if _, err := unix.Seek(dupFD, 0, io.SeekStart); err != nil {
		return false, err
	}
	names, err := dupFile.Readdirnames(1)
	if errors.Is(err, io.EOF) {
		return len(names) == 0, nil
	}
	if err != nil {
		return false, err
	}
	return len(names) == 0, nil
}

// Mountpoint returns the resolved mount directory path.
func (m *MountedFS) Mountpoint() string {
	return m.mountpoint
}

func (m *MountedFS) runAccessFlusher(interval time.Duration) {
	defer close(m.flushDone)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			flushCtx, cancel := newFlushContext()
			if err := m.store.FlushAccessTimes(flushCtx); err != nil {
				m.logger.Warn("flush access times failed", "error", err)
			}
			cancel()
		case <-m.flushStop:
			return
		}
	}
}

func (m *MountedFS) stopFlusher(ctx context.Context) {
	m.flushStopOnce.Do(func() {
		close(m.flushStop)
	})
	select {
	case <-m.flushDone:
	case <-ctx.Done():
	}
	if ctx.Err() == nil {
		if err := m.store.FlushAccessTimes(ctx); err != nil {
			m.logger.Warn("final flush access times failed", "error", err)
		}
	}
}

// Unmount stops access-time flushing and cleanly unmounts the FUSE server,
// falling back to lazy fusermount3 -u -z when busy open handles keep the mount
// active (without blocking on Server.Wait in the lazy-unmount branch).
func (m *MountedFS) Unmount(ctx context.Context) error {
	if ctx == nil {
		return errors.New("unmount: context must not be nil")
	}

	m.unmountMu.Lock()
	defer m.unmountMu.Unlock()

	if m.unmounted {
		return nil
	}

	m.stopFlusher(ctx)

	unmountFn := m.unmountFn
	if unmountFn == nil {
		unmountFn = unmountServerWithFallback
	}
	if err := unmountFn(ctx, m.mountpoint, m.server); err != nil {
		return err
	}
	m.unmounted = true
	if m.state != nil {
		m.state.stop()
	}
	return nil
}

func unmountServerWithFallback(ctx context.Context, mountpoint string, server *fuse.Server) error {
	unmountErr := server.Unmount()
	if unmountErr == nil {
		waitDone := make(chan struct{})
		go func() {
			server.Wait()
			close(waitDone)
		}()
		select {
		case <-waitDone:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	stillMounted, checkErr := IsOmaGDriveMount(mountpoint)
	if checkErr == nil && !stillMounted {
		return nil
	}

	// Fallback to lazy unmount (e.g., EBUSY / "Device or resource busy" while an external process holds an open fd).
	lazyUnmounted, staleErr := UnmountStale(ctx, mountpoint)
	if staleErr != nil {
		return fmt.Errorf("unmount %q (%v) and lazy unmount failed: %w", mountpoint, unmountErr, staleErr)
	}
	if lazyUnmounted {
		return nil
	}
	return fmt.Errorf("unmount %q: %w", mountpoint, unmountErr)
}

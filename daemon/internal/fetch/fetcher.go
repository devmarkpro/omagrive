package fetch

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/devmarkpro/omagrive/daemon/internal/auth"
	"github.com/devmarkpro/omagrive/daemon/internal/config"
	"github.com/devmarkpro/omagrive/daemon/internal/drive"
	"github.com/devmarkpro/omagrive/daemon/internal/store"
)

const defaultMaxConcurrentDownloads = 8

// RangeDownloader fetches inclusive byte spans [start, end] from Google Drive
// and verifies the remote revision still matches the node snapshot before caching.
type RangeDownloader interface {
	DownloadRange(ctx context.Context, driveID string, start, end int64) ([]byte, error)
	VerifyFileVersion(ctx context.Context, driveID, expectedRevisionID, expectedMD5 string, expectedSize int64) error
}

// Options configures a bounded single-flight chunk Fetcher.
type Options struct {
	Store                  *store.Store
	Blobs                  *store.BlobStore
	Downloader             RangeDownloader
	MaxConcurrentDownloads int
	MaxBackgroundDownloads int
	OnChunkWritten         func(nodeID, chunkIndex int64)
	Logger                 *slog.Logger
}

type chunkKey struct {
	nodeID     int64
	chunkIndex int64
}

type nodeContentStamp struct {
	generation       int64
	remoteRevisionID string
	remoteMD5        string
	size             int64
	driveID          string
}

func (s nodeContentStamp) chunkExpectation() store.ChunkWriteExpectation {
	return store.ChunkWriteExpectation{
		Generation:       s.generation,
		RemoteRevisionID: s.remoteRevisionID,
		RemoteMD5:        s.remoteMD5,
		Size:             s.size,
		DriveID:          s.driveID,
	}
}

func stampFromNode(n store.Node) nodeContentStamp {
	var driveID string
	if n.DriveID != nil {
		driveID = *n.DriveID
	}
	return nodeContentStamp{
		generation:       n.Generation,
		remoteRevisionID: n.RemoteRevisionID,
		remoteMD5:        n.RemoteMD5,
		size:             n.Size,
		driveID:          driveID,
	}
}

type flight struct {
	key      chunkKey
	ctx      context.Context
	cancel   context.CancelFunc
	waiters  int
	priority DownloadPriority
	waiter   *semWaiter
	canceled bool
	done     chan struct{}
	data     []byte // written strictly before close(done)
	err      error  // written strictly before close(done)
	stamp    nodeContentStamp
}

// Fetcher serves file byte ranges from the sparse BlobStore and coalesces
// concurrent misses onto bounded 4 MiB aligned Drive Range downloads (INV-FUSE-03, INV-STORE-01).
type Fetcher struct {
	store          *store.Store
	blobs          *store.BlobStore
	downloader     RangeDownloader
	logger         *slog.Logger
	sem            *prioritySem
	onChunkWritten func(nodeID, chunkIndex int64)

	baseCtx    context.Context
	baseCancel context.CancelFunc

	mu      sync.Mutex
	closed  bool
	flights map[chunkKey]*flight
	wg      sync.WaitGroup
}

// NewFetcher validates required dependencies and initializes a Fetcher.
func NewFetcher(opts Options) (*Fetcher, error) {
	if opts.Store == nil {
		return nil, errors.New("fetch.NewFetcher requires non-nil Store")
	}
	if opts.Blobs == nil {
		return nil, errors.New("fetch.NewFetcher requires non-nil Blobs")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, config.NewLoggerOptions(slog.LevelInfo)))
	}

	baseCtx, baseCancel := context.WithCancel(context.Background())
	return &Fetcher{
		store:          opts.Store,
		blobs:          opts.Blobs,
		downloader:     opts.Downloader,
		logger:         logger,
		sem:            newPrioritySem(opts.MaxConcurrentDownloads, opts.MaxBackgroundDownloads),
		onChunkWritten: opts.OnChunkWritten,
		baseCtx:        baseCtx,
		baseCancel:     baseCancel,
		flights:        make(map[chunkKey]*flight),
	}, nil
}

// Close cancels active chunk downloads and waits for all background flight
// goroutines to exit. Close is idempotent.
func (f *Fetcher) Close() {
	f.mu.Lock()
	alreadyClosed := f.closed
	f.closed = true
	f.mu.Unlock()

	if !alreadyClosed {
		f.baseCancel()
	}
	f.wg.Wait()
}

func (f *Fetcher) isClosed() bool {
	f.mu.Lock()
	closed := f.closed
	f.mu.Unlock()
	return closed
}

const maxReadStateRetries = 3

// ReadAt reads up to len(dst) bytes from node starting at offset, serving
// Google Workspace stubs from metadata and streaming uncached binary ranges
// via single-flight 4 MiB chunk fetches.
func (f *Fetcher) ReadAt(ctx context.Context, node store.Node, dst []byte, offset int64) (int, error) {
	if ctx == nil {
		return 0, fmt.Errorf("fetch read: context must not be nil: %w", syscall.EINVAL)
	}
	if err := ctx.Err(); err != nil {
		return 0, mapReadError(ctx, err, f.isClosed())
	}
	if offset < 0 {
		return 0, fmt.Errorf("fetch read: negative offset %d: %w", offset, syscall.EINVAL)
	}
	if node.IsDir {
		return 0, fmt.Errorf("fetch read: node %d is a directory: %w", node.NodeID, syscall.EISDIR)
	}
	if len(dst) == 0 {
		return 0, nil
	}

	for attempt := 0; attempt <= maxReadStateRetries; attempt++ {
		n, err := f.readAtOnce(ctx, node, dst, offset)
		if err == nil || errors.Is(err, io.EOF) {
			return n, err
		}
		if f.store != nil && attempt < maxReadStateRetries && (errors.Is(err, store.ErrStaleNodeVersion) || errors.Is(err, store.ErrDirtyNode)) {
			fresh, getErr := f.store.GetNode(ctx, node.NodeID)
			if getErr != nil {
				return n, mapReadError(ctx, getErr, f.isClosed())
			}
			if fresh.Trashed {
				return n, mapReadError(ctx, store.ErrNotFound, f.isClosed())
			}
			if fresh.IsDir {
				return n, fmt.Errorf("fetch read: node %d is a directory: %w", fresh.NodeID, syscall.EISDIR)
			}
			cleanToDirtyTransition := fresh.Dirty != node.Dirty ||
				(fresh.DriveID == nil) != (node.DriveID == nil) ||
				fresh.Generation != node.Generation
			if cleanToDirtyTransition {
				node = fresh
				continue
			}
		}
		return n, mapReadError(ctx, err, f.isClosed())
	}
	return 0, mapReadError(ctx, store.ErrStaleNodeVersion, f.isClosed())
}

func (f *Fetcher) readAtOnce(ctx context.Context, node store.Node, dst []byte, offset int64) (int, error) {
	if node.IsWorkspaceStub {
		return f.readStub(node, dst, offset)
	}
	if node.Dirty || node.DriveID == nil {
		if offset >= node.Size {
			return 0, io.EOF
		}
		n, err := f.blobs.ReadLocalDirtyAt(ctx, node.NodeID, dst, offset)
		if n > 0 {
			f.store.TouchAccess(node.NodeID, time.Now().UnixNano())
		}
		return n, err
	}
	if !node.CanDownload {
		return 0, fmt.Errorf("download disabled for node %d: %w", node.NodeID, syscall.EACCES)
	}
	if offset >= node.Size {
		return 0, io.EOF
	}

	totalToRead := min(int64(len(dst)), node.Size-offset)
	maxChunkIdx := (offset + totalToRead - 1) / store.ChunkSize
	if maxChunkIdx > (math.MaxInt64-store.ChunkSize)/store.ChunkSize {
		return 0, fmt.Errorf("fetch read: chunk index %d exceeds addressable range: %w", maxChunkIdx, syscall.EINVAL)
	}

	expect := stampFromNode(node).chunkExpectation()
	written := 0
	defer func() {
		if written > 0 {
			f.store.TouchAccess(node.NodeID, time.Now().UnixNano())
		}
	}()
	for int64(written) < totalToRead {
		curOff := offset + int64(written)
		chunkIdx := curOff / store.ChunkSize
		chunkStart := chunkIdx * store.ChunkSize
		expectedChunkLen := min(store.ChunkSize, node.Size-chunkStart)

		inChunkStart := curOff - chunkStart
		remaining := totalToRead - int64(written)
		needInChunk := min(remaining, expectedChunkLen-inChunkStart)

		sliceData, err := f.blobs.ReadChunkRangeExpected(ctx, node.NodeID, chunkIdx, inChunkStart, needInChunk, expect)
		if err == nil {
			f.store.TouchChunkAccess(node.NodeID, chunkIdx, time.Now().UnixNano())
		} else {
			if !errors.Is(err, store.ErrChunkNotCached) {
				return written, err
			}
			sliceData, err = f.fetchChunkSlice(ctx, node, chunkIdx, expectedChunkLen, inChunkStart, needInChunk, PriorityInteractive)
			if err != nil {
				return written, err
			}
		}
		if int64(len(sliceData)) < needInChunk {
			return written, fmt.Errorf(
				"chunk %d of node %d truncated (got %d, need %d): %w",
				chunkIdx, node.NodeID, len(sliceData), needInChunk, syscall.EIO,
			)
		}

		n := copy(dst[written:], sliceData[:needInChunk])
		written += n
	}

	return written, nil
}

// HydrateFile downloads all missing 4 MiB chunks of node at PriorityBackground,
// invokes preChunkCheck before each missing chunk, and verifies full-file MD5
// when node.RemoteMD5 is non-empty (INV-DATA-04, INV-STORE-01).
func (f *Fetcher) HydrateFile(ctx context.Context, node store.Node, preChunkCheck func() error) error {
	return f.hydrateFile(ctx, node, PriorityBackground, preChunkCheck)
}

// HydrateForWrite downloads all missing 4 MiB chunks of node at PriorityInteractive
// before allowing partial local modification of a Drive-backed file.
func (f *Fetcher) HydrateForWrite(ctx context.Context, node store.Node) error {
	return f.hydrateFile(ctx, node, PriorityInteractive, nil)
}

func (f *Fetcher) hydrateFile(ctx context.Context, node store.Node, prio DownloadPriority, preChunkCheck func() error) error {
	if ctx == nil {
		return fmt.Errorf("hydrate file: context must not be nil: %w", syscall.EINVAL)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if node.IsDir || node.IsWorkspaceStub {
		return nil
	}
	if node.Dirty {
		return fmt.Errorf("%w: node %d", store.ErrDirtyNode, node.NodeID)
	}
	if !node.CanDownload {
		return fmt.Errorf("download disabled for node %d: %w", node.NodeID, syscall.EACCES)
	}
	if node.Size <= 0 {
		return nil
	}

	missing, err := f.blobs.ListMissingChunkIndices(ctx, node.NodeID, node.Size)
	if err != nil {
		return err
	}
	for _, chunkIdx := range missing {
		if err := ctx.Err(); err != nil {
			return err
		}
		if preChunkCheck != nil {
			if err := preChunkCheck(); err != nil {
				return err
			}
		}
		chunkStart := chunkIdx * store.ChunkSize
		expectedChunkLen := min(store.ChunkSize, node.Size-chunkStart)
		if _, err := f.fetchChunkSlice(ctx, node, chunkIdx, expectedChunkLen, 0, 0, prio); err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			return err
		}
	}

	remaining, err := f.blobs.ListMissingChunkIndices(ctx, node.NodeID, node.Size)
	if err != nil {
		return err
	}
	if len(remaining) > 0 {
		return fmt.Errorf("%w: node %d missing %d chunks after hydration", store.ErrIncompleteHydration, node.NodeID, len(remaining))
	}
	if md5Hex := strings.TrimSpace(node.RemoteMD5); md5Hex != "" {
		return f.blobs.VerifyFullHydrationMD5(ctx, node.NodeID, md5Hex)
	}
	return nil
}

func (f *Fetcher) readStub(node store.Node, dst []byte, offset int64) (int, error) {
	stub, err := drive.MarshalStubFromNode(node)
	if err != nil {
		return 0, fmt.Errorf("marshal workspace stub for node %d: %w", node.NodeID, err)
	}
	if int64(len(stub)) != node.Size {
		return 0, fmt.Errorf(
			"workspace stub size mismatch for node %d (got %d, want %d): %w",
			node.NodeID, len(stub), node.Size, syscall.EIO,
		)
	}
	if offset >= int64(len(stub)) {
		return 0, io.EOF
	}
	n := copy(dst, stub[offset:])
	if n > 0 {
		f.store.TouchAccess(node.NodeID, time.Now().UnixNano())
	}
	return n, nil
}

func (f *Fetcher) fetchChunkSlice(ctx context.Context, node store.Node, chunkIdx, expectedChunkLen, inChunkStart, needInChunk int64, prio DownloadPriority) ([]byte, error) {
	key := chunkKey{nodeID: node.NodeID, chunkIndex: chunkIdx}
	wantStamp := stampFromNode(node)
	expect := wantStamp.chunkExpectation()

	for {
		cachedSlice, err := f.blobs.ReadChunkRangeExpected(ctx, node.NodeID, chunkIdx, inChunkStart, needInChunk, expect)
		if err == nil {
			if prio == PriorityInteractive {
				f.store.TouchChunkAccess(node.NodeID, chunkIdx, time.Now().UnixNano())
			}
			return cachedSlice, nil
		}
		if !errors.Is(err, store.ErrChunkNotCached) {
			return nil, mapReadError(ctx, err, f.isClosed())
		}

		f.mu.Lock()
		if f.closed {
			f.mu.Unlock()
			return nil, fmt.Errorf("fetcher closed: %w", syscall.EIO)
		}
		if existing, ok := f.flights[key]; ok {
			if existing.canceled || existing.stamp != wantStamp {
				staleDone := existing.done
				f.mu.Unlock()
				select {
				case <-staleDone:
					continue
				case <-ctx.Done():
					return nil, mapReadError(ctx, ctx.Err(), f.isClosed())
				}
			}
			if prio == PriorityInteractive && existing.priority == PriorityBackground {
				existing.priority = PriorityInteractive
				f.sem.Promote(existing.waiter)
			}
			existing.waiters++
			fl := existing
			f.mu.Unlock()
			fullChunk, wErr := f.waitFlight(ctx, fl)
			if wErr != nil {
				return nil, wErr
			}
			return sliceFlightChunk(node.NodeID, chunkIdx, fullChunk, inChunkStart, needInChunk)
		}

		if f.downloader == nil {
			f.mu.Unlock()
			return nil, fmt.Errorf("%w: offline cache-only mode: %w", drive.ErrOffline, syscall.EIO)
		}

		flightCtx, flightCancel := context.WithCancel(f.baseCtx)
		fl := &flight{
			key:      key,
			ctx:      flightCtx,
			cancel:   flightCancel,
			waiters:  1,
			priority: prio,
			waiter:   f.sem.NewWaiter(prio),
			done:     make(chan struct{}),
			stamp:    wantStamp,
		}
		f.flights[key] = fl
		f.wg.Add(1)
		f.mu.Unlock()

		go f.runFlight(key, fl, expectedChunkLen)
		fullChunk, wErr := f.waitFlight(ctx, fl)
		if wErr != nil {
			return nil, wErr
		}
		return sliceFlightChunk(node.NodeID, chunkIdx, fullChunk, inChunkStart, needInChunk)
	}
}

func sliceFlightChunk(nodeID, chunkIdx int64, fullChunk []byte, inChunkStart, needInChunk int64) ([]byte, error) {
	if int64(len(fullChunk)) < inChunkStart+needInChunk {
		return nil, fmt.Errorf(
			"chunk %d of node %d truncated (got %d, need %d): %w",
			chunkIdx, nodeID, len(fullChunk), inChunkStart+needInChunk, syscall.EIO,
		)
	}
	return fullChunk[inChunkStart : inChunkStart+needInChunk], nil
}

func (f *Fetcher) waitFlight(ctx context.Context, fl *flight) ([]byte, error) {
	select {
	case <-fl.done:
		f.mu.Lock()
		fl.waiters--
		f.mu.Unlock()
		if fl.err != nil {
			return nil, mapReadError(ctx, fl.err, f.isClosed())
		}
		return fl.data, nil
	case <-ctx.Done():
		f.mu.Lock()
		fl.waiters--
		shouldCancel := fl.waiters == 0
		if shouldCancel {
			fl.canceled = true
			if f.flights[fl.key] == fl {
				delete(f.flights, fl.key)
			}
		}
		f.mu.Unlock()
		if shouldCancel {
			fl.cancel()
		}
		return nil, mapReadError(ctx, ctx.Err(), f.isClosed())
	}
}

func (f *Fetcher) runFlight(key chunkKey, fl *flight, expectedChunkLen int64) {
	defer f.wg.Done()
	defer fl.cancel()

	data, err := f.downloadAndStoreChunk(fl.ctx, key, fl.stamp, expectedChunkLen, fl.waiter)
	if err != nil {
		fl.err = err
	} else {
		fl.data = data
	}

	f.mu.Lock()
	if cur, ok := f.flights[key]; ok && cur == fl {
		delete(f.flights, key)
	}
	f.mu.Unlock()

	close(fl.done)
}

func (f *Fetcher) downloadAndStoreChunk(ctx context.Context, key chunkKey, wantStamp nodeContentStamp, expectedChunkLen int64, w *semWaiter) ([]byte, error) {
	ticket, err := f.sem.AcquireWaiter(ctx, w)
	if err != nil {
		return nil, err
	}
	defer ticket.Release()
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	fresh, err := f.store.GetNode(ctx, key.nodeID)
	if err != nil {
		return nil, err
	}
	if fresh.Trashed {
		return nil, fmt.Errorf("%w: node %d trashed", store.ErrNotFound, key.nodeID)
	}
	if !fresh.CanDownload {
		return nil, fmt.Errorf("download disabled for node %d: %w", key.nodeID, syscall.EACCES)
	}
	if fresh.IsDir || fresh.IsWorkspaceStub || stampFromNode(fresh) != wantStamp {
		return nil, fmt.Errorf("%w: node %d changed before download", store.ErrStaleNodeVersion, key.nodeID)
	}
	if fresh.DriveID == nil || strings.TrimSpace(*fresh.DriveID) == "" {
		return nil, fmt.Errorf("node %d has empty drive_id", key.nodeID)
	}

	if key.chunkIndex < 0 || key.chunkIndex > (math.MaxInt64-store.ChunkSize)/store.ChunkSize {
		return nil, fmt.Errorf("chunk %d index out of range for node %d: %w", key.chunkIndex, key.nodeID, io.ErrUnexpectedEOF)
	}
	chunkStart := key.chunkIndex * store.ChunkSize
	if fresh.Size <= chunkStart {
		return nil, fmt.Errorf("chunk %d span mismatch for node %d: %w", key.chunkIndex, key.nodeID, io.ErrUnexpectedEOF)
	}
	actualChunkLen := min(store.ChunkSize, fresh.Size-chunkStart)
	chunkEnd := chunkStart + actualChunkLen
	if actualChunkLen != expectedChunkLen {
		return nil, fmt.Errorf("chunk %d span mismatch for node %d: %w", key.chunkIndex, key.nodeID, io.ErrUnexpectedEOF)
	}

	expect := wantStamp.chunkExpectation()
	if cached, readErr := f.blobs.ReadChunkRangeExpected(ctx, key.nodeID, key.chunkIndex, 0, expectedChunkLen, expect); readErr == nil && int64(len(cached)) == expectedChunkLen {
		return cached, nil
	}

	chunk, err := f.downloader.DownloadRange(ctx, *fresh.DriveID, chunkStart, chunkEnd-1)
	if err != nil {
		return nil, err
	}
	if int64(len(chunk)) != expectedChunkLen {
		return nil, fmt.Errorf(
			"chunk %d of node %d short/corrupt read (got %d, want %d): %w",
			key.chunkIndex, key.nodeID, len(chunk), expectedChunkLen, io.ErrUnexpectedEOF,
		)
	}

	if err := f.downloader.VerifyFileVersion(ctx, wantStamp.driveID, wantStamp.remoteRevisionID, wantStamp.remoteMD5, wantStamp.size); err != nil {
		return nil, err
	}
	if err := f.blobs.WriteChunkExpected(ctx, key.nodeID, key.chunkIndex, chunk, expect); err != nil {
		return nil, err
	}
	ticket.Release()
	if f.onChunkWritten != nil {
		f.onChunkWritten(key.nodeID, key.chunkIndex)
	}
	return chunk, nil
}

func mapReadError(callerCtx context.Context, err error, fetcherClosed bool) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, syscall.EACCES) ||
		errors.Is(err, store.ErrPermission) ||
		errors.Is(err, drive.ErrInsufficientPermissions) ||
		errors.Is(err, drive.ErrAbusiveFile) ||
		errors.Is(err, drive.ErrDownloadQuotaExceeded) {
		return fmt.Errorf("%s: %w", config.RedactString(err.Error()), syscall.EACCES)
	}
	if errors.Is(err, syscall.EINVAL) {
		return fmt.Errorf("%s: %w", config.RedactString(err.Error()), syscall.EINVAL)
	}
	if errors.Is(err, syscall.EISDIR) || errors.Is(err, store.ErrIsDir) {
		return fmt.Errorf("%s: %w", config.RedactString(err.Error()), syscall.EISDIR)
	}
	if errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("%w: %s: %w", store.ErrNotFound, config.RedactString(err.Error()), syscall.ENOENT)
	}
	if errors.Is(err, store.ErrDirtyNode) {
		return fmt.Errorf("%w: %w", store.ErrDirtyNode, syscall.EIO)
	}
	if errors.Is(err, store.ErrStaleNodeVersion) {
		return fmt.Errorf("%w: %w", store.ErrStaleNodeVersion, syscall.EIO)
	}
	if errors.Is(err, drive.ErrRevisionMismatch) {
		return fmt.Errorf("%w: %s: %w", drive.ErrRevisionMismatch, config.RedactString(err.Error()), syscall.EIO)
	}
	if !fetcherClosed && callerCtx.Err() != nil && errors.Is(callerCtx.Err(), context.Canceled) {
		return fmt.Errorf("read canceled: %w", syscall.EINTR)
	}
	if errors.Is(err, syscall.ENOSPC) {
		return err
	}
	if errors.Is(err, drive.ErrOffline) {
		return fmt.Errorf("%w: %s: %w", drive.ErrOffline, config.RedactString(err.Error()), syscall.EIO)
	}
	if errors.Is(err, auth.ErrAccountMismatch) {
		return fmt.Errorf("%w: %w: %s: %w", auth.ErrAccountMismatch, auth.ErrAuthRequired, config.RedactString(err.Error()), syscall.EIO)
	}
	if errors.Is(err, auth.ErrAuthRequired) {
		return fmt.Errorf("%w: %s: %w", auth.ErrAuthRequired, config.RedactString(err.Error()), syscall.EIO)
	}
	if drive.IsNetworkError(err) || errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w: %s: %w", drive.ErrOffline, config.RedactString(err.Error()), syscall.EIO)
	}
	return fmt.Errorf("%s: %w", config.RedactString(err.Error()), syscall.EIO)
}

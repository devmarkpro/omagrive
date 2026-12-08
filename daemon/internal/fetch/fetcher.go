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

// RangeDownloader fetches inclusive byte spans [start, end] from Google Drive.
type RangeDownloader interface {
	DownloadRange(ctx context.Context, driveID string, start, end int64) ([]byte, error)
}

// Options configures a bounded single-flight chunk Fetcher.
type Options struct {
	Store                  *store.Store
	Blobs                  *store.BlobStore
	Downloader             RangeDownloader
	MaxConcurrentDownloads int
	Logger                 *slog.Logger
}

type chunkKey struct {
	nodeID     int64
	chunkIndex int64
}

type flight struct {
	key        chunkKey
	ctx        context.Context
	cancel     context.CancelFunc
	waiters    int
	canceled   bool
	done       chan struct{}
	data       []byte // written strictly before close(done)
	err        error  // written strictly before close(done)
	generation int64
}

// Fetcher serves file byte ranges from the sparse BlobStore and coalesces
// concurrent misses onto bounded 4 MiB aligned Drive Range downloads (INV-FUSE-03, INV-STORE-01).
type Fetcher struct {
	store      *store.Store
	blobs      *store.BlobStore
	downloader RangeDownloader
	logger     *slog.Logger
	sem        chan struct{}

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
	maxConc := opts.MaxConcurrentDownloads
	if maxConc <= 0 {
		maxConc = defaultMaxConcurrentDownloads
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, config.NewLoggerOptions(slog.LevelInfo)))
	}

	baseCtx, baseCancel := context.WithCancel(context.Background())
	return &Fetcher{
		store:      opts.Store,
		blobs:      opts.Blobs,
		downloader: opts.Downloader,
		logger:     logger,
		sem:        make(chan struct{}, maxConc),
		baseCtx:    baseCtx,
		baseCancel: baseCancel,
		flights:    make(map[chunkKey]*flight),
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

	if node.IsWorkspaceStub {
		return f.readStub(node, dst, offset)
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
		inChunkEnd := inChunkStart + needInChunk

		chunkData, err := f.blobs.ReadChunk(ctx, node.NodeID, chunkIdx, inChunkEnd)
		if err != nil {
			if !errors.Is(err, store.ErrChunkNotCached) {
				return written, mapReadError(ctx, err, f.isClosed())
			}
			chunkData, err = f.fetchChunk(ctx, node, chunkIdx, expectedChunkLen, inChunkEnd)
			if err != nil {
				return written, err
			}
		}
		if int64(len(chunkData)) < inChunkEnd {
			return written, fmt.Errorf(
				"chunk %d of node %d truncated (got %d, need %d): %w",
				chunkIdx, node.NodeID, len(chunkData), inChunkEnd, syscall.EIO,
			)
		}

		n := copy(dst[written:], chunkData[inChunkStart:inChunkEnd])
		written += n
	}

	return written, nil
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

func (f *Fetcher) fetchChunk(ctx context.Context, node store.Node, chunkIdx, expectedChunkLen, minReadLen int64) ([]byte, error) {
	key := chunkKey{nodeID: node.NodeID, chunkIndex: chunkIdx}

	for {
		cached, err := f.blobs.ReadChunk(ctx, node.NodeID, chunkIdx, minReadLen)
		if err == nil {
			return cached, nil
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
			if existing.canceled || existing.generation != node.Generation {
				staleDone := existing.done
				f.mu.Unlock()
				select {
				case <-staleDone:
					continue
				case <-ctx.Done():
					return nil, mapReadError(ctx, ctx.Err(), f.isClosed())
				}
			}
			existing.waiters++
			fl := existing
			f.mu.Unlock()
			return f.waitFlight(ctx, fl)
		}

		if f.downloader == nil {
			f.mu.Unlock()
			return nil, fmt.Errorf("%w: offline cache-only mode: %w", drive.ErrOffline, syscall.EIO)
		}

		flightCtx, flightCancel := context.WithCancel(f.baseCtx)
		fl := &flight{
			key:        key,
			ctx:        flightCtx,
			cancel:     flightCancel,
			waiters:    1,
			done:       make(chan struct{}),
			generation: node.Generation,
		}
		f.flights[key] = fl
		f.wg.Add(1)
		f.mu.Unlock()

		go f.runFlight(key, fl, expectedChunkLen)
		return f.waitFlight(ctx, fl)
	}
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

	data, err := f.downloadAndStoreChunk(fl.ctx, key, fl.generation, expectedChunkLen)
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

func (f *Fetcher) downloadAndStoreChunk(ctx context.Context, key chunkKey, expectedGen, expectedChunkLen int64) ([]byte, error) {
	select {
	case f.sem <- struct{}{}:
		defer func() { <-f.sem }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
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
	if fresh.Generation != expectedGen {
		return nil, fmt.Errorf("stale generation for node %d (%d != %d)", key.nodeID, fresh.Generation, expectedGen)
	}
	if !fresh.CanDownload {
		return nil, fmt.Errorf("download disabled for node %d: %w", key.nodeID, syscall.EACCES)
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

	if cached, readErr := f.blobs.ReadChunk(ctx, key.nodeID, key.chunkIndex, expectedChunkLen); readErr == nil && int64(len(cached)) == expectedChunkLen {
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

	if err := f.blobs.WriteChunk(ctx, key.nodeID, key.chunkIndex, chunk); err != nil {
		return nil, err
	}
	return chunk, nil
}

func mapReadError(callerCtx context.Context, err error, fetcherClosed bool) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, syscall.EACCES) ||
		errors.Is(err, drive.ErrInsufficientPermissions) ||
		errors.Is(err, drive.ErrAbusiveFile) ||
		errors.Is(err, drive.ErrDownloadQuotaExceeded) {
		return fmt.Errorf("%s: %w", config.RedactString(err.Error()), syscall.EACCES)
	}
	if errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("%s: %w", config.RedactString(err.Error()), syscall.ENOENT)
	}
	if !fetcherClosed && callerCtx.Err() != nil && errors.Is(callerCtx.Err(), context.Canceled) {
		return fmt.Errorf("read canceled: %w", syscall.EINTR)
	}
	if errors.Is(err, drive.ErrOffline) {
		return fmt.Errorf("%w: %s: %w", drive.ErrOffline, config.RedactString(err.Error()), syscall.EIO)
	}
	if errors.Is(err, auth.ErrAuthRequired) {
		return fmt.Errorf("%w: %s: %w", auth.ErrAuthRequired, config.RedactString(err.Error()), syscall.EIO)
	}
	if drive.IsNetworkError(err) || errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w: %s: %w", drive.ErrOffline, config.RedactString(err.Error()), syscall.EIO)
	}
	return fmt.Errorf("%s: %w", config.RedactString(err.Error()), syscall.EIO)
}

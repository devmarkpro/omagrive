package store

import (
	"context"
	"crypto/md5" // #nosec G401 G501 -- Google Drive API v3 exposes md5Checksum for content verification.
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	// ChunkSize is the 4 MiB aligned streaming/sparse cache block size.
	ChunkSize int64 = 4 * 1024 * 1024
	// maxChunkIndex guarantees both chunkIndex*ChunkSize and (chunkIndex+1)*ChunkSize
	// stay within int64 file offset limits.
	maxChunkIndex int64 = (math.MaxInt64 - ChunkSize) / ChunkSize
)

var (
	// ErrChunkNotCached indicates the requested chunk is not recorded in SQLite.
	ErrChunkNotCached = errors.New("chunk not cached")
	// ErrIncompleteHydration indicates not all expected chunks are present for a file.
	ErrIncompleteHydration = errors.New("incomplete hydration")
	// ErrChecksumMismatch indicates a fully hydrated blob failed MD5 verification and was purged.
	ErrChecksumMismatch = errors.New("checksum mismatch")
	// ErrBlobSymlink indicates a symlink was encountered inside the blobs directory.
	ErrBlobSymlink = errors.New("symlink is not permitted in blobs directory")
)

// BlobStore manages sparse per-node cache blobs at <blobsDir>/<node_id>
// backed by SQLite chunk tracking in Store (INV-STORE-01, INV-STORE-03, INV-DATA-02).
type BlobStore struct {
	dir          string
	store        *Store
	reconcileMu  sync.RWMutex
	durableMu    sync.Mutex
	dirDurable   bool
	durableBlobs map[int64]bool

	// Test-only hooks for crash-ordering, staging, checkpoint, and directory-fsync verification (INV-STORE-01).
	faultBeforeCommit                   func(nodeID, chunkIndex int64) error
	faultBeforePunchFallocate           func(nodeID, chunkIndex int64) error
	faultBeforeStageRename              func(nodeID, chunkIndex int64) error
	faultBeforeCleanOverwriteCheckpoint func(nodeID, chunkIndex int64) error
	faultBeforeReconcileCheckpoint      func(ctx context.Context) error
	onSyncDir                           func(dir string)
	onSyncDirErr                        func(dir string) error
}

// NewBlobStore ensures blobsDir exists as a non-symlink 0700 directory,
// establishes durability across user-owned ancestor directories, and returns a
// BlobStore backed by store.
func NewBlobStore(blobsDir string, store *Store) (*BlobStore, error) {
	return newBlobStore(blobsDir, store, nil)
}

func newBlobStore(blobsDir string, store *Store, onSyncDirErr func(string) error) (*BlobStore, error) {
	if store == nil {
		return nil, errors.New("BlobStore requires non-nil Store")
	}
	trimmed := strings.TrimSpace(blobsDir)
	if trimmed == "" {
		return nil, errors.New("blobsDir must not be empty")
	}
	cleanDir := filepath.Clean(trimmed)
	bs := &BlobStore{
		dir:          cleanDir,
		store:        store,
		durableBlobs: make(map[int64]bool),
		onSyncDirErr: onSyncDirErr,
	}
	if err := bs.ensureDirChainDurable(); err != nil {
		return nil, err
	}
	return bs, nil
}

func (b *BlobStore) ensureDirChainDurable() error {
	created, err := ensurePrivateDirEx(b.dir)
	if err != nil {
		return err
	}
	b.durableMu.Lock()
	alreadyDurable := b.dirDurable && !created
	b.durableMu.Unlock()
	if alreadyDurable {
		return nil
	}
	if err := syncUserOwnedDirChain(b.dir, b.syncDir); err != nil {
		return err
	}
	b.durableMu.Lock()
	b.dirDurable = true
	b.durableMu.Unlock()
	return nil
}

func ensurePrivateDir(dir string) error {
	_, err := ensurePrivateDirEx(dir)
	return err
}

func ensurePrivateDirEx(dir string) (created bool, err error) {
	cleanDir := filepath.Clean(dir)
	info, err := os.Lstat(cleanDir)
	var newlyCreated []string
	var existingParent string
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return false, fmt.Errorf("lstat blobs dir %s: %w", cleanDir, err)
		}
		for cur := cleanDir; ; {
			_, stErr := os.Lstat(cur)
			if stErr == nil {
				existingParent = cur
				break
			}
			if !errors.Is(stErr, os.ErrNotExist) {
				return false, fmt.Errorf("lstat ancestor dir %s: %w", cur, stErr)
			}
			newlyCreated = append(newlyCreated, cur)
			parent := filepath.Dir(cur)
			if parent == cur {
				break
			}
			cur = parent
		}
		if mkErr := os.MkdirAll(cleanDir, 0o700); mkErr != nil {
			return false, fmt.Errorf("mkdir blobs dir %s: %w", cleanDir, mkErr)
		}
		created = true
		info, err = os.Lstat(cleanDir)
		if err != nil {
			return false, fmt.Errorf("lstat blobs dir after mkdir %s: %w", cleanDir, err)
		}
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return false, fmt.Errorf("%w: %s", ErrBlobSymlink, cleanDir)
	}
	if !info.IsDir() {
		return false, fmt.Errorf("blobs path %s is not a directory", cleanDir)
	}
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		uid := os.Geteuid()
		if int64(st.Uid) != int64(uid) {
			return false, fmt.Errorf("blobs dir %s is owned by uid %d, expected %d", cleanDir, st.Uid, uid)
		}
	}
	if info.Mode().Perm() != 0o700 {
		// #nosec G302 -- private 0700 directory requires owner execute bit for traversal.
		if chErr := os.Chmod(cleanDir, 0o700); chErr != nil {
			return false, fmt.Errorf("chmod blobs dir %s: %w", cleanDir, chErr)
		}
	}
	if len(newlyCreated) > 0 {
		for _, createdDir := range newlyCreated {
			if syncErr := syncBlobDir(createdDir); syncErr != nil {
				return created, syncErr
			}
		}
		if existingParent != "" {
			if syncErr := syncBlobDir(existingParent); syncErr != nil {
				return created, syncErr
			}
		}
	}
	return created, nil
}

func (b *BlobStore) lockNode(nodeID int64) func() {
	b.reconcileMu.RLock()
	unlockStoreNode := b.store.LockNode(nodeID)
	var once sync.Once
	return func() {
		once.Do(func() {
			unlockStoreNode()
			b.reconcileMu.RUnlock()
		})
	}
}

func (b *BlobStore) syncDir(dir string) error {
	if err := syncBlobDir(dir); err != nil {
		return err
	}
	if b.onSyncDir != nil {
		b.onSyncDir(dir)
	}
	if b.onSyncDirErr != nil {
		return b.onSyncDirErr(dir)
	}
	return nil
}

func (b *BlobStore) isBlobDurable(nodeID int64) bool {
	b.durableMu.Lock()
	defer b.durableMu.Unlock()
	return b.durableBlobs[nodeID]
}

func (b *BlobStore) markBlobDurable(nodeID int64) {
	b.durableMu.Lock()
	if b.durableBlobs == nil {
		b.durableBlobs = make(map[int64]bool)
	}
	b.durableBlobs[nodeID] = true
	b.durableMu.Unlock()
}

func (b *BlobStore) clearBlobDurable(nodeID int64) {
	b.durableMu.Lock()
	delete(b.durableBlobs, nodeID)
	b.durableMu.Unlock()
}

func (b *BlobStore) blobPath(nodeID int64) (string, error) {
	if nodeID <= RootNodeID {
		return "", fmt.Errorf("invalid blob node_id %d: must be > %d", nodeID, RootNodeID)
	}
	return filepath.Join(b.dir, strconv.FormatInt(nodeID, 10)), nil
}

// WriteChunk persists data at chunkIndex * ChunkSize following INV-STORE-01
// and INV-DATA-02: dirty slot replacements are staged into a sibling temp file
// and renamed atomically so the original bytes and chunk row stay readable on
// failure, while clean occupied slots durably invalidate/checkpoint before
// writing new bytes over disk blocks.
func (b *BlobStore) WriteChunk(ctx context.Context, nodeID, chunkIndex int64, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if chunkIndex < 0 {
		return fmt.Errorf("negative chunkIndex %d", chunkIndex)
	}
	if len(data) == 0 || int64(len(data)) > ChunkSize {
		return fmt.Errorf("invalid chunk length %d (must be 1..%d)", len(data), ChunkSize)
	}
	if chunkIndex > maxChunkIndex {
		return fmt.Errorf("chunkIndex %d overflows file offset", chunkIndex)
	}

	path, err := b.blobPath(nodeID)
	if err != nil {
		return err
	}

	unlock := b.lockNode(nodeID)
	defer unlock()

	if err := b.ensureDirChainDurable(); err != nil {
		return err
	}

	var dirty int
	if qErr := b.store.Reader().QueryRowContext(ctx, `SELECT dirty FROM nodes WHERE node_id = ?`, nodeID).Scan(&dirty); qErr != nil {
		if errors.Is(qErr, sql.ErrNoRows) {
			return fmt.Errorf("%w: node_id %d: %w", ErrNotFound, nodeID, sql.ErrNoRows)
		}
		return fmt.Errorf("query dirty state for node %d: %w", nodeID, qErr)
	}

	var newlyCreated bool
	if info, statErr := os.Lstat(path); statErr != nil {
		if !errors.Is(statErr, os.ErrNotExist) {
			return fmt.Errorf("lstat blob %d: %w", nodeID, statErr)
		}
		newlyCreated = true
	} else if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: %s", ErrBlobSymlink, path)
	} else if !info.Mode().IsRegular() {
		return fmt.Errorf("blob %s is not a regular file", path)
	}

	_, cached, err := b.chunkByteLenLocked(ctx, nodeID, chunkIndex)
	if err != nil {
		return err
	}

	offset := chunkIndex * ChunkSize
	slotOccupied := false
	if !newlyCreated {
		slotOccupied, err = slotHasAllocatedData(path, offset, ChunkSize)
		if err != nil {
			return err
		}
	}
	occupied := cached || slotOccupied

	if occupied && dirty != 0 {
		return b.writeStagedDirtyChunkLocked(ctx, nodeID, chunkIndex, path, data, offset)
	}

	if occupied && dirty == 0 {
		if cached {
			// Invalidate and checkpoint an existing cached slot before overwriting
			// bytes in place so a crash mid-write cannot leave the old chunk row
			// pointing at partial replacement bytes (INV-STORE-01).
			delTx, txErr := b.store.Writer().BeginTx(ctx, nil)
			if txErr != nil {
				return fmt.Errorf("begin invalidate chunk tx for node %d: %w", nodeID, txErr)
			}
			if _, execErr := delTx.ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ? AND chunk_index = ?`, nodeID, chunkIndex); execErr != nil {
				_ = delTx.Rollback()
				return fmt.Errorf("invalidate cached chunk (%d, %d): %w", nodeID, chunkIndex, execErr)
			}
			if commitErr := delTx.Commit(); commitErr != nil {
				return fmt.Errorf("commit chunk invalidation (%d, %d): %w", nodeID, chunkIndex, commitErr)
			}
		}
		if b.faultBeforeCleanOverwriteCheckpoint != nil {
			if cpErr := b.faultBeforeCleanOverwriteCheckpoint(nodeID, chunkIndex); cpErr != nil {
				return cpErr
			}
		}
		if cpErr := checkpointWALFull(ctx, b.store.Writer()); cpErr != nil {
			return cpErr
		}
	}

	// #nosec G304 -- path is strictly <blobsDir>/<int64 node_id>.
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return fmt.Errorf("open blob %d: %w", nodeID, err)
	}
	if newlyCreated {
		if chErr := f.Chmod(0o600); chErr != nil {
			_ = f.Close()
			return fmt.Errorf("chmod blob %d: %w", nodeID, chErr)
		}
	}

	if err := writeAtFull(f, data, offset); err != nil {
		_ = f.Close()
		return fmt.Errorf("write chunk %d of node %d: %w", chunkIndex, nodeID, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("fsync blob %d: %w", nodeID, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close blob %d: %w", nodeID, err)
	}
	if newlyCreated || !b.isBlobDurable(nodeID) {
		if err := b.syncDir(b.dir); err != nil {
			return err
		}
		b.markBlobDurable(nodeID)
	}

	if b.faultBeforeCommit != nil {
		if err := b.faultBeforeCommit(nodeID, chunkIndex); err != nil {
			return err
		}
	}

	tx, err := b.store.Writer().BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin chunk tx for node %d: %w", nodeID, err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO chunks (node_id, chunk_index, byte_len, last_accessed)
		VALUES (?, ?, ?, ?)
		ON CONFLICT(node_id, chunk_index) DO UPDATE SET
			byte_len = excluded.byte_len,
			last_accessed = excluded.last_accessed`,
		nodeID, chunkIndex, int64(len(data)), time.Now().UnixNano(),
	); err != nil {
		return fmt.Errorf("upsert chunk (%d, %d): %w", nodeID, chunkIndex, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit chunk (%d, %d): %w", nodeID, chunkIndex, err)
	}
	return nil
}

func (b *BlobStore) writeStagedDirtyChunkLocked(ctx context.Context, nodeID, chunkIndex int64, path string, data []byte, offset int64) error {
	// #nosec G304 -- path is strictly <blobsDir>/<int64 node_id>.
	srcFile, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open dirty blob %d for staging: %w", nodeID, err)
	}
	srcInfo, err := srcFile.Stat()
	if err != nil {
		_ = srcFile.Close()
		return fmt.Errorf("stat dirty blob %d for staging: %w", nodeID, err)
	}

	stageFile, err := os.CreateTemp(b.dir, fmt.Sprintf("%d.stage.", nodeID))
	if err != nil {
		_ = srcFile.Close()
		return fmt.Errorf("create staging blob for node %d: %w", nodeID, err)
	}
	stagePath := stageFile.Name()
	renamed := false
	defer func() {
		if !renamed {
			_ = os.Remove(stagePath)
		}
	}()

	if chErr := stageFile.Chmod(0o600); chErr != nil {
		_ = stageFile.Close()
		_ = srcFile.Close()
		return fmt.Errorf("chmod staging blob %d: %w", nodeID, chErr)
	}
	if copyErr := copySparseFile(stageFile, srcFile, srcInfo.Size()); copyErr != nil {
		_ = stageFile.Close()
		_ = srcFile.Close()
		return fmt.Errorf("copy sparse extents to staging blob %d: %w", nodeID, copyErr)
	}
	if closeSrcErr := srcFile.Close(); closeSrcErr != nil {
		_ = stageFile.Close()
		return fmt.Errorf("close source blob %d: %w", nodeID, closeSrcErr)
	}

	if writeErr := writeAtFull(stageFile, data, offset); writeErr != nil {
		_ = stageFile.Close()
		return fmt.Errorf("write staged chunk %d of node %d: %w", chunkIndex, nodeID, writeErr)
	}
	if syncErr := stageFile.Sync(); syncErr != nil {
		_ = stageFile.Close()
		return fmt.Errorf("fsync staging blob %d: %w", nodeID, syncErr)
	}
	if closeErr := stageFile.Close(); closeErr != nil {
		return fmt.Errorf("close staging blob %d: %w", nodeID, closeErr)
	}

	if b.faultBeforeStageRename != nil {
		if err := b.faultBeforeStageRename(nodeID, chunkIndex); err != nil {
			return err
		}
	}

	if err := os.Rename(stagePath, path); err != nil {
		return fmt.Errorf("rename staged blob %d: %w", nodeID, err)
	}
	renamed = true

	if err := b.syncDir(b.dir); err != nil {
		return err
	}
	b.markBlobDurable(nodeID)

	if b.faultBeforeCommit != nil {
		if err := b.faultBeforeCommit(nodeID, chunkIndex); err != nil {
			return err
		}
	}

	tx, err := b.store.Writer().BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin staged chunk tx for node %d: %w", nodeID, err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO chunks (node_id, chunk_index, byte_len, last_accessed)
		VALUES (?, ?, ?, ?)
		ON CONFLICT(node_id, chunk_index) DO UPDATE SET
			byte_len = excluded.byte_len,
			last_accessed = excluded.last_accessed`,
		nodeID, chunkIndex, int64(len(data)), time.Now().UnixNano(),
	); err != nil {
		return fmt.Errorf("upsert staged chunk (%d, %d): %w", nodeID, chunkIndex, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit staged chunk (%d, %d): %w", nodeID, chunkIndex, err)
	}
	return nil
}

// ReadChunk reads up to min(length, byte_len) bytes for a cached chunk recorded
// in SQLite and rejects truncated blobs below chunkIndex*ChunkSize + byte_len.
func (b *BlobStore) ReadChunk(ctx context.Context, nodeID, chunkIndex, length int64) ([]byte, error) {
	if chunkIndex < 0 {
		return nil, fmt.Errorf("negative chunkIndex %d", chunkIndex)
	}
	if length < 0 || length > ChunkSize {
		return nil, fmt.Errorf("invalid read length %d (must be 0..%d)", length, ChunkSize)
	}
	if chunkIndex > maxChunkIndex {
		return nil, fmt.Errorf("chunkIndex %d overflows file offset", chunkIndex)
	}

	path, err := b.blobPath(nodeID)
	if err != nil {
		return nil, err
	}

	unlock := b.lockNode(nodeID)
	defer unlock()

	byteLen, cached, err := b.chunkByteLenLocked(ctx, nodeID, chunkIndex)
	if err != nil {
		return nil, err
	}
	if !cached {
		return nil, fmt.Errorf("%w: node %d chunk %d", ErrChunkNotCached, nodeID, chunkIndex)
	}
	if byteLen <= 0 || byteLen > ChunkSize {
		return nil, fmt.Errorf("invalid recorded byte_len %d for node %d chunk %d", byteLen, nodeID, chunkIndex)
	}
	if length == 0 {
		return []byte{}, nil
	}

	info, err := os.Lstat(path)
	if err != nil {
		return nil, fmt.Errorf("lstat blob %d: %w", nodeID, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("%w: %s", ErrBlobSymlink, path)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("blob %s is not a regular file", path)
	}

	minEnd := chunkIndex*ChunkSize + byteLen
	if info.Size() < minEnd {
		return nil, fmt.Errorf("blob %d chunk %d truncated (file size %d < required %d): %w", nodeID, chunkIndex, info.Size(), minEnd, io.ErrUnexpectedEOF)
	}

	// #nosec G304 -- path is strictly <blobsDir>/<int64 node_id>.
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open blob %d: %w", nodeID, err)
	}
	defer func() { _ = f.Close() }()

	readLen := min(length, byteLen)
	buf := make([]byte, readLen)
	n, err := f.ReadAt(buf, chunkIndex*ChunkSize)
	if err != nil && (!errors.Is(err, io.EOF) || int64(n) < readLen) {
		return nil, fmt.Errorf("read chunk %d of node %d: %w", chunkIndex, nodeID, err)
	}
	return buf[:n], nil
}

// HasChunk reports whether (nodeID, chunkIndex) is tracked as cached in SQLite.
func (b *BlobStore) HasChunk(ctx context.Context, nodeID, chunkIndex int64) (bool, error) {
	if nodeID <= RootNodeID || chunkIndex < 0 {
		return false, nil
	}
	_, ok, err := b.chunkByteLenLocked(ctx, nodeID, chunkIndex)
	return ok, err
}

func (b *BlobStore) chunkByteLenLocked(ctx context.Context, nodeID, chunkIndex int64) (int64, bool, error) {
	var byteLen int64
	err := b.store.Reader().QueryRowContext(
		ctx,
		`SELECT byte_len FROM chunks WHERE node_id = ? AND chunk_index = ?`,
		nodeID, chunkIndex,
	).Scan(&byteLen)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("query chunk (%d, %d): %w", nodeID, chunkIndex, err)
	}
	return byteLen, true, nil
}

// PunchHole commits deletion of (nodeID, chunkIndex) from SQLite (refusing
// dirty or effectively pinned nodes per INV-DATA-02) and checkpoints the WAL
// before reclaiming disk blocks via FALLOC_FL_PUNCH_HOLE|FALLOC_FL_KEEP_SIZE
// so a crash never leaves a zeroed hole marked cached in SQLite (INV-STORE-01).
func (b *BlobStore) PunchHole(ctx context.Context, nodeID, chunkIndex int64) error {
	if chunkIndex < 0 {
		return fmt.Errorf("negative chunkIndex %d", chunkIndex)
	}
	if chunkIndex > maxChunkIndex {
		return fmt.Errorf("chunkIndex %d overflows file offset", chunkIndex)
	}

	path, err := b.blobPath(nodeID)
	if err != nil {
		return err
	}

	unlock := b.lockNode(nodeID)
	defer unlock()

	b.store.pinEvictMu.RLock()
	defer b.store.pinEvictMu.RUnlock()

	info, statErr := os.Lstat(path)
	if statErr == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: %s", ErrBlobSymlink, path)
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("blob %s is not a regular file", path)
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return fmt.Errorf("lstat blob %d: %w", nodeID, statErr)
	}

	tx, err := b.store.Writer().BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin delete chunk tx for node %d: %w", nodeID, err)
	}
	defer func() { _ = tx.Rollback() }()

	var dirty, pinned int
	qErr := tx.QueryRowContext(
		ctx,
		`WITH RECURSIVE ancestors(node_id, parent_id, direct_pin) AS (
			SELECT node_id, parent_id, direct_pin
			FROM nodes
			WHERE node_id = ? AND trashed = 0
			UNION
			SELECT p.node_id, p.parent_id, p.direct_pin
			FROM nodes p
			JOIN ancestors a ON p.node_id = a.parent_id
			WHERE p.trashed = 0
		)
		SELECT n.dirty, CASE WHEN EXISTS(SELECT 1 FROM ancestors WHERE direct_pin = 1) THEN 1 ELSE 0 END
		FROM nodes n
		WHERE n.node_id = ?`,
		nodeID, nodeID,
	).Scan(&dirty, &pinned)
	if errors.Is(qErr, sql.ErrNoRows) {
		return fmt.Errorf("%w: node_id %d: %w", ErrNotFound, nodeID, sql.ErrNoRows)
	}
	if qErr != nil {
		return fmt.Errorf("query dirty/pin state for node %d: %w", nodeID, qErr)
	}
	if dirty != 0 {
		return fmt.Errorf("cannot punch hole on dirty node %d", nodeID)
	}
	if pinned != 0 {
		return fmt.Errorf("cannot punch hole on pinned node %d", nodeID)
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ? AND chunk_index = ?`, nodeID, chunkIndex); err != nil {
		return fmt.Errorf("delete chunk (%d, %d): %w", nodeID, chunkIndex, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit delete chunk (%d, %d): %w", nodeID, chunkIndex, err)
	}
	if err := checkpointWALFull(ctx, b.store.Writer()); err != nil {
		return err
	}

	if b.faultBeforePunchFallocate != nil {
		if err := b.faultBeforePunchFallocate(nodeID, chunkIndex); err != nil {
			return err
		}
	}

	if statErr == nil {
		// #nosec G304 -- path is strictly <blobsDir>/<int64 node_id>.
		f, err := os.OpenFile(path, os.O_RDWR, 0o600)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("open blob %d for hole punch: %w", nodeID, err)
		}
		if err == nil {
			fd := f.Fd()
			if fd > math.MaxInt {
				_ = f.Close()
				return fmt.Errorf("fd %d exceeds int range", fd)
			}
			fallocErr := unix.Fallocate(
				int(fd),
				unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE,
				chunkIndex*ChunkSize,
				ChunkSize,
			)
			syncErr := f.Sync()
			closeErr := f.Close()
			if fallocErr != nil {
				return fmt.Errorf("punch hole chunk %d of node %d: %w", chunkIndex, nodeID, fallocErr)
			}
			if err := errors.Join(syncErr, closeErr); err != nil {
				return fmt.Errorf("sync/close blob %d after hole punch: %w", nodeID, err)
			}
		}
	}
	return nil
}

// AllocatedBytes returns the actual disk bytes allocated for nodeID's sparse
// blob using st_blocks * 512 (INV-STORE-03), never logical file size.
func (b *BlobStore) AllocatedBytes(nodeID int64) (int64, error) {
	path, err := b.blobPath(nodeID)
	if err != nil {
		return 0, err
	}

	unlock := b.lockNode(nodeID)
	defer unlock()

	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return 0, nil
		}
		return 0, fmt.Errorf("lstat blob %d: %w", nodeID, err)
	}
	if st.Mode&unix.S_IFMT == unix.S_IFLNK {
		return 0, fmt.Errorf("%w: %s", ErrBlobSymlink, path)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return 0, fmt.Errorf("blob %s is not a regular file", path)
	}
	return st.Blocks * 512, nil
}

// TotalAllocatedBytes sums st_blocks * 512 across all valid blob files in
// blobsDir (INV-STORE-03).
func (b *BlobStore) TotalAllocatedBytes() (int64, error) {
	b.reconcileMu.RLock()
	defer b.reconcileMu.RUnlock()

	entries, err := os.ReadDir(b.dir)
	if err != nil {
		return 0, fmt.Errorf("read blobs dir: %w", err)
	}

	var total int64
	for _, de := range entries {
		nodeID, ok := parseStrictBlobID(de.Name())
		if !ok || nodeID <= RootNodeID {
			continue
		}
		var st unix.Stat_t
		if err := unix.Lstat(filepath.Join(b.dir, de.Name()), &st); err != nil {
			if errors.Is(err, unix.ENOENT) {
				continue
			}
			return 0, fmt.Errorf("lstat blob %s: %w", de.Name(), err)
		}
		if st.Mode&unix.S_IFMT == unix.S_IFREG {
			total += st.Blocks * 512
		}
	}
	return total, nil
}

// Reconcile repairs startup divergence between blobsDir and SQLite (INV-STORE-01):
// it prunes stale chunk rows, removes malformed/orphan entries and unrecorded or
// trashed clean blobs without pending non-trash uploads, and strictly preserves
// dirty or upload-pending blobs (INV-DATA-02).
func (b *BlobStore) Reconcile(ctx context.Context) error {
	b.reconcileMu.Lock()
	defer b.reconcileMu.Unlock()

	if err := b.ensureDirChainDurable(); err != nil {
		return err
	}

	// Step 1: Prune stale chunks rows whose blob file is missing, invalid, or
	// truncated below chunkIndex*ChunkSize + byteLen (or belongs to a clean
	// trashed node with no pending non-trash uploads).
	type chunkKey struct {
		nodeID     int64
		chunkIndex int64
	}
	type blobStat struct {
		size   int64
		exists bool
	}
	rows, err := b.store.Reader().QueryContext(
		ctx,
		`SELECT c.node_id, c.chunk_index, c.byte_len,
			CASE WHEN n.node_id IS NOT NULL THEN 1 ELSE 0 END,
			COALESCE(n.dirty, 0),
			COALESCE(n.trashed, 1),
			EXISTS(SELECT 1 FROM upload_queue q WHERE q.node_id = c.node_id AND q.op_type != 'trash')
		FROM chunks c
		LEFT JOIN nodes n ON n.node_id = c.node_id`,
	)
	if err != nil {
		return fmt.Errorf("query chunks for reconcile: %w", err)
	}

	fileStats := make(map[int64]blobStat)
	var stale []chunkKey
	for rows.Next() {
		var nodeID, chunkIdx, byteLen int64
		var nodeExists, dirty, trashed int
		var hasPendingNonTrash bool
		if scanErr := rows.Scan(&nodeID, &chunkIdx, &byteLen, &nodeExists, &dirty, &trashed, &hasPendingNonTrash); scanErr != nil {
			_ = rows.Close()
			return fmt.Errorf("scan chunk for reconcile: %w", scanErr)
		}

		if nodeID <= RootNodeID || chunkIdx < 0 || chunkIdx > maxChunkIndex || byteLen <= 0 || byteLen > ChunkSize || nodeExists == 0 {
			stale = append(stale, chunkKey{nodeID: nodeID, chunkIndex: chunkIdx})
			continue
		}
		if trashed != 0 && dirty == 0 && !hasPendingNonTrash {
			stale = append(stale, chunkKey{nodeID: nodeID, chunkIndex: chunkIdx})
			continue
		}

		st, ok := fileStats[nodeID]
		if !ok {
			sz, exists, statErr := regularBlobSize(filepath.Join(b.dir, strconv.FormatInt(nodeID, 10)))
			if statErr != nil {
				_ = rows.Close()
				return statErr
			}
			st = blobStat{size: sz, exists: exists}
			fileStats[nodeID] = st
		}
		if !st.exists || st.size < chunkIdx*ChunkSize+byteLen {
			stale = append(stale, chunkKey{nodeID: nodeID, chunkIndex: chunkIdx})
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("iterate chunks for reconcile: %w", err)
	}
	_ = rows.Close()

	if len(stale) > 0 {
		tx, txErr := b.store.Writer().BeginTx(ctx, nil)
		if txErr != nil {
			return fmt.Errorf("begin prune stale chunks tx: %w", txErr)
		}
		stmt, prepErr := tx.PrepareContext(ctx, `DELETE FROM chunks WHERE node_id = ? AND chunk_index = ?`)
		if prepErr != nil {
			_ = tx.Rollback()
			return fmt.Errorf("prepare prune chunks stmt: %w", prepErr)
		}
		for _, k := range stale {
			if _, execErr := stmt.ExecContext(ctx, k.nodeID, k.chunkIndex); execErr != nil {
				_ = stmt.Close()
				_ = tx.Rollback()
				return fmt.Errorf("prune stale chunk (%d, %d): %w", k.nodeID, k.chunkIndex, execErr)
			}
		}
		_ = stmt.Close()
		if commitErr := tx.Commit(); commitErr != nil {
			return fmt.Errorf("commit prune stale chunks: %w", commitErr)
		}
	}

	// Step 2: Reconcile files in blobsDir against nodes and remaining chunk rows.
	entries, err := os.ReadDir(b.dir)
	if err != nil {
		return fmt.Errorf("read blobs dir during reconcile: %w", err)
	}

	walCheckpointed := false
	removedAny := false
	for _, de := range entries {
		entryPath := filepath.Join(b.dir, de.Name())
		nodeID, ok := parseStrictBlobID(de.Name())
		if !ok || nodeID <= RootNodeID || de.Type()&os.ModeSymlink != 0 {
			if rmErr := removeBlobEntry(entryPath, de.IsDir() && de.Type()&os.ModeSymlink == 0); rmErr != nil {
				return rmErr
			}
			if ok && nodeID > RootNodeID {
				b.clearBlobDurable(nodeID)
			}
			removedAny = true
			continue
		}
		if de.IsDir() {
			if rmErr := os.RemoveAll(entryPath); rmErr != nil {
				return fmt.Errorf("remove unexpected directory %s: %w", entryPath, rmErr)
			}
			b.clearBlobDurable(nodeID)
			removedAny = true
			continue
		}

		var dirty, trashed, chunkCount int
		var hasPendingNonTrash bool
		qErr := b.store.Reader().QueryRowContext(
			ctx,
			`SELECT n.dirty, n.trashed,
				(SELECT COUNT(*) FROM chunks c WHERE c.node_id = n.node_id),
				EXISTS(SELECT 1 FROM upload_queue q WHERE q.node_id = n.node_id AND q.op_type != 'trash')
			FROM nodes n
			WHERE n.node_id = ?`,
			nodeID,
		).Scan(&dirty, &trashed, &chunkCount, &hasPendingNonTrash)
		if errors.Is(qErr, sql.ErrNoRows) {
			if rmErr := os.Remove(entryPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				return fmt.Errorf("remove orphan blob %s: %w", entryPath, rmErr)
			}
			b.clearBlobDurable(nodeID)
			removedAny = true
			continue
		}
		if qErr != nil {
			return fmt.Errorf("query node %d during reconcile: %w", nodeID, qErr)
		}

		// INV-DATA-02: Never delete dirty or upload-pending blobs, even when
		// chunks rows are absent or the node was marked trashed locally/remotely.
		if dirty != 0 || hasPendingNonTrash {
			continue
		}

		if trashed != 0 || chunkCount == 0 {
			if rmErr := os.Remove(entryPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				return fmt.Errorf("remove clean unrecorded/trashed blob %s: %w", entryPath, rmErr)
			}
			b.clearBlobDurable(nodeID)
			removedAny = true
			continue
		}

		// Clean active blob with cached chunks: ensure committed chunk deletions
		// are checkpointed out of the WAL before punching uncached extents so a
		// crash after hole punch can never resurrect the old chunk rows (INV-STORE-01).
		if !walCheckpointed {
			if b.faultBeforeReconcileCheckpoint != nil {
				if err := b.faultBeforeReconcileCheckpoint(ctx); err != nil {
					return err
				}
			}
			if cpErr := checkpointWALFull(ctx, b.store.Writer()); cpErr != nil {
				return cpErr
			}
			walCheckpointed = true
		}
		if punchErr := b.reclaimUncachedCleanExtents(ctx, nodeID, entryPath); punchErr != nil {
			return punchErr
		}
	}

	if removedAny {
		if err := b.syncDir(b.dir); err != nil {
			return err
		}
	}
	return nil
}

func (b *BlobStore) reclaimUncachedCleanExtents(ctx context.Context, nodeID int64, path string) error {
	sz, exists, err := regularBlobSize(path)
	if err != nil {
		return err
	}
	if !exists || sz <= 0 {
		return nil
	}

	rows, err := b.store.Reader().QueryContext(ctx, `SELECT chunk_index FROM chunks WHERE node_id = ?`, nodeID)
	if err != nil {
		return fmt.Errorf("query chunks for extent reconcile on node %d: %w", nodeID, err)
	}
	present := make(map[int64]struct{})
	for rows.Next() {
		var idx int64
		if scanErr := rows.Scan(&idx); scanErr != nil {
			_ = rows.Close()
			return fmt.Errorf("scan chunk during extent reconcile on node %d: %w", nodeID, scanErr)
		}
		present[idx] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("iterate chunks during extent reconcile on node %d: %w", nodeID, err)
	}
	_ = rows.Close()

	// #nosec G304 -- path is strictly <blobsDir>/<int64 node_id>.
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("open blob %d for extent reconcile: %w", nodeID, err)
	}
	fd := f.Fd()
	if fd > math.MaxInt {
		_ = f.Close()
		return fmt.Errorf("fd %d exceeds int range", fd)
	}

	punched := false
	lastSlot := (sz - 1) / ChunkSize
	for pos := int64(0); pos < sz; {
		dataPos, seekErr := unix.Seek(int(fd), pos, unix.SEEK_DATA)
		if errors.Is(seekErr, unix.ENXIO) {
			break
		}
		if seekErr != nil {
			// Filesystem without SEEK_DATA support: fall back to checking slot range.
			for idx := pos / ChunkSize; idx <= lastSlot && idx <= maxChunkIndex; idx++ {
				if _, ok := present[idx]; ok {
					continue
				}
				if fallocErr := unix.Fallocate(int(fd), unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, idx*ChunkSize, ChunkSize); fallocErr != nil {
					_ = f.Close()
					return fmt.Errorf("punch orphaned chunk %d of node %d: %w", idx, nodeID, fallocErr)
				}
				punched = true
			}
			break
		}

		chunkIdx := dataPos / ChunkSize
		if chunkIdx > maxChunkIndex {
			break
		}
		if _, ok := present[chunkIdx]; !ok {
			if fallocErr := unix.Fallocate(int(fd), unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, chunkIdx*ChunkSize, ChunkSize); fallocErr != nil {
				_ = f.Close()
				return fmt.Errorf("punch orphaned chunk %d of node %d: %w", chunkIdx, nodeID, fallocErr)
			}
			punched = true
		}
		if chunkIdx >= lastSlot {
			break
		}
		pos = (chunkIdx + 1) * ChunkSize
	}

	var syncErr error
	if punched {
		syncErr = f.Sync()
	}
	closeErr := f.Close()
	return errors.Join(syncErr, closeErr)
}

// ReclaimTrashedOrRemoved clears direct_pin on nodeID and deletes its blob and
// chunk rows only when nodeID is deleted or trashed, dirty == 0, and no
// non-trash upload op is pending (INV-DATA-02 preserves unsynced local data).
func (b *BlobStore) ReclaimTrashedOrRemoved(ctx context.Context, nodeID int64) error {
	path, err := b.blobPath(nodeID)
	if err != nil {
		return err
	}

	unlock := b.lockNode(nodeID)
	defer unlock()

	tx, err := b.store.Writer().BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin reclaim tx for node %d: %w", nodeID, err)
	}
	defer func() { _ = tx.Rollback() }()

	var dirty, trashed int
	qErr := tx.QueryRowContext(ctx, `SELECT dirty, trashed FROM nodes WHERE node_id = ?`, nodeID).Scan(&dirty, &trashed)
	if errors.Is(qErr, sql.ErrNoRows) {
		_ = tx.Rollback()
		if rmErr := os.Remove(path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return fmt.Errorf("remove deleted node blob %d: %w", nodeID, rmErr)
		}
		b.clearBlobDurable(nodeID)
		return nil
	}
	if qErr != nil {
		return fmt.Errorf("query node %d for reclaim: %w", nodeID, qErr)
	}
	if trashed == 0 {
		return nil
	}

	if _, err := tx.ExecContext(ctx, `UPDATE nodes SET direct_pin = 0 WHERE node_id = ?`, nodeID); err != nil {
		return fmt.Errorf("clear direct_pin on node %d: %w", nodeID, err)
	}

	var hasPendingNonTrash bool
	if err := tx.QueryRowContext(
		ctx,
		`SELECT EXISTS(SELECT 1 FROM upload_queue WHERE node_id = ? AND op_type != 'trash')`,
		nodeID,
	).Scan(&hasPendingNonTrash); err != nil {
		return fmt.Errorf("check upload_queue for node %d: %w", nodeID, err)
	}

	if dirty != 0 || hasPendingNonTrash {
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit pin clear for dirty/pending node %d: %w", nodeID, err)
		}
		return nil
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ?`, nodeID); err != nil {
		return fmt.Errorf("delete chunks on reclaim for node %d: %w", nodeID, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit reclaim for node %d: %w", nodeID, err)
	}

	if rmErr := os.Remove(path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
		return fmt.Errorf("remove reclaimed blob %d: %w", nodeID, rmErr)
	}
	b.clearBlobDurable(nodeID)
	return nil
}

// VerifyFullHydrationMD5 verifies every expected chunk of nodeID is cached in
// SQLite and streams blobs/<node_id> up to node.Size bytes through MD5. On
// checksum mismatch or truncation for clean files, it purges chunk rows and blob.
func (b *BlobStore) VerifyFullHydrationMD5(ctx context.Context, nodeID int64, expectedMD5 string) error {
	wantMD5 := strings.TrimSpace(expectedMD5)
	if wantMD5 == "" {
		return errors.New("expectedMD5 must not be empty")
	}

	path, err := b.blobPath(nodeID)
	if err != nil {
		return err
	}

	unlock := b.lockNode(nodeID)
	defer unlock()

	var size int64
	var dirty int
	if err := b.store.Reader().QueryRowContext(ctx, `SELECT size, dirty FROM nodes WHERE node_id = ?`, nodeID).Scan(&size, &dirty); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: node_id %d: %w", ErrNotFound, nodeID, sql.ErrNoRows)
		}
		return fmt.Errorf("query size of node %d: %w", nodeID, err)
	}
	if size < 0 {
		return fmt.Errorf("invalid negative size %d on node %d", size, nodeID)
	}

	var expectedChunks int64
	if size > 0 {
		expectedChunks = (size-1)/ChunkSize + 1
	}

	rows, err := b.store.Reader().QueryContext(
		ctx,
		`SELECT chunk_index, byte_len FROM chunks WHERE node_id = ? AND chunk_index >= 0 AND chunk_index < ? ORDER BY chunk_index ASC`,
		nodeID, expectedChunks,
	)
	if err != nil {
		return fmt.Errorf("query chunks for MD5 check on node %d: %w", nodeID, err)
	}
	var nextChunk int64
	for rows.Next() {
		var idx, byteLen int64
		if scanErr := rows.Scan(&idx, &byteLen); scanErr != nil {
			_ = rows.Close()
			return fmt.Errorf("scan chunk index for node %d: %w", nodeID, scanErr)
		}
		if idx != nextChunk {
			_ = rows.Close()
			return fmt.Errorf("%w: node %d missing chunk %d of %d", ErrIncompleteHydration, nodeID, nextChunk, expectedChunks)
		}
		wantByteLen := ChunkSize
		if idx == expectedChunks-1 {
			wantByteLen = size - idx*ChunkSize
		}
		if byteLen != wantByteLen {
			_ = rows.Close()
			return fmt.Errorf("%w: node %d chunk %d has byte_len %d want %d", ErrIncompleteHydration, nodeID, idx, byteLen, wantByteLen)
		}
		nextChunk++
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("iterate chunks for MD5 check on node %d: %w", nodeID, err)
	}
	_ = rows.Close()
	if nextChunk != expectedChunks {
		return fmt.Errorf("%w: node %d has %d of %d chunks", ErrIncompleteHydration, nodeID, nextChunk, expectedChunks)
	}

	handleMismatch := func(msg string) error {
		if dirty != 0 {
			return fmt.Errorf("%w: %s (dirty blob preserved)", ErrChecksumMismatch, msg)
		}
		if purgeErr := b.purgeCorruptedLocked(ctx, nodeID, path); purgeErr != nil {
			return fmt.Errorf("%w: %s (purge failed: %v)", ErrChecksumMismatch, msg, purgeErr)
		}
		return fmt.Errorf("%w: %s", ErrChecksumMismatch, msg)
	}

	if size == 0 {
		// #nosec G401 G501 -- Google Drive API v3 exposes md5Checksum for content verification.
		emptySum := md5.Sum(nil)
		actualHex := hex.EncodeToString(emptySum[:])
		if !strings.EqualFold(actualHex, wantMD5) {
			return handleMismatch(fmt.Sprintf("node %d got %s want %s", nodeID, actualHex, wantMD5))
		}
		return nil
	}

	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return handleMismatch(fmt.Sprintf("node %d blob missing: %v", nodeID, err))
		}
		return fmt.Errorf("lstat blob %d for MD5 check: %w", nodeID, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: %s", ErrBlobSymlink, path)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("blob %s is not a regular file", path)
	}
	if info.Size() < size {
		return handleMismatch(fmt.Sprintf("node %d blob size %d < expected %d", nodeID, info.Size(), size))
	}

	// #nosec G304 -- path is strictly <blobsDir>/<int64 node_id>.
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return handleMismatch(fmt.Sprintf("node %d blob disappeared: %v", nodeID, err))
		}
		return fmt.Errorf("open blob %d for MD5 check: %w", nodeID, err)
	}

	// #nosec G401 G501 -- Google Drive API v3 exposes md5Checksum for content verification.
	h := md5.New()
	_, copyErr := io.CopyN(h, f, size)
	closeErr := f.Close()
	if copyErr != nil {
		if errors.Is(copyErr, io.EOF) || errors.Is(copyErr, io.ErrUnexpectedEOF) {
			return handleMismatch(fmt.Sprintf("node %d blob truncated during MD5 read: %v", nodeID, copyErr))
		}
		return fmt.Errorf("read blob %d for MD5 check: %w", nodeID, errors.Join(copyErr, closeErr))
	}
	if closeErr != nil {
		return fmt.Errorf("close blob %d after MD5 check: %w", nodeID, closeErr)
	}

	actualHex := hex.EncodeToString(h.Sum(nil))
	if !strings.EqualFold(actualHex, wantMD5) {
		return handleMismatch(fmt.Sprintf("node %d got %s want %s", nodeID, actualHex, wantMD5))
	}
	return nil
}

func (b *BlobStore) purgeCorruptedLocked(ctx context.Context, nodeID int64, path string) error {
	// Commit SQLite chunk deletion before unlinking blob so crash recovery never
	// exposes an unlinked file with stale cached chunk rows.
	tx, err := b.store.Writer().BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin purge chunks tx: %w", err)
	}
	if _, execErr := tx.ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ?`, nodeID); execErr != nil {
		_ = tx.Rollback()
		return fmt.Errorf("delete chunks for corrupted node %d: %w", nodeID, execErr)
	}
	if commitErr := tx.Commit(); commitErr != nil {
		return fmt.Errorf("commit purge chunks for node %d: %w", nodeID, commitErr)
	}

	if rmErr := os.Remove(path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
		return fmt.Errorf("remove corrupted blob %s: %w", path, rmErr)
	}
	b.clearBlobDurable(nodeID)
	return nil
}

func writeAtFull(f *os.File, data []byte, offset int64) error {
	for len(data) > 0 {
		n, err := f.WriteAt(data, offset)
		if err != nil {
			return err
		}
		if n == 0 {
			return errors.New("short zero-byte pwrite")
		}
		data = data[n:]
		offset += int64(n)
	}
	return nil
}

func parseStrictBlobID(name string) (int64, bool) {
	if name == "" {
		return 0, false
	}
	id, err := strconv.ParseInt(name, 10, 64)
	if err != nil {
		return 0, false
	}
	if strconv.FormatInt(id, 10) != name {
		return 0, false
	}
	return id, true
}

func regularBlobSize(path string) (size int64, exists bool, err error) {
	info, statErr := os.Lstat(path)
	if statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("lstat blob %s: %w", path, statErr)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return 0, false, nil
	}
	return info.Size(), true, nil
}

func removeBlobEntry(path string, isDir bool) error {
	if isDir {
		if err := os.RemoveAll(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove unexpected dir %s: %w", path, err)
		}
		return nil
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove invalid blob entry %s: %w", path, err)
	}
	return nil
}

func syncBlobDir(dir string) error {
	// #nosec G304 -- dir is the validated blobsDir path.
	d, err := os.Open(filepath.Clean(dir))
	if err != nil {
		return fmt.Errorf("open blobs dir %s for fsync: %w", dir, err)
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	return errors.Join(syncErr, closeErr)
}

func syncUserOwnedDirChain(dir string, syncFn func(string) error) error {
	if syncFn == nil {
		syncFn = syncBlobDir
	}
	uid := os.Geteuid()
	cur := filepath.Clean(dir)
	visited := make(map[string]struct{})
	for {
		if _, seen := visited[cur]; seen {
			break
		}
		visited[cur] = struct{}{}

		info, err := os.Lstat(cur)
		if err != nil {
			return fmt.Errorf("lstat dir %s for sync: %w", cur, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			realDir, resErr := filepath.EvalSymlinks(cur)
			if resErr != nil {
				return fmt.Errorf("resolve symlink ancestor %s: %w", cur, resErr)
			}
			cur = filepath.Clean(realDir)
			if _, seen := visited[cur]; seen {
				break
			}
			visited[cur] = struct{}{}
			info, err = os.Lstat(cur)
			if err != nil {
				return fmt.Errorf("lstat resolved dir %s: %w", cur, err)
			}
		}
		if !info.IsDir() {
			return fmt.Errorf("ancestor path %s is not a directory", cur)
		}
		if st, ok := info.Sys().(*syscall.Stat_t); ok && int64(st.Uid) != int64(uid) {
			break
		}
		if err := syncFn(cur); err != nil {
			return err
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	return nil
}

func slotHasAllocatedData(path string, offset, slotLen int64) (bool, error) {
	// #nosec G304 -- path is strictly <blobsDir>/<int64 node_id>.
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("open blob %s to inspect slot: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return false, fmt.Errorf("stat blob %s: %w", path, err)
	}
	if info.Size() <= offset {
		return false, nil
	}

	fd := f.Fd()
	if fd > math.MaxInt {
		return false, fmt.Errorf("fd %d exceeds int range", fd)
	}
	dataPos, seekErr := unix.Seek(int(fd), offset, unix.SEEK_DATA)
	if errors.Is(seekErr, unix.ENXIO) {
		return false, nil
	}
	if seekErr != nil {
		if errors.Is(seekErr, unix.EINVAL) || errors.Is(seekErr, unix.EOPNOTSUPP) {
			return true, nil
		}
		return false, fmt.Errorf("seek data on %s at %d: %w", path, offset, seekErr)
	}
	return dataPos < offset+slotLen, nil
}

func copySparseFile(dst, src *os.File, srcSize int64) error {
	if srcSize <= 0 {
		return nil
	}
	srcFd := src.Fd()
	if srcFd > math.MaxInt {
		return fmt.Errorf("fd %d exceeds int range", srcFd)
	}

	buf := make([]byte, 256*1024)
	for pos := int64(0); pos < srcSize; {
		dataStart, err := unix.Seek(int(srcFd), pos, unix.SEEK_DATA)
		if errors.Is(err, unix.ENXIO) {
			break
		}
		if err != nil {
			if _, sErr := src.Seek(0, io.SeekStart); sErr != nil {
				return sErr
			}
			if _, dErr := dst.Seek(0, io.SeekStart); dErr != nil {
				return dErr
			}
			if tErr := dst.Truncate(0); tErr != nil {
				return tErr
			}
			_, cErr := io.CopyBuffer(dst, io.LimitReader(src, srcSize), buf)
			return cErr
		}
		if dataStart >= srcSize {
			break
		}

		holeStart, holeErr := unix.Seek(int(srcFd), dataStart, unix.SEEK_HOLE)
		if holeErr != nil || holeStart > srcSize {
			holeStart = srcSize
		}
		for cur := dataStart; cur < holeStart; {
			toRead := min(int64(len(buf)), holeStart-cur)
			n, rErr := src.ReadAt(buf[:toRead], cur)
			if n > 0 {
				if wErr := writeAtFull(dst, buf[:n], cur); wErr != nil {
					return wErr
				}
				cur += int64(n)
			}
			if rErr != nil {
				if errors.Is(rErr, io.EOF) && cur >= srcSize {
					break
				}
				return rErr
			}
		}
		pos = holeStart
	}
	return dst.Truncate(srcSize)
}

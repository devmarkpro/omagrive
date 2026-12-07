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
	dir         string
	store       *Store
	reconcileMu sync.RWMutex
	nodeMu      [64]sync.Mutex

	// Test-only hooks for crash-ordering verification (INV-STORE-01).
	faultBeforeCommit         func(nodeID, chunkIndex int64) error
	faultBeforePunchFallocate func(nodeID, chunkIndex int64) error
}

// NewBlobStore ensures blobsDir exists as a non-symlink 0700 directory and
// returns a BlobStore backed by store.
func NewBlobStore(blobsDir string, store *Store) (*BlobStore, error) {
	if store == nil {
		return nil, errors.New("BlobStore requires non-nil Store")
	}
	trimmed := strings.TrimSpace(blobsDir)
	if trimmed == "" {
		return nil, errors.New("blobsDir must not be empty")
	}
	cleanDir := filepath.Clean(trimmed)
	if err := ensurePrivateDir(cleanDir); err != nil {
		return nil, err
	}
	return &BlobStore{
		dir:   cleanDir,
		store: store,
	}, nil
}

func ensurePrivateDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("lstat blobs dir %s: %w", dir, err)
		}
		if mkErr := os.MkdirAll(dir, 0o700); mkErr != nil {
			return fmt.Errorf("mkdir blobs dir %s: %w", dir, mkErr)
		}
		info, err = os.Lstat(dir)
		if err != nil {
			return fmt.Errorf("lstat blobs dir after mkdir %s: %w", dir, err)
		}
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: %s", ErrBlobSymlink, dir)
	}
	if !info.IsDir() {
		return fmt.Errorf("blobs path %s is not a directory", dir)
	}
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		uid := os.Geteuid()
		if int64(st.Uid) != int64(uid) {
			return fmt.Errorf("blobs dir %s is owned by uid %d, expected %d", dir, st.Uid, uid)
		}
	}
	if info.Mode().Perm() != 0o700 {
		// #nosec G302 -- private 0700 directory requires owner execute bit for traversal.
		if chErr := os.Chmod(dir, 0o700); chErr != nil {
			return fmt.Errorf("chmod blobs dir %s: %w", dir, chErr)
		}
	}
	return nil
}

func (b *BlobStore) lockNode(nodeID int64) func() {
	b.reconcileMu.RLock()
	idx := nodeID % int64(len(b.nodeMu))
	if idx < 0 {
		idx = -idx
	}
	b.nodeMu[idx].Lock()
	return func() {
		b.nodeMu[idx].Unlock()
		b.reconcileMu.RUnlock()
	}
}

func (b *BlobStore) blobPath(nodeID int64) (string, error) {
	if nodeID <= RootNodeID {
		return "", fmt.Errorf("invalid blob node_id %d: must be > %d", nodeID, RootNodeID)
	}
	return filepath.Join(b.dir, strconv.FormatInt(nodeID, 10)), nil
}

// WriteChunk persists data at chunkIndex * ChunkSize following the strict
// INV-STORE-01 crash order: write blob bytes -> fsync blob -> commit SQLite chunk row.
func (b *BlobStore) WriteChunk(ctx context.Context, nodeID, chunkIndex int64, data []byte) error {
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

	if err := ensurePrivateDir(b.dir); err != nil {
		return err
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

	offset := chunkIndex * ChunkSize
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
	if newlyCreated {
		if err := syncBlobDir(b.dir); err != nil {
			return err
		}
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
		`INSERT INTO chunks (node_id, chunk_index, last_accessed)
		VALUES (?, ?, ?)
		ON CONFLICT(node_id, chunk_index) DO UPDATE SET last_accessed = excluded.last_accessed`,
		nodeID, chunkIndex, time.Now().UnixNano(),
	); err != nil {
		return fmt.Errorf("upsert chunk (%d, %d): %w", nodeID, chunkIndex, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit chunk (%d, %d): %w", nodeID, chunkIndex, err)
	}
	return nil
}

// ReadChunk reads up to length bytes for a cached chunk recorded in SQLite.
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

	cached, err := b.hasChunkLocked(ctx, nodeID, chunkIndex)
	if err != nil {
		return nil, err
	}
	if !cached {
		return nil, fmt.Errorf("%w: node %d chunk %d", ErrChunkNotCached, nodeID, chunkIndex)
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

	// #nosec G304 -- path is strictly <blobsDir>/<int64 node_id>.
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open blob %d: %w", nodeID, err)
	}
	defer func() { _ = f.Close() }()

	buf := make([]byte, length)
	n, err := f.ReadAt(buf, chunkIndex*ChunkSize)
	if err != nil && (!errors.Is(err, io.EOF) || n == 0) {
		return nil, fmt.Errorf("read chunk %d of node %d: %w", chunkIndex, nodeID, err)
	}
	return buf[:n], nil
}

// HasChunk reports whether (nodeID, chunkIndex) is tracked as cached in SQLite.
func (b *BlobStore) HasChunk(ctx context.Context, nodeID, chunkIndex int64) (bool, error) {
	if nodeID <= RootNodeID || chunkIndex < 0 {
		return false, nil
	}
	return b.hasChunkLocked(ctx, nodeID, chunkIndex)
}

func (b *BlobStore) hasChunkLocked(ctx context.Context, nodeID, chunkIndex int64) (bool, error) {
	var exists bool
	err := b.store.Reader().QueryRowContext(
		ctx,
		`SELECT EXISTS(SELECT 1 FROM chunks WHERE node_id = ? AND chunk_index = ?)`,
		nodeID, chunkIndex,
	).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("query chunk (%d, %d): %w", nodeID, chunkIndex, err)
	}
	return exists, nil
}

// PunchHole commits deletion of (nodeID, chunkIndex) from SQLite (refusing
// dirty nodes per INV-DATA-02) before reclaiming disk blocks via
// FALLOC_FL_PUNCH_HOLE|FALLOC_FL_KEEP_SIZE so a crash never leaves a zeroed
// hole marked cached in SQLite (INV-STORE-01).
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

	var dirty int
	qErr := tx.QueryRowContext(ctx, `SELECT dirty FROM nodes WHERE node_id = ?`, nodeID).Scan(&dirty)
	if errors.Is(qErr, sql.ErrNoRows) {
		return fmt.Errorf("%w: node_id %d: %w", ErrNotFound, nodeID, sql.ErrNoRows)
	}
	if qErr != nil {
		return fmt.Errorf("query dirty state for node %d: %w", nodeID, qErr)
	}
	if dirty != 0 {
		return fmt.Errorf("cannot punch hole on dirty node %d", nodeID)
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ? AND chunk_index = ?`, nodeID, chunkIndex); err != nil {
		return fmt.Errorf("delete chunk (%d, %d): %w", nodeID, chunkIndex, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit delete chunk (%d, %d): %w", nodeID, chunkIndex, err)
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
// trashed clean blobs, and strictly preserves dirty blobs (INV-DATA-02).
func (b *BlobStore) Reconcile(ctx context.Context) error {
	b.reconcileMu.Lock()
	defer b.reconcileMu.Unlock()

	if err := ensurePrivateDir(b.dir); err != nil {
		return err
	}

	// Step 1: Prune stale chunks rows whose blob file is missing, invalid, or
	// truncated below chunkIndex * ChunkSize (or belongs to a clean trashed node).
	type chunkKey struct {
		nodeID     int64
		chunkIndex int64
	}
	rows, err := b.store.Reader().QueryContext(
		ctx,
		`SELECT c.node_id, c.chunk_index, COALESCE(n.dirty, 0), COALESCE(n.trashed, 1)
		FROM chunks c
		LEFT JOIN nodes n ON n.node_id = c.node_id`,
	)
	if err != nil {
		return fmt.Errorf("query chunks for reconcile: %w", err)
	}

	fileSizes := make(map[int64]int64) // -1 means missing/invalid
	var stale []chunkKey
	for rows.Next() {
		var nodeID, chunkIdx int64
		var dirty, trashed int
		if scanErr := rows.Scan(&nodeID, &chunkIdx, &dirty, &trashed); scanErr != nil {
			_ = rows.Close()
			return fmt.Errorf("scan chunk for reconcile: %w", scanErr)
		}

		if nodeID <= RootNodeID || chunkIdx < 0 || chunkIdx > maxChunkIndex {
			stale = append(stale, chunkKey{nodeID: nodeID, chunkIndex: chunkIdx})
			continue
		}
		if trashed != 0 && dirty == 0 {
			stale = append(stale, chunkKey{nodeID: nodeID, chunkIndex: chunkIdx})
			continue
		}

		sz, ok := fileSizes[nodeID]
		if !ok {
			sz = regularBlobSize(filepath.Join(b.dir, strconv.FormatInt(nodeID, 10)))
			fileSizes[nodeID] = sz
		}
		if sz < 0 || sz <= chunkIdx*ChunkSize {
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

	removedAny := false
	for _, de := range entries {
		entryPath := filepath.Join(b.dir, de.Name())
		nodeID, ok := parseStrictBlobID(de.Name())
		if !ok || nodeID <= RootNodeID || de.Type()&os.ModeSymlink != 0 {
			if rmErr := removeBlobEntry(entryPath, de.IsDir() && de.Type()&os.ModeSymlink == 0); rmErr != nil {
				return rmErr
			}
			removedAny = true
			continue
		}
		if de.IsDir() {
			if rmErr := os.RemoveAll(entryPath); rmErr != nil {
				return fmt.Errorf("remove unexpected directory %s: %w", entryPath, rmErr)
			}
			removedAny = true
			continue
		}

		var dirty, trashed, chunkCount int
		qErr := b.store.Reader().QueryRowContext(
			ctx,
			`SELECT n.dirty, n.trashed, (SELECT COUNT(*) FROM chunks c WHERE c.node_id = n.node_id)
			FROM nodes n
			WHERE n.node_id = ?`,
			nodeID,
		).Scan(&dirty, &trashed, &chunkCount)
		if errors.Is(qErr, sql.ErrNoRows) {
			if rmErr := os.Remove(entryPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				return fmt.Errorf("remove orphan blob %s: %w", entryPath, rmErr)
			}
			removedAny = true
			continue
		}
		if qErr != nil {
			return fmt.Errorf("query node %d during reconcile: %w", nodeID, qErr)
		}

		// INV-DATA-02: Never delete dirty blobs, even when chunks rows are absent or incomplete.
		if dirty != 0 {
			continue
		}

		if trashed != 0 || chunkCount == 0 {
			if rmErr := os.Remove(entryPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				return fmt.Errorf("remove clean unrecorded/trashed blob %s: %w", entryPath, rmErr)
			}
			removedAny = true
			continue
		}

		// Clean active blob with cached chunks: punch holes for any allocated
		// chunk extents absent from SQLite (e.g., crash after PunchHole DB commit
		// before Fallocate, or partial WriteChunk crash on an existing blob).
		if punchErr := b.reclaimUncachedCleanExtents(ctx, nodeID, entryPath); punchErr != nil {
			return punchErr
		}
	}

	if removedAny {
		if err := syncBlobDir(b.dir); err != nil {
			return err
		}
	}
	return nil
}

func (b *BlobStore) reclaimUncachedCleanExtents(ctx context.Context, nodeID int64, path string) error {
	sz := regularBlobSize(path)
	if sz <= 0 {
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
// chunk rows only when dirty == 0 and no non-trash upload op is pending
// (INV-DATA-02 preserves unsynced local data).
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

	var dirty int
	qErr := tx.QueryRowContext(ctx, `SELECT dirty FROM nodes WHERE node_id = ?`, nodeID).Scan(&dirty)
	if errors.Is(qErr, sql.ErrNoRows) {
		_ = tx.Rollback()
		if rmErr := os.Remove(path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return fmt.Errorf("remove deleted node blob %d: %w", nodeID, rmErr)
		}
		return nil
	}
	if qErr != nil {
		return fmt.Errorf("query node %d for reclaim: %w", nodeID, qErr)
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
		`SELECT chunk_index FROM chunks WHERE node_id = ? AND chunk_index >= 0 AND chunk_index < ? ORDER BY chunk_index ASC`,
		nodeID, expectedChunks,
	)
	if err != nil {
		return fmt.Errorf("query chunks for MD5 check on node %d: %w", nodeID, err)
	}
	var nextChunk int64
	for rows.Next() {
		var idx int64
		if scanErr := rows.Scan(&idx); scanErr != nil {
			_ = rows.Close()
			return fmt.Errorf("scan chunk index for node %d: %w", nodeID, scanErr)
		}
		if idx != nextChunk {
			_ = rows.Close()
			return fmt.Errorf("%w: node %d missing chunk %d of %d", ErrIncompleteHydration, nodeID, nextChunk, expectedChunks)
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
		return handleMismatch(fmt.Sprintf("node %d blob missing or unreadable: %v", nodeID, err))
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: %s", ErrBlobSymlink, path)
	}
	if !info.Mode().IsRegular() || info.Size() < size {
		return handleMismatch(fmt.Sprintf("node %d blob size %d < expected %d", nodeID, info.Size(), size))
	}

	// #nosec G304 -- path is strictly <blobsDir>/<int64 node_id>.
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open blob %d for MD5 check: %w", nodeID, err)
	}

	// #nosec G401 G501 -- Google Drive API v3 exposes md5Checksum for content verification.
	h := md5.New()
	_, copyErr := io.CopyN(h, f, size)
	closeErr := f.Close()
	if err := errors.Join(copyErr, closeErr); err != nil {
		return handleMismatch(fmt.Sprintf("hash blob %d: %v", nodeID, err))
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

func regularBlobSize(path string) int64 {
	info, err := os.Lstat(path)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return -1
	}
	return info.Size()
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

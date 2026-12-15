package store

import (
	"bytes"
	"context"
	"crypto/md5" // #nosec G401 G501 -- Google Drive API v3 exposes md5Checksum for content verification.
	"database/sql"
	"encoding/binary"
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
	// ErrDirtyNode indicates WriteChunk refused to overwrite a dirty node's local blob.
	ErrDirtyNode = errors.New("cannot write remote cache chunk on dirty node")
	// ErrPinnedNode indicates PunchHole refused to evict a chunk on an effectively pinned node.
	ErrPinnedNode = errors.New("cannot punch hole on pinned node")
	// ErrPendingUpload indicates eviction or hole-punching was refused because the node has a pending upload queue operation.
	ErrPendingUpload = errors.New("node has pending upload queue operation")
	// ErrStaleNodeVersion indicates node metadata/revision changed during a remote chunk write.
	ErrStaleNodeVersion = errors.New("node version changed during chunk write")
)

// ChunkWriteExpectation pins a remote chunk write to the exact active node version
// and content metadata that was active when the download started.
type ChunkWriteExpectation struct {
	Generation       int64
	RemoteRevisionID string
	RemoteMD5        string
	Size             int64
	DriveID          string
}

// BlobStore manages sparse per-node cache blobs at <blobsDir>/<node_id>
// backed by SQLite chunk tracking in Store (INV-STORE-01, INV-STORE-03, INV-DATA-02).
type BlobStore struct {
	dir          string
	store        *Store
	reconcileMu  sync.RWMutex
	durableMu    sync.Mutex
	dirDurable   bool
	durableBlobs map[int64]bool

	snapMu            sync.Mutex
	activeSnaps       map[uploadSnapKey]int
	pendingPruneSnaps map[uploadSnapKey]struct{}

	// Test-only hooks for crash-ordering, checkpoint, write-failure, and directory-fsync verification (INV-STORE-01, INV-DATA-04).
	faultMu                             sync.Mutex
	faultOpenUndoJournalErr             func(jPath string) error
	faultReplayUndoErr                  func(nodeID int64) error
	faultCheckpointWALErr               func() error
	faultApplyConflictErr               func() error
	faultBeforeCommit                   func(nodeID, chunkIndex int64) error
	faultBeforePunchFallocate           func(nodeID, chunkIndex int64) error
	faultBeforeCleanOverwriteCheckpoint func(nodeID, chunkIndex int64) error
	faultBeforeReconcileCheckpoint      func(ctx context.Context) error
	faultBeforeWriteSync                func(nodeID, chunkIndex int64) error
	faultBeforeEvictCheckpoint          func(nodeID int64) error
	faultBeforeLocalBlobCommit          func(nodeID int64) error
	faultCrashBeforeLocalCommit         func(nodeID int64) error
	onUndoByteCopy                      func(nodeID, n int64)
	writeAtFn                           func(f *os.File, data []byte, offset int64) error
	onSyncDir                           func(dir string)
	onSyncDirErr                        func(dir string) error
}

// SetOpenUndoJournalErrForTest registers a thread-safe fault hook invoked inside
// inspectUndoJournal before opening an undo journal file.
func (b *BlobStore) SetOpenUndoJournalErrForTest(fn func(jPath string) error) {
	b.faultMu.Lock()
	b.faultOpenUndoJournalErr = fn
	b.faultMu.Unlock()
}

// SetReplayUndoErrForTest registers a thread-safe fault hook invoked inside
// replayUndoJournalFile before replaying an undo journal onto the blob.
func (b *BlobStore) SetReplayUndoErrForTest(fn func(nodeID int64) error) {
	b.faultMu.Lock()
	b.faultReplayUndoErr = fn
	b.faultMu.Unlock()
}

// SetCheckpointWALErrForTest registers a thread-safe fault hook invoked inside
// checkpointJournalWALLocked before checkpointing the SQLite WAL for undo journals.
func (b *BlobStore) SetCheckpointWALErrForTest(fn func() error) {
	b.faultMu.Lock()
	b.faultCheckpointWALErr = fn
	b.faultMu.Unlock()
}

// SetApplyConflictErrForTest registers a thread-safe fault hook invoked inside
// ApplyUploadConflictResult before beginning the SQLite commit transaction.
func (b *BlobStore) SetApplyConflictErrForTest(fn func() error) {
	b.faultMu.Lock()
	b.faultApplyConflictErr = fn
	b.faultMu.Unlock()
}

// SetWriteFailureHookForTest registers an optional hook invoked inside writeChunk
// after writing chunk bytes and before fsync (for testing ENOSPC cleanup across packages).
func (b *BlobStore) SetWriteFailureHookForTest(fn func(nodeID, chunkIndex int64) error) {
	b.reconcileMu.Lock()
	b.faultBeforeWriteSync = fn
	b.reconcileMu.Unlock()
}

// SetEvictCheckpointHookForTest registers an optional hook invoked inside
// EvictCleanBlobIf after committing chunks deletion and before WAL checkpoint.
func (b *BlobStore) SetEvictCheckpointHookForTest(fn func(nodeID int64) error) {
	b.reconcileMu.Lock()
	b.faultBeforeEvictCheckpoint = fn
	b.reconcileMu.Unlock()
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
		dir:               cleanDir,
		store:             store,
		durableBlobs:      make(map[int64]bool),
		activeSnaps:       make(map[uploadSnapKey]int),
		pendingPruneSnaps: make(map[uploadSnapKey]struct{}),
		onSyncDirErr:      onSyncDirErr,
	}
	if err := bs.ensureDirChainDurable(); err != nil {
		return nil, err
	}
	store.registerUploadSupersededHook(bs.retireUploadSnapshots)
	store.registerBlobCommitHooks(bs.lockNode, bs.resolveOutstandingUndoJournalLocked)
	return bs, nil
}

// Dir returns the cleaned directory path backing cached blobs.
func (b *BlobStore) Dir() string {
	if b == nil {
		return ""
	}
	return b.dir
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

func (b *BlobStore) lockNodes(nodeIDs ...int64) func() {
	b.reconcileMu.RLock()
	unlockStoreNodes := b.store.LockNodes(nodeIDs...)
	var once sync.Once
	return func() {
		once.Do(func() {
			unlockStoreNodes()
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

// WriteChunk persists clean remote-download chunks at chunkIndex * ChunkSize
// following INV-STORE-01 (write -> fsync -> dir sync -> SQLite commit) and
// durably invalidates/checkpoints previously occupied clean slots before reuse.
// Dirty nodes are rejected with ErrDirtyNode (INV-DATA-03).
func (b *BlobStore) WriteChunk(ctx context.Context, nodeID, chunkIndex int64, data []byte) error {
	return b.writeChunk(ctx, nodeID, chunkIndex, data, nil)
}

// WriteChunkExpected behaves like WriteChunk but additionally pins the write
// to expect so concurrent remote revision or size changes abort with
// ErrStaleNodeVersion before disk writes and inside the SQLite commit transaction.
func (b *BlobStore) WriteChunkExpected(ctx context.Context, nodeID, chunkIndex int64, data []byte, expect ChunkWriteExpectation) error {
	return b.writeChunk(ctx, nodeID, chunkIndex, data, &expect)
}

type nodeStateRow struct {
	dirty     int
	trashed   int
	gen       int64
	remoteRev string
	remoteMD5 string
	size      int64
	driveID   string
	isDir     int
	isStub    int
}

func (r nodeStateRow) checkExpectation(nodeID int64, expect ChunkWriteExpectation) error {
	if r.trashed != 0 || r.isDir != 0 || r.isStub != 0 {
		return fmt.Errorf("%w: node_id %d non-downloadable state", ErrStaleNodeVersion, nodeID)
	}
	if r.gen != expect.Generation || r.remoteRev != expect.RemoteRevisionID || r.remoteMD5 != expect.RemoteMD5 || r.size != expect.Size || r.driveID != expect.DriveID {
		return fmt.Errorf("%w: node_id %d", ErrStaleNodeVersion, nodeID)
	}
	return nil
}

func validateNodeWriteState(ctx context.Context, q queryRunner, nodeID int64, expect *ChunkWriteExpectation) error {
	var row nodeStateRow
	if qErr := q.QueryRowContext(
		ctx,
		`SELECT dirty, trashed, generation, remote_revision_id, remote_md5, size, COALESCE(drive_id, ''), is_dir, is_workspace_stub
		FROM nodes WHERE node_id = ?`,
		nodeID,
	).Scan(&row.dirty, &row.trashed, &row.gen, &row.remoteRev, &row.remoteMD5, &row.size, &row.driveID, &row.isDir, &row.isStub); qErr != nil {
		if errors.Is(qErr, sql.ErrNoRows) {
			return fmt.Errorf("%w: node_id %d: %w", ErrNotFound, nodeID, sql.ErrNoRows)
		}
		return fmt.Errorf("query node state for %d: %w", nodeID, qErr)
	}
	if row.dirty != 0 {
		return fmt.Errorf("%w: node_id %d", ErrDirtyNode, nodeID)
	}
	if expect != nil {
		return row.checkExpectation(nodeID, *expect)
	}
	return nil
}

func (b *BlobStore) writeChunk(ctx context.Context, nodeID, chunkIndex int64, data []byte, expect *ChunkWriteExpectation) error {
	if ctx == nil {
		return errors.New("write chunk: context must not be nil")
	}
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

	if err := ctx.Err(); err != nil {
		return err
	}

	if err := validateNodeWriteState(ctx, b.store.Reader(), nodeID, expect); err != nil {
		return err
	}

	if err := b.ensureDirChainDurable(); err != nil {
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
	if cached || slotOccupied {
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

	if err := ctx.Err(); err != nil {
		return err
	}

	cleanupNewBlob := func() {
		if newlyCreated {
			_ = os.Remove(path)
			b.clearBlobDurable(nodeID)
		}
	}

	f, _, err := openBlobFile(path, unix.O_RDWR|unix.O_CREAT, 0o600)
	if err != nil {
		return fmt.Errorf("open blob %d: %w", nodeID, err)
	}
	abortNewBlob := func() {
		_ = f.Close()
		cleanupNewBlob()
	}
	if newlyCreated {
		if chErr := f.Chmod(0o600); chErr != nil {
			abortNewBlob()
			return fmt.Errorf("chmod blob %d: %w", nodeID, chErr)
		}
	}

	writeBytes := b.writeAtFn
	if writeBytes == nil {
		writeBytes = writeAtFull
	}
	if err := writeBytes(f, data, offset); err != nil {
		abortNewBlob()
		return fmt.Errorf("write chunk %d of node %d: %w", chunkIndex, nodeID, err)
	}
	if b.faultBeforeWriteSync != nil {
		if err := b.faultBeforeWriteSync(nodeID, chunkIndex); err != nil {
			abortNewBlob()
			return fmt.Errorf("write chunk %d of node %d: %w", chunkIndex, nodeID, err)
		}
	}
	if err := f.Sync(); err != nil {
		abortNewBlob()
		return fmt.Errorf("fsync blob %d: %w", nodeID, err)
	}
	if err := f.Close(); err != nil {
		cleanupNewBlob()
		return fmt.Errorf("close blob %d: %w", nodeID, err)
	}
	if newlyCreated || !b.isBlobDurable(nodeID) {
		if err := b.syncDir(b.dir); err != nil {
			cleanupNewBlob()
			return err
		}
		b.markBlobDurable(nodeID)
	}

	// faultBeforeCommit simulates an abrupt process crash after fsync and
	// before SQLite commit, intentionally skipping in-process cleanup so
	// startup Reconcile crash recovery can be verified.
	if b.faultBeforeCommit != nil {
		if err := b.faultBeforeCommit(nodeID, chunkIndex); err != nil {
			return err
		}
	}

	committed := false
	defer func() {
		if !committed {
			cleanupNewBlob()
		}
	}()

	tx, err := b.store.Writer().BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin chunk tx for node %d: %w", nodeID, err)
	}
	defer func() { _ = tx.Rollback() }()

	// Re-validate inside the writer tx (serialized with UpsertNode) so a stale
	// concurrent revision update cannot be tagged with old chunk bytes.
	if err := validateNodeWriteState(ctx, tx, nodeID, expect); err != nil {
		return err
	}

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
	committed = true
	return nil
}

// CreateEmptyDirtyBlob creates or truncates a local 0600 regular blob file for a
// newly created editable local file and durably fsyncs it before returning.
func (b *BlobStore) CreateEmptyDirtyBlob(ctx context.Context, nodeID int64) error {
	if err := validateLocalBlobContext(ctx, nodeID); err != nil {
		return err
	}
	unlock := b.lockNode(nodeID)
	defer unlock()

	if err := b.store.pinGate.acquireShared(ctx); err != nil {
		return err
	}
	defer b.store.pinGate.releaseShared()

	if err := b.resolveOutstandingUndoJournalLocked(ctx, nodeID); err != nil {
		return err
	}

	node, err := getNodeWith(ctx, b.store.writer, nodeID)
	if err != nil {
		return err
	}
	if err := validateEditableFileNode(node); err != nil {
		return err
	}
	if node.Size != 0 {
		return fmt.Errorf("create empty dirty blob for node %d: non-zero node size %d: %w", nodeID, node.Size, syscall.EINVAL)
	}

	path, f, newlyCreated, err := b.openLocalBlobLocked(nodeID, true)
	if err != nil {
		return err
	}
	committed := false
	defer b.cleanupUncommittedNewBlob(&f, path, nodeID, newlyCreated, &committed)

	if node.MTime > 0 {
		if err := setFileMTimeNoFollow(path, node.MTime); err != nil {
			return err
		}
	}
	if err := b.syncAndCloseLocalBlob(&f, nodeID, newlyCreated); err != nil {
		return err
	}
	committed = true
	return nil
}

const (
	undoJournalMagic      = "OMAGUNDO"
	undoJournalVersion    = uint32(3)
	undoJournalHeaderSize = 80
	copyBufSize           = 32 * 1024

	undoModePatch     uint8 = 0
	undoModeSwapOrig  uint8 = 1
	undoModeMTimeOnly uint8 = 2
)

type undoJournalHeader struct {
	Version     uint32
	Mode        uint8
	HadBlob     bool
	NodeID      int64
	OrigGen     int64
	OrigSize    int64
	OrigMTime   int64
	OrigDBMTime int64
	TargetMTime int64
	PatchOffset int64
	PatchLen    int64
}

func (b *BlobStore) journalsDir() string {
	return filepath.Join(b.dir, ".journals")
}

func (b *BlobStore) undoJournalPath(nodeID int64) string {
	return filepath.Join(b.journalsDir(), strconv.FormatInt(nodeID, 10)+".undo")
}

func (b *BlobStore) undoOrigPath(nodeID int64) string {
	return filepath.Join(b.journalsDir(), strconv.FormatInt(nodeID, 10)+".orig")
}

func (b *BlobStore) uploadSnapshotsDir() string {
	return filepath.Join(b.dir, ".upload-snapshots")
}

func (b *BlobStore) uploadSnapshotPath(opID, gen int64) string {
	return filepath.Join(b.uploadSnapshotsDir(), fmt.Sprintf("op-%d-g%d", opID, gen))
}

func (b *BlobStore) uploadSnapshotTempPath(opID, gen int64) string {
	return filepath.Join(b.uploadSnapshotsDir(), fmt.Sprintf(".tmp-%d-%d", opID, gen))
}

// TruncateLocal resizes an editable file locally and marks it dirty.
// Truncating to 0 performs zero remote downloads and uses a zero-copy rename
// undo journal; truncating a clean Drive-backed file with missing chunks to > 0
// returns ErrIncompleteHydration.
func (b *BlobStore) TruncateLocal(ctx context.Context, nodeID, newSize, mtimeNano int64) (Node, error) {
	if err := validateLocalBlobContext(ctx, nodeID); err != nil {
		return Node{}, err
	}
	if newSize < 0 {
		return Node{}, fmt.Errorf("truncate local node %d: invalid negative size %d: %w", nodeID, newSize, syscall.EINVAL)
	}

	return b.runLocalBlobMutation(
		ctx,
		nodeID,
		newSize > 0,
		newSize == 0,
		mtimeNano,
		func(_ int64, origDiskSize int64) (int64, int64, int64) {
			if newSize < origDiskSize {
				return newSize, newSize, origDiskSize - newSize
			}
			return newSize, 0, 0
		},
		func(f *os.File) error {
			if err := f.Truncate(newSize); err != nil {
				return fmt.Errorf("truncate local blob for node %d to %d: %w", nodeID, newSize, err)
			}
			return nil
		},
	)
}

// WriteLocalAt writes data at offset into the local blob for nodeID and marks
// the node dirty. Clean Drive-backed files with uncached chunks return
// ErrIncompleteHydration so callers hydrate the full file first.
func (b *BlobStore) WriteLocalAt(ctx context.Context, nodeID int64, data []byte, offset, mtimeNano int64) (int, Node, error) {
	if err := validateLocalBlobContext(ctx, nodeID); err != nil {
		return 0, Node{}, err
	}
	if offset < 0 {
		return 0, Node{}, fmt.Errorf("write local node %d: invalid negative offset %d: %w", nodeID, offset, syscall.EINVAL)
	}
	if len(data) > 0 && offset > math.MaxInt64-int64(len(data)) {
		return 0, Node{}, fmt.Errorf("write local node %d: offset+len exceeds int64: %w", nodeID, syscall.EFBIG)
	}

	updated, err := b.runLocalBlobMutation(
		ctx,
		nodeID,
		true,
		false,
		mtimeNano,
		func(nodeSize, origDiskSize int64) (int64, int64, int64) {
			newSize := nodeSize
			if len(data) > 0 && offset+int64(len(data)) > newSize {
				newSize = offset + int64(len(data))
			}
			var patchOff, patchLen int64
			if len(data) > 0 && offset < origDiskSize {
				patchOff = offset
				patchLen = min(int64(len(data)), origDiskSize-offset)
			}
			return newSize, patchOff, patchLen
		},
		func(f *os.File) error {
			if len(data) > 0 {
				if err := writeAtFull(f, data, offset); err != nil {
					return fmt.Errorf("write local blob for node %d at %d: %w", nodeID, offset, err)
				}
			}
			return nil
		},
	)
	if err != nil {
		return 0, Node{}, err
	}
	return len(data), updated, nil
}

func (b *BlobStore) runLocalBlobMutation(
	ctx context.Context,
	nodeID int64,
	checkHydrated bool,
	zeroCopyTruncate bool,
	mtimeNano int64,
	planFn func(nodeSize, origDiskSize int64) (newSize, patchOffset, patchLen int64),
	mutateFn func(f *os.File) error,
) (Node, error) {
	unlock := b.lockNode(nodeID)
	defer unlock()

	if err := b.store.pinGate.acquireShared(ctx); err != nil {
		return Node{}, err
	}
	defer b.store.pinGate.releaseShared()

	if err := b.resolveOutstandingUndoJournalLocked(ctx, nodeID); err != nil {
		return Node{}, err
	}

	node, path, f, newlyCreated, err := b.prepareLocalBlobMutationLocked(ctx, nodeID, checkHydrated, false)
	if err != nil {
		return Node{}, err
	}
	committed := false
	journalPath := ""
	var undoHdr undoJournalHeader
	defer func() {
		if f != nil {
			_ = f.Close()
			f = nil
		}
		if !committed && newlyCreated && journalPath == "" {
			_ = os.Remove(path)
			b.clearBlobDurable(nodeID)
		}
	}()

	var origDiskSize, origMTime int64
	if !newlyCreated {
		info, statErr := f.Stat()
		if statErr != nil {
			return Node{}, fmt.Errorf("stat local blob for node %d: %w", nodeID, statErr)
		}
		// CR thread 6: trim stale oversized blob to verified logical size BEFORE
		// journaling or extending so stale tail bytes cannot leak inside new EOF.
		if info.Size() > node.Size {
			if truncErr := f.Truncate(node.Size); truncErr != nil {
				return Node{}, fmt.Errorf("trim stale oversized blob for node %d to %d: %w", nodeID, node.Size, truncErr)
			}
			info, statErr = f.Stat()
			if statErr != nil {
				return Node{}, fmt.Errorf("stat trimmed blob for node %d: %w", nodeID, statErr)
			}
		}
		origDiskSize = info.Size()
		origMTime = info.ModTime().UnixNano()
	}

	newSize, patchOffset, patchLen := planFn(node.Size, origDiskSize)
	jPath := b.undoJournalPath(nodeID)
	rollbackUndo := func(cause error) error {
		if f != nil {
			_ = f.Close()
			f = nil
		}
		if journalPath != "" {
			if rbErr := b.replayAndRemoveUndoJournalLocked(journalPath, nodeID, undoHdr); rbErr != nil {
				return fmt.Errorf("%w (undo rollback failed: %v)", cause, rbErr)
			}
		}
		return cause
	}

	if zeroCopyTruncate && !newlyCreated && origDiskSize > 0 {
		if cErr := f.Close(); cErr != nil {
			return Node{}, fmt.Errorf("close blob %d for zero-copy truncate: %w", nodeID, cErr)
		}
		f = nil
		undoHdr = undoJournalHeader{
			Version:   undoJournalVersion,
			Mode:      undoModeSwapOrig,
			HadBlob:   true,
			NodeID:    nodeID,
			OrigGen:   node.Generation,
			OrigSize:  origDiskSize,
			OrigMTime: origMTime,
		}
		if jErr := b.writeUndoJournalLocked(jPath, nil, undoHdr); jErr != nil {
			return Node{}, jErr
		}
		journalPath = jPath

		origPath := b.undoOrigPath(nodeID)
		if rErr := os.Rename(path, origPath); rErr != nil {
			return Node{}, rollbackUndo(fmt.Errorf("move original blob %d for zero-copy truncate: %w", nodeID, rErr))
		}
		if sErr := b.syncDir(b.journalsDir()); sErr != nil {
			return Node{}, rollbackUndo(sErr)
		}
		if sErr := b.syncDir(b.dir); sErr != nil {
			return Node{}, rollbackUndo(sErr)
		}
		nf, _, oErr := openBlobFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
		if oErr != nil {
			return Node{}, rollbackUndo(fmt.Errorf("create empty blob %d after zero-copy truncate: %w", nodeID, oErr))
		}
		f = nf
		newlyCreated = true
	} else {
		undoHdr = undoJournalHeader{
			Version:     undoJournalVersion,
			Mode:        undoModePatch,
			HadBlob:     !newlyCreated,
			NodeID:      nodeID,
			OrigGen:     node.Generation,
			OrigSize:    origDiskSize,
			OrigMTime:   origMTime,
			PatchOffset: patchOffset,
			PatchLen:    patchLen,
		}
		if jErr := b.writeUndoJournalLocked(jPath, f, undoHdr); jErr != nil {
			return Node{}, jErr
		}
		journalPath = jPath

		if err := mutateFn(f); err != nil {
			return Node{}, rollbackUndo(err)
		}
	}

	if mtimeNano <= 0 {
		mtimeNano = time.Now().UnixNano()
	}
	if err := setFileMTimeNoFollow(path, mtimeNano); err != nil {
		return Node{}, rollbackUndo(err)
	}
	if err := b.syncAndCloseLocalBlob(&f, nodeID, newlyCreated); err != nil {
		return Node{}, rollbackUndo(err)
	}
	if b.faultCrashBeforeLocalCommit != nil {
		if cErr := b.faultCrashBeforeLocalCommit(nodeID); cErr != nil {
			return Node{}, cErr
		}
	}

	updated, err := b.commitLocalBlobMutationTx(ctx, node.NodeID, newSize, mtimeNano)
	if err != nil {
		return Node{}, rollbackUndo(err)
	}
	committed = true
	b.cleanupCommittedJournalLocked(ctx, nodeID, journalPath)
	return updated, nil
}

// ReadLocalDirtyAt reads directly from the local blob of a dirty or local-only
// node without hitting Drive.
func (b *BlobStore) ReadLocalDirtyAt(ctx context.Context, nodeID int64, dst []byte, offset int64) (int, error) {
	if err := validateLocalBlobContext(ctx, nodeID); err != nil {
		return 0, err
	}
	if offset < 0 {
		return 0, fmt.Errorf("read local dirty node %d: invalid negative offset %d: %w", nodeID, offset, syscall.EINVAL)
	}

	unlock := b.lockNode(nodeID)
	defer unlock()

	if err := b.store.pinGate.acquireShared(ctx); err != nil {
		return 0, err
	}
	defer b.store.pinGate.releaseShared()

	if err := b.resolveOutstandingUndoJournalLocked(ctx, nodeID); err != nil {
		return 0, err
	}

	node, err := getNodeWith(ctx, b.store.writer, nodeID)
	if err != nil {
		return 0, err
	}
	if node.Trashed {
		return 0, fmt.Errorf("%w: node %d", ErrNotFound, nodeID)
	}
	if node.IsDir {
		return 0, fmt.Errorf("%w: node %d", ErrIsDir, nodeID)
	}
	if node.IsWorkspaceStub {
		return 0, fmt.Errorf("%w: workspace stub node %d", ErrPermission, nodeID)
	}
	if !node.Dirty && node.DriveID != nil && *node.DriveID != "" {
		return 0, fmt.Errorf("%w: node %d is clean Drive-backed", ErrStaleNodeVersion, nodeID)
	}
	if offset >= node.Size {
		return 0, io.EOF
	}
	if len(dst) == 0 {
		return 0, nil
	}

	maxRead := len(dst)
	if remaining := node.Size - offset; remaining < int64(maxRead) {
		maxRead = int(remaining)
	}

	path, err := b.blobPath(nodeID)
	if err != nil {
		return 0, err
	}
	f, _, err := openBlobFile(path, os.O_RDONLY, 0)
	if err != nil {
		return 0, fmt.Errorf("open local dirty blob for node %d: %w", nodeID, err)
	}
	defer func() { _ = f.Close() }()

	n, readErr := f.ReadAt(dst[:maxRead], offset)
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return n, fmt.Errorf("read local dirty blob for node %d: %w", nodeID, readErr)
	}
	if n < len(dst) {
		return n, io.EOF
	}
	return n, nil
}

// SyncLocalBlob resolves any pending undo journal, fsyncs an existing regular
// local blob file, and completes a FULL SQLite WAL checkpoint durability barrier.
func (b *BlobStore) SyncLocalBlob(ctx context.Context, nodeID int64) error {
	if err := validateLocalBlobContext(ctx, nodeID); err != nil {
		return err
	}
	unlock := b.lockNode(nodeID)
	defer unlock()

	if err := b.store.pinGate.acquireShared(ctx); err != nil {
		return err
	}
	defer b.store.pinGate.releaseShared()

	if nodeID > RootNodeID {
		if err := b.resolveOutstandingUndoJournalLocked(ctx, nodeID); err != nil {
			return err
		}
		if err := b.syncExistingBlobLocked(nodeID); err != nil {
			return err
		}
	}
	return b.checkpointJournalWALLocked(ctx)
}

func (b *BlobStore) syncExistingBlobLocked(nodeID int64) error {
	path, err := b.blobPath(nodeID)
	if err != nil {
		return err
	}
	f, _, err := openBlobFile(path, os.O_RDONLY, 0)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("open local blob for sync (node %d): %w", nodeID, err)
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return fmt.Errorf("fsync local blob for node %d: %w", nodeID, syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close local blob after sync for node %d: %w", nodeID, closeErr)
	}
	return nil
}

// StatLocalBlob returns the live local blob size and mtime, rejecting symlinks
// and non-regular files with ErrBlobSymlink (INV-STORE-03).
func (b *BlobStore) StatLocalBlob(nodeID int64) (size int64, mtimeNano int64, exists bool, err error) {
	if nodeID <= 0 {
		return 0, 0, false, fmt.Errorf("invalid node_id %d: %w", nodeID, syscall.EINVAL)
	}
	unlock := b.lockNode(nodeID)
	defer unlock()

	path, err := b.blobPath(nodeID)
	if err != nil {
		return 0, 0, false, err
	}
	info, exists, err := lstatRegularBlob(path)
	if err != nil || !exists {
		return 0, 0, exists, err
	}
	return info.Size(), info.ModTime().UnixNano(), true, nil
}

// SetLocalBlobMTime updates an existing local blob's mtime without following symlinks.
func (b *BlobStore) SetLocalBlobMTime(ctx context.Context, nodeID, mtimeNano int64) error {
	if err := validateLocalBlobContext(ctx, nodeID); err != nil {
		return err
	}
	unlock := b.lockNode(nodeID)
	defer unlock()

	path, err := b.blobPath(nodeID)
	if err != nil {
		return err
	}
	_, exists, err := lstatRegularBlob(path)
	if err != nil || !exists {
		return err
	}
	return setFileMTimeNoFollow(path, mtimeNano)
}

// UpdateNodeMTimeSynced updates a node's mtime in both its existing regular blob
// (journaled and fsynced before DB commit, INV-STORE-01) and SQLite under a single
// node lock, rolling back the disk mtime if the SQLite commit fails and keeping
// the journal until WAL checkpoint succeeds (CR threads 4, 5, 6).
func (b *BlobStore) UpdateNodeMTimeSynced(ctx context.Context, nodeID, mtimeNano int64, enqueueUtimens bool) (Node, error) {
	if err := validateLocalBlobContext(ctx, nodeID); err != nil {
		return Node{}, err
	}
	unlock := b.lockNode(nodeID)
	defer unlock()

	if err := b.store.pinGate.acquireShared(ctx); err != nil {
		return Node{}, err
	}
	defer b.store.pinGate.releaseShared()

	if err := b.resolveOutstandingUndoJournalLocked(ctx, nodeID); err != nil {
		return Node{}, err
	}

	node, err := getNodeWith(ctx, b.store.writer, nodeID)
	if err != nil {
		return Node{}, err
	}
	if node.Trashed {
		return Node{}, fmt.Errorf("%w: node_id %d trashed", ErrNotFound, nodeID)
	}
	if !node.CanEdit || node.IsWorkspaceStub {
		return Node{}, fmt.Errorf("%w: node_id %d is not editable", ErrPermission, nodeID)
	}

	var (
		blobPath    string
		journalPath string
		undoHdr     undoJournalHeader
	)
	if !node.IsDir {
		p, pErr := b.blobPath(nodeID)
		if pErr != nil {
			return Node{}, pErr
		}
		info, exists, lErr := lstatRegularBlob(p)
		if lErr != nil {
			return Node{}, lErr
		}
		if exists {
			blobPath = p
			origMTime := info.ModTime().UnixNano()
			undoHdr = undoJournalHeader{
				Version:     undoJournalVersion,
				Mode:        undoModeMTimeOnly,
				HadBlob:     true,
				NodeID:      nodeID,
				OrigGen:     node.Generation,
				OrigMTime:   origMTime,
				OrigDBMTime: node.MTime,
				TargetMTime: mtimeNano,
			}
			jPath := b.undoJournalPath(nodeID)
			if jErr := b.writeUndoJournalLocked(jPath, nil, undoHdr); jErr != nil {
				return Node{}, jErr
			}
			journalPath = jPath

			rollbackMTime := func(cause error) error {
				if rbErr := b.replayAndRemoveUndoJournalLocked(journalPath, nodeID, undoHdr); rbErr != nil {
					return fmt.Errorf("%w (mtime undo rollback failed: %v)", cause, rbErr)
				}
				return cause
			}

			if err := setFileMTimeNoFollow(blobPath, mtimeNano); err != nil {
				return Node{}, rollbackMTime(err)
			}
			if syncErr := b.syncExistingBlobLocked(nodeID); syncErr != nil {
				return Node{}, rollbackMTime(syncErr)
			}
			if b.faultCrashBeforeLocalCommit != nil {
				if cErr := b.faultCrashBeforeLocalCommit(nodeID); cErr != nil {
					return Node{}, cErr
				}
			}
		}
	}

	updated, err := b.store.updateNodeMTimeLocked(ctx, nodeID, mtimeNano, enqueueUtimens)
	if err != nil {
		if journalPath != "" {
			if rbErr := b.replayAndRemoveUndoJournalLocked(journalPath, nodeID, undoHdr); rbErr != nil {
				return Node{}, fmt.Errorf("%w (mtime undo rollback failed: %v)", err, rbErr)
			}
		}
		return Node{}, err
	}
	if journalPath != "" {
		b.cleanupCommittedJournalLocked(ctx, nodeID, journalPath)
	}
	return updated, nil
}

// UploadSnapshot wraps a read-only handle to an immutable upload snapshot file,
// keeping the file alive while open and reclaiming it on Close once superseded.
type UploadSnapshot struct {
	file      *os.File
	blobs     *BlobStore
	key       uploadSnapKey
	snapPath  string
	closeOnce sync.Once
}

func (u *UploadSnapshot) Read(p []byte) (int, error) {
	if u == nil || u.file == nil {
		return 0, os.ErrClosed
	}
	return u.file.Read(p)
}

func (u *UploadSnapshot) Seek(offset int64, whence int) (int64, error) {
	if u == nil || u.file == nil {
		return 0, os.ErrClosed
	}
	return u.file.Seek(offset, whence)
}

func (u *UploadSnapshot) Close() error {
	if u == nil {
		return nil
	}
	var closeErr error
	u.closeOnce.Do(func() {
		if u.file != nil {
			closeErr = u.file.Close()
		}
		if u.blobs != nil {
			u.blobs.releaseUploadSnapshot(u.key, u.snapPath)
		}
	})
	return closeErr
}

func (b *BlobStore) acquireUploadSnapshot(f *os.File, key uploadSnapKey, snapPath string) *UploadSnapshot {
	b.snapMu.Lock()
	if b.activeSnaps == nil {
		b.activeSnaps = make(map[uploadSnapKey]int)
	}
	if b.activeSnaps[key] == 0 {
		delete(b.pendingPruneSnaps, key)
	}
	b.activeSnaps[key]++
	b.snapMu.Unlock()
	return &UploadSnapshot{
		file:     f,
		blobs:    b,
		key:      key,
		snapPath: snapPath,
	}
}

func (b *BlobStore) releaseUploadSnapshot(key uploadSnapKey, snapPath string) {
	b.reconcileMu.RLock()
	defer b.reconcileMu.RUnlock()
	b.releaseUploadSnapshotLocked(key, snapPath)
}

func (b *BlobStore) releaseUploadSnapshotLocked(key uploadSnapKey, snapPath string) {
	b.snapMu.Lock()
	if cur := b.activeSnaps[key]; cur <= 1 {
		delete(b.activeSnaps, key)
	} else {
		b.activeSnaps[key] = cur - 1
	}
	shouldRemove := false
	if b.activeSnaps[key] == 0 {
		if _, ok := b.pendingPruneSnaps[key]; ok {
			delete(b.pendingPruneSnaps, key)
			shouldRemove = true
		}
	}
	b.snapMu.Unlock()

	if shouldRemove && snapPath != "" {
		if err := os.Remove(snapPath); err == nil {
			_ = b.syncDir(b.uploadSnapshotsDir())
		}
	}
}

func (b *BlobStore) tryDeferSnapshotPrune(key uploadSnapKey) bool {
	b.snapMu.Lock()
	defer b.snapMu.Unlock()
	if b.activeSnaps[key] > 0 {
		if b.pendingPruneSnaps == nil {
			b.pendingPruneSnaps = make(map[uploadSnapKey]struct{})
		}
		b.pendingPruneSnaps[key] = struct{}{}
		return true
	}
	delete(b.pendingPruneSnaps, key)
	return false
}

func (b *BlobStore) retireUploadSnapshots(keys []uploadSnapKey) {
	if len(keys) == 0 {
		return
	}
	b.reconcileMu.RLock()
	defer b.reconcileMu.RUnlock()

	var toRemove []string
	b.snapMu.Lock()
	if b.pendingPruneSnaps == nil {
		b.pendingPruneSnaps = make(map[uploadSnapKey]struct{})
	}
	for _, key := range keys {
		if key.opID <= 0 || key.gen <= 0 {
			continue
		}
		if b.activeSnaps[key] > 0 {
			b.pendingPruneSnaps[key] = struct{}{}
			continue
		}
		delete(b.pendingPruneSnaps, key)
		toRemove = append(toRemove, b.uploadSnapshotPath(key.opID, key.gen))
	}
	b.snapMu.Unlock()

	removed := false
	for _, p := range toRemove {
		if err := os.Remove(p); err == nil {
			removed = true
		}
	}
	if removed {
		_ = b.syncDir(b.uploadSnapshotsDir())
	}
}

func (b *BlobStore) verifyUploadOpGenerationLocked(ctx context.Context, nodeID, opID, expectedGen int64) error {
	var rowGen int64
	err := b.store.writer.QueryRowContext(
		ctx,
		`SELECT op_generation FROM upload_queue WHERE op_id = ? AND node_id = ? AND op_type IN ('create', 'update')`,
		opID, nodeID,
	).Scan(&rowGen)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: upload op %d for node %d", ErrNotFound, opID, nodeID)
	}
	if err != nil {
		return fmt.Errorf("verify upload op %d for node %d: %w", opID, nodeID, err)
	}
	if rowGen != expectedGen {
		return fmt.Errorf("%w: upload op %d generation %d != expected %d", ErrStaleNodeVersion, opID, rowGen, expectedGen)
	}
	return nil
}

func (b *BlobStore) finishAcquireUploadSnapshotLocked(
	ctx context.Context,
	f *os.File,
	nodeID, opID, expectedGen, size int64,
	snapPath string,
) (*UploadSnapshot, int64, error) {
	key := uploadSnapKey{opID: opID, gen: expectedGen}
	snap := b.acquireUploadSnapshot(f, key, snapPath)
	if vErr := b.verifyUploadOpGenerationLocked(ctx, nodeID, opID, expectedGen); vErr != nil {
		if errors.Is(vErr, ErrNotFound) || errors.Is(vErr, ErrStaleNodeVersion) {
			b.tryDeferSnapshotPrune(key)
		}
		// Close without re-acquiring reconcileMu.RLock because caller holds lockNode.
		snap.closeOnce.Do(func() {
			_ = f.Close()
			b.releaseUploadSnapshotLocked(key, snapPath)
		})
		return nil, 0, vErr
	}
	return snap, size, nil
}

// OpenLocalBlobForUpload binds an upload operation (opID, expectedGen) to an
// immutable snapshot under .upload-snapshots/op-<opID>-g<gen> (CR threads 5, 7)
// and returns a refcounted UploadSnapshot alongside its verified size.
func (b *BlobStore) OpenLocalBlobForUpload(ctx context.Context, nodeID, opID, expectedGen int64) (*UploadSnapshot, int64, error) {
	if err := validateLocalBlobContext(ctx, nodeID); err != nil {
		return nil, 0, err
	}
	if opID <= 0 || expectedGen <= 0 {
		return nil, 0, fmt.Errorf("open upload snapshot for node %d: invalid op=%d gen=%d: %w", nodeID, opID, expectedGen, syscall.EINVAL)
	}

	unlock := b.lockNode(nodeID)
	defer unlock()

	if err := b.store.pinGate.acquireShared(ctx); err != nil {
		return nil, 0, err
	}
	defer b.store.pinGate.releaseShared()

	if err := b.resolveOutstandingUndoJournalLocked(ctx, nodeID); err != nil {
		return nil, 0, err
	}

	node, err := getNodeWith(ctx, b.store.writer, nodeID)
	if err != nil {
		return nil, 0, err
	}
	if err := validateEditableFileNode(node); err != nil && !errors.Is(err, ErrPermission) {
		return nil, 0, err
	}
	if node.IsWorkspaceStub {
		return nil, 0, fmt.Errorf("%w: workspace stub node %d", ErrPermission, nodeID)
	}
	if !node.Dirty {
		return nil, 0, fmt.Errorf("%w: node %d is not dirty", ErrStaleNodeVersion, nodeID)
	}
	if node.Generation != expectedGen {
		return nil, 0, fmt.Errorf("%w: node %d generation %d != op generation %d", ErrStaleNodeVersion, nodeID, node.Generation, expectedGen)
	}
	if err := b.verifyUploadOpGenerationLocked(ctx, nodeID, opID, expectedGen); err != nil {
		return nil, 0, err
	}

	snapDir := b.uploadSnapshotsDir()
	if err := ensurePrivateDir(snapDir); err != nil {
		return nil, 0, err
	}
	snapPath := b.uploadSnapshotPath(opID, expectedGen)
	if existing, info, sErr := openBlobFile(snapPath, os.O_RDONLY, 0); sErr == nil {
		if info.Size() == node.Size {
			return b.finishAcquireUploadSnapshotLocked(ctx, existing, nodeID, opID, expectedGen, info.Size(), snapPath)
		}
		_ = existing.Close()
		_ = os.Remove(snapPath)
	} else if !os.IsNotExist(sErr) {
		return nil, 0, sErr
	}

	blobPath, err := b.blobPath(nodeID)
	if err != nil {
		return nil, 0, err
	}
	src, info, err := openBlobFile(blobPath, os.O_RDONLY, 0)
	if err != nil {
		return nil, 0, fmt.Errorf("open local blob for upload (node %d): %w", nodeID, err)
	}
	if info.Size() != node.Size {
		_ = src.Close()
		return nil, 0, fmt.Errorf("local blob size mismatch for node %d: disk=%d db=%d", nodeID, info.Size(), node.Size)
	}

	tmpPath := b.uploadSnapshotTempPath(opID, expectedGen)
	tmpF, _, err := openBlobFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		_ = src.Close()
		return nil, 0, fmt.Errorf("create upload snapshot temp for op %d: %w", opID, err)
	}
	buf := make([]byte, copyBufSize)
	_, copyErr := io.CopyBuffer(tmpF, src, buf)
	srcCloseErr := src.Close()
	var syncErr error
	if copyErr == nil {
		syncErr = tmpF.Sync()
	}
	tmpCloseErr := tmpF.Close()
	if err := errors.Join(copyErr, srcCloseErr, syncErr, tmpCloseErr); err != nil {
		_ = os.Remove(tmpPath)
		return nil, 0, fmt.Errorf("write upload snapshot for op %d: %w", opID, err)
	}
	if err := os.Rename(tmpPath, snapPath); err != nil {
		_ = os.Remove(tmpPath)
		return nil, 0, fmt.Errorf("publish upload snapshot for op %d: %w", opID, err)
	}
	if err := b.syncDir(snapDir); err != nil {
		return nil, 0, err
	}

	snapF, snapInfo, err := openBlobFile(snapPath, os.O_RDONLY, 0)
	if err != nil {
		if os.IsNotExist(err) {
			if vErr := b.verifyUploadOpGenerationLocked(ctx, nodeID, opID, expectedGen); vErr != nil {
				return nil, 0, vErr
			}
		}
		return nil, 0, fmt.Errorf("reopen upload snapshot for op %d: %w", opID, err)
	}
	return b.finishAcquireUploadSnapshotLocked(ctx, snapF, nodeID, opID, expectedGen, snapInfo.Size(), snapPath)
}

// RemoveUploadSnapshots removes inactive snapshot files created for opID and
// marks any still-open snapshots to be unlinked as soon as their final reader closes.
func (b *BlobStore) RemoveUploadSnapshots(opID int64) error {
	if opID <= 0 {
		return nil
	}
	b.reconcileMu.RLock()
	defer b.reconcileMu.RUnlock()

	snapDir := b.uploadSnapshotsDir()
	entries, err := os.ReadDir(snapDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read upload snapshots dir: %w", err)
	}
	prefix := fmt.Sprintf("op-%d-g", opID)
	removed := false
	for _, de := range entries {
		if !strings.HasPrefix(de.Name(), prefix) {
			continue
		}
		parsedOpID, gen, ok := parseUploadSnapshotName(de.Name())
		if ok && parsedOpID == opID {
			if b.tryDeferSnapshotPrune(uploadSnapKey{opID: parsedOpID, gen: gen}) {
				continue
			}
		}
		if rmErr := os.Remove(filepath.Join(snapDir, de.Name())); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return fmt.Errorf("remove upload snapshot %s: %w", de.Name(), rmErr)
		}
		removed = true
	}
	if removed {
		return b.syncDir(snapDir)
	}
	return nil
}

// DeleteUnuploadedLocalNode atomically deletes an unuploaded local-only node
// and removes any empty/stale regular blob on disk under a single per-node lock
// (matching canonical reconcileMu -> LockNode -> writer ordering).
func (b *BlobStore) DeleteUnuploadedLocalNode(ctx context.Context, nodeID int64) error {
	if ctx == nil {
		return errors.New("DeleteUnuploadedLocalNode: context must not be nil")
	}
	if nodeID <= RootNodeID {
		return nil
	}
	path, err := b.blobPath(nodeID)
	if err != nil {
		return err
	}

	unlock := b.lockNode(nodeID)
	defer unlock()

	deleted, err := b.store.deleteLocalNodeIfUnuploadedLocked(ctx, nodeID)
	if err != nil {
		return err
	}
	if !deleted {
		return nil
	}

	_, exists, lErr := lstatRegularBlob(path)
	if lErr != nil {
		return lErr
	}
	if exists {
		if rmErr := os.Remove(path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return fmt.Errorf("remove rolled-back local blob %d: %w", nodeID, rmErr)
		}
		b.clearBlobDurable(nodeID)
		_ = b.syncDir(b.dir)
	}
	return nil
}

// ApplyUploadConflictResult atomically resolves a dirty-file update conflict
// (INV-DATA-03): if node.Generation matches opGeneration, it refreshes nodeID
// from remoteMeta (clearing dirty/remote_changed and chunks), inserts the new
// conflict file node under nodeID's parent, deletes opID, checkpoints WAL, and
// removes the stale dirty local blob for nodeID; otherwise it trashes conflictMeta.
func (b *BlobStore) ApplyUploadConflictResult(
	ctx context.Context,
	nodeID, opID, opGeneration int64,
	remoteMeta, conflictMeta RemoteFileMeta,
	conflictName string,
	opMTime int64,
) (superseded bool, err error) {
	if err := validateLocalBlobContext(ctx, nodeID); err != nil {
		return false, err
	}
	if opID <= 0 || conflictMeta.ID == "" || strings.TrimSpace(conflictName) == "" {
		return false, fmt.Errorf("ApplyUploadConflictResult: invalid arguments for node %d", nodeID)
	}

	var (
		retiredSnaps []uploadSnapKey
		committed    bool
	)
	defer func() {
		if committed {
			b.store.notifyUploadOpsSuperseded(retiredSnaps)
		}
	}()

	unlock := b.lockNode(nodeID)
	defer unlock()

	if err := b.store.pinGate.acquireExclusive(ctx); err != nil {
		return false, err
	}
	defer b.store.pinGate.releaseExclusive()

	if err := b.resolveOutstandingUndoJournalLocked(ctx, nodeID); err != nil {
		return false, err
	}

	b.faultMu.Lock()
	applyFault := b.faultApplyConflictErr
	b.faultMu.Unlock()
	if applyFault != nil {
		if fErr := applyFault(); fErr != nil {
			return false, fErr
		}
	}

	tx, err := b.store.writer.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin ApplyUploadConflictResult tx for node %d: %w", nodeID, err)
	}
	defer func() { _ = tx.Rollback() }()

	node, getErr := getNodeWith(ctx, tx, nodeID)
	missing := errors.Is(getErr, ErrNotFound)
	if getErr != nil && !missing {
		return false, getErr
	}

	nowNano := time.Now().UnixNano()
	if missing || node.Trashed || node.IsDir || node.IsWorkspaceStub || node.DriveID == nil || *node.DriveID == "" || (remoteMeta.ID != "" && *node.DriveID != remoteMeta.ID) {
		keys, kErr := lookupUploadSnapKeyTx(ctx, tx, opID)
		if kErr != nil {
			return false, kErr
		}
		retiredSnaps = keys
		if _, delErr := tx.ExecContext(ctx, `DELETE FROM upload_queue WHERE op_id = ?`, opID); delErr != nil {
			return false, fmt.Errorf("delete stale conflict op %d: %w", opID, delErr)
		}
		if trashErr := enqueueDetachedTrashTx(ctx, tx, conflictMeta.ID, nowNano); trashErr != nil {
			return false, trashErr
		}
		if commitErr := tx.Commit(); commitErr != nil {
			return false, fmt.Errorf("commit stale conflict op %d: %w", opID, commitErr)
		}
		committed = true
		return true, nil
	}

	if node.Generation != opGeneration {
		if trashErr := enqueueDetachedTrashTx(ctx, tx, conflictMeta.ID, nowNano); trashErr != nil {
			return false, trashErr
		}
		keys, resetErr := resetOrDeleteSupersededUploadOpTx(ctx, tx, nodeID, opID, UploadOpUpdate, node.Generation, nowNano)
		if resetErr != nil {
			return false, resetErr
		}
		retiredSnaps = keys
		if commitErr := tx.Commit(); commitErr != nil {
			return false, fmt.Errorf("commit generation-superseded conflict op %d: %w", opID, commitErr)
		}
		committed = true
		return true, nil
	}

	keys, kErr := lookupUploadSnapKeyTx(ctx, tx, opID)
	if kErr != nil {
		return false, kErr
	}
	retiredSnaps = keys

	origName := node.DriveName
	if remoteMeta.Name != "" {
		origName = remoteMeta.Name
	}
	parentID := RootNodeID
	if node.ParentID != nil && *node.ParentID >= RootNodeID {
		parentID = *node.ParentID
	}
	origLocalName := node.LocalName
	if !remoteMeta.Trashed && origName != node.DriveName {
		desiredOrigLocal := EscapePOSIXName(origName, workspaceStubExtension(node))
		allocOrigLocal, allocOrigErr := AllocateUniqueLocalNameTx(ctx, tx, parentID, desiredOrigLocal, nodeID)
		if allocOrigErr != nil {
			return false, allocOrigErr
		}
		origLocalName = allocOrigLocal
	}
	origMime := node.MimeType
	if remoteMeta.MimeType != "" {
		origMime = remoteMeta.MimeType
	}
	origMTime := remoteMeta.ModifiedTimeUnixNano
	if origMTime <= 0 {
		origMTime = node.MTime
	}
	origWebLink := node.WebViewLink
	if remoteMeta.WebViewLink != "" {
		origWebLink = remoteMeta.WebViewLink
	}
	remoteTrashedInt := boolToInt(remoteMeta.Trashed)
	if _, err := tx.ExecContext(
		ctx,
		`UPDATE nodes SET
			drive_name = ?,
			local_name = ?,
			mime_type = ?,
			size = ?,
			mtime = ?,
			base_revision_id = ?,
			base_md5 = ?,
			remote_revision_id = ?,
			remote_md5 = ?,
			web_view_link = ?,
			dirty = 0,
			remote_changed = 0,
			trashed = ?,
			direct_pin = CASE WHEN ? != 0 THEN 0 ELSE direct_pin END
		WHERE node_id = ?`,
		origName,
		origLocalName,
		origMime,
		remoteMeta.Size,
		origMTime,
		remoteMeta.HeadRevisionID,
		remoteMeta.MD5Checksum,
		remoteMeta.HeadRevisionID,
		remoteMeta.MD5Checksum,
		origWebLink,
		remoteTrashedInt,
		remoteTrashedInt,
		nodeID,
	); err != nil {
		return false, fmt.Errorf("refresh conflicted original node %d: %w", nodeID, err)
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ?`, nodeID); err != nil {
		return false, fmt.Errorf("clear chunks on conflicted node %d: %w", nodeID, err)
	}

	desiredLocal := EscapePOSIXName(conflictName, "")
	uniqueLocal, allocErr := AllocateUniqueLocalNameTx(ctx, tx, parentID, desiredLocal, 0)
	if allocErr != nil {
		return false, allocErr
	}
	cDriveName := conflictMeta.Name
	if cDriveName == "" {
		cDriveName = conflictName
	}
	cMime := conflictMeta.MimeType
	if cMime == "" {
		cMime = node.MimeType
	}
	effectiveConflictMTime, needUtimens := resolveUploadCommitMTime(node.MTime, conflictMeta.ModifiedTimeUnixNano, opMTime)
	conflictNodeID, insErr := insertNodeRowTx(ctx, tx, Node{
		ParentID:         &parentID,
		DriveName:        cDriveName,
		MimeType:         cMime,
		Size:             conflictMeta.Size,
		MTime:            effectiveConflictMTime,
		CanEdit:          true,
		CanDownload:      true,
		CanTrash:         true,
		BaseRevisionID:   conflictMeta.HeadRevisionID,
		BaseMD5:          conflictMeta.MD5Checksum,
		RemoteRevisionID: conflictMeta.HeadRevisionID,
		RemoteMD5:        conflictMeta.MD5Checksum,
		WebViewLink:      conflictMeta.WebViewLink,
		Dirty:            false,
		Generation:       1,
		Trashed:          false,
	}, conflictMeta.ID, uniqueLocal, 1)
	if insErr != nil {
		return false, fmt.Errorf("insert conflict fork %q: %w", uniqueLocal, insErr)
	}

	if needUtimens {
		cid := conflictNodeID
		if _, uErr := insertUploadOpTx(ctx, tx, UploadOp{
			OpType:      UploadOpUtimens,
			NodeID:      &cid,
			PayloadJSON: fmt.Sprintf(`{"mtime":%d}`, effectiveConflictMTime),
			CreatedAt:   nowNano,
			RetryAfter:  nowNano,
		}); uErr != nil {
			return false, uErr
		}
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM upload_queue WHERE op_id = ?`, opID); err != nil {
		return false, fmt.Errorf("delete resolved conflict op %d: %w", opID, err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit ApplyUploadConflictResult for node %d: %w", nodeID, err)
	}
	committed = true

	if cpErr := checkpointWALFull(ctx, b.store.writer); cpErr == nil {
		if blobPath, pErr := b.blobPath(nodeID); pErr == nil {
			if rmErr := os.Remove(blobPath); rmErr == nil {
				b.clearBlobDurable(nodeID)
				_ = b.syncDir(b.dir)
			}
		}
	}
	return false, nil
}

type undoJournalWire struct {
	Magic       [8]byte
	Version     uint32
	Mode        uint8
	HadBlob     uint8
	Pad         [2]byte
	NodeID      int64
	OrigGen     int64
	OrigSize    int64
	OrigMTime   int64
	OrigDBMTime int64
	TargetMTime int64
	PatchOffset int64
	PatchLen    int64
}

func encodeUndoJournalHeader(hdr undoJournalHeader) [undoJournalHeaderSize]byte {
	var wire undoJournalWire
	copy(wire.Magic[:], undoJournalMagic)
	wire.Version = hdr.Version
	wire.Mode = hdr.Mode
	if hdr.HadBlob {
		wire.HadBlob = 1
	}
	wire.NodeID = hdr.NodeID
	wire.OrigGen = hdr.OrigGen
	wire.OrigSize = hdr.OrigSize
	wire.OrigMTime = hdr.OrigMTime
	wire.OrigDBMTime = hdr.OrigDBMTime
	wire.TargetMTime = hdr.TargetMTime
	wire.PatchOffset = hdr.PatchOffset
	wire.PatchLen = hdr.PatchLen

	var raw [undoJournalHeaderSize]byte
	buf := bytes.NewBuffer(raw[:0])
	_ = binary.Write(buf, binary.LittleEndian, wire)
	return raw
}

func decodeUndoJournalHeader(raw []byte) (undoJournalHeader, bool) {
	if len(raw) != undoJournalHeaderSize {
		return undoJournalHeader{}, false
	}
	var wire undoJournalWire
	if err := binary.Read(bytes.NewReader(raw), binary.LittleEndian, &wire); err != nil {
		return undoJournalHeader{}, false
	}
	if string(wire.Magic[:]) != undoJournalMagic {
		return undoJournalHeader{}, false
	}
	hdr := undoJournalHeader{
		Version:     wire.Version,
		Mode:        wire.Mode,
		HadBlob:     wire.HadBlob != 0,
		NodeID:      wire.NodeID,
		OrigGen:     wire.OrigGen,
		OrigSize:    wire.OrigSize,
		OrigMTime:   wire.OrigMTime,
		OrigDBMTime: wire.OrigDBMTime,
		TargetMTime: wire.TargetMTime,
		PatchOffset: wire.PatchOffset,
		PatchLen:    wire.PatchLen,
	}
	if hdr.Version != undoJournalVersion || hdr.NodeID <= RootNodeID || hdr.OrigSize < 0 || hdr.PatchOffset < 0 || hdr.PatchLen < 0 {
		return undoJournalHeader{}, false
	}
	switch hdr.Mode {
	case undoModePatch:
	case undoModeSwapOrig, undoModeMTimeOnly:
		if !hdr.HadBlob || hdr.PatchLen != 0 {
			return undoJournalHeader{}, false
		}
	default:
		return undoJournalHeader{}, false
	}
	return hdr, true
}

func (b *BlobStore) writeUndoJournalLocked(jPath string, blobFile *os.File, hdr undoJournalHeader) error {
	jDir := b.journalsDir()
	if err := ensurePrivateDir(jDir); err != nil {
		return err
	}
	jf, _, err := openBlobFile(jPath, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("open undo journal %s: %w", jPath, err)
	}
	cleanAbort := func() {
		_ = jf.Close()
		_ = os.Remove(jPath)
	}
	rawHdr := encodeUndoJournalHeader(hdr)
	if err := writeAtFull(jf, rawHdr[:], 0); err != nil {
		cleanAbort()
		return fmt.Errorf("write undo header %s: %w", jPath, err)
	}
	if hdr.Mode == undoModePatch && hdr.HadBlob && hdr.PatchLen > 0 {
		if b.onUndoByteCopy != nil {
			b.onUndoByteCopy(hdr.NodeID, hdr.PatchLen)
		}
		if _, err := jf.Seek(undoJournalHeaderSize, io.SeekStart); err != nil {
			cleanAbort()
			return fmt.Errorf("seek undo journal %s: %w", jPath, err)
		}
		buf := make([]byte, copyBufSize)
		n, copyErr := io.CopyBuffer(jf, io.NewSectionReader(blobFile, hdr.PatchOffset, hdr.PatchLen), buf)
		if copyErr != nil || n != hdr.PatchLen {
			cleanAbort()
			return fmt.Errorf("copy undo slice (%d/%d) to %s: %v", n, hdr.PatchLen, jPath, copyErr)
		}
	}
	if err := jf.Sync(); err != nil {
		cleanAbort()
		return fmt.Errorf("fsync undo journal %s: %w", jPath, err)
	}
	if err := jf.Close(); err != nil {
		_ = os.Remove(jPath)
		return fmt.Errorf("close undo journal %s: %w", jPath, err)
	}
	return b.syncDir(jDir)
}

func (b *BlobStore) inspectUndoJournal(jPath string, nodeID int64) (hdr undoJournalHeader, shouldResolve, corrupt bool, err error) {
	b.faultMu.Lock()
	openFault := b.faultOpenUndoJournalErr
	b.faultMu.Unlock()
	if openFault != nil {
		if fErr := openFault(jPath); fErr != nil {
			return undoJournalHeader{}, false, false, fmt.Errorf("open undo journal %s: %w", jPath, fErr)
		}
	}
	jf, jInfo, oErr := openBlobFile(jPath, os.O_RDONLY, 0)
	if oErr != nil {
		if errors.Is(oErr, os.ErrNotExist) {
			return undoJournalHeader{}, false, false, nil
		}
		if errors.Is(oErr, ErrBlobSymlink) {
			return undoJournalHeader{}, false, true, nil
		}
		return undoJournalHeader{}, false, false, fmt.Errorf("open undo journal %s: %w", jPath, oErr)
	}
	var rawHdr [undoJournalHeaderSize]byte
	_, rErr := io.ReadFull(jf, rawHdr[:])
	_ = jf.Close()
	if rErr != nil {
		if errors.Is(rErr, io.EOF) || errors.Is(rErr, io.ErrUnexpectedEOF) {
			return undoJournalHeader{}, false, true, nil
		}
		return undoJournalHeader{}, false, false, fmt.Errorf("read undo journal %s: %w", jPath, rErr)
	}
	decoded, valid := decodeUndoJournalHeader(rawHdr[:])
	if !valid || decoded.NodeID != nodeID || jInfo.Size() != undoJournalHeaderSize+decoded.PatchLen {
		return undoJournalHeader{}, false, true, nil
	}
	return decoded, true, false, nil
}

func (b *BlobStore) checkpointJournalWALLocked(ctx context.Context) error {
	b.faultMu.Lock()
	cpFault := b.faultCheckpointWALErr
	b.faultMu.Unlock()
	if cpFault != nil {
		if err := cpFault(); err != nil {
			return err
		}
	}
	return checkpointWALFull(ctx, b.store.writer)
}

func (b *BlobStore) cleanupJournalFilesLocked(nodeID int64, jPath string) error {
	origPath := b.undoOrigPath(nodeID)
	if rmErr := os.Remove(origPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
		return fmt.Errorf("remove zero-copy orig %s: %w", origPath, rmErr)
	}
	if rmErr := os.Remove(jPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
		return fmt.Errorf("remove undo journal %s: %w", jPath, rmErr)
	}
	return b.syncDir(b.journalsDir())
}

func (b *BlobStore) cleanupCommittedJournalLocked(ctx context.Context, nodeID int64, journalPath string) {
	if journalPath == "" {
		return
	}
	if cpErr := b.checkpointJournalWALLocked(ctx); cpErr != nil {
		// CR thread 5: keep .undo/.orig intact until WAL checkpoint succeeds.
		return
	}
	_ = b.cleanupJournalFilesLocked(nodeID, journalPath)
}

func (b *BlobStore) resolveUndoJournalPathLocked(ctx context.Context, nodeID int64, jPath string) (removedAny bool, err error) {
	hdr, shouldResolve, corrupt, err := b.inspectUndoJournal(jPath, nodeID)
	if err != nil {
		return false, err
	}
	if corrupt {
		if rmErr := os.Remove(jPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return false, fmt.Errorf("remove corrupt undo journal %s: %w", jPath, rmErr)
		}
		return true, nil
	}
	if !shouldResolve {
		return false, nil
	}

	var curGen, curMTime int64
	var trashed int
	qErr := b.store.writer.QueryRowContext(
		ctx,
		`SELECT generation, trashed, mtime FROM nodes WHERE node_id = ?`,
		nodeID,
	).Scan(&curGen, &trashed, &curMTime)
	if qErr != nil && !errors.Is(qErr, sql.ErrNoRows) {
		return false, fmt.Errorf("query node %d during undo resolution: %w", nodeID, qErr)
	}

	shouldReplay := false
	if qErr == nil && trashed == 0 {
		if hdr.Mode == undoModeMTimeOnly {
			shouldReplay = curGen == hdr.OrigGen && curMTime == hdr.OrigDBMTime && curMTime != hdr.TargetMTime
		} else {
			shouldReplay = curGen == hdr.OrigGen
		}
	}
	if shouldReplay {
		if repErr := b.replayUndoJournalFile(jPath, nodeID, hdr); repErr != nil {
			return false, repErr
		}
	} else if cpErr := b.checkpointJournalWALLocked(ctx); cpErr != nil {
		return false, cpErr
	}

	if err := b.cleanupJournalFilesLocked(nodeID, jPath); err != nil {
		return false, err
	}
	return true, nil
}

func (b *BlobStore) resolveOutstandingUndoJournalLocked(ctx context.Context, nodeID int64) error {
	jPath := b.undoJournalPath(nodeID)
	if _, err := b.resolveUndoJournalPathLocked(ctx, nodeID, jPath); err != nil {
		return err
	}
	origPath := b.undoOrigPath(nodeID)
	if _, lErr := os.Lstat(origPath); lErr == nil {
		if rmErr := os.Remove(origPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return fmt.Errorf("remove orphan zero-copy orig %s: %w", origPath, rmErr)
		}
		_ = b.syncDir(b.journalsDir())
	} else if !os.IsNotExist(lErr) {
		return fmt.Errorf("lstat zero-copy orig %s: %w", origPath, lErr)
	}
	return nil
}

func (b *BlobStore) replayAndRemoveUndoJournalLocked(jPath string, nodeID int64, hdr undoJournalHeader) error {
	if err := b.replayUndoJournalFile(jPath, nodeID, hdr); err != nil {
		return err
	}
	return b.cleanupJournalFilesLocked(nodeID, jPath)
}

func (b *BlobStore) replayUndoJournalFile(jPath string, nodeID int64, hdr undoJournalHeader) error {
	b.faultMu.Lock()
	replayFault := b.faultReplayUndoErr
	b.faultMu.Unlock()
	if replayFault != nil {
		if fErr := replayFault(nodeID); fErr != nil {
			return fmt.Errorf("replay undo journal for node %d: %w", nodeID, fErr)
		}
	}
	blobPath, err := b.blobPath(nodeID)
	if err != nil {
		return err
	}
	if hdr.Mode == undoModeMTimeOnly {
		_, exists, lErr := lstatRegularBlob(blobPath)
		if lErr != nil {
			return lErr
		}
		if !exists {
			return nil
		}
		if err := setFileMTimeNoFollow(blobPath, hdr.OrigMTime); err != nil {
			return err
		}
		return b.syncExistingBlobLocked(nodeID)
	}
	if hdr.Mode == undoModeSwapOrig {
		origPath := b.undoOrigPath(nodeID)
		if _, oErr := os.Lstat(origPath); oErr == nil {
			if rErr := os.Rename(origPath, blobPath); rErr != nil {
				return fmt.Errorf("restore zero-copy blob %d: %w", nodeID, rErr)
			}
			b.markBlobDurable(nodeID)
			if sErr := b.syncDir(b.journalsDir()); sErr != nil {
				return sErr
			}
		} else if !os.IsNotExist(oErr) {
			return fmt.Errorf("lstat zero-copy orig %s: %w", origPath, oErr)
		}
		if err := setFileMTimeNoFollow(blobPath, hdr.OrigMTime); err != nil {
			return err
		}
		if err := b.syncExistingBlobLocked(nodeID); err != nil {
			return err
		}
		return b.syncDir(b.dir)
	}
	if !hdr.HadBlob {
		if rmErr := os.Remove(blobPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return fmt.Errorf("rollback remove created blob %d: %w", nodeID, rmErr)
		}
		b.clearBlobDurable(nodeID)
		return b.syncDir(b.dir)
	}

	jf, jInfo, err := openBlobFile(jPath, os.O_RDONLY, 0)
	if err != nil {
		return fmt.Errorf("open undo journal %s for replay: %w", jPath, err)
	}
	defer func() { _ = jf.Close() }()
	if jInfo.Size() != undoJournalHeaderSize+hdr.PatchLen {
		return fmt.Errorf("truncated undo journal %s (%d != %d)", jPath, jInfo.Size(), undoJournalHeaderSize+hdr.PatchLen)
	}

	bf, _, err := openBlobFile(blobPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("open blob %d for undo replay: %w", nodeID, err)
	}
	defer func() {
		if bf != nil {
			_ = bf.Close()
		}
	}()

	if hdr.PatchLen > 0 {
		buf := make([]byte, copyBufSize)
		sr := io.NewSectionReader(jf, undoJournalHeaderSize, hdr.PatchLen)
		writeOff := hdr.PatchOffset
		for remaining := hdr.PatchLen; remaining > 0; {
			chunkLen := int(min(int64(len(buf)), remaining))
			n, rErr := io.ReadFull(sr, buf[:chunkLen])
			if rErr != nil {
				return fmt.Errorf("read undo payload for node %d: %w", nodeID, rErr)
			}
			if wErr := writeAtFull(bf, buf[:n], writeOff); wErr != nil {
				return fmt.Errorf("restore undo payload for node %d: %w", nodeID, wErr)
			}
			writeOff += int64(n)
			remaining -= int64(n)
		}
	}
	if err := bf.Truncate(hdr.OrigSize); err != nil {
		return fmt.Errorf("restore blob %d size to %d: %w", nodeID, hdr.OrigSize, err)
	}
	if err := setFileMTimeNoFollow(blobPath, hdr.OrigMTime); err != nil {
		return err
	}
	if err := bf.Sync(); err != nil {
		return fmt.Errorf("fsync restored blob %d: %w", nodeID, err)
	}
	closeErr := bf.Close()
	bf = nil
	if closeErr != nil {
		return fmt.Errorf("close restored blob %d: %w", nodeID, closeErr)
	}
	return b.syncDir(b.dir)
}

func validateLocalBlobContext(ctx context.Context, nodeID int64) error {
	if ctx == nil {
		return fmt.Errorf("local blob op: context must not be nil: %w", syscall.EINVAL)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if nodeID <= 0 {
		return fmt.Errorf("invalid node_id %d: %w", nodeID, syscall.EINVAL)
	}
	return nil
}

func validateEditableFileNode(node Node) error {
	if node.Trashed {
		return fmt.Errorf("%w: node %d", ErrNotFound, node.NodeID)
	}
	if node.IsDir {
		return fmt.Errorf("%w: node %d", ErrIsDir, node.NodeID)
	}
	if node.IsWorkspaceStub || !node.CanEdit {
		return fmt.Errorf("%w: node %d not editable", ErrPermission, node.NodeID)
	}
	return nil
}

func lstatRegularBlob(path string) (os.FileInfo, bool, error) {
	info, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, false, fmt.Errorf("%w: %s", ErrBlobSymlink, path)
	}
	return info, true, nil
}

func (b *BlobStore) openLocalBlobLocked(nodeID int64, truncateToZero bool) (string, *os.File, bool, error) {
	if err := b.ensureDirChainDurable(); err != nil {
		return "", nil, false, err
	}
	path, err := b.blobPath(nodeID)
	if err != nil {
		return "", nil, false, err
	}
	_, lerr := os.Lstat(path)
	newlyCreated := os.IsNotExist(lerr)
	if lerr != nil && !newlyCreated {
		return "", nil, false, lerr
	}

	flags := os.O_CREATE | os.O_RDWR
	if truncateToZero {
		flags |= os.O_TRUNC
	}
	f, _, err := openBlobFile(path, flags, 0o600)
	if err != nil {
		return "", nil, false, err
	}
	return path, f, newlyCreated, nil
}

func (b *BlobStore) prepareLocalBlobMutationLocked(ctx context.Context, nodeID int64, checkHydrated, truncateToZero bool) (Node, string, *os.File, bool, error) {
	node, err := getNodeWith(ctx, b.store.writer, nodeID)
	if err != nil {
		return Node{}, "", nil, false, err
	}
	if err := validateEditableFileNode(node); err != nil {
		return Node{}, "", nil, false, err
	}
	if checkHydrated {
		if err := b.ensureHydratedForLocalWrite(ctx, node); err != nil {
			return Node{}, "", nil, false, err
		}
	}
	if err := b.invalidateCleanChunksForMutation(ctx, node); err != nil {
		return Node{}, "", nil, false, err
	}
	path, f, newlyCreated, err := b.openLocalBlobLocked(nodeID, truncateToZero)
	if err != nil {
		return Node{}, "", nil, false, err
	}
	return node, path, f, newlyCreated, nil
}

func (b *BlobStore) ensureHydratedForLocalWrite(ctx context.Context, node Node) error {
	if node.Dirty || node.DriveID == nil || *node.DriveID == "" || node.Size <= 0 {
		return nil
	}
	expectedChunks := (node.Size-1)/ChunkSize + 1
	var cachedCount, totalBytes int64
	if err := b.store.writer.QueryRowContext(
		ctx,
		`SELECT COUNT(*), COALESCE(SUM(byte_len), 0) FROM chunks WHERE node_id = ? AND chunk_index >= 0 AND chunk_index < ?`,
		node.NodeID, expectedChunks,
	).Scan(&cachedCount, &totalBytes); err != nil {
		return fmt.Errorf("check cached chunks for node %d: %w", node.NodeID, err)
	}
	if cachedCount < expectedChunks || totalBytes != node.Size {
		return fmt.Errorf("%w: node %d has %d/%d chunks", ErrIncompleteHydration, node.NodeID, cachedCount, expectedChunks)
	}
	path, err := b.blobPath(node.NodeID)
	if err != nil {
		return err
	}
	info, exists, err := lstatRegularBlob(path)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("%w: blob missing for node %d", ErrIncompleteHydration, node.NodeID)
	}
	if info.Size() < node.Size {
		return fmt.Errorf("%w: blob truncated for node %d (disk=%d db=%d)", ErrIncompleteHydration, node.NodeID, info.Size(), node.Size)
	}
	return nil
}

func (b *BlobStore) invalidateCleanChunksForMutation(ctx context.Context, node Node) error {
	if node.Dirty {
		return nil
	}
	res, err := b.store.writer.ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ?`, node.NodeID)
	if err != nil {
		return fmt.Errorf("invalidate clean chunks for node %d: %w", node.NodeID, err)
	}
	affected, err := res.RowsAffected()
	if err == nil && affected > 0 {
		if err := checkpointWALFull(ctx, b.store.writer); err != nil {
			return fmt.Errorf("checkpoint invalidated chunks for node %d: %w", node.NodeID, err)
		}
	}
	return nil
}

func (b *BlobStore) syncAndCloseLocalBlob(fPtr **os.File, nodeID int64, newlyCreated bool) error {
	f := *fPtr
	if f == nil {
		return nil
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("fsync local blob for node %d: %w", nodeID, err)
	}
	*fPtr = nil
	if err := f.Close(); err != nil {
		return fmt.Errorf("close local blob for node %d: %w", nodeID, err)
	}
	if newlyCreated || !b.isBlobDurable(nodeID) {
		if err := b.syncDir(b.dir); err != nil {
			return err
		}
		b.markBlobDurable(nodeID)
	}
	return nil
}

func (b *BlobStore) cleanupUncommittedNewBlob(fPtr **os.File, path string, nodeID int64, newlyCreated bool, committed *bool) {
	if *fPtr != nil {
		_ = (*fPtr).Close()
		*fPtr = nil
	}
	if !*committed && newlyCreated {
		_ = os.Remove(path)
		b.clearBlobDurable(nodeID)
	}
}

func (b *BlobStore) commitLocalBlobMutationTx(ctx context.Context, nodeID, newSize, mtimeNano int64) (Node, error) {
	tx, err := b.store.writer.BeginTx(ctx, nil)
	if err != nil {
		return Node{}, fmt.Errorf("begin local blob tx for node %d: %w", nodeID, err)
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(
		ctx,
		`UPDATE nodes
		SET dirty = 1,
		    size = ?,
		    mtime = ?,
		    generation = generation + 1
		WHERE node_id = ? AND trashed = 0`,
		newSize, mtimeNano, nodeID,
	)
	if err != nil {
		return Node{}, fmt.Errorf("update dirty node %d: %w", nodeID, err)
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return Node{}, fmt.Errorf("update dirty node %d rows: %w", nodeID, err)
	}
	if rows == 0 {
		return Node{}, fmt.Errorf("%w: node %d", ErrNotFound, nodeID)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ?`, nodeID); err != nil {
		return Node{}, fmt.Errorf("delete chunks for dirty node %d: %w", nodeID, err)
	}
	updated, err := getNodeWith(ctx, tx, nodeID)
	if err != nil {
		return Node{}, err
	}
	if b.faultBeforeLocalBlobCommit != nil {
		if hookErr := b.faultBeforeLocalBlobCommit(nodeID); hookErr != nil {
			return Node{}, hookErr
		}
	}
	if err := tx.Commit(); err != nil {
		return Node{}, fmt.Errorf("commit local blob tx for node %d: %w", nodeID, err)
	}
	return updated, nil
}

// ReadChunkRange reads up to min(length, byte_len-offsetInChunk) bytes starting
// at chunkIndex*ChunkSize + offsetInChunk for a cached chunk recorded in SQLite,
// rejecting symlinks and truncated blobs below chunkIndex*ChunkSize + byte_len.
func (b *BlobStore) ReadChunkRange(ctx context.Context, nodeID, chunkIndex, offsetInChunk, length int64) ([]byte, error) {
	return b.readChunkRange(ctx, nodeID, chunkIndex, offsetInChunk, length, nil)
}

// ReadChunkRangeExpected atomically checks that nodeID's active SQLite metadata
// matches expect via a single nodes LEFT JOIN chunks query before trusting any
// cached chunk bytes.
func (b *BlobStore) ReadChunkRangeExpected(ctx context.Context, nodeID, chunkIndex, offsetInChunk, length int64, expect ChunkWriteExpectation) ([]byte, error) {
	return b.readChunkRange(ctx, nodeID, chunkIndex, offsetInChunk, length, &expect)
}

func (b *BlobStore) readChunkRange(ctx context.Context, nodeID, chunkIndex, offsetInChunk, length int64, expect *ChunkWriteExpectation) ([]byte, error) {
	if ctx == nil {
		return nil, errors.New("read chunk: context must not be nil")
	}
	if chunkIndex < 0 {
		return nil, fmt.Errorf("negative chunkIndex %d", chunkIndex)
	}
	if offsetInChunk < 0 || offsetInChunk > ChunkSize {
		return nil, fmt.Errorf("invalid offsetInChunk %d (must be 0..%d)", offsetInChunk, ChunkSize)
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

	var (
		byteLen int64
		cached  bool
	)
	if expect != nil {
		byteLen, cached, err = b.chunkByteLenExpectedLocked(ctx, nodeID, chunkIndex, *expect)
	} else {
		byteLen, cached, err = b.chunkByteLenLocked(ctx, nodeID, chunkIndex)
	}
	if err != nil {
		return nil, err
	}
	if !cached {
		return nil, fmt.Errorf("%w: node %d chunk %d", ErrChunkNotCached, nodeID, chunkIndex)
	}
	if byteLen <= 0 || byteLen > ChunkSize {
		return nil, fmt.Errorf("invalid recorded byte_len %d for node %d chunk %d", byteLen, nodeID, chunkIndex)
	}

	f, info, err := openBlobFile(path, unix.O_RDONLY, 0)
	if err != nil {
		return nil, fmt.Errorf("open blob %d: %w", nodeID, err)
	}
	defer func() { _ = f.Close() }()

	minEnd := chunkIndex*ChunkSize + byteLen
	if info.Size() < minEnd {
		return nil, fmt.Errorf("blob %d chunk %d truncated (file size %d < required %d): %w", nodeID, chunkIndex, info.Size(), minEnd, io.ErrUnexpectedEOF)
	}
	if length == 0 || offsetInChunk >= byteLen {
		return []byte{}, nil
	}

	readLen := min(length, byteLen-offsetInChunk)
	buf := make([]byte, readLen)
	n, err := f.ReadAt(buf, chunkIndex*ChunkSize+offsetInChunk)
	if err != nil && (!errors.Is(err, io.EOF) || int64(n) < readLen) {
		return nil, fmt.Errorf("read chunk %d of node %d: %w", chunkIndex, nodeID, err)
	}
	return buf[:n], nil
}

// ReadChunk reads up to min(length, byte_len) bytes from offset 0 of a cached chunk.
func (b *BlobStore) ReadChunk(ctx context.Context, nodeID, chunkIndex, length int64) ([]byte, error) {
	return b.ReadChunkRange(ctx, nodeID, chunkIndex, 0, length)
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

func (b *BlobStore) chunkByteLenExpectedLocked(ctx context.Context, nodeID, chunkIndex int64, expect ChunkWriteExpectation) (int64, bool, error) {
	var (
		row     nodeStateRow
		byteLen sql.NullInt64
	)
	err := b.store.Reader().QueryRowContext(
		ctx,
		`SELECT n.dirty, n.trashed, n.generation, n.remote_revision_id, n.remote_md5, n.size, COALESCE(n.drive_id, ''), n.is_dir, n.is_workspace_stub, c.byte_len
		FROM nodes n
		LEFT JOIN chunks c ON c.node_id = n.node_id AND c.chunk_index = ?
		WHERE n.node_id = ?`,
		chunkIndex, nodeID,
	).Scan(&row.dirty, &row.trashed, &row.gen, &row.remoteRev, &row.remoteMD5, &row.size, &row.driveID, &row.isDir, &row.isStub, &byteLen)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, fmt.Errorf("%w: node_id %d: %w", ErrNotFound, nodeID, sql.ErrNoRows)
	}
	if err != nil {
		return 0, false, fmt.Errorf("query chunk (%d, %d) with node version: %w", nodeID, chunkIndex, err)
	}
	if row.dirty != 0 {
		return 0, false, fmt.Errorf("%w: node_id %d dirty state", ErrStaleNodeVersion, nodeID)
	}
	if expErr := row.checkExpectation(nodeID, expect); expErr != nil {
		return 0, false, expErr
	}
	if !byteLen.Valid {
		return 0, false, nil
	}
	return byteLen.Int64, true, nil
}

type nodeEvictFlags struct {
	dirty              bool
	isDir              bool
	isStub             bool
	pinned             bool
	hasPendingNonTrash bool
}

func queryNodeEvictFlagsTx(ctx context.Context, tx *sql.Tx, nodeID int64) (nodeEvictFlags, bool, error) {
	var dirty, isDir, isStub, pinned, pendingNonTrash int
	err := tx.QueryRowContext(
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
		SELECT
			n.dirty,
			n.is_dir,
			n.is_workspace_stub,
			CASE WHEN n.direct_pin = 1 OR EXISTS(SELECT 1 FROM ancestors WHERE direct_pin = 1) THEN 1 ELSE 0 END,
			CASE WHEN EXISTS(SELECT 1 FROM upload_queue q WHERE q.node_id = n.node_id AND q.op_type != 'trash') THEN 1 ELSE 0 END
		FROM nodes n
		WHERE n.node_id = ?`,
		nodeID, nodeID,
	).Scan(&dirty, &isDir, &isStub, &pinned, &pendingNonTrash)
	if errors.Is(err, sql.ErrNoRows) {
		return nodeEvictFlags{}, false, nil
	}
	if err != nil {
		return nodeEvictFlags{}, false, fmt.Errorf("query protection state for node %d: %w", nodeID, err)
	}
	return nodeEvictFlags{
		dirty:              dirty != 0,
		isDir:              isDir != 0,
		isStub:             isStub != 0,
		pinned:             pinned != 0,
		hasPendingNonTrash: pendingNonTrash != 0,
	}, true, nil
}

func openBlobFile(path string, flags int, perm uint32) (*os.File, os.FileInfo, error) {
	fd, err := unix.Open(path, flags|unix.O_NOFOLLOW|unix.O_CLOEXEC, perm)
	if err != nil {
		if errors.Is(err, unix.ELOOP) {
			return nil, nil, fmt.Errorf("%w: %s", ErrBlobSymlink, path)
		}
		return nil, nil, err
	}
	if fd < 0 {
		return nil, nil, fmt.Errorf("invalid fd %d opening blob %s", fd, path)
	}
	f := os.NewFile(uintptr(fd), path)
	if f == nil {
		_ = unix.Close(fd)
		return nil, nil, fmt.Errorf("create os.File for blob %s", path)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, fmt.Errorf("stat blob %s: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, nil, fmt.Errorf("blob %s is not a regular file", path)
	}
	return f, info, nil
}

func lstatBlobAllocatedBytes(path string) (beforeBytes int64, exists bool, err error) {
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("lstat blob %s: %w", path, err)
	}
	if st.Mode&unix.S_IFMT == unix.S_IFLNK {
		return 0, true, fmt.Errorf("%w: %s", ErrBlobSymlink, path)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return 0, true, fmt.Errorf("blob %s is not a regular file", path)
	}
	return st.Blocks * 512, true, nil
}

// PunchHole commits deletion of (nodeID, chunkIndex) from SQLite (refusing
// dirty, pinned, directory/stub, or pending-upload nodes per INV-DATA-02) and
// checkpoints the WAL before reclaiming disk blocks via
// FALLOC_FL_PUNCH_HOLE|FALLOC_FL_KEEP_SIZE so a crash never leaves a zeroed
// hole marked cached in SQLite (INV-STORE-01).
func (b *BlobStore) PunchHole(ctx context.Context, nodeID, chunkIndex int64) error {
	if ctx == nil {
		return errors.New("punch hole: context must not be nil")
	}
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

	if err := b.store.pinGate.acquireShared(ctx); err != nil {
		return err
	}
	defer b.store.pinGate.releaseShared()

	_, fileExists, statErr := lstatBlobAllocatedBytes(path)
	if statErr != nil {
		return statErr
	}

	tx, err := b.store.Writer().BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin delete chunk tx for node %d: %w", nodeID, err)
	}
	defer func() { _ = tx.Rollback() }()

	flags, found, qErr := queryNodeEvictFlagsTx(ctx, tx, nodeID)
	if qErr != nil {
		return qErr
	}
	if !found {
		return fmt.Errorf("%w: node_id %d: %w", ErrNotFound, nodeID, sql.ErrNoRows)
	}
	if flags.dirty {
		return fmt.Errorf("%w: node %d", ErrDirtyNode, nodeID)
	}
	if flags.pinned {
		return fmt.Errorf("%w: node %d", ErrPinnedNode, nodeID)
	}
	if flags.isDir || flags.isStub {
		return fmt.Errorf("%w: node %d is directory or workspace stub", ErrDirtyNode, nodeID)
	}
	if flags.hasPendingNonTrash {
		return fmt.Errorf("%w: node_id %d", ErrPendingUpload, nodeID)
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

	if fileExists {
		f, _, err := openBlobFile(path, unix.O_RDWR, 0o600)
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

// EvictCleanBlob removes all cached chunks and the on-disk blob file for a
// clean, unpinned, non-directory, non-stub node with no pending non-trash
// upload_queue entries (INV-DATA-02, INV-STORE-01, INV-STORE-03).
func (b *BlobStore) EvictCleanBlob(ctx context.Context, nodeID int64) (freedBytes int64, evicted bool, err error) {
	return b.EvictCleanBlobIf(ctx, nodeID, nil)
}

func (b *BlobStore) withCleanUnpinnedEvictTx(
	ctx context.Context,
	opName string,
	nodeID int64,
	requireAllocated bool,
	fn func(tx *sql.Tx, path string, beforeBytes int64) (int64, bool, error),
) (freedBytes int64, done bool, err error) {
	if ctx == nil {
		return 0, false, fmt.Errorf("%s: context must not be nil", opName)
	}
	if nodeID <= RootNodeID {
		return 0, false, nil
	}
	path, err := b.blobPath(nodeID)
	if err != nil {
		return 0, false, err
	}

	unlock := b.lockNode(nodeID)
	defer unlock()

	if err := b.store.pinGate.acquireShared(ctx); err != nil {
		return 0, false, err
	}
	defer b.store.pinGate.releaseShared()

	beforeBytes, fileExists, statErr := lstatBlobAllocatedBytes(path)
	if statErr != nil {
		return 0, false, statErr
	}
	if requireAllocated && (!fileExists || beforeBytes <= 0) {
		return 0, false, nil
	}

	tx, err := b.store.Writer().BeginTx(ctx, nil)
	if err != nil {
		return 0, false, fmt.Errorf("begin %s tx for node %d: %w", opName, nodeID, err)
	}
	defer func() { _ = tx.Rollback() }()

	flags, found, qErr := queryNodeEvictFlagsTx(ctx, tx, nodeID)
	if qErr != nil {
		return 0, false, qErr
	}
	if !found || flags.dirty || flags.isDir || flags.isStub || flags.pinned || flags.hasPendingNonTrash {
		_ = tx.Rollback()
		return 0, false, nil
	}
	return fn(tx, path, beforeBytes)
}

// EvictCleanBlobIf performs EvictCleanBlob while verifying allowEvict (if
// non-nil) inside the writer transaction before deleting chunks or removing
// the blob file.
func (b *BlobStore) EvictCleanBlobIf(ctx context.Context, nodeID int64, allowEvict func() bool) (freedBytes int64, evicted bool, err error) {
	return b.withCleanUnpinnedEvictTx(ctx, "evict clean blob", nodeID, false, func(tx *sql.Tx, path string, beforeBytes int64) (int64, bool, error) {
		if allowEvict != nil && !allowEvict() {
			_ = tx.Rollback()
			return 0, false, nil
		}

		if _, err := tx.ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ?`, nodeID); err != nil {
			return 0, false, fmt.Errorf("delete chunks for evicted node %d: %w", nodeID, err)
		}
		if err := tx.Commit(); err != nil {
			return 0, false, fmt.Errorf("commit evict blob for node %d: %w", nodeID, err)
		}
		if evictHook := b.faultBeforeEvictCheckpoint; evictHook != nil {
			if err := evictHook(nodeID); err != nil {
				return 0, false, err
			}
		}
		if err := checkpointWALFull(ctx, b.store.Writer()); err != nil {
			return 0, false, err
		}
		if rmErr := os.Remove(path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return 0, false, fmt.Errorf("remove evicted blob %d: %w", nodeID, rmErr)
		}
		b.clearBlobDurable(nodeID)
		return beforeBytes, true, nil
	})
}

func verifyZeroChunkEvictableTx(ctx context.Context, tx *sql.Tx, nodeID int64, checkFlags bool) (bool, error) {
	if checkFlags {
		flags, found, qErr := queryNodeEvictFlagsTx(ctx, tx, nodeID)
		if qErr != nil {
			return false, qErr
		}
		if !found || flags.dirty || flags.isDir || flags.isStub || flags.pinned || flags.hasPendingNonTrash {
			return false, nil
		}
	}
	var chunkCount int64
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM chunks WHERE node_id = ?`, nodeID).Scan(&chunkCount); err != nil {
		return false, fmt.Errorf("count chunks for leftover blob %d: %w", nodeID, err)
	}
	return chunkCount == 0, nil
}

// ReclaimCleanZeroChunkBlob truncates allocated disk blocks of a clean,
// unpinned leftover blob that has zero SQLite chunks rows after ensuring the
// WAL is checkpointed (INV-STORE-01) and while holding locks and the writer
// transaction across check and truncate so open handles stay valid and protected
// nodes remain immune (INV-DATA-02, INV-STORE-03).
func (b *BlobStore) ReclaimCleanZeroChunkBlob(ctx context.Context, nodeID int64) (freedBytes int64, reclaimed bool, err error) {
	return b.withCleanUnpinnedEvictTx(ctx, "reclaim zero-chunk blob", nodeID, true, func(tx *sql.Tx, path string, beforeBytes int64) (int64, bool, error) {
		ok, err := verifyZeroChunkEvictableTx(ctx, tx, nodeID, false)
		if err != nil || !ok {
			return 0, false, err
		}
		if rbErr := tx.Rollback(); rbErr != nil && !errors.Is(rbErr, sql.ErrTxDone) {
			return 0, false, fmt.Errorf("rollback check tx for leftover blob %d: %w", nodeID, rbErr)
		}
		if err := checkpointWALFull(ctx, b.store.Writer()); err != nil {
			return 0, false, err
		}

		tx2, err := b.store.Writer().BeginTx(ctx, nil)
		if err != nil {
			return 0, false, fmt.Errorf("begin truncate tx for leftover blob %d: %w", nodeID, err)
		}
		defer func() { _ = tx2.Rollback() }()

		ok, err = verifyZeroChunkEvictableTx(ctx, tx2, nodeID, true)
		if err != nil || !ok {
			return 0, false, err
		}

		f, _, err := openBlobFile(path, unix.O_RDWR, 0o600)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return 0, false, nil
			}
			return 0, false, fmt.Errorf("open leftover blob %d for truncate: %w", nodeID, err)
		}
		truncErr := f.Truncate(0)
		syncErr := f.Sync()
		closeErr := f.Close()
		if err := errors.Join(truncErr, syncErr, closeErr); err != nil {
			return 0, false, fmt.Errorf("truncate leftover blob %d: %w", nodeID, err)
		}
		b.clearBlobDurable(nodeID)

		afterBytes, _, statErr := lstatBlobAllocatedBytes(path)
		if statErr != nil {
			return 0, false, statErr
		}
		return max(int64(0), beforeBytes-afterBytes), true, nil
	})
}

// ListMissingChunkIndices returns the sorted chunk indices in [0, expectedChunks)
// that are not currently recorded as cached in SQLite for nodeID.
func (b *BlobStore) ListMissingChunkIndices(ctx context.Context, nodeID, size int64) ([]int64, error) {
	if ctx == nil {
		return nil, errors.New("list missing chunk indices: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if size < 0 {
		return nil, fmt.Errorf("invalid negative size %d on node %d", size, nodeID)
	}
	if _, err := b.blobPath(nodeID); err != nil {
		return nil, err
	}
	if size == 0 {
		return nil, nil
	}

	expectedChunks := (size-1)/ChunkSize + 1
	cached, err := queryRows(
		ctx,
		b.store.Reader(),
		fmt.Sprintf("list cached chunk indices for node %d", nodeID),
		`SELECT chunk_index FROM chunks WHERE node_id = ? AND chunk_index >= 0 AND chunk_index < ? ORDER BY chunk_index ASC`,
		func(r rowScanner) (int64, error) {
			var idx int64
			err := r.Scan(&idx)
			return idx, err
		},
		nodeID, expectedChunks,
	)
	if err != nil {
		return nil, err
	}

	var missing []int64
	nextExpected := int64(0)
	for _, idx := range cached {
		for nextExpected < idx {
			missing = append(missing, nextExpected)
			nextExpected++
		}
		if idx == nextExpected {
			nextExpected++
		}
	}
	for nextExpected < expectedChunks {
		missing = append(missing, nextExpected)
		nextExpected++
	}
	return missing, nil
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

	bytesAlloc, _, err := lstatBlobAllocatedBytes(path)
	return bytesAlloc, err
}

func (b *BlobStore) forEachAllocatedBlob(fn func(nodeID, allocBytes int64)) error {
	b.reconcileMu.RLock()
	defer b.reconcileMu.RUnlock()

	entries, err := os.ReadDir(b.dir)
	if err != nil {
		return fmt.Errorf("read blobs dir: %w", err)
	}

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
			return fmt.Errorf("lstat blob %s: %w", de.Name(), err)
		}
		if st.Mode&unix.S_IFMT == unix.S_IFREG {
			fn(nodeID, st.Blocks*512)
		}
	}
	return nil
}

// AllocatedBlobSizes returns allocated disk bytes (st_blocks * 512) for all
// valid regular blob files currently present in blobsDir (INV-STORE-03).
func (b *BlobStore) AllocatedBlobSizes() (map[int64]int64, error) {
	sizes := make(map[int64]int64)
	if err := b.forEachAllocatedBlob(func(nodeID, allocBytes int64) {
		sizes[nodeID] = allocBytes
	}); err != nil {
		return nil, err
	}
	return sizes, nil
}

// TotalAllocatedBytes sums st_blocks * 512 across all valid blob files in
// blobsDir (INV-STORE-03).
func (b *BlobStore) TotalAllocatedBytes() (int64, error) {
	var total int64
	if err := b.forEachAllocatedBlob(func(_, allocBytes int64) {
		total += allocBytes
	}); err != nil {
		return 0, err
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
	if err := b.reconcileUndoJournalsLocked(ctx); err != nil {
		return err
	}
	if err := b.reconcileUploadSnapshotsLocked(ctx); err != nil {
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

	removedAny := false
	for _, de := range entries {
		entryPath := filepath.Join(b.dir, de.Name())
		if (de.Name() == ".journals" || de.Name() == ".upload-snapshots") && de.IsDir() && de.Type()&os.ModeSymlink == 0 {
			continue
		}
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

		// Clean active blob with cached chunks: punch any uncached extents while
		// checkpointing the WAL after reading chunk metadata and before punching.
		if punchErr := b.reclaimUncachedCleanExtents(ctx, nodeID, entryPath); punchErr != nil {
			return punchErr
		}
	}

	if removedAny {
		if err := b.syncDir(b.dir); err != nil {
			return err
		}
	}
	return b.reconcileMissingLocalZeroBlobsLocked(ctx)
}

func (b *BlobStore) reconcileMissingLocalZeroBlobsLocked(ctx context.Context) error {
	rows, err := b.store.Writer().QueryContext(
		ctx,
		`SELECT node_id FROM nodes WHERE trashed = 0 AND is_dir = 0 AND is_workspace_stub = 0 AND drive_id IS NULL AND dirty = 1 AND size = 0`,
	)
	if err != nil {
		return fmt.Errorf("query local empty dirty nodes for reconcile: %w", err)
	}
	var candidateIDs []int64
	for rows.Next() {
		var nodeID int64
		if scanErr := rows.Scan(&nodeID); scanErr != nil {
			_ = rows.Close()
			return fmt.Errorf("scan local empty dirty node during reconcile: %w", scanErr)
		}
		if nodeID > RootNodeID {
			candidateIDs = append(candidateIDs, nodeID)
		}
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		_ = rows.Close()
		return fmt.Errorf("iterate local empty dirty nodes during reconcile: %w", rowsErr)
	}
	_ = rows.Close()

	for _, nodeID := range candidateIDs {
		if err := b.reconcileOneMissingLocalZeroBlobLocked(ctx, nodeID); err != nil {
			return err
		}
	}
	return nil
}

func (b *BlobStore) reconcileOneMissingLocalZeroBlobLocked(ctx context.Context, nodeID int64) error {
	path, err := b.blobPath(nodeID)
	if err != nil {
		return err
	}

	_, exists, lErr := lstatRegularBlob(path)
	if lErr != nil {
		return lErr
	}
	if exists {
		return nil
	}

	tx, err := b.store.Writer().BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx reconciling missing local blob for node %d: %w", nodeID, err)
	}
	defer func() { _ = tx.Rollback() }()

	var driveIsNull, dirty, isDir, isStub, trashed int
	var size, mtime int64
	var hasOp bool
	qErr := tx.QueryRowContext(
		ctx,
		`SELECT CASE WHEN drive_id IS NULL THEN 1 ELSE 0 END, dirty, size, trashed, is_dir, is_workspace_stub, mtime,
			EXISTS(SELECT 1 FROM upload_queue q WHERE q.node_id = ?)
		FROM nodes WHERE node_id = ?`,
		nodeID,
		nodeID,
	).Scan(&driveIsNull, &dirty, &size, &trashed, &isDir, &isStub, &mtime, &hasOp)
	if errors.Is(qErr, sql.ErrNoRows) {
		return nil
	}
	if qErr != nil {
		return fmt.Errorf("re-query local empty node %d during reconcile: %w", nodeID, qErr)
	}
	if trashed != 0 || isDir != 0 || isStub != 0 || driveIsNull == 0 || dirty == 0 || size != 0 {
		return nil
	}
	if !hasOp {
		if _, delErr := tx.ExecContext(
			ctx,
			`DELETE FROM nodes WHERE node_id = ? AND drive_id IS NULL AND dirty = 1 AND size = 0 AND trashed = 0 AND NOT EXISTS(SELECT 1 FROM upload_queue q WHERE q.node_id = ?)`,
			nodeID,
			nodeID,
		); delErr != nil {
			return fmt.Errorf("delete aborted local create node %d during reconcile: %w", nodeID, delErr)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit delete aborted local create node %d: %w", nodeID, err)
		}
		return nil
	}
	if rbErr := tx.Rollback(); rbErr != nil && !errors.Is(rbErr, sql.ErrTxDone) {
		return fmt.Errorf("rollback tx before materializing empty blob %d: %w", nodeID, rbErr)
	}

	f, _, oErr := openBlobFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if oErr != nil {
		if errors.Is(oErr, os.ErrExist) {
			return nil
		}
		return fmt.Errorf("materialize empty blob %d during reconcile: %w", nodeID, oErr)
	}
	fileClosed := false
	cleanupNew := true
	defer func() {
		if !fileClosed {
			_ = f.Close()
		}
		if cleanupNew {
			_ = os.Remove(path)
		}
	}()
	if mtime > 0 {
		if mErr := setFileMTimeNoFollow(path, mtime); mErr != nil {
			return mErr
		}
	}
	if sErr := f.Sync(); sErr != nil {
		return fmt.Errorf("fsync empty blob %d during reconcile: %w", nodeID, sErr)
	}
	if cErr := f.Close(); cErr != nil {
		return fmt.Errorf("close empty blob %d during reconcile: %w", nodeID, cErr)
	}
	fileClosed = true
	cleanupNew = false
	if dErr := b.syncDir(b.dir); dErr != nil {
		_ = os.Remove(path)
		return dErr
	}
	b.markBlobDurable(nodeID)
	return nil
}

func (b *BlobStore) reconcileUndoJournalsLocked(ctx context.Context) error {
	jDir := b.journalsDir()
	info, err := os.Lstat(jDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("lstat journals dir %s: %w", jDir, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		if rmErr := removeBlobEntry(jDir, info.IsDir() && info.Mode()&os.ModeSymlink == 0); rmErr != nil {
			return rmErr
		}
		return b.syncDir(b.dir)
	}

	entries, err := os.ReadDir(jDir)
	if err != nil {
		return fmt.Errorf("read journals dir %s: %w", jDir, err)
	}
	removedAny := false
	var otherEntries []os.DirEntry
	for _, de := range entries {
		jPath := filepath.Join(jDir, de.Name())
		if de.Type()&os.ModeSymlink != 0 || de.IsDir() {
			if rmErr := removeBlobEntry(jPath, de.IsDir() && de.Type()&os.ModeSymlink == 0); rmErr != nil {
				return rmErr
			}
			removedAny = true
			continue
		}
		if !strings.HasSuffix(de.Name(), ".undo") {
			otherEntries = append(otherEntries, de)
			continue
		}
		nodeID, ok := parseStrictBlobID(strings.TrimSuffix(de.Name(), ".undo"))
		if !ok || nodeID <= RootNodeID {
			if rmErr := os.Remove(jPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				return fmt.Errorf("remove invalid undo journal %s: %w", jPath, rmErr)
			}
			removedAny = true
			continue
		}
		rem, resErr := b.resolveUndoJournalPathLocked(ctx, nodeID, jPath)
		if resErr != nil {
			return resErr
		}
		if rem {
			removedAny = true
		}
	}

	for _, de := range otherEntries {
		p := filepath.Join(jDir, de.Name())
		if strings.HasSuffix(de.Name(), ".orig") {
			if nodeID, ok := parseStrictBlobID(strings.TrimSuffix(de.Name(), ".orig")); ok && nodeID > RootNodeID {
				if _, uErr := os.Lstat(b.undoJournalPath(nodeID)); uErr == nil {
					continue
				}
			}
		}
		if rmErr := os.Remove(p); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return fmt.Errorf("remove orphan journal artifact %s: %w", p, rmErr)
		}
		removedAny = true
	}

	if removedAny {
		return b.syncDir(jDir)
	}
	return nil
}

func (b *BlobStore) reconcileUploadSnapshotsLocked(ctx context.Context) error {
	snapDir := b.uploadSnapshotsDir()
	info, err := os.Lstat(snapDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("lstat upload snapshots dir %s: %w", snapDir, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		if rmErr := removeBlobEntry(snapDir, info.IsDir() && info.Mode()&os.ModeSymlink == 0); rmErr != nil {
			return rmErr
		}
		return b.syncDir(b.dir)
	}

	rows, err := b.store.Reader().QueryContext(
		ctx,
		`SELECT op_id, op_generation FROM upload_queue WHERE op_type IN ('create', 'update')`,
	)
	if err != nil {
		return fmt.Errorf("query active upload snapshots: %w", err)
	}
	active := make(map[int64]int64)
	for rows.Next() {
		var opID, gen int64
		if scanErr := rows.Scan(&opID, &gen); scanErr != nil {
			_ = rows.Close()
			return fmt.Errorf("scan upload snapshot op: %w", scanErr)
		}
		active[opID] = gen
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		_ = rows.Close()
		return fmt.Errorf("iterate upload snapshot ops: %w", rowsErr)
	}
	_ = rows.Close()

	entries, err := os.ReadDir(snapDir)
	if err != nil {
		return fmt.Errorf("read upload snapshots dir %s: %w", snapDir, err)
	}
	removedAny := false
	for _, de := range entries {
		p := filepath.Join(snapDir, de.Name())
		opID, gen, ok := parseUploadSnapshotName(de.Name())
		activeGen, exists := active[opID]
		if de.Type()&os.ModeSymlink != 0 || de.IsDir() || !ok || !exists || activeGen != gen {
			if ok && de.Type()&os.ModeSymlink == 0 && !de.IsDir() {
				if b.tryDeferSnapshotPrune(uploadSnapKey{opID: opID, gen: gen}) {
					continue
				}
			}
			if rmErr := removeBlobEntry(p, de.IsDir() && de.Type()&os.ModeSymlink == 0); rmErr != nil {
				return rmErr
			}
			removedAny = true
		}
	}
	if removedAny {
		return b.syncDir(snapDir)
	}
	return nil
}

func parseUploadSnapshotName(name string) (opID, gen int64, ok bool) {
	if !strings.HasPrefix(name, "op-") {
		return 0, 0, false
	}
	opStr, genStr, hasSep := strings.Cut(strings.TrimPrefix(name, "op-"), "-g")
	if !hasSep {
		return 0, 0, false
	}
	id, err1 := strconv.ParseInt(opStr, 10, 64)
	g, err2 := strconv.ParseInt(genStr, 10, 64)
	if err1 != nil || err2 != nil || id <= 0 || g <= 0 {
		return 0, 0, false
	}
	if fmt.Sprintf("op-%d-g%d", id, g) != name {
		return 0, 0, false
	}
	return id, g, true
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

	f, _, err := openBlobFile(path, unix.O_RDWR, 0o600)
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

	walCheckpointed := false
	ensureWALCheckpointed := func() error {
		if walCheckpointed {
			return nil
		}
		if b.faultBeforeReconcileCheckpoint != nil {
			if hookErr := b.faultBeforeReconcileCheckpoint(ctx); hookErr != nil {
				return hookErr
			}
		}
		if cpErr := checkpointWALFull(ctx, b.store.Writer()); cpErr != nil {
			return cpErr
		}
		walCheckpointed = true
		return nil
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
				if cpErr := ensureWALCheckpointed(); cpErr != nil {
					_ = f.Close()
					return cpErr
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
			if cpErr := ensureWALCheckpointed(); cpErr != nil {
				_ = f.Close()
				return cpErr
			}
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

type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (r ctxReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

// VerifyFullHydrationMD5 verifies every expected chunk of nodeID is cached in
// SQLite and streams blobs/<node_id> up to node.Size bytes through MD5. On
// checksum mismatch or truncation for clean files, it purges chunk rows and blob.
func (b *BlobStore) VerifyFullHydrationMD5(ctx context.Context, nodeID int64, expectedMD5 string) error {
	if ctx == nil {
		return errors.New("verify full hydration MD5: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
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

	if err := ctx.Err(); err != nil {
		return err
	}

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

	f, info, err := openBlobFile(path, unix.O_RDONLY, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return handleMismatch(fmt.Sprintf("node %d blob missing: %v", nodeID, err))
		}
		return fmt.Errorf("open blob %d for MD5 check: %w", nodeID, err)
	}
	if info.Size() < size {
		_ = f.Close()
		return handleMismatch(fmt.Sprintf("node %d blob size %d < expected %d", nodeID, info.Size(), size))
	}

	// #nosec G401 G501 -- Google Drive API v3 exposes md5Checksum for content verification.
	h := md5.New()
	_, copyErr := io.CopyN(h, ctxReader{ctx: ctx, r: f}, size)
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
	f, info, err := openBlobFile(path, unix.O_RDONLY, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("open blob %s to inspect slot: %w", path, err)
	}
	defer func() { _ = f.Close() }()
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

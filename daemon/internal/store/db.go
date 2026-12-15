package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "modernc.org/sqlite" // Register pure-Go SQLite driver for INV-STORE-02.
)

const (
	// SchemaVersion is the PRAGMA user_version managed by Store migrations.
	SchemaVersion = 2
	// RootNodeID is the reserved FUSE inode / SQLite node_id for My Drive root.
	RootNodeID int64 = 1
)

var (
	// ErrNotFound is returned when a requested node or sync_state row does not exist.
	ErrNotFound = errors.New("store: not found")
	// ErrUploadOpNotFound is returned when an upload_queue row is no longer present.
	ErrUploadOpNotFound = fmt.Errorf("upload op: %w", ErrNotFound)
	// ErrAlreadyExists is returned when creating a child whose active local_name already exists.
	ErrAlreadyExists = errors.New("store: already exists")
	// ErrNotEmpty is returned when removing or overwriting a non-empty directory.
	ErrNotEmpty = errors.New("store: directory not empty")
	// ErrPermission is returned when a local write violates Drive edit/stub permissions.
	ErrPermission = errors.New("store: permission denied")
	// ErrNotDir is returned when a directory operation targets a non-directory node.
	ErrNotDir = errors.New("store: not a directory")
	// ErrIsDir is returned when a regular-file operation targets a directory node.
	ErrIsDir = errors.New("store: is a directory")
	// ErrNotDirty is returned when queuing a content upload for an already-clean node.
	ErrNotDirty = errors.New("store: node is not dirty")
)

// Node represents a row in the SQLite nodes table.
type Node struct {
	NodeID           int64
	ParentID         *int64
	DriveID          *string
	DriveName        string
	LocalName        string
	MimeType         string
	Size             int64
	MTime            int64 // Unix nanoseconds
	CanEdit          bool
	CanDownload      bool
	CanTrash         bool
	BaseRevisionID   string
	BaseMD5          string
	RemoteRevisionID string
	RemoteMD5        string
	RemoteChanged    bool
	IsDir            bool
	IsWorkspaceStub  bool
	WebViewLink      string
	ShortcutTargetID string
	DirectPin        bool
	Dirty            bool
	Generation       int64
	Trashed          bool
	LastAccessed     int64 // Unix nanoseconds
}

// SyncState represents the singleton sync_state table row (id = 1).
type SyncState struct {
	RootDriveID    string
	StartPageToken string
	Paused         bool
	AuthError      bool
	LowDisk        bool
	StateGen       int64
}

// rwGate is a writer-preferring shared/exclusive gate that honors context
// cancellation while waiting to acquire access.
type rwGate struct {
	mu              sync.Mutex
	activeReaders   int
	activeWriter    bool
	waitingWriters  int
	notify          chan struct{}
	onExclusiveWait func()
}

func newRWGate() *rwGate {
	return &rwGate{
		notify: make(chan struct{}),
	}
}

func (g *rwGate) broadcastLocked() {
	close(g.notify)
	g.notify = make(chan struct{})
}

func (g *rwGate) acquireShared(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for {
		g.mu.Lock()
		if !g.activeWriter && g.waitingWriters == 0 {
			if err := ctx.Err(); err != nil {
				g.mu.Unlock()
				return err
			}
			g.activeReaders++
			g.mu.Unlock()
			return nil
		}
		waitCh := g.notify
		g.mu.Unlock()

		select {
		case <-waitCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (g *rwGate) releaseShared() {
	g.mu.Lock()
	g.activeReaders--
	if g.activeReaders < 0 {
		g.mu.Unlock()
		panic("rwGate: negative activeReaders")
	}
	if g.activeReaders == 0 {
		g.broadcastLocked()
	}
	g.mu.Unlock()
}

func (g *rwGate) acquireExclusive(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	g.mu.Lock()
	g.waitingWriters++
	for {
		if !g.activeWriter && g.activeReaders == 0 {
			if err := ctx.Err(); err != nil {
				g.waitingWriters--
				if g.waitingWriters == 0 {
					g.broadcastLocked()
				}
				g.mu.Unlock()
				return err
			}
			g.waitingWriters--
			g.activeWriter = true
			g.mu.Unlock()
			return nil
		}
		waitCh := g.notify
		hook := g.onExclusiveWait
		g.mu.Unlock()

		if hook != nil {
			hook()
		}
		select {
		case <-waitCh:
			g.mu.Lock()
		case <-ctx.Done():
			g.mu.Lock()
			g.waitingWriters--
			if g.waitingWriters == 0 && !g.activeWriter {
				g.broadcastLocked()
			}
			g.mu.Unlock()
			return ctx.Err()
		}
	}
}

func (g *rwGate) releaseExclusive() {
	g.mu.Lock()
	if !g.activeWriter {
		g.mu.Unlock()
		panic("rwGate: releaseExclusive without activeWriter")
	}
	g.activeWriter = false
	g.broadcastLocked()
	g.mu.Unlock()
}

type chunkAccessKey struct {
	nodeID     int64
	chunkIndex int64
}

type uploadSnapKey struct {
	opID int64
	gen  int64
}

// Store owns the single-writer SQLite WAL connection and concurrent reader pool
// (INV-STORE-02), plus coalesced access-time batching.
type Store struct {
	writer *sql.DB
	reader *sql.DB

	flushGate          chan struct{}
	accessMu           sync.Mutex
	pendingAccess      map[int64]int64
	pendingChunkAccess map[chunkAccessKey]int64
	nodeMu             [64]sync.Mutex
	pinGate            *rwGate
	inFlightUploadOpID atomic.Int64

	supersededMu          sync.Mutex
	onUploadOpsSuperseded func([]uploadSnapKey)

	commitHookMu       sync.Mutex
	lockNodeForCommit  func(nodeID int64) func()
	resolveUndoForNode func(ctx context.Context, nodeID int64) error

	flushBeforeWriteHook    func(ctx context.Context) error
	flushBeforeGateWaitHook func()
	closeBeforeWaitHook     func()

	closeGate    chan struct{}
	closed       bool
	closeErr     error
	closeTimeout time.Duration
}

func (s *Store) registerBlobCommitHooks(lockFn func(int64) func(), resolveFn func(context.Context, int64) error) {
	s.commitHookMu.Lock()
	s.lockNodeForCommit = lockFn
	s.resolveUndoForNode = resolveFn
	s.commitHookMu.Unlock()
}

func (s *Store) getBlobCommitHooks() (func(int64) func(), func(context.Context, int64) error) {
	s.commitHookMu.Lock()
	lockFn := s.lockNodeForCommit
	resolveFn := s.resolveUndoForNode
	s.commitHookMu.Unlock()
	return lockFn, resolveFn
}

func (s *Store) registerUploadSupersededHook(fn func([]uploadSnapKey)) {
	s.supersededMu.Lock()
	s.onUploadOpsSuperseded = fn
	s.supersededMu.Unlock()
}

func (s *Store) notifyUploadOpsSuperseded(keys []uploadSnapKey) {
	if len(keys) == 0 {
		return
	}
	s.supersededMu.Lock()
	fn := s.onUploadOpsSuperseded
	s.supersededMu.Unlock()
	if fn != nil {
		fn(keys)
	}
}

// Open initializes or opens the SQLite WAL database at dbPath using DSN PRAGMAs
// so every pooled connection inherits busy_timeout(5000), WAL, synchronous(NORMAL),
// foreign_keys(1), and query_only(1) on the reader pool (INV-STORE-02).
func Open(dbPath string) (*Store, error) {
	trimmed := strings.TrimSpace(dbPath)
	if trimmed == "" || trimmed == ":memory:" || strings.HasPrefix(trimmed, "file::memory:") {
		return nil, errors.New("store.Open requires a filesystem path")
	}

	absPath, err := filepath.Abs(trimmed)
	if err != nil {
		return nil, fmt.Errorf("resolve db path: %w", err)
	}
	if err := ensurePrivateDir(filepath.Dir(absPath)); err != nil {
		return nil, fmt.Errorf("prepare db parent dir: %w", err)
	}

	writerDSN, readerDSN := buildDSNs(absPath)

	// INV-STORE-02: Store.Open is the sole caller of sql.Open for SQLite.
	writer, err := sql.Open("sqlite", writerDSN)
	if err != nil {
		return nil, fmt.Errorf("open writer sqlite: %w", err)
	}
	writer.SetMaxOpenConns(1)
	writer.SetMaxIdleConns(1)
	writer.SetConnMaxLifetime(0)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := writer.PingContext(ctx); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("ping writer sqlite: %w", err)
	}
	if err := migrate(ctx, writer); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("migrate sqlite schema: %w", err)
	}

	reader, err := sql.Open("sqlite", readerDSN)
	if err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("open reader sqlite: %w", err)
	}
	readerPoolSize := max(4, runtime.NumCPU())
	reader.SetMaxOpenConns(readerPoolSize)
	reader.SetMaxIdleConns(readerPoolSize)
	reader.SetConnMaxLifetime(0)

	if err := reader.PingContext(ctx); err != nil {
		_ = reader.Close()
		_ = writer.Close()
		return nil, fmt.Errorf("ping reader sqlite: %w", err)
	}

	flushGate := make(chan struct{}, 1)
	flushGate <- struct{}{}
	closeGate := make(chan struct{}, 1)
	closeGate <- struct{}{}

	return &Store{
		writer:             writer,
		reader:             reader,
		flushGate:          flushGate,
		pendingAccess:      make(map[int64]int64),
		pendingChunkAccess: make(map[chunkAccessKey]int64),
		pinGate:            newRWGate(),
		closeGate:          closeGate,
		closeTimeout:       5 * time.Second,
	}, nil
}

func buildDSNs(absPath string) (writerDSN, readerDSN string) {
	baseQuery := "_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(1)"
	u := url.URL{
		Scheme:   "file",
		Path:     filepath.ToSlash(absPath),
		RawQuery: baseQuery,
	}
	writerDSN = u.String()
	u.RawQuery = baseQuery + "&_pragma=query_only(1)"
	readerDSN = u.String()
	return writerDSN, readerDSN
}

func migrate(ctx context.Context, writer *sql.DB) error {
	var userVersion int
	if err := writer.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&userVersion); err != nil {
		return fmt.Errorf("read user_version: %w", err)
	}
	if userVersion > SchemaVersion {
		return fmt.Errorf("database schema version %d is newer than supported %d", userVersion, SchemaVersion)
	}
	if userVersion == SchemaVersion {
		var rootID int64
		if err := writer.QueryRowContext(ctx, `SELECT node_id FROM nodes WHERE node_id = ?`, RootNodeID).Scan(&rootID); err != nil {
			return fmt.Errorf("verify root node: %w", err)
		}
		return nil
	}

	tx, err := writer.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin migration tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var stmts []string
	switch userVersion {
	case 0:
		stmts = []string{
			`CREATE TABLE nodes (
				node_id INTEGER PRIMARY KEY AUTOINCREMENT,
				parent_id INTEGER REFERENCES nodes(node_id),
				drive_id TEXT UNIQUE,
				drive_name TEXT NOT NULL,
				local_name TEXT NOT NULL,
				mime_type TEXT NOT NULL DEFAULT '',
				size INTEGER NOT NULL DEFAULT 0,
				mtime INTEGER NOT NULL DEFAULT 0,
				can_edit INTEGER NOT NULL DEFAULT 1,
				can_download INTEGER NOT NULL DEFAULT 1,
				can_trash INTEGER NOT NULL DEFAULT 1,
				base_revision_id TEXT NOT NULL DEFAULT '',
				base_md5 TEXT NOT NULL DEFAULT '',
				remote_revision_id TEXT NOT NULL DEFAULT '',
				remote_md5 TEXT NOT NULL DEFAULT '',
				remote_changed INTEGER NOT NULL DEFAULT 0,
				is_dir INTEGER NOT NULL DEFAULT 0,
				is_workspace_stub INTEGER NOT NULL DEFAULT 0,
				web_view_link TEXT NOT NULL DEFAULT '',
				shortcut_target_id TEXT NOT NULL DEFAULT '',
				direct_pin INTEGER NOT NULL DEFAULT 0,
				dirty INTEGER NOT NULL DEFAULT 0,
				generation INTEGER NOT NULL DEFAULT 1,
				trashed INTEGER NOT NULL DEFAULT 0,
				last_accessed INTEGER NOT NULL DEFAULT 0,
				CHECK ((node_id = 1 AND parent_id IS NULL) OR (node_id > 1 AND parent_id IS NOT NULL))
			)`,
			`INSERT INTO nodes (
				node_id, parent_id, drive_id, drive_name, local_name, mime_type,
				can_edit, can_download, can_trash, is_dir, generation
			) VALUES (1, NULL, NULL, '', '', 'application/vnd.google-apps.folder', 1, 1, 0, 1, 1)`,
			`CREATE UNIQUE INDEX idx_nodes_parent_local_name_active
				ON nodes(parent_id, local_name)
				WHERE trashed = 0 AND parent_id IS NOT NULL`,
			`CREATE INDEX idx_nodes_last_accessed ON nodes(last_accessed)`,
			`CREATE INDEX idx_nodes_parent_id ON nodes(parent_id)`,
			`CREATE INDEX idx_nodes_direct_pin ON nodes(direct_pin) WHERE direct_pin = 1`,
			`CREATE TABLE chunks (
				node_id INTEGER NOT NULL REFERENCES nodes(node_id) ON DELETE CASCADE,
				chunk_index INTEGER NOT NULL,
				byte_len INTEGER NOT NULL DEFAULT 0 CHECK (byte_len > 0 AND byte_len <= 4194304),
				last_accessed INTEGER NOT NULL DEFAULT 0,
				PRIMARY KEY (node_id, chunk_index)
			)`,
			`CREATE INDEX idx_chunks_last_accessed ON chunks(last_accessed)`,
			`CREATE TABLE upload_queue (
				op_id INTEGER PRIMARY KEY AUTOINCREMENT,
				op_type TEXT NOT NULL CHECK (op_type IN ('create', 'update', 'rename', 'move', 'trash', 'utimens')),
				node_id INTEGER REFERENCES nodes(node_id) ON DELETE SET NULL,
				target_drive_id TEXT,
				resumable_uri TEXT NOT NULL DEFAULT '',
				op_generation INTEGER NOT NULL DEFAULT 0,
				payload_json TEXT NOT NULL DEFAULT '{}',
				created_at INTEGER NOT NULL,
				retry_after INTEGER NOT NULL DEFAULT 0,
				attempts INTEGER NOT NULL DEFAULT 0,
				last_error TEXT NOT NULL DEFAULT ''
			)`,
			`CREATE INDEX idx_upload_queue_node_id ON upload_queue(node_id)`,
			`CREATE TABLE sync_state (
				id INTEGER PRIMARY KEY CHECK (id = 1),
				root_drive_id TEXT NOT NULL DEFAULT '',
				start_page_token TEXT NOT NULL DEFAULT '',
				paused INTEGER NOT NULL DEFAULT 0,
				auth_error INTEGER NOT NULL DEFAULT 0,
				low_disk INTEGER NOT NULL DEFAULT 0,
				state_gen INTEGER NOT NULL DEFAULT 1
			)`,
			`INSERT INTO sync_state (id) VALUES (1)`,
			fmt.Sprintf(`PRAGMA user_version = %d`, SchemaVersion),
		}
	case 1:
		stmts = []string{
			`ALTER TABLE nodes ADD COLUMN shortcut_target_id TEXT NOT NULL DEFAULT ''`,
			fmt.Sprintf(`PRAGMA user_version = %d`, SchemaVersion),
		}
	default:
		return fmt.Errorf("unsupported database schema version %d", userVersion)
	}

	for _, stmt := range stmts {
		if _, execErr := tx.ExecContext(ctx, stmt); execErr != nil {
			return fmt.Errorf("exec migration statement: %w", execErr)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit migration: %w", err)
	}
	return nil
}

// Writer returns the single-connection read/write SQLite pool.
func (s *Store) Writer() *sql.DB {
	return s.writer
}

// Reader returns the concurrent query_only=1 SQLite reader pool.
func (s *Store) Reader() *sql.DB {
	return s.reader
}

// Close waits up to closeTimeout (from entry, including waiting behind another
// concurrent Close) for any in-flight access flush, flushes remaining coalesced
// access times, and closes both reader and writer pools. If waiting or final
// flushing fails due to context deadline/cancellation, Close returns an error
// without closing the pools so a subsequent Close call can retry cleanly; once
// terminal close runs, subsequent calls return the recorded closeErr.
func (s *Store) Close() error {
	timeout := s.closeTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	if s.closeGate != nil {
		select {
		case <-s.closeGate:
		case <-ctx.Done():
			return fmt.Errorf("store: close timed out: %w", ctx.Err())
		}
		defer func() { s.closeGate <- struct{}{} }()
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("store: close timed out: %w", err)
		}
	}

	if s.closed {
		return s.closeErr
	}

	if s.closeBeforeWaitHook != nil {
		s.closeBeforeWaitHook()
	}
	if s.flushGate != nil {
		select {
		case <-s.flushGate:
		case <-ctx.Done():
			return fmt.Errorf("store: close timed out waiting for in-flight access flush: %w", ctx.Err())
		}
		defer func() { s.flushGate <- struct{}{} }()
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("store: close timed out waiting for in-flight access flush: %w", err)
		}
	}

	flushErr := s.flushAccessTimesLocked(ctx)
	if flushErr != nil && (ctx.Err() != nil || errors.Is(flushErr, context.DeadlineExceeded) || errors.Is(flushErr, context.Canceled)) {
		return fmt.Errorf("store: close timed out flushing access times: %w", flushErr)
	}
	readerErr := s.reader.Close()
	writerErr := s.writer.Close()
	s.closeErr = errors.Join(flushErr, readerErr, writerErr)
	s.closed = true
	return s.closeErr
}

// LockNode acquires the per-node mutex for nodeID and returns an idempotent
// unlock function. Callers MUST acquire LockNode before opening a SQLite
// write transaction (lock order: reconcileMu -> LockNode -> writer).
func (s *Store) LockNode(nodeID int64) func() {
	idx := nodeID % int64(len(s.nodeMu))
	if idx < 0 {
		idx += int64(len(s.nodeMu))
	}
	mu := &s.nodeMu[idx]
	mu.Lock()
	var once sync.Once
	return func() {
		once.Do(mu.Unlock)
	}
}

// LockNodes acquires per-node mutex stripes for all provided nodeIDs in
// strictly ascending stripe-index order (deduplicating repeated stripes so
// locking multiple nodes never self-deadlocks or inverts lock order).
func (s *Store) LockNodes(nodeIDs ...int64) func() {
	if len(nodeIDs) == 0 {
		return func() {}
	}
	stripes := make([]int, 0, len(nodeIDs))
	seen := make(map[int]struct{}, len(nodeIDs))
	n := int64(len(s.nodeMu))
	for _, id := range nodeIDs {
		if id <= 0 {
			continue
		}
		idx := id % n
		if idx < 0 {
			idx += n
		}
		stripe := int(idx)
		if _, dup := seen[stripe]; dup {
			continue
		}
		seen[stripe] = struct{}{}
		stripes = append(stripes, stripe)
	}
	if len(stripes) == 0 {
		return func() {}
	}
	sort.Ints(stripes)
	for _, stripe := range stripes {
		s.nodeMu[stripe].Lock()
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			for i := len(stripes) - 1; i >= 0; i-- {
				s.nodeMu[stripes[i]].Unlock()
			}
		})
	}
}

// SetDirty updates nodeID's dirty flag under LockNode so state transitions
// serialize cleanly against concurrent hole-punching (INV-DATA-02).
func (s *Store) SetDirty(ctx context.Context, nodeID int64, dirty bool) error {
	unlock := s.LockNode(nodeID)
	defer unlock()

	res, err := s.writer.ExecContext(ctx, `UPDATE nodes SET dirty = ? WHERE node_id = ?`, boolToInt(dirty), nodeID)
	if err != nil {
		return fmt.Errorf("set dirty for node %d: %w", nodeID, err)
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("set dirty rows affected for node %d: %w", nodeID, err)
	}
	if rows == 0 {
		return fmt.Errorf("%w: node_id %d", ErrNotFound, nodeID)
	}
	return nil
}

// checkpointWALFull checkpoints committed WAL frames into the main SQLite
// database file so irreversible on-disk mutations (hole-punching or in-place
// chunk replacement) cannot be undone by WAL loss on crash.
func checkpointWALFull(ctx context.Context, writer *sql.DB) error {
	if writer == nil {
		return errors.New("checkpoint WAL: nil writer")
	}
	var busy, logFrames, checkpointed int
	if err := writer.QueryRowContext(ctx, `PRAGMA wal_checkpoint(FULL)`).Scan(&busy, &logFrames, &checkpointed); err != nil {
		return fmt.Errorf("wal_checkpoint(FULL): %w", err)
	}
	if busy != 0 {
		return fmt.Errorf("wal_checkpoint(FULL): busy=%d log=%d checkpointed=%d", busy, logFrames, checkpointed)
	}
	return nil
}

const nodeSelectColumns = `
	node_id, parent_id, drive_id, drive_name, local_name, mime_type,
	size, mtime, can_edit, can_download, can_trash,
	base_revision_id, base_md5, remote_revision_id, remote_md5, remote_changed,
	is_dir, is_workspace_stub, web_view_link, shortcut_target_id, direct_pin, dirty,
	generation, trashed, last_accessed`

type rowScanner interface {
	Scan(dest ...any) error
}

func scanNode(row rowScanner) (Node, error) {
	return scanNodeWithPrefix(row)
}

func scanNodeWithPrefix(row rowScanner, prefixDest ...any) (Node, error) {
	var (
		n             Node
		parentID      sql.NullInt64
		driveID       sql.NullString
		canEdit       int
		canDownload   int
		canTrash      int
		remoteChanged int
		isDir         int
		isStub        int
		directPin     int
		dirty         int
		trashed       int
	)
	dest := make([]any, 0, len(prefixDest)+25)
	dest = append(dest, prefixDest...)
	dest = append(
		dest,
		&n.NodeID, &parentID, &driveID, &n.DriveName, &n.LocalName, &n.MimeType,
		&n.Size, &n.MTime, &canEdit, &canDownload, &canTrash,
		&n.BaseRevisionID, &n.BaseMD5, &n.RemoteRevisionID, &n.RemoteMD5, &remoteChanged,
		&isDir, &isStub, &n.WebViewLink, &n.ShortcutTargetID, &directPin, &dirty,
		&n.Generation, &trashed, &n.LastAccessed,
	)
	if err := row.Scan(dest...); err != nil {
		return Node{}, err
	}
	if parentID.Valid {
		v := parentID.Int64
		n.ParentID = &v
	}
	if driveID.Valid {
		v := driveID.String
		n.DriveID = &v
	}
	n.CanEdit = canEdit != 0
	n.CanDownload = canDownload != 0
	n.CanTrash = canTrash != 0
	n.RemoteChanged = remoteChanged != 0
	n.IsDir = isDir != 0
	n.IsWorkspaceStub = isStub != 0
	n.DirectPin = directPin != 0
	n.Dirty = dirty != 0
	n.Trashed = trashed != 0
	return n, nil
}

type queryRunner interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func getNodeWith(ctx context.Context, q queryRunner, nodeID int64) (Node, error) {
	n, err := scanNode(q.QueryRowContext(ctx, `SELECT `+nodeSelectColumns+` FROM nodes WHERE node_id = ?`, nodeID))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Node{}, fmt.Errorf("%w: node_id %d: %w", ErrNotFound, nodeID, sql.ErrNoRows)
		}
		return Node{}, err
	}
	return n, nil
}

// GetNode fetches a node by SQLite node_id.
func (s *Store) GetNode(ctx context.Context, nodeID int64) (Node, error) {
	return getNodeWith(ctx, s.reader, nodeID)
}

// GetByDriveID fetches a node by Google Drive file ID.
func (s *Store) GetByDriveID(ctx context.Context, driveID string) (Node, error) {
	if driveID == "" {
		return Node{}, fmt.Errorf("%w: empty drive_id", ErrNotFound)
	}
	n, err := scanNode(s.reader.QueryRowContext(ctx, `SELECT `+nodeSelectColumns+` FROM nodes WHERE drive_id = ?`, driveID))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Node{}, fmt.Errorf("%w: drive_id %q: %w", ErrNotFound, driveID, sql.ErrNoRows)
		}
		return Node{}, err
	}
	return n, nil
}

// LookupChild resolves an active (non-trashed) child of parentID by exact local_name.
func (s *Store) LookupChild(ctx context.Context, parentID int64, localName string) (Node, error) {
	n, err := scanNode(s.reader.QueryRowContext(
		ctx,
		`SELECT `+nodeSelectColumns+` FROM nodes WHERE parent_id = ? AND local_name = ? AND trashed = 0`,
		parentID, localName,
	))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Node{}, fmt.Errorf("%w: child %q under %d: %w", ErrNotFound, localName, parentID, sql.ErrNoRows)
		}
		return Node{}, err
	}
	return n, nil
}

func queryRows[T any](
	ctx context.Context,
	q queryRunner,
	label, query string,
	scanFn func(rowScanner) (T, error),
	args ...any,
) ([]T, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%s: context must not be nil", label)
	}
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", label, err)
	}
	defer func() { _ = rows.Close() }()

	var out []T
	for rows.Next() {
		item, scanErr := scanFn(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("%s scan: %w", label, scanErr)
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%s iterate: %w", label, err)
	}
	return out, nil
}

func (s *Store) queryNodes(ctx context.Context, label, query string, args ...any) ([]Node, error) {
	return queryRows(ctx, s.reader, label, query, scanNode, args...)
}

// ListChildren returns all active (non-trashed) children of parentID ordered deterministically.
func (s *Store) ListChildren(ctx context.Context, parentID int64) ([]Node, error) {
	return s.queryNodes(
		ctx,
		fmt.Sprintf("list children of %d", parentID),
		`SELECT `+nodeSelectColumns+` FROM nodes WHERE parent_id = ? AND trashed = 0 ORDER BY local_name ASC, node_id ASC`,
		parentID,
	)
}

// InsertLocalNode inserts a node preserving its exact LocalName (used for local
// FUSE creates where user-chosen filenames must not be auto-renamed).
func (s *Store) InsertLocalNode(ctx context.Context, n Node) (Node, error) {
	if n.ParentID == nil || *n.ParentID < RootNodeID {
		return Node{}, errors.New("InsertLocalNode requires parent_id >= 1")
	}
	if !IsValidPOSIXName(n.LocalName) {
		return Node{}, fmt.Errorf("invalid POSIX local_name %q", n.LocalName)
	}
	if n.DriveName == "" {
		n.DriveName = n.LocalName
	}
	if n.Generation <= 0 {
		n.Generation = 1
	}

	var driveID any
	if n.DriveID != nil && *n.DriveID != "" {
		driveID = *n.DriveID
	}

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return Node{}, fmt.Errorf("begin insert local node tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := ensureDirParentTx(ctx, tx, *n.ParentID); err != nil {
		return Node{}, err
	}

	id, err := insertNodeRowTx(ctx, tx, n, driveID, n.LocalName, n.Generation)
	if err != nil {
		return Node{}, fmt.Errorf("insert local node: %w", err)
	}
	inserted, err := getNodeWith(ctx, tx, id)
	if err != nil {
		return Node{}, err
	}
	if err := tx.Commit(); err != nil {
		return Node{}, fmt.Errorf("commit local node: %w", err)
	}
	return inserted, nil
}

// CreateLocalNode atomically validates parent editability and active name
// uniqueness, inserts a local-only file or folder row (drive_id = NULL,
// dirty = !isDir, generation = 1), and optionally enqueues an immediate "create"
// op in upload_queue within the same writer transaction.
func (s *Store) CreateLocalNode(ctx context.Context, parentID int64, name string, isDir bool, mtimeNano int64, queueImmediate bool) (Node, error) {
	if ctx == nil {
		return Node{}, errors.New("CreateLocalNode: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return Node{}, err
	}
	if parentID < RootNodeID {
		return Node{}, fmt.Errorf("CreateLocalNode requires parent_id >= %d", RootNodeID)
	}
	if !IsValidPOSIXName(name) {
		return Node{}, fmt.Errorf("invalid POSIX local_name %q", name)
	}

	if err := s.pinGate.acquireExclusive(ctx); err != nil {
		return Node{}, err
	}
	defer s.pinGate.releaseExclusive()

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return Node{}, fmt.Errorf("begin create local node tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	parent, err := getNodeWith(ctx, tx, parentID)
	if err != nil {
		return Node{}, err
	}
	if parent.Trashed {
		return Node{}, fmt.Errorf("%w: parent node_id %d trashed", ErrNotFound, parentID)
	}
	if !parent.IsDir {
		return Node{}, fmt.Errorf("%w: parent node_id %d is not a directory", ErrNotDir, parentID)
	}
	if !parent.CanEdit {
		return Node{}, fmt.Errorf("%w: parent node_id %d is read-only", ErrPermission, parentID)
	}

	var existingID int64
	collErr := tx.QueryRowContext(
		ctx,
		`SELECT node_id FROM nodes WHERE parent_id = ? AND local_name = ? AND trashed = 0 LIMIT 1`,
		parentID, name,
	).Scan(&existingID)
	if collErr == nil {
		return Node{}, fmt.Errorf("%w: %q already exists under parent %d", ErrAlreadyExists, name, parentID)
	}
	if !errors.Is(collErr, sql.ErrNoRows) {
		return Node{}, fmt.Errorf("check sibling collision under %d: %w", parentID, collErr)
	}

	mimeType := ""
	if isDir {
		mimeType = "application/vnd.google-apps.folder"
	}
	n := Node{
		ParentID:    &parentID,
		DriveName:   name,
		LocalName:   name,
		MimeType:    mimeType,
		MTime:       mtimeNano,
		CanEdit:     true,
		CanDownload: true,
		CanTrash:    true,
		IsDir:       isDir,
		Dirty:       !isDir,
		Generation:  1,
	}
	id, err := insertNodeRowTx(ctx, tx, n, nil, name, 1)
	if err != nil {
		return Node{}, fmt.Errorf("insert local node %q: %w", name, err)
	}

	if queueImmediate {
		nowNano := time.Now().UnixNano()
		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO upload_queue (
				op_type, node_id, target_drive_id, resumable_uri,
				op_generation, payload_json, created_at, retry_after, attempts, last_error
			) VALUES ('create', ?, NULL, '', 1, '{}', ?, ?, 0, '')`,
			id, nowNano, nowNano,
		); err != nil {
			return Node{}, fmt.Errorf("enqueue immediate create for node %d: %w", id, err)
		}
	}

	inserted, err := getNodeWith(ctx, tx, id)
	if err != nil {
		return Node{}, err
	}
	if err := tx.Commit(); err != nil {
		return Node{}, fmt.Errorf("commit local node %q: %w", name, err)
	}
	return inserted, nil
}

// ReattachMetadata carries the original Google Drive lineage stashed during a
// brief rename-away save (e.g., nvim target.txt -> target.txt~) so recreating
// target.txt within the window reattaches its Drive ID.
type ReattachMetadata struct {
	DriveID                string
	DriveName              string
	MimeType               string
	BaseRevisionID         string
	BaseMD5                string
	RemoteRevisionID       string
	RemoteMD5              string
	RemoteChanged          bool
	DirectPin              bool
	WebViewLink            string
	CanEdit                bool
	CanDownload            bool
	CanTrash               bool
	Generation             int64
	PendingMetaOpType      string
	PendingMetaPayloadJSON string
}

// CreateLocalNodeWithReattach inserts a dirty local file at (parentID, name)
// reattached to meta's Google Drive identity and lineage.
func (s *Store) CreateLocalNodeWithReattach(ctx context.Context, parentID int64, name string, mtimeNano int64, meta ReattachMetadata) (Node, error) {
	if ctx == nil {
		return Node{}, errors.New("CreateLocalNodeWithReattach: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return Node{}, err
	}
	if parentID < RootNodeID {
		return Node{}, fmt.Errorf("CreateLocalNodeWithReattach requires parent_id >= %d", RootNodeID)
	}
	if !IsValidPOSIXName(name) {
		return Node{}, fmt.Errorf("invalid POSIX local_name %q", name)
	}
	if strings.TrimSpace(meta.DriveID) == "" {
		return Node{}, errors.New("CreateLocalNodeWithReattach requires non-empty DriveID")
	}

	if err := s.pinGate.acquireExclusive(ctx); err != nil {
		return Node{}, err
	}
	defer s.pinGate.releaseExclusive()

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return Node{}, fmt.Errorf("begin reattach create tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	parent, err := getNodeWith(ctx, tx, parentID)
	if err != nil {
		return Node{}, err
	}
	if parent.Trashed {
		return Node{}, fmt.Errorf("%w: parent node_id %d trashed", ErrNotFound, parentID)
	}
	if !parent.IsDir {
		return Node{}, fmt.Errorf("%w: parent node_id %d is not a directory", ErrNotDir, parentID)
	}
	if !parent.CanEdit {
		return Node{}, fmt.Errorf("%w: parent node_id %d is read-only", ErrPermission, parentID)
	}

	var existingID int64
	collErr := tx.QueryRowContext(
		ctx,
		`SELECT node_id FROM nodes WHERE parent_id = ? AND local_name = ? AND trashed = 0 LIMIT 1`,
		parentID, name,
	).Scan(&existingID)
	if collErr == nil {
		return Node{}, fmt.Errorf("%w: %q already exists under parent %d", ErrAlreadyExists, name, parentID)
	}
	if !errors.Is(collErr, sql.ErrNoRows) {
		return Node{}, fmt.Errorf("check reattach sibling collision under %d: %w", parentID, collErr)
	}

	driveName := meta.DriveName
	if driveName == "" {
		driveName = name
	}
	gen := max(meta.Generation+1, 2)
	did := meta.DriveID
	n := Node{
		ParentID:         &parentID,
		DriveID:          &did,
		DriveName:        driveName,
		LocalName:        name,
		MimeType:         meta.MimeType,
		MTime:            mtimeNano,
		CanEdit:          meta.CanEdit,
		CanDownload:      meta.CanDownload,
		CanTrash:         meta.CanTrash,
		BaseRevisionID:   meta.BaseRevisionID,
		BaseMD5:          meta.BaseMD5,
		RemoteRevisionID: meta.RemoteRevisionID,
		RemoteMD5:        meta.RemoteMD5,
		RemoteChanged:    meta.RemoteChanged,
		DirectPin:        meta.DirectPin,
		WebViewLink:      meta.WebViewLink,
		Dirty:            true,
		Generation:       gen,
	}
	id, err := insertNodeRowTx(ctx, tx, n, did, name, gen)
	if err != nil {
		return Node{}, fmt.Errorf("insert reattached node %q: %w", name, err)
	}
	if meta.PendingMetaOpType == UploadOpRename || meta.PendingMetaOpType == UploadOpMove {
		nowTS := mtimeNano
		if nowTS <= 0 {
			nowTS = time.Now().UnixNano()
		}
		nid := id
		if _, opErr := insertUploadOpTx(ctx, tx, UploadOp{
			OpType:        meta.PendingMetaOpType,
			NodeID:        &nid,
			TargetDriveID: &did,
			PayloadJSON:   meta.PendingMetaPayloadJSON,
			CreatedAt:     nowTS,
			RetryAfter:    nowTS,
		}); opErr != nil {
			return Node{}, fmt.Errorf("restore pending %s op on reattached node %d: %w", meta.PendingMetaOpType, id, opErr)
		}
	}
	inserted, err := getNodeWith(ctx, tx, id)
	if err != nil {
		return Node{}, err
	}
	if err := tx.Commit(); err != nil {
		return Node{}, fmt.Errorf("commit reattached node %q: %w", name, err)
	}
	return inserted, nil
}

// RollbackReattachedNode deletes an unexposed freshly created reattached node
// if post-insert blob allocation fails before returning the inode to FUSE.
func (s *Store) RollbackReattachedNode(ctx context.Context, nodeID int64) error {
	if ctx == nil {
		return errors.New("RollbackReattachedNode: context must not be nil")
	}
	if nodeID <= RootNodeID {
		return nil
	}
	unlock := s.LockNode(nodeID)
	defer unlock()
	return s.rollbackReattachedNodeLocked(ctx, nodeID)
}

func (s *Store) rollbackReattachedNodeLocked(ctx context.Context, nodeID int64) error {
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin RollbackReattachedNode tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `DELETE FROM upload_queue WHERE node_id = ?`, nodeID); err != nil {
		return fmt.Errorf("clear upload_queue rollback reattached %d: %w", nodeID, err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM nodes WHERE node_id = ?`, nodeID); err != nil {
		return fmt.Errorf("delete rollback reattached node %d: %w", nodeID, err)
	}
	return tx.Commit()
}

// DeleteLocalNodeIfUnuploaded removes a freshly created local-only node row
// when post-insert blob allocation fails before exposing the inode to FUSE.
func (s *Store) DeleteLocalNodeIfUnuploaded(ctx context.Context, nodeID int64) error {
	if ctx == nil {
		return errors.New("DeleteLocalNodeIfUnuploaded: context must not be nil")
	}
	if nodeID <= RootNodeID {
		return nil
	}
	unlock := s.LockNode(nodeID)
	defer unlock()

	_, err := s.deleteLocalNodeIfUnuploadedLocked(ctx, nodeID)
	return err
}

func (s *Store) deleteLocalNodeIfUnuploadedLocked(ctx context.Context, nodeID int64) (bool, error) {
	if ctx == nil {
		return false, errors.New("deleteLocalNodeIfUnuploadedLocked: context must not be nil")
	}
	if nodeID <= RootNodeID {
		return false, nil
	}

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin rollback local node %d: %w", nodeID, err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `DELETE FROM upload_queue WHERE node_id = ?`, nodeID); err != nil {
		return false, fmt.Errorf("clear upload_queue for rollback node %d: %w", nodeID, err)
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM nodes WHERE node_id = ? AND drive_id IS NULL`, nodeID)
	if err != nil {
		return false, fmt.Errorf("delete unuploaded local node %d: %w", nodeID, err)
	}
	affected, aErr := res.RowsAffected()
	if aErr != nil {
		return false, fmt.Errorf("rows affected rolling back local node %d: %w", nodeID, aErr)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit rollback local node %d: %w", nodeID, err)
	}
	return affected > 0, nil
}

// UpdateNodeMTime updates mtime on an editable non-stub active node and, when
// enqueueUtimens && node.DriveID != nil && !node.Dirty, replaces any pending
// "utimens" operation in upload_queue with a fresh op_id in the same tx.
func (s *Store) UpdateNodeMTime(ctx context.Context, nodeID, mtimeNano int64, enqueueUtimens bool) (Node, error) {
	if ctx == nil {
		return Node{}, errors.New("UpdateNodeMTime: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return Node{}, err
	}
	if nodeID < RootNodeID {
		return Node{}, fmt.Errorf("invalid node_id %d", nodeID)
	}

	unlock := s.LockNode(nodeID)
	defer unlock()

	return s.updateNodeMTimeLocked(ctx, nodeID, mtimeNano, enqueueUtimens)
}

func (s *Store) updateNodeMTimeLocked(ctx context.Context, nodeID, mtimeNano int64, enqueueUtimens bool) (Node, error) {
	if ctx == nil {
		return Node{}, errors.New("UpdateNodeMTime: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return Node{}, err
	}
	if nodeID < RootNodeID {
		return Node{}, fmt.Errorf("invalid node_id %d", nodeID)
	}

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return Node{}, fmt.Errorf("begin UpdateNodeMTime tx for node %d: %w", nodeID, err)
	}
	defer func() { _ = tx.Rollback() }()

	node, err := getNodeWith(ctx, tx, nodeID)
	if err != nil {
		return Node{}, err
	}
	if node.Trashed {
		return Node{}, fmt.Errorf("%w: node_id %d trashed", ErrNotFound, nodeID)
	}
	if !node.CanEdit || node.IsWorkspaceStub {
		return Node{}, fmt.Errorf("%w: node_id %d is not editable", ErrPermission, nodeID)
	}

	if _, err := tx.ExecContext(ctx, `UPDATE nodes SET mtime = ? WHERE node_id = ?`, mtimeNano, nodeID); err != nil {
		return Node{}, fmt.Errorf("update mtime for node %d: %w", nodeID, err)
	}

	if enqueueUtimens && node.DriveID != nil && *node.DriveID != "" && !node.Dirty {
		nowNano := time.Now().UnixNano()
		if _, err := tx.ExecContext(
			ctx,
			`DELETE FROM upload_queue WHERE node_id = ? AND op_type = 'utimens'`,
			nodeID,
		); err != nil {
			return Node{}, fmt.Errorf("replace utimens op for node %d: %w", nodeID, err)
		}
		nid := nodeID
		payload := fmt.Sprintf(`{"mtime":%d}`, mtimeNano)
		if _, insErr := insertUploadOpTx(ctx, tx, UploadOp{
			OpType:       UploadOpUtimens,
			NodeID:       &nid,
			OpGeneration: node.Generation,
			PayloadJSON:  payload,
			CreatedAt:    nowNano,
			RetryAfter:   nowNano,
		}); insErr != nil {
			return Node{}, fmt.Errorf("enqueue utimens op for node %d: %w", nodeID, insErr)
		}
	}

	updated, err := getNodeWith(ctx, tx, nodeID)
	if err != nil {
		return Node{}, err
	}
	if err := tx.Commit(); err != nil {
		return Node{}, fmt.Errorf("commit UpdateNodeMTime for node %d: %w", nodeID, err)
	}
	return updated, nil
}

func insertNodeRowTx(ctx context.Context, tx *sql.Tx, n Node, driveID any, localName string, gen int64) (int64, error) {
	if gen <= 0 {
		gen = 1
	}
	res, err := tx.ExecContext(
		ctx,
		`INSERT INTO nodes (
			parent_id, drive_id, drive_name, local_name, mime_type,
			size, mtime, can_edit, can_download, can_trash,
			base_revision_id, base_md5, remote_revision_id, remote_md5, remote_changed,
			is_dir, is_workspace_stub, web_view_link, shortcut_target_id, direct_pin, dirty,
			generation, trashed, last_accessed
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		*n.ParentID, driveID, n.DriveName, localName, n.MimeType,
		n.Size, n.MTime, boolToInt(n.CanEdit), boolToInt(n.CanDownload), boolToInt(n.CanTrash),
		n.BaseRevisionID, n.BaseMD5, n.RemoteRevisionID, n.RemoteMD5, boolToInt(n.RemoteChanged),
		boolToInt(n.IsDir), boolToInt(n.IsWorkspaceStub), n.WebViewLink, n.ShortcutTargetID, boolToInt(n.DirectPin), boolToInt(n.Dirty),
		gen, boolToInt(n.Trashed), n.LastAccessed,
	)
	if err != nil {
		return 0, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return 0, fmt.Errorf("last insert id: %w", err)
	}
	return id, nil
}

// UpsertNode inserts or updates a Drive-backed node using persistent duplicate
// local_name allocation so existing active siblings never swap local paths.
// On update, local-only state (direct_pin, dirty, generation, last_accessed) is preserved.
func (s *Store) UpsertNode(ctx context.Context, n Node) (Node, error) {
	if n.DriveID == nil || *n.DriveID == "" {
		return Node{}, errors.New("UpsertNode requires non-empty DriveID")
	}
	if n.ParentID == nil || *n.ParentID < RootNodeID {
		return Node{}, errors.New("UpsertNode requires parent_id >= 1")
	}

	if err := s.pinGate.acquireExclusive(ctx); err != nil {
		return Node{}, err
	}
	defer s.pinGate.releaseExclusive()

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return Node{}, fmt.Errorf("begin upsert tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	out, chunksDeleted, _, err := upsertNodeWithMetaTx(ctx, tx, n)
	if err != nil {
		return Node{}, err
	}
	if commitErr := tx.Commit(); commitErr != nil {
		return Node{}, fmt.Errorf("commit upsert: %w", commitErr)
	}
	if chunksDeleted > 0 {
		if cpErr := checkpointWALFull(ctx, s.writer); cpErr != nil {
			return Node{}, cpErr
		}
	}
	return out, nil
}

func upsertNodeWithMetaTx(ctx context.Context, tx *sql.Tx, n Node) (out Node, chunksDeleted int64, nameAllocated bool, err error) {
	if n.DriveID == nil || *n.DriveID == "" {
		return Node{}, 0, false, errors.New("UpsertNode requires non-empty DriveID")
	}
	if n.ParentID == nil || *n.ParentID < RootNodeID {
		return Node{}, 0, false, errors.New("UpsertNode requires parent_id >= 1")
	}

	desiredBase := n.LocalName
	if desiredBase == "" {
		desiredBase = EscapePOSIXName(n.DriveName, workspaceStubExtension(n))
	} else if !IsValidPOSIXName(desiredBase) {
		desiredBase = EscapePOSIXName(desiredBase, "")
	}

	existing, err := scanNode(tx.QueryRowContext(ctx, `SELECT `+nodeSelectColumns+` FROM nodes WHERE drive_id = ?`, *n.DriveID))
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Node{}, 0, false, fmt.Errorf("lookup drive_id %q: %w", *n.DriveID, err)
	}
	if err == nil && existing.NodeID == RootNodeID {
		return Node{}, 0, false, fmt.Errorf("UpsertNode cannot modify root node_id %d (drive_id %q); bind root exclusively via SetRootDriveID", RootNodeID, *n.DriveID)
	}

	if errors.Is(err, sql.ErrNoRows) {
		var syncRootDriveID string
		if rootErr := tx.QueryRowContext(ctx, `SELECT root_drive_id FROM sync_state WHERE id = 1`).Scan(&syncRootDriveID); rootErr != nil && !errors.Is(rootErr, sql.ErrNoRows) {
			return Node{}, 0, false, fmt.Errorf("check sync_state root_drive_id: %w", rootErr)
		}
		if syncRootDriveID != "" && syncRootDriveID == *n.DriveID {
			return Node{}, 0, false, fmt.Errorf("UpsertNode cannot insert node for root drive_id %q; bind root exclusively via SetRootDriveID", *n.DriveID)
		}
		if pErr := ensureDirParentTx(ctx, tx, *n.ParentID); pErr != nil {
			return Node{}, 0, false, pErr
		}
		localName, allocErr := AllocateUniqueLocalNameTx(ctx, tx, *n.ParentID, desiredBase, 0)
		if allocErr != nil {
			return Node{}, 0, false, allocErr
		}
		id, insErr := insertNodeRowTx(ctx, tx, n, *n.DriveID, localName, n.Generation)
		if insErr != nil {
			return Node{}, 0, false, fmt.Errorf("insert drive node %q: %w", *n.DriveID, insErr)
		}
		out, getErr := getNodeWith(ctx, tx, id)
		if getErr != nil {
			return Node{}, 0, false, getErr
		}
		return out, 0, !n.Trashed, nil
	}

	if existing.Dirty {
		// INV-DATA-03: Applying a remote change to a dirty node never overwrites
		// its local name/parent/size/mtime or base_revision_id/base_md5; it only
		// updates remote head metadata/capabilities and marks remote_changed = 1.
		_, updErr := tx.ExecContext(
			ctx,
			`UPDATE nodes SET
				can_edit = ?, can_download = ?, can_trash = ?,
				remote_revision_id = ?, remote_md5 = ?,
				remote_changed = 1, web_view_link = ?
			WHERE node_id = ?`,
			boolToInt(n.CanEdit), boolToInt(n.CanDownload), boolToInt(n.CanTrash),
			n.RemoteRevisionID, n.RemoteMD5, n.WebViewLink,
			existing.NodeID,
		)
		if updErr != nil {
			return Node{}, 0, false, fmt.Errorf("update dirty drive node %q: %w", *n.DriveID, updErr)
		}

		out, getErr := getNodeWith(ctx, tx, existing.NodeID)
		if getErr != nil {
			return Node{}, 0, false, getErr
		}
		return out, 0, false, nil
	}

	if pErr := ensureDirParentTx(ctx, tx, *n.ParentID); pErr != nil {
		return Node{}, 0, false, pErr
	}
	if existing.IsDir {
		if cycleErr := checkDirMoveCycleTx(ctx, tx, existing.NodeID, *n.ParentID); cycleErr != nil {
			return Node{}, 0, false, cycleErr
		}
		if !n.IsDir {
			var hasChildren int
			childErr := tx.QueryRowContext(
				ctx,
				`SELECT CASE WHEN EXISTS(SELECT 1 FROM nodes WHERE parent_id = ?) THEN 1 ELSE 0 END`,
				existing.NodeID,
			).Scan(&hasChildren)
			if childErr != nil {
				return Node{}, 0, false, fmt.Errorf("check children for node_id %d: %w", existing.NodeID, childErr)
			}
			if hasChildren != 0 {
				return Node{}, 0, false, fmt.Errorf("cannot convert directory node_id %d with children to non-directory", existing.NodeID)
			}
		}
	}

	sameParent := existing.ParentID != nil && *existing.ParentID == *n.ParentID
	sameSource := existing.DriveName == n.DriveName &&
		existing.IsWorkspaceStub == n.IsWorkspaceStub &&
		workspaceStubExtension(existing) == workspaceStubExtension(n)
	explicitRename := n.LocalName != "" && n.LocalName != existing.LocalName
	reactivated := existing.Trashed && !n.Trashed

	localName := existing.LocalName
	if !n.Trashed && (!sameParent || !sameSource || explicitRename || reactivated) {
		allocBase := desiredBase
		if !explicitRename {
			allocBase = EscapePOSIXName(n.DriveName, workspaceStubExtension(n))
		}
		var allocErr error
		localName, allocErr = AllocateUniqueLocalNameTx(ctx, tx, *n.ParentID, allocBase, existing.NodeID)
		if allocErr != nil {
			return Node{}, 0, false, allocErr
		}
		nameAllocated = true
	}

	baseRev := existing.BaseRevisionID
	if n.BaseRevisionID != "" {
		baseRev = n.BaseRevisionID
	}
	baseMD5 := existing.BaseMD5
	if n.BaseMD5 != "" {
		baseMD5 = n.BaseMD5
	}

	contentChanged := existing.RemoteRevisionID != n.RemoteRevisionID ||
		existing.RemoteMD5 != n.RemoteMD5 ||
		(!n.IsDir && !n.IsWorkspaceStub && existing.Size != n.Size) ||
		existing.IsDir != n.IsDir ||
		existing.IsWorkspaceStub != n.IsWorkspaceStub
	if contentChanged {
		delRes, delErr := tx.ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ?`, existing.NodeID)
		if delErr != nil {
			return Node{}, 0, false, fmt.Errorf("invalidate chunks for node_id %d: %w", existing.NodeID, delErr)
		}
		if rows, raErr := delRes.RowsAffected(); raErr == nil {
			chunksDeleted = rows
		} else {
			chunksDeleted = 1
		}
	}

	_, updErr := tx.ExecContext(
		ctx,
		`UPDATE nodes SET
			parent_id = ?, drive_name = ?, local_name = ?, mime_type = ?,
			size = ?, mtime = ?, can_edit = ?, can_download = ?, can_trash = ?,
			base_revision_id = ?, base_md5 = ?, remote_revision_id = ?, remote_md5 = ?,
			remote_changed = ?, is_dir = ?, is_workspace_stub = ?, web_view_link = ?,
			shortcut_target_id = ?, trashed = ?
		WHERE node_id = ?`,
		*n.ParentID, n.DriveName, localName, n.MimeType,
		n.Size, n.MTime, boolToInt(n.CanEdit), boolToInt(n.CanDownload), boolToInt(n.CanTrash),
		baseRev, baseMD5, n.RemoteRevisionID, n.RemoteMD5,
		boolToInt(n.RemoteChanged), boolToInt(n.IsDir), boolToInt(n.IsWorkspaceStub), n.WebViewLink,
		n.ShortcutTargetID, boolToInt(n.Trashed), existing.NodeID,
	)
	if updErr != nil {
		return Node{}, 0, false, fmt.Errorf("update drive node %q: %w", *n.DriveID, updErr)
	}

	out, getErr := getNodeWith(ctx, tx, existing.NodeID)
	if getErr != nil {
		return Node{}, 0, false, getErr
	}
	return out, chunksDeleted, nameAllocated, nil
}

func ensureDirParentTx(ctx context.Context, tx *sql.Tx, parentID int64) error {
	var isDir int
	err := tx.QueryRowContext(ctx, `SELECT is_dir FROM nodes WHERE node_id = ?`, parentID).Scan(&isDir)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: parent node_id %d: %w", ErrNotFound, parentID, sql.ErrNoRows)
		}
		return fmt.Errorf("lookup parent node_id %d: %w", parentID, err)
	}
	if isDir == 0 {
		return fmt.Errorf("parent node_id %d is not a directory", parentID)
	}
	return nil
}

func checkDirMoveCycleTx(ctx context.Context, tx *sql.Tx, dirNodeID, newParentID int64) error {
	if newParentID == dirNodeID {
		return fmt.Errorf("cannot move directory node_id %d under itself", dirNodeID)
	}
	var cycle int
	cycleErr := tx.QueryRowContext(
		ctx,
		`WITH RECURSIVE ancestors(node_id, parent_id) AS (
			SELECT node_id, parent_id FROM nodes WHERE node_id = ?
			UNION
			SELECT n.node_id, n.parent_id
			FROM nodes n
			JOIN ancestors a ON n.node_id = a.parent_id
		)
		SELECT CASE WHEN EXISTS(SELECT 1 FROM ancestors WHERE node_id = ?) THEN 1 ELSE 0 END`,
		newParentID,
		dirNodeID,
	).Scan(&cycle)
	if cycleErr != nil {
		return fmt.Errorf("check directory cycle for node_id %d: %w", dirNodeID, cycleErr)
	}
	if cycle != 0 {
		return fmt.Errorf("cannot move directory node_id %d under descendant %d", dirNodeID, newParentID)
	}
	return nil
}

// GetSyncState returns the singleton sync_state row.
func (s *Store) GetSyncState(ctx context.Context) (SyncState, error) {
	return scanSyncState(ctx, s.reader)
}

// UpdateSyncState updates the singleton sync_state row in a write transaction
// and monotonically increments state_gen.
func (s *Store) UpdateSyncState(ctx context.Context, fn func(*SyncState) error) (SyncState, error) {
	if fn == nil {
		return SyncState{}, errors.New("UpdateSyncState callback must not be nil")
	}

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return SyncState{}, fmt.Errorf("begin sync_state tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	st, err := scanSyncState(ctx, tx)
	if err != nil {
		return SyncState{}, err
	}
	prevGen := st.StateGen
	if err := fn(&st); err != nil {
		return SyncState{}, err
	}
	st.StateGen = prevGen + 1

	if _, err := tx.ExecContext(
		ctx,
		`UPDATE sync_state SET
			root_drive_id = ?,
			start_page_token = ?,
			paused = ?,
			auth_error = ?,
			low_disk = ?,
			state_gen = ?
		WHERE id = 1`,
		st.RootDriveID,
		st.StartPageToken,
		boolToInt(st.Paused),
		boolToInt(st.AuthError),
		boolToInt(st.LowDisk),
		st.StateGen,
	); err != nil {
		return SyncState{}, fmt.Errorf("update sync_state: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return SyncState{}, fmt.Errorf("commit sync_state: %w", err)
	}
	return st, nil
}

// CrawlEntry binds a staged Drive node to its topological parent Drive folder ID
// for single-transaction application via ApplyInitialCrawl.
type CrawlEntry struct {
	ParentDriveID string
	Node          Node
}

// SetRootDriveID binds the reserved My Drive root row (node_id = 1) and
// sync_state.root_drive_id to rootDriveID inside a single writer transaction.
// Re-binding with the same ID is idempotent; empty/whitespace IDs and attempts
// to overwrite a different existing root Drive ID are rejected.
func (s *Store) SetRootDriveID(ctx context.Context, rootDriveID string) error {
	id := strings.TrimSpace(rootDriveID)
	if id == "" {
		return errors.New("SetRootDriveID requires non-empty rootDriveID")
	}

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin SetRootDriveID tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	changed, err := bindRootDriveIDTx(ctx, tx, id)
	if err != nil {
		return err
	}
	if changed {
		if _, err := tx.ExecContext(ctx, `UPDATE sync_state SET state_gen = state_gen + 1 WHERE id = 1`); err != nil {
			return fmt.Errorf("bump sync_state generation: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit SetRootDriveID: %w", err)
	}
	return nil
}

// ApplyCrawlResult describes the outcome of ApplyInitialCrawl, distinguishing
// transaction commit from best-effort post-commit WAL checkpointing.
type ApplyCrawlResult struct {
	Applied       int
	Committed     bool
	CheckpointErr error
}

// ApplyInitialCrawl atomically binds rootDriveID, prunes stale clean unpinned
// nodes leaf-first (preserving dirty rows + ancestors and active effectively
// pinned subtrees per INV-DATA-02, INV-DATA-03), upserts all staged entries in
// topological order, and records startPageToken in a single SQLite transaction.
func (s *Store) ApplyInitialCrawl(ctx context.Context, rootDriveID, startPageToken string, entries []CrawlEntry) (ApplyCrawlResult, error) {
	rootID := strings.TrimSpace(rootDriveID)
	if rootID == "" {
		return ApplyCrawlResult{}, errors.New("ApplyInitialCrawl requires non-empty rootDriveID")
	}
	token := strings.TrimSpace(startPageToken)
	if token == "" {
		return ApplyCrawlResult{}, errors.New("ApplyInitialCrawl requires non-empty startPageToken")
	}

	keepDriveIDs := make(map[string]struct{}, len(entries))
	for i, entry := range entries {
		if entry.Node.DriveID == nil || strings.TrimSpace(*entry.Node.DriveID) == "" {
			return ApplyCrawlResult{}, fmt.Errorf("ApplyInitialCrawl entry %d missing non-empty DriveID", i)
		}
		if *entry.Node.DriveID == rootID {
			return ApplyCrawlResult{}, fmt.Errorf("ApplyInitialCrawl entry %d attempts to re-insert root drive_id %q", i, rootID)
		}
		keepDriveIDs[*entry.Node.DriveID] = struct{}{}
	}

	if err := s.pinGate.acquireExclusive(ctx); err != nil {
		return ApplyCrawlResult{}, err
	}
	defer s.pinGate.releaseExclusive()

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return ApplyCrawlResult{}, fmt.Errorf("begin ApplyInitialCrawl tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := bindRootDriveIDTx(ctx, tx, rootID); err != nil {
		return ApplyCrawlResult{}, err
	}

	var totalChunksDeleted int64
	_, delPre, err := pruneStaleCleanNodesTx(ctx, tx, keepDriveIDs)
	if err != nil {
		return ApplyCrawlResult{}, err
	}
	totalChunksDeleted += delPre

	type collidedCandidate struct {
		nodeID         int64
		parentID       int64
		currentName    string
		wantedBaseName string
	}
	var collided []collidedCandidate

	driveToNodeID := map[string]int64{rootID: RootNodeID}
	upsertedCount := 0
	for _, entry := range entries {
		parentNodeID, ok := driveToNodeID[entry.ParentDriveID]
		if !ok {
			return ApplyCrawlResult{}, fmt.Errorf("ApplyInitialCrawl parent drive_id %q missing in topological order", entry.ParentDriveID)
		}
		n := entry.Node
		pid := parentNodeID
		n.ParentID = &pid

		upserted, delChunks, nameAllocated, upErr := upsertNodeWithMetaTx(ctx, tx, n)
		if upErr != nil {
			return ApplyCrawlResult{}, fmt.Errorf("ApplyInitialCrawl upsert %q: %w", *n.DriveID, upErr)
		}
		totalChunksDeleted += delChunks
		upsertedCount++

		if nameAllocated && entry.Node.LocalName == "" && upserted.ParentID != nil {
			wantedBaseName := EscapePOSIXName(entry.Node.DriveName, workspaceStubExtension(entry.Node))
			if upserted.LocalName != wantedBaseName {
				collided = append(collided, collidedCandidate{
					nodeID:         upserted.NodeID,
					parentID:       *upserted.ParentID,
					currentName:    upserted.LocalName,
					wantedBaseName: wantedBaseName,
				})
			}
		}

		if upserted.IsDir && upserted.DriveID != nil {
			driveToNodeID[*upserted.DriveID] = upserted.NodeID
		}
	}

	postPruned, delPost, err := pruneStaleCleanNodesTx(ctx, tx, keepDriveIDs)
	if err != nil {
		return ApplyCrawlResult{}, err
	}
	totalChunksDeleted += delPost

	if postPruned > 0 && len(collided) > 0 {
		for _, cand := range collided {
			candidate, allocErr := AllocateUniqueLocalNameTx(ctx, tx, cand.parentID, cand.wantedBaseName, cand.nodeID)
			if allocErr != nil {
				return ApplyCrawlResult{}, fmt.Errorf("ApplyInitialCrawl re-evaluate local_name for node_id %d: %w", cand.nodeID, allocErr)
			}
			if isBetterAllocatedName(candidate, cand.currentName, cand.wantedBaseName) {
				if _, updErr := tx.ExecContext(ctx, `UPDATE nodes SET local_name = ? WHERE node_id = ?`, candidate, cand.nodeID); updErr != nil {
					return ApplyCrawlResult{}, fmt.Errorf("ApplyInitialCrawl update reclaimed local_name for node_id %d: %w", cand.nodeID, updErr)
				}
			}
		}
	}

	if _, err := tx.ExecContext(
		ctx,
		`UPDATE sync_state SET root_drive_id = ?, start_page_token = ?, state_gen = state_gen + 1 WHERE id = 1`,
		rootID, token,
	); err != nil {
		return ApplyCrawlResult{}, fmt.Errorf("persist ApplyInitialCrawl sync_state: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return ApplyCrawlResult{}, fmt.Errorf("commit ApplyInitialCrawl: %w", err)
	}

	res := ApplyCrawlResult{
		Applied:   upsertedCount,
		Committed: true,
	}
	if totalChunksDeleted > 0 {
		if cpErr := checkpointWALFull(ctx, s.writer); cpErr != nil {
			res.CheckpointErr = cpErr
		}
	}
	return res, nil
}

func isBetterAllocatedName(candidate, current, wantedBase string) bool {
	if candidate == current {
		return false
	}
	candRank, candOK := collisionRank(wantedBase, candidate)
	if !candOK {
		return false
	}
	curRank, curOK := collisionRank(wantedBase, current)
	if !curOK {
		return candRank == 1
	}
	return candRank < curRank
}

func bindRootDriveIDTx(ctx context.Context, tx *sql.Tx, id string) (bool, error) {
	var existingDriveID sql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT drive_id FROM nodes WHERE node_id = ?`, RootNodeID).Scan(&existingDriveID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, fmt.Errorf("%w: root node_id %d: %w", ErrNotFound, RootNodeID, sql.ErrNoRows)
		}
		return false, fmt.Errorf("read root drive_id: %w", err)
	}
	if existingDriveID.Valid && existingDriveID.String != "" && existingDriveID.String != id {
		return false, fmt.Errorf("root node already bound to drive_id %q (cannot rebind to %q)", existingDriveID.String, id)
	}

	var existingSyncRoot string
	if err := tx.QueryRowContext(ctx, `SELECT root_drive_id FROM sync_state WHERE id = 1`).Scan(&existingSyncRoot); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, fmt.Errorf("%w: sync_state missing: %w", ErrNotFound, sql.ErrNoRows)
		}
		return false, fmt.Errorf("read sync_state root_drive_id: %w", err)
	}
	if existingSyncRoot != "" && existingSyncRoot != id {
		return false, fmt.Errorf("sync_state already bound to root_drive_id %q (cannot rebind to %q)", existingSyncRoot, id)
	}
	if existingDriveID.Valid && existingDriveID.String == id && existingSyncRoot == id {
		return false, nil
	}

	if _, err := tx.ExecContext(ctx, `UPDATE nodes SET drive_id = ? WHERE node_id = ?`, id, RootNodeID); err != nil {
		return false, fmt.Errorf("update root node drive_id: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE sync_state SET root_drive_id = ? WHERE id = 1`, id); err != nil {
		return false, fmt.Errorf("update sync_state root_drive_id: %w", err)
	}
	return true, nil
}

func pruneStaleCleanNodesTx(ctx context.Context, tx *sql.Tx, keepDriveIDs map[string]struct{}) (nodesDeleted int, chunksDeleted int64, err error) {
	type pruneNode struct {
		nodeID    int64
		parentID  int64
		driveID   sql.NullString
		dirty     bool
		directPin bool
		trashed   bool
	}

	rows, err := tx.QueryContext(ctx, `SELECT node_id, COALESCE(parent_id, 0), drive_id, dirty, direct_pin, trashed FROM nodes`)
	if err != nil {
		return 0, 0, fmt.Errorf("list nodes for crawl reconciliation: %w", err)
	}
	var all []pruneNode
	byID := make(map[int64]pruneNode)
	childrenByParent := make(map[int64][]int64)
	for rows.Next() {
		var (
			rec        pruneNode
			dirtyInt   int
			pinnedInt  int
			trashedInt int
		)
		if scanErr := rows.Scan(&rec.nodeID, &rec.parentID, &rec.driveID, &dirtyInt, &pinnedInt, &trashedInt); scanErr != nil {
			_ = rows.Close()
			return 0, 0, fmt.Errorf("scan node for crawl reconciliation: %w", scanErr)
		}
		rec.dirty = dirtyInt != 0
		rec.directPin = pinnedInt != 0
		rec.trashed = trashedInt != 0
		all = append(all, rec)
		byID[rec.nodeID] = rec
		if rec.parentID != 0 {
			childrenByParent[rec.parentID] = append(childrenByParent[rec.parentID], rec.nodeID)
		}
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		_ = rows.Close()
		return 0, 0, fmt.Errorf("iterate nodes for crawl reconciliation: %w", rowsErr)
	}
	if closeErr := rows.Close(); closeErr != nil {
		return 0, 0, fmt.Errorf("close prune rows: %w", closeErr)
	}

	keepSet := make(map[int64]bool, len(all))
	var seeds []int64
	var pinQueue []int64
	for _, rec := range all {
		if rec.directPin && !rec.trashed {
			keepSet[rec.nodeID] = true
			seeds = append(seeds, rec.nodeID)
			pinQueue = append(pinQueue, rec.nodeID)
		}
	}

	// Preserve all active descendants under any active directly pinned node (INV-DATA-02).
	for head := 0; head < len(pinQueue); head++ {
		curID := pinQueue[head]
		for _, childID := range childrenByParent[curID] {
			childRec, ok := byID[childID]
			if !ok || childRec.trashed || keepSet[childID] {
				continue
			}
			keepSet[childID] = true
			seeds = append(seeds, childID)
			pinQueue = append(pinQueue, childID)
		}
	}

	for _, rec := range all {
		if keepSet[rec.nodeID] {
			continue
		}
		keep := rec.nodeID == RootNodeID ||
			rec.dirty ||
			!rec.driveID.Valid ||
			rec.driveID.String == ""
		if !keep && rec.driveID.Valid {
			_, keep = keepDriveIDs[rec.driveID.String]
		}
		if keep {
			keepSet[rec.nodeID] = true
			seeds = append(seeds, rec.nodeID)
		}
	}

	// Preserve ancestor chains of every kept node (INV-DATA-02, INV-DATA-03 & parent_id FK integrity).
	for _, seedID := range seeds {
		cur := byID[seedID].parentID
		steps := 0
		for cur != 0 && !keepSet[cur] && steps <= len(all) {
			keepSet[cur] = true
			parentRec, ok := byID[cur]
			if !ok {
				break
			}
			cur = parentRec.parentID
			steps++
		}
	}

	var stale []int64
	for _, rec := range all {
		if !keepSet[rec.nodeID] {
			stale = append(stale, rec.nodeID)
		}
	}
	if len(stale) == 0 {
		return 0, 0, nil
	}

	depths := make(map[int64]int, len(all))
	var depthOf func(int64, int) int
	depthOf = func(id int64, guard int) int {
		if id == 0 || id == RootNodeID || guard > len(all) {
			return 0
		}
		if d, ok := depths[id]; ok {
			return d
		}
		rec, ok := byID[id]
		if !ok || rec.parentID == 0 {
			return 0
		}
		d := 1 + depthOf(rec.parentID, guard+1)
		depths[id] = d
		return d
	}
	sort.Slice(stale, func(i, j int) bool {
		di := depthOf(stale[i], 0)
		dj := depthOf(stale[j], 0)
		if di != dj {
			return di > dj
		}
		return stale[i] > stale[j]
	})

	var totalChunksDeleted int64
	for _, nid := range stale {
		resChunks, delChunkErr := tx.ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ?`, nid)
		if delChunkErr != nil {
			return 0, 0, fmt.Errorf("delete stale chunks for node_id %d: %w", nid, delChunkErr)
		}
		if ra, raErr := resChunks.RowsAffected(); raErr == nil {
			totalChunksDeleted += ra
		} else {
			totalChunksDeleted++
		}
		if _, delNodeErr := tx.ExecContext(ctx, `DELETE FROM nodes WHERE node_id = ?`, nid); delNodeErr != nil {
			return 0, 0, fmt.Errorf("delete stale clean node_id %d: %w", nid, delNodeErr)
		}
	}
	return len(stale), totalChunksDeleted, nil
}

func scanSyncState(ctx context.Context, q queryRunner) (SyncState, error) {
	var (
		st        SyncState
		paused    int
		authError int
		lowDisk   int
	)
	err := q.QueryRowContext(
		ctx,
		`SELECT root_drive_id, start_page_token, paused, auth_error, low_disk, state_gen FROM sync_state WHERE id = 1`,
	).Scan(&st.RootDriveID, &st.StartPageToken, &paused, &authError, &lowDisk, &st.StateGen)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return SyncState{}, fmt.Errorf("%w: sync_state missing: %w", ErrNotFound, sql.ErrNoRows)
		}
		return SyncState{}, fmt.Errorf("query sync_state: %w", err)
	}
	st.Paused = paused != 0
	st.AuthError = authError != 0
	st.LowDisk = lowDisk != 0
	return st, nil
}

func workspaceStubExtension(n Node) string {
	if !n.IsWorkspaceStub {
		return ""
	}
	switch n.MimeType {
	case "application/vnd.google-apps.document":
		return ".gdoc"
	case "application/vnd.google-apps.spreadsheet":
		return ".gsheet"
	case "application/vnd.google-apps.presentation":
		return ".gslides"
	default:
		return ".glink"
	}
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

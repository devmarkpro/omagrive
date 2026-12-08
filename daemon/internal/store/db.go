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
	"testing"
	"time"

	_ "modernc.org/sqlite" // Register pure-Go SQLite driver for INV-STORE-02.
)

const (
	// SchemaVersion is the PRAGMA user_version managed by Store migrations.
	SchemaVersion = 2
	// RootNodeID is the reserved FUSE inode / SQLite node_id for My Drive root.
	RootNodeID int64 = 1
)

// ErrNotFound is returned when a requested node or sync_state row does not exist.
var ErrNotFound = errors.New("store: not found")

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

// Store owns the single-writer SQLite WAL connection and concurrent reader pool
// (INV-STORE-02), plus coalesced access-time batching.
type Store struct {
	writer *sql.DB
	reader *sql.DB

	flushGate     chan struct{}
	accessMu      sync.Mutex
	pendingAccess map[int64]int64
	nodeMu        [64]sync.Mutex
	pinGate       *rwGate

	flushBeforeWriteHook    func(ctx context.Context) error
	flushBeforeGateWaitHook func()
	closeBeforeWaitHook     func()

	closeGate    chan struct{}
	closed       bool
	closeErr     error
	closeTimeout time.Duration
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
		writer:        writer,
		reader:        reader,
		flushGate:     flushGate,
		pendingAccess: make(map[int64]int64),
		pinGate:       newRWGate(),
		closeGate:     closeGate,
		closeTimeout:  5 * time.Second,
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
	err := row.Scan(
		&n.NodeID, &parentID, &driveID, &n.DriveName, &n.LocalName, &n.MimeType,
		&n.Size, &n.MTime, &canEdit, &canDownload, &canTrash,
		&n.BaseRevisionID, &n.BaseMD5, &n.RemoteRevisionID, &n.RemoteMD5, &remoteChanged,
		&isDir, &isStub, &n.WebViewLink, &n.ShortcutTargetID, &directPin, &dirty,
		&n.Generation, &trashed, &n.LastAccessed,
	)
	if err != nil {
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

// ListChildren returns all active (non-trashed) children of parentID ordered deterministically.
func (s *Store) ListChildren(ctx context.Context, parentID int64) ([]Node, error) {
	rows, err := s.reader.QueryContext(
		ctx,
		`SELECT `+nodeSelectColumns+` FROM nodes WHERE parent_id = ? AND trashed = 0 ORDER BY local_name ASC, node_id ASC`,
		parentID,
	)
	if err != nil {
		return nil, fmt.Errorf("list children of %d: %w", parentID, err)
	}
	defer func() { _ = rows.Close() }()

	var out []Node
	for rows.Next() {
		n, scanErr := scanNode(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan child of %d: %w", parentID, scanErr)
		}
		out = append(out, n)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate children of %d: %w", parentID, err)
	}
	return out, nil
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

	res, err := tx.ExecContext(
		ctx,
		`INSERT INTO nodes (
			parent_id, drive_id, drive_name, local_name, mime_type,
			size, mtime, can_edit, can_download, can_trash,
			base_revision_id, base_md5, remote_revision_id, remote_md5, remote_changed,
			is_dir, is_workspace_stub, web_view_link, shortcut_target_id, direct_pin, dirty,
			generation, trashed, last_accessed
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		*n.ParentID, driveID, n.DriveName, n.LocalName, n.MimeType,
		n.Size, n.MTime, boolToInt(n.CanEdit), boolToInt(n.CanDownload), boolToInt(n.CanTrash),
		n.BaseRevisionID, n.BaseMD5, n.RemoteRevisionID, n.RemoteMD5, boolToInt(n.RemoteChanged),
		boolToInt(n.IsDir), boolToInt(n.IsWorkspaceStub), n.WebViewLink, n.ShortcutTargetID, boolToInt(n.DirectPin), boolToInt(n.Dirty),
		n.Generation, boolToInt(n.Trashed), n.LastAccessed,
	)
	if err != nil {
		return Node{}, fmt.Errorf("insert local node: %w", err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return Node{}, fmt.Errorf("last insert id: %w", err)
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

	out, chunksDeleted, err := upsertNodeTx(ctx, tx, n)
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

func upsertNodeTx(ctx context.Context, tx *sql.Tx, n Node) (Node, int64, error) {
	if n.DriveID == nil || *n.DriveID == "" {
		return Node{}, 0, errors.New("UpsertNode requires non-empty DriveID")
	}
	if n.ParentID == nil || *n.ParentID < RootNodeID {
		return Node{}, 0, errors.New("UpsertNode requires parent_id >= 1")
	}

	desiredBase := n.LocalName
	if desiredBase == "" {
		desiredBase = EscapePOSIXName(n.DriveName, workspaceStubExtension(n))
	} else if !IsValidPOSIXName(desiredBase) {
		desiredBase = EscapePOSIXName(desiredBase, "")
	}

	existing, err := scanNode(tx.QueryRowContext(ctx, `SELECT `+nodeSelectColumns+` FROM nodes WHERE drive_id = ?`, *n.DriveID))
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Node{}, 0, fmt.Errorf("lookup drive_id %q: %w", *n.DriveID, err)
	}
	if err == nil && existing.NodeID == RootNodeID {
		return Node{}, 0, fmt.Errorf("UpsertNode cannot modify root node_id %d (drive_id %q); bind root exclusively via SetRootDriveID", RootNodeID, *n.DriveID)
	}

	if errors.Is(err, sql.ErrNoRows) {
		var syncRootDriveID string
		if rootErr := tx.QueryRowContext(ctx, `SELECT root_drive_id FROM sync_state WHERE id = 1`).Scan(&syncRootDriveID); rootErr != nil && !errors.Is(rootErr, sql.ErrNoRows) {
			return Node{}, 0, fmt.Errorf("check sync_state root_drive_id: %w", rootErr)
		}
		if syncRootDriveID != "" && syncRootDriveID == *n.DriveID {
			return Node{}, 0, fmt.Errorf("UpsertNode cannot insert node for root drive_id %q; bind root exclusively via SetRootDriveID", *n.DriveID)
		}
		if pErr := ensureDirParentTx(ctx, tx, *n.ParentID); pErr != nil {
			return Node{}, 0, pErr
		}
		localName, allocErr := AllocateUniqueLocalNameTx(ctx, tx, *n.ParentID, desiredBase, 0)
		if allocErr != nil {
			return Node{}, 0, allocErr
		}
		gen := n.Generation
		if gen <= 0 {
			gen = 1
		}
		res, insErr := tx.ExecContext(
			ctx,
			`INSERT INTO nodes (
				parent_id, drive_id, drive_name, local_name, mime_type,
				size, mtime, can_edit, can_download, can_trash,
				base_revision_id, base_md5, remote_revision_id, remote_md5, remote_changed,
				is_dir, is_workspace_stub, web_view_link, shortcut_target_id, direct_pin, dirty,
				generation, trashed, last_accessed
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			*n.ParentID, *n.DriveID, n.DriveName, localName, n.MimeType,
			n.Size, n.MTime, boolToInt(n.CanEdit), boolToInt(n.CanDownload), boolToInt(n.CanTrash),
			n.BaseRevisionID, n.BaseMD5, n.RemoteRevisionID, n.RemoteMD5, boolToInt(n.RemoteChanged),
			boolToInt(n.IsDir), boolToInt(n.IsWorkspaceStub), n.WebViewLink, n.ShortcutTargetID, boolToInt(n.DirectPin), boolToInt(n.Dirty),
			gen, boolToInt(n.Trashed), n.LastAccessed,
		)
		if insErr != nil {
			return Node{}, 0, fmt.Errorf("insert drive node %q: %w", *n.DriveID, insErr)
		}
		id, idErr := res.LastInsertId()
		if idErr != nil {
			return Node{}, 0, fmt.Errorf("last insert id: %w", idErr)
		}
		out, getErr := getNodeWith(ctx, tx, id)
		if getErr != nil {
			return Node{}, 0, getErr
		}
		return out, 0, nil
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
			return Node{}, 0, fmt.Errorf("update dirty drive node %q: %w", *n.DriveID, updErr)
		}

		out, getErr := getNodeWith(ctx, tx, existing.NodeID)
		if getErr != nil {
			return Node{}, 0, getErr
		}
		return out, 0, nil
	}

	if pErr := ensureDirParentTx(ctx, tx, *n.ParentID); pErr != nil {
		return Node{}, 0, pErr
	}
	if existing.IsDir {
		if *n.ParentID == existing.NodeID {
			return Node{}, 0, fmt.Errorf("cannot move directory node_id %d under itself", existing.NodeID)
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
			*n.ParentID,
			existing.NodeID,
		).Scan(&cycle)
		if cycleErr != nil {
			return Node{}, 0, fmt.Errorf("check directory cycle for node_id %d: %w", existing.NodeID, cycleErr)
		}
		if cycle != 0 {
			return Node{}, 0, fmt.Errorf("cannot move directory node_id %d under descendant %d", existing.NodeID, *n.ParentID)
		}
		if !n.IsDir {
			var hasChildren int
			childErr := tx.QueryRowContext(
				ctx,
				`SELECT CASE WHEN EXISTS(SELECT 1 FROM nodes WHERE parent_id = ?) THEN 1 ELSE 0 END`,
				existing.NodeID,
			).Scan(&hasChildren)
			if childErr != nil {
				return Node{}, 0, fmt.Errorf("check children for node_id %d: %w", existing.NodeID, childErr)
			}
			if hasChildren != 0 {
				return Node{}, 0, fmt.Errorf("cannot convert directory node_id %d with children to non-directory", existing.NodeID)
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
			return Node{}, 0, allocErr
		}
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
	var chunksDeleted int64
	if contentChanged {
		delRes, delErr := tx.ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ?`, existing.NodeID)
		if delErr != nil {
			return Node{}, 0, fmt.Errorf("invalidate chunks for node_id %d: %w", existing.NodeID, delErr)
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
		return Node{}, 0, fmt.Errorf("update drive node %q: %w", *n.DriveID, updErr)
	}

	out, getErr := getNodeWith(ctx, tx, existing.NodeID)
	if getErr != nil {
		return Node{}, 0, getErr
	}
	return out, chunksDeleted, nil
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

// ApplyInitialCrawl atomically binds rootDriveID, prunes stale clean unpinned
// nodes leaf-first (preserving dirty rows + ancestors and direct_pin rows per
// INV-DATA-03), upserts all staged entries in topological order, and records
// startPageToken in a single SQLite transaction.
func (s *Store) ApplyInitialCrawl(ctx context.Context, rootDriveID, startPageToken string, entries []CrawlEntry) (int, error) {
	rootID := strings.TrimSpace(rootDriveID)
	if rootID == "" {
		return 0, errors.New("ApplyInitialCrawl requires non-empty rootDriveID")
	}
	token := strings.TrimSpace(startPageToken)
	if token == "" {
		return 0, errors.New("ApplyInitialCrawl requires non-empty startPageToken")
	}

	keepDriveIDs := make(map[string]struct{}, len(entries))
	for i, entry := range entries {
		if entry.Node.DriveID == nil || strings.TrimSpace(*entry.Node.DriveID) == "" {
			return 0, fmt.Errorf("ApplyInitialCrawl entry %d missing non-empty DriveID", i)
		}
		if *entry.Node.DriveID == rootID {
			return 0, fmt.Errorf("ApplyInitialCrawl entry %d attempts to re-insert root drive_id %q", i, rootID)
		}
		keepDriveIDs[*entry.Node.DriveID] = struct{}{}
	}

	if err := s.pinGate.acquireExclusive(ctx); err != nil {
		return 0, err
	}
	defer s.pinGate.releaseExclusive()

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin ApplyInitialCrawl tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := bindRootDriveIDTx(ctx, tx, rootID); err != nil {
		return 0, err
	}

	var totalChunksDeleted int64
	delPre, err := pruneStaleCleanNodesTx(ctx, tx, keepDriveIDs)
	if err != nil {
		return 0, err
	}
	totalChunksDeleted += delPre

	driveToNodeID := map[string]int64{rootID: RootNodeID}
	upsertedCount := 0
	for _, entry := range entries {
		parentNodeID, ok := driveToNodeID[entry.ParentDriveID]
		if !ok {
			return 0, fmt.Errorf("ApplyInitialCrawl parent drive_id %q missing in topological order", entry.ParentDriveID)
		}
		n := entry.Node
		pid := parentNodeID
		n.ParentID = &pid

		upserted, delChunks, upErr := upsertNodeTx(ctx, tx, n)
		if upErr != nil {
			return 0, fmt.Errorf("ApplyInitialCrawl upsert %q: %w", *n.DriveID, upErr)
		}
		totalChunksDeleted += delChunks
		upsertedCount++

		if upserted.IsDir && upserted.DriveID != nil {
			driveToNodeID[*upserted.DriveID] = upserted.NodeID
		}
	}

	delPost, err := pruneStaleCleanNodesTx(ctx, tx, keepDriveIDs)
	if err != nil {
		return 0, err
	}
	totalChunksDeleted += delPost

	if _, err := tx.ExecContext(
		ctx,
		`UPDATE sync_state SET root_drive_id = ?, start_page_token = ?, state_gen = state_gen + 1 WHERE id = 1`,
		rootID, token,
	); err != nil {
		return 0, fmt.Errorf("persist ApplyInitialCrawl sync_state: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit ApplyInitialCrawl: %w", err)
	}
	if totalChunksDeleted > 0 {
		if cpErr := checkpointWALFull(ctx, s.writer); cpErr != nil {
			return 0, cpErr
		}
	}
	return upsertedCount, nil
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

func pruneStaleCleanNodesTx(ctx context.Context, tx *sql.Tx, keepDriveIDs map[string]struct{}) (int64, error) {
	type pruneNode struct {
		nodeID    int64
		parentID  int64
		driveID   sql.NullString
		dirty     bool
		directPin bool
	}

	rows, err := tx.QueryContext(ctx, `SELECT node_id, COALESCE(parent_id, 0), drive_id, dirty, direct_pin FROM nodes`)
	if err != nil {
		return 0, fmt.Errorf("list nodes for crawl reconciliation: %w", err)
	}
	var all []pruneNode
	byID := make(map[int64]pruneNode)
	for rows.Next() {
		var (
			rec       pruneNode
			dirtyInt  int
			pinnedInt int
		)
		if scanErr := rows.Scan(&rec.nodeID, &rec.parentID, &rec.driveID, &dirtyInt, &pinnedInt); scanErr != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("scan node for crawl reconciliation: %w", scanErr)
		}
		rec.dirty = dirtyInt != 0
		rec.directPin = pinnedInt != 0
		all = append(all, rec)
		byID[rec.nodeID] = rec
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		_ = rows.Close()
		return 0, fmt.Errorf("iterate nodes for crawl reconciliation: %w", rowsErr)
	}
	if closeErr := rows.Close(); closeErr != nil {
		return 0, fmt.Errorf("close prune rows: %w", closeErr)
	}

	keepSet := make(map[int64]bool, len(all))
	var seeds []int64
	for _, rec := range all {
		keep := rec.nodeID == RootNodeID ||
			rec.dirty ||
			rec.directPin ||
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

	// Preserve ancestor chains of every kept node (INV-DATA-03 & parent_id FK integrity).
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
		return 0, nil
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
			return 0, fmt.Errorf("delete stale chunks for node_id %d: %w", nid, delChunkErr)
		}
		if ra, raErr := resChunks.RowsAffected(); raErr == nil {
			totalChunksDeleted += ra
		} else {
			totalChunksDeleted++
		}
		if _, delNodeErr := tx.ExecContext(ctx, `DELETE FROM nodes WHERE node_id = ?`, nid); delNodeErr != nil {
			return 0, fmt.Errorf("delete stale clean node_id %d: %w", nid, delNodeErr)
		}
	}
	return totalChunksDeleted, nil
}

func seedLegacyV1DBForTest(ctx context.Context, dbPath string, stmts []string) error {
	if !testing.Testing() {
		return errors.New("seedLegacyV1DBForTest is restricted to unit tests")
	}
	writerDSN, _ := buildDSNs(filepath.Clean(dbPath))
	db, err := sql.Open("sqlite", writerDSN)
	if err != nil {
		return fmt.Errorf("open legacy v1 db: %w", err)
	}
	defer func() { _ = db.Close() }()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin v1 seed tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	v1Schema := []string{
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
		`PRAGMA user_version = 1`,
	}
	for _, stmt := range v1Schema {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("exec v1 schema stmt: %w", err)
		}
	}
	for _, stmt := range stmts {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("exec v1 seed stmt: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit v1 seed tx: %w", err)
	}
	return nil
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

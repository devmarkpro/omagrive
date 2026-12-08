package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	// UploadOpCreate uploads a newly created local file or folder to Drive.
	UploadOpCreate = "create"
	// UploadOpUpdate uploads modified content for an existing Drive-backed file.
	UploadOpUpdate = "update"
	// UploadOpRename renames an existing Drive item.
	UploadOpRename = "rename"
	// UploadOpMove reparents (and optionally renames) an existing Drive item.
	UploadOpMove = "move"
	// UploadOpTrash moves a Drive item to Google Drive Trash (trashed=true only, INV-DATA-01).
	UploadOpTrash = "trash"
	// UploadOpUtimens patches modifiedTime on an existing Drive item.
	UploadOpUtimens = "utimens"
)

// UploadOp represents one durable row in the SQLite upload_queue table.
type UploadOp struct {
	OpID          int64
	OpType        string
	NodeID        *int64
	TargetDriveID *string
	ResumableURI  string
	OpGeneration  int64
	PayloadJSON   string
	CreatedAt     int64
	RetryAfter    int64
	Attempts      int
	LastError     string
}

func isValidUploadOpType(opType string) bool {
	switch opType {
	case UploadOpCreate, UploadOpUpdate, UploadOpRename, UploadOpMove, UploadOpTrash, UploadOpUtimens:
		return true
	default:
		return false
	}
}

func scanUploadOp(row rowScanner) (UploadOp, error) {
	var (
		op            UploadOp
		nodeID        sql.NullInt64
		targetDriveID sql.NullString
	)
	if err := row.Scan(
		&op.OpID,
		&op.OpType,
		&nodeID,
		&targetDriveID,
		&op.ResumableURI,
		&op.OpGeneration,
		&op.PayloadJSON,
		&op.CreatedAt,
		&op.RetryAfter,
		&op.Attempts,
		&op.LastError,
	); err != nil {
		return UploadOp{}, err
	}
	if nodeID.Valid {
		v := nodeID.Int64
		op.NodeID = &v
	}
	if targetDriveID.Valid {
		v := targetDriveID.String
		op.TargetDriveID = &v
	}
	return op, nil
}

func insertUploadOpTx(ctx context.Context, tx *sql.Tx, op UploadOp) (int64, error) {
	if !isValidUploadOpType(op.OpType) {
		return 0, fmt.Errorf("invalid upload op_type %q", op.OpType)
	}
	var nodeID any
	if op.NodeID != nil {
		nodeID = *op.NodeID
	}
	var targetDriveID any
	if op.TargetDriveID != nil && *op.TargetDriveID != "" {
		targetDriveID = *op.TargetDriveID
	}
	payload := op.PayloadJSON
	if strings.TrimSpace(payload) == "" {
		payload = "{}"
	}
	createdAt := op.CreatedAt
	if createdAt <= 0 {
		createdAt = time.Now().UnixNano()
	}
	retryAfter := max(int64(0), op.RetryAfter)

	res, err := tx.ExecContext(
		ctx,
		`INSERT INTO upload_queue (
			op_type, node_id, target_drive_id, resumable_uri,
			op_generation, payload_json, created_at, retry_after, attempts, last_error
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		op.OpType,
		nodeID,
		targetDriveID,
		op.ResumableURI,
		op.OpGeneration,
		payload,
		createdAt,
		retryAfter,
		op.Attempts,
		op.LastError,
	)
	if err != nil {
		return 0, fmt.Errorf("insert upload_queue %s: %w", op.OpType, err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return 0, fmt.Errorf("upload_queue last insert id: %w", err)
	}
	return id, nil
}

// EnqueueUploadOp validates op.OpType and durably inserts op into upload_queue.
func (s *Store) EnqueueUploadOp(ctx context.Context, op UploadOp) (int64, error) {
	if ctx == nil {
		return 0, errors.New("EnqueueUploadOp: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if !isValidUploadOpType(op.OpType) {
		return 0, fmt.Errorf("invalid upload op_type %q", op.OpType)
	}

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin EnqueueUploadOp tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	id, err := insertUploadOpTx(ctx, tx, op)
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit EnqueueUploadOp: %w", err)
	}
	return id, nil
}

// EnqueueOrCoalesceContentUpload atomically inspects nodeID and coalesces
// pending content/utimens ops into a single "create" (drive_id IS NULL) or
// "update" (drive_id IS NOT NULL) op scheduled at now + delay, preserving any
// existing resumable_uri ONLY when an existing matching op has the same
// op_generation as node.Generation.
func (s *Store) EnqueueOrCoalesceContentUpload(ctx context.Context, nodeID int64, delay time.Duration) (int64, error) {
	if ctx == nil {
		return 0, errors.New("EnqueueOrCoalesceContentUpload: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if nodeID <= RootNodeID {
		return 0, fmt.Errorf("invalid upload target node_id %d", nodeID)
	}

	unlock := s.LockNode(nodeID)
	defer unlock()

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin EnqueueOrCoalesceContentUpload tx for node %d: %w", nodeID, err)
	}
	defer func() { _ = tx.Rollback() }()

	node, err := getNodeWith(ctx, tx, nodeID)
	if err != nil {
		return 0, err
	}
	if node.Trashed {
		return 0, fmt.Errorf("%w: node_id %d trashed", ErrNotFound, nodeID)
	}
	if node.IsDir {
		return 0, fmt.Errorf("%w: node_id %d is a directory", ErrIsDir, nodeID)
	}
	if node.IsWorkspaceStub {
		return 0, fmt.Errorf("%w: node_id %d is a workspace stub", ErrPermission, nodeID)
	}

	opType := UploadOpCreate
	if node.DriveID != nil && *node.DriveID != "" {
		opType = UploadOpUpdate
	}

	rows, err := tx.QueryContext(
		ctx,
		`SELECT op_type, resumable_uri, op_generation
		FROM upload_queue
		WHERE node_id = ? AND op_type IN ('create', 'update', 'utimens')
		ORDER BY op_id DESC`,
		nodeID,
	)
	if err != nil {
		return 0, fmt.Errorf("query existing upload ops for node %d: %w", nodeID, err)
	}
	preservedURI := ""
	for rows.Next() {
		var (
			curType string
			curURI  string
			curGen  int64
		)
		if scanErr := rows.Scan(&curType, &curURI, &curGen); scanErr != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("scan existing upload op for node %d: %w", nodeID, scanErr)
		}
		if preservedURI == "" && curType == opType && curGen == node.Generation && curURI != "" {
			preservedURI = curURI
		}
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		_ = rows.Close()
		return 0, fmt.Errorf("iterate existing upload ops for node %d: %w", nodeID, rowsErr)
	}
	if closeErr := rows.Close(); closeErr != nil {
		return 0, fmt.Errorf("close existing upload ops for node %d: %w", nodeID, closeErr)
	}

	if _, err := tx.ExecContext(
		ctx,
		`DELETE FROM upload_queue WHERE node_id = ? AND op_type IN ('create', 'update', 'utimens')`,
		nodeID,
	); err != nil {
		return 0, fmt.Errorf("supersede upload ops for node %d: %w", nodeID, err)
	}

	nowNano := time.Now().UnixNano()
	retryAfter := nowNano
	if delay > 0 {
		retryAfter += delay.Nanoseconds()
	}

	nid := nodeID
	id, err := insertUploadOpTx(ctx, tx, UploadOp{
		OpType:       opType,
		NodeID:       &nid,
		ResumableURI: preservedURI,
		OpGeneration: node.Generation,
		PayloadJSON:  "{}",
		CreatedAt:    nowNano,
		RetryAfter:   retryAfter,
	})
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit EnqueueOrCoalesceContentUpload for node %d: %w", nodeID, err)
	}
	return id, nil
}

// ListReadyUploadOps returns ready upload_queue entries (retry_after <= nowNano)
// ordered by op_id ASC while skipping any "create" op whose non-root parent
// folder still lacks a Drive ID (enforcing parent-before-child ordering).
func (s *Store) ListReadyUploadOps(ctx context.Context, nowNano int64, limit int) ([]UploadOp, error) {
	if limit <= 0 {
		limit = -1
	}
	return queryRows(
		ctx,
		s.reader,
		"list ready upload ops",
		`SELECT
			q.op_id, q.op_type, q.node_id, q.target_drive_id, q.resumable_uri,
			q.op_generation, q.payload_json, q.created_at, q.retry_after, q.attempts, q.last_error
		FROM upload_queue q
		WHERE q.retry_after <= ?
			AND NOT (
				q.op_type = 'create'
				AND EXISTS (
					SELECT 1
					FROM nodes n
					JOIN nodes p ON p.node_id = n.parent_id
					WHERE n.node_id = q.node_id
						AND p.node_id > 1
						AND p.trashed = 0
						AND (p.drive_id IS NULL OR p.drive_id = '')
				)
			)
		ORDER BY q.op_id ASC
		LIMIT ?`,
		scanUploadOp,
		nowNano, limit,
	)
}

// ListPendingUploadOps returns all pending upload_queue rows ordered by op_id ASC.
func (s *Store) ListPendingUploadOps(ctx context.Context) ([]UploadOp, error) {
	return queryRows(
		ctx,
		s.reader,
		"list pending upload ops",
		`SELECT
			op_id, op_type, node_id, target_drive_id, resumable_uri,
			op_generation, payload_json, created_at, retry_after, attempts, last_error
		FROM upload_queue
		ORDER BY op_id ASC`,
		scanUploadOp,
	)
}

// CountPendingUploads returns the total number of queued rows in upload_queue.
func (s *Store) CountPendingUploads(ctx context.Context) (int, error) {
	if ctx == nil {
		return 0, errors.New("CountPendingUploads: context must not be nil")
	}
	var count int
	if err := s.reader.QueryRowContext(ctx, `SELECT COUNT(*) FROM upload_queue`).Scan(&count); err != nil {
		return 0, fmt.Errorf("count upload_queue: %w", err)
	}
	return count, nil
}

// NextUploadRetryAt returns the earliest retry_after timestamp among eligible
// upload_queue entries (excluding child creates waiting on an uncreated parent).
func (s *Store) NextUploadRetryAt(ctx context.Context) (int64, bool, error) {
	if ctx == nil {
		return 0, false, errors.New("NextUploadRetryAt: context must not be nil")
	}
	var nextAt sql.NullInt64
	if err := s.reader.QueryRowContext(
		ctx,
		`SELECT MIN(q.retry_after)
		FROM upload_queue q
		LEFT JOIN nodes n ON n.node_id = q.node_id
		LEFT JOIN nodes p ON p.node_id = n.parent_id
		WHERE q.op_type != 'create' OR p.node_id IS NULL OR p.node_id <= 1 OR p.trashed != 0 OR COALESCE(p.drive_id, '') != ''`,
	).Scan(&nextAt); err != nil {
		return 0, false, fmt.Errorf("query next upload retry_after: %w", err)
	}
	if !nextAt.Valid {
		return 0, false, nil
	}
	return nextAt.Int64, true, nil
}

// UpdateUploadResumableURI persists the resumable upload session Location URI
// on opID so interrupted uploads resume via 308 across restarts.
func (s *Store) UpdateUploadResumableURI(ctx context.Context, opID int64, uri string) error {
	return s.updateUploadStringField(ctx, opID, "resumable_uri", uri, `UPDATE upload_queue SET resumable_uri = ? WHERE op_id = ?`)
}

// UpdateUploadPayloadJSON persists JSON payload metadata (such as a pre-generated
// Drive folder ID) on opID prior to remote creation.
func (s *Store) UpdateUploadPayloadJSON(ctx context.Context, opID int64, payloadJSON string) error {
	payload := strings.TrimSpace(payloadJSON)
	if payload == "" {
		payload = "{}"
	}
	return s.updateUploadStringField(ctx, opID, "payload_json", payload, `UPDATE upload_queue SET payload_json = ? WHERE op_id = ?`)
}

func (s *Store) updateUploadStringField(ctx context.Context, opID int64, field, value, query string) error {
	if ctx == nil {
		return fmt.Errorf("update %s on op %d: context must not be nil", field, opID)
	}
	res, err := s.writer.ExecContext(ctx, query, value, opID)
	if err != nil {
		return fmt.Errorf("update %s on op %d: %w", field, opID, err)
	}
	rows, raErr := res.RowsAffected()
	if raErr != nil {
		return fmt.Errorf("rows affected updating %s on op %d: %w", field, opID, raErr)
	}
	if rows == 0 {
		return fmt.Errorf("%w: upload op %d", ErrNotFound, opID)
	}
	return nil
}

// RecordUploadFailure increments attempts and records nextRetryNano and last_error on opID.
func (s *Store) RecordUploadFailure(ctx context.Context, opID, nextRetryNano int64, errMsg string) error {
	if ctx == nil {
		return errors.New("RecordUploadFailure: context must not be nil")
	}
	res, err := s.writer.ExecContext(
		ctx,
		`UPDATE upload_queue
		SET attempts = attempts + 1, retry_after = ?, last_error = ?
		WHERE op_id = ?`,
		nextRetryNano, errMsg, opID,
	)
	if err != nil {
		return fmt.Errorf("record failure on op %d: %w", opID, err)
	}
	rows, raErr := res.RowsAffected()
	if raErr != nil {
		return fmt.Errorf("rows affected recording failure on op %d: %w", opID, raErr)
	}
	if rows == 0 {
		return fmt.Errorf("%w: upload op %d", ErrNotFound, opID)
	}
	return nil
}

// CompleteUploadOp removes opID from upload_queue.
func (s *Store) CompleteUploadOp(ctx context.Context, opID int64) error {
	if ctx == nil {
		return errors.New("CompleteUploadOp: context must not be nil")
	}
	if _, err := s.writer.ExecContext(ctx, `DELETE FROM upload_queue WHERE op_id = ?`, opID); err != nil {
		return fmt.Errorf("complete upload op %d: %w", opID, err)
	}
	return nil
}

// CancelPendingUploadOpsForNode deletes pending upload ops for nodeID matching
// opTypes (or all op types for nodeID when opTypes is empty) and returns deleted row count.
func (s *Store) CancelPendingUploadOpsForNode(ctx context.Context, nodeID int64, opTypes ...string) (int64, error) {
	if ctx == nil {
		return 0, errors.New("CancelPendingUploadOpsForNode: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if nodeID < RootNodeID {
		return 0, fmt.Errorf("invalid node_id %d", nodeID)
	}
	for _, opType := range opTypes {
		if !isValidUploadOpType(opType) {
			return 0, fmt.Errorf("invalid upload op_type %q", opType)
		}
	}

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin CancelPendingUploadOpsForNode tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var totalDeleted int64
	if len(opTypes) == 0 {
		res, delErr := tx.ExecContext(ctx, `DELETE FROM upload_queue WHERE node_id = ?`, nodeID)
		if delErr != nil {
			return 0, fmt.Errorf("cancel upload ops for node %d: %w", nodeID, delErr)
		}
		if rows, raErr := res.RowsAffected(); raErr == nil {
			totalDeleted = rows
		}
	} else {
		for _, opType := range opTypes {
			res, delErr := tx.ExecContext(
				ctx,
				`DELETE FROM upload_queue WHERE node_id = ? AND op_type = ?`,
				nodeID, opType,
			)
			if delErr != nil {
				return 0, fmt.Errorf("cancel %s upload ops for node %d: %w", opType, nodeID, delErr)
			}
			if rows, raErr := res.RowsAffected(); raErr == nil {
				totalDeleted += rows
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit CancelPendingUploadOpsForNode: %w", err)
	}
	return totalDeleted, nil
}

func syncNodeChunksTx(ctx context.Context, tx *sql.Tx, nodeID, size, nowNano int64) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ?`, nodeID); err != nil {
		return fmt.Errorf("delete old chunks for node %d: %w", nodeID, err)
	}
	if size <= 0 {
		return nil
	}
	numChunks := (size-1)/ChunkSize + 1
	stmt, err := tx.PrepareContext(
		ctx,
		`INSERT INTO chunks (node_id, chunk_index, byte_len, last_accessed) VALUES (?, ?, ?, ?)`,
	)
	if err != nil {
		return fmt.Errorf("prepare chunk sync for node %d: %w", nodeID, err)
	}
	defer func() { _ = stmt.Close() }()

	for idx := int64(0); idx < numChunks; idx++ {
		byteLen := min(ChunkSize, size-idx*ChunkSize)
		if _, err := stmt.ExecContext(ctx, nodeID, idx, byteLen, nowNano); err != nil {
			return fmt.Errorf("sync chunk (%d, %d): %w", nodeID, idx, err)
		}
	}
	return nil
}

func resetOrDeleteSupersededUploadOpTx(ctx context.Context, tx *sql.Tx, nodeID, opID int64, opType string, newGen, nowNano int64) error {
	var hasNewer int
	if err := tx.QueryRowContext(
		ctx,
		`SELECT CASE WHEN EXISTS(
			SELECT 1 FROM upload_queue
			WHERE node_id = ? AND op_id != ? AND op_type IN ('create', 'update')
		) THEN 1 ELSE 0 END`,
		nodeID, opID,
	).Scan(&hasNewer); err != nil {
		return fmt.Errorf("check newer upload op for node %d: %w", nodeID, err)
	}
	if hasNewer != 0 {
		if _, delErr := tx.ExecContext(ctx, `DELETE FROM upload_queue WHERE op_id = ?`, opID); delErr != nil {
			return fmt.Errorf("delete superseded %s op %d: %w", opType, opID, delErr)
		}
		return nil
	}
	res, updErr := tx.ExecContext(
		ctx,
		`UPDATE upload_queue
		SET resumable_uri = '', op_generation = ?, attempts = 0, last_error = '', retry_after = ?
		WHERE op_id = ?`,
		newGen, nowNano, opID,
	)
	if updErr != nil {
		return fmt.Errorf("reset stale %s op %d: %w", opType, opID, updErr)
	}
	if rows, raErr := res.RowsAffected(); raErr == nil && rows == 0 {
		nid := nodeID
		if _, insErr := insertUploadOpTx(ctx, tx, UploadOp{
			OpType:       opType,
			NodeID:       &nid,
			OpGeneration: newGen,
			PayloadJSON:  "{}",
			CreatedAt:    nowNano,
			RetryAfter:   nowNano,
		}); insErr != nil {
			return insErr
		}
	}
	return nil
}

func resolveUploadCommitMTime(currentNodeMTime, metaMTimeNano, opMTime int64) (effectiveMTime int64, needUtimens bool) {
	if opMTime > 0 && currentNodeMTime != opMTime {
		return currentNodeMTime, currentNodeMTime > 0
	}
	if metaMTimeNano > 0 {
		return metaMTimeNano, false
	}
	return currentNodeMTime, false
}

func finalizeUploadOutcomeTx(
	ctx context.Context,
	tx *sql.Tx,
	nodeID, opID, effectiveSize, uploadedSize int64,
	isDir, needUtimens bool,
	effectiveMTime, nowNano int64,
) error {
	if isDir || effectiveSize != uploadedSize {
		if _, err := tx.ExecContext(ctx, `DELETE FROM chunks WHERE node_id = ?`, nodeID); err != nil {
			return fmt.Errorf("clear chunks for node %d: %w", nodeID, err)
		}
	} else {
		if err := syncNodeChunksTx(ctx, tx, nodeID, effectiveSize, nowNano); err != nil {
			return err
		}
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM upload_queue WHERE op_id = ?`, opID); err != nil {
		return fmt.Errorf("delete completed upload op %d: %w", opID, err)
	}

	if needUtimens {
		if _, err := tx.ExecContext(ctx, `DELETE FROM upload_queue WHERE node_id = ? AND op_type = 'utimens'`, nodeID); err != nil {
			return fmt.Errorf("clear stale utimens ops for node %d: %w", nodeID, err)
		}
		nid := nodeID
		payload := fmt.Sprintf(`{"mtime":%d}`, effectiveMTime)
		if _, err := insertUploadOpTx(ctx, tx, UploadOp{
			OpType:      UploadOpUtimens,
			NodeID:      &nid,
			PayloadJSON: payload,
			CreatedAt:   nowNano,
			RetryAfter:  nowNano,
		}); err != nil {
			return err
		}
	}
	return nil
}

func enqueueDetachedTrashTx(ctx context.Context, tx *sql.Tx, driveID string, nowNano int64) error {
	if driveID == "" {
		return nil
	}
	td := driveID
	_, err := insertUploadOpTx(ctx, tx, UploadOp{
		OpType:        UploadOpTrash,
		NodeID:        nil,
		TargetDriveID: &td,
		PayloadJSON:   "{}",
		CreatedAt:     nowNano,
		RetryAfter:    nowNano,
	})
	return err
}

// ApplyUploadCreateResult atomically commits a completed "create" upload under
// pinGate.acquireExclusive. If nodeID is missing, trashed, or already owns a
// different Drive ID, it deletes opID, queues a detached "trash" op for
// createdDriveID (INV-DATA-01), and returns superseded=true. If node.Generation
// changed in flight without a drive_id assigned, it queues detached "trash" for
// createdDriveID and resets/preserves the "create" op at node.Generation.
func (s *Store) ApplyUploadCreateResult(
	ctx context.Context,
	nodeID, opID, opGeneration int64,
	createdDriveID, revID, md5Hex, webViewLink string,
	size, mtimeNano, uploadedSize, opMTime int64,
	isDir bool,
) (superseded bool, err error) {
	if ctx == nil {
		return false, errors.New("ApplyUploadCreateResult: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}

	if err := s.pinGate.acquireExclusive(ctx); err != nil {
		return false, err
	}
	defer s.pinGate.releaseExclusive()

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin ApplyUploadCreateResult tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	node, getErr := getNodeWith(ctx, tx, nodeID)
	missing := errors.Is(getErr, ErrNotFound)
	if getErr != nil && !missing {
		return false, getErr
	}

	nowNano := time.Now().UnixNano()
	alreadyAssigned := !missing && node.DriveID != nil && *node.DriveID != ""
	if missing || node.Trashed || alreadyAssigned {
		if _, delErr := tx.ExecContext(ctx, `DELETE FROM upload_queue WHERE op_id = ?`, opID); delErr != nil {
			return false, fmt.Errorf("delete superseded create op %d: %w", opID, delErr)
		}
		if trashErr := enqueueDetachedTrashTx(ctx, tx, createdDriveID, nowNano); trashErr != nil {
			return false, trashErr
		}
		if commitErr := tx.Commit(); commitErr != nil {
			return false, fmt.Errorf("commit superseded create op %d: %w", opID, commitErr)
		}
		return true, nil
	}

	if node.Generation != opGeneration {
		if trashErr := enqueueDetachedTrashTx(ctx, tx, createdDriveID, nowNano); trashErr != nil {
			return false, trashErr
		}
		if resetErr := resetOrDeleteSupersededUploadOpTx(ctx, tx, nodeID, opID, UploadOpCreate, node.Generation, nowNano); resetErr != nil {
			return false, resetErr
		}
		if commitErr := tx.Commit(); commitErr != nil {
			return false, fmt.Errorf("commit generation-superseded create op %d: %w", opID, commitErr)
		}
		return true, nil
	}

	if createdDriveID == "" {
		return false, errors.New("ApplyUploadCreateResult requires non-empty createdDriveID")
	}

	effectiveMTime, needUtimens := resolveUploadCommitMTime(node.MTime, mtimeNano, opMTime)
	effectiveSize := size
	if isDir {
		effectiveSize = 0
	}

	if _, err := tx.ExecContext(
		ctx,
		`UPDATE nodes SET
			drive_id = ?,
			base_revision_id = ?,
			base_md5 = ?,
			remote_revision_id = ?,
			remote_md5 = ?,
			web_view_link = ?,
			size = ?,
			mtime = ?,
			dirty = 0,
			remote_changed = 0
		WHERE node_id = ?`,
		createdDriveID,
		revID,
		md5Hex,
		revID,
		md5Hex,
		webViewLink,
		effectiveSize,
		effectiveMTime,
		nodeID,
	); err != nil {
		return false, fmt.Errorf("apply create result to node %d: %w", nodeID, err)
	}

	if err := finalizeUploadOutcomeTx(ctx, tx, nodeID, opID, effectiveSize, uploadedSize, isDir, needUtimens, effectiveMTime, nowNano); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit ApplyUploadCreateResult for node %d: %w", nodeID, err)
	}
	return false, nil
}

// ApplyUploadUpdateResult atomically commits a completed "update" upload under
// pinGate.acquireExclusive. If nodeID is missing/trashed or node.Generation != opGeneration,
// it leaves dirty=1 intact, clears resumable_uri (or deletes the stale op when a
// newer create/update op is already queued), and returns stale=true.
func (s *Store) ApplyUploadUpdateResult(
	ctx context.Context,
	nodeID, opID, opGeneration int64,
	revID, md5Hex string,
	size, mtimeNano, uploadedSize, opMTime int64,
) (stale bool, err error) {
	if ctx == nil {
		return false, errors.New("ApplyUploadUpdateResult: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}

	if err := s.pinGate.acquireExclusive(ctx); err != nil {
		return false, err
	}
	defer s.pinGate.releaseExclusive()

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin ApplyUploadUpdateResult tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	node, getErr := getNodeWith(ctx, tx, nodeID)
	missing := errors.Is(getErr, ErrNotFound)
	if getErr != nil && !missing {
		return false, getErr
	}

	if missing || node.Trashed || node.IsDir || node.IsWorkspaceStub {
		if _, delErr := tx.ExecContext(ctx, `DELETE FROM upload_queue WHERE op_id = ?`, opID); delErr != nil {
			return false, fmt.Errorf("delete stale update op %d: %w", opID, delErr)
		}
		if commitErr := tx.Commit(); commitErr != nil {
			return false, fmt.Errorf("commit stale update op %d: %w", opID, commitErr)
		}
		return true, nil
	}

	nowNano := time.Now().UnixNano()
	if node.Generation != opGeneration {
		if resetErr := resetOrDeleteSupersededUploadOpTx(ctx, tx, nodeID, opID, UploadOpUpdate, node.Generation, nowNano); resetErr != nil {
			return false, resetErr
		}
		if commitErr := tx.Commit(); commitErr != nil {
			return false, fmt.Errorf("commit stale generation check for op %d: %w", opID, commitErr)
		}
		return true, nil
	}

	effectiveMTime, needUtimens := resolveUploadCommitMTime(node.MTime, mtimeNano, opMTime)

	if _, err := tx.ExecContext(
		ctx,
		`UPDATE nodes SET
			dirty = 0,
			remote_changed = 0,
			base_revision_id = ?,
			base_md5 = ?,
			remote_revision_id = ?,
			remote_md5 = ?,
			size = ?,
			mtime = ?
		WHERE node_id = ?`,
		revID, md5Hex, revID, md5Hex, size, effectiveMTime, nodeID,
	); err != nil {
		return false, fmt.Errorf("apply update result to node %d: %w", nodeID, err)
	}

	if err := finalizeUploadOutcomeTx(ctx, tx, nodeID, opID, size, uploadedSize, false, needUtimens, effectiveMTime, nowNano); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit ApplyUploadUpdateResult for node %d: %w", nodeID, err)
	}
	return false, nil
}

// ApplyUtimensResult removes completed utimens opID from upload_queue.
func (s *Store) ApplyUtimensResult(ctx context.Context, opID int64) error {
	return s.CompleteUploadOp(ctx, opID)
}

// ReconcileDirtyUploadQueue enqueues "create" or "update" upload_queue rows for
// any active, non-dir, non-stub node marked dirty=1 that currently lacks a pending
// "create"/"update" operation (CR thread 3 startup recovery).
func (s *Store) ReconcileDirtyUploadQueue(ctx context.Context) (int, error) {
	if ctx == nil {
		return 0, errors.New("ReconcileDirtyUploadQueue: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin ReconcileDirtyUploadQueue tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(
		ctx,
		`SELECT n.node_id, COALESCE(n.drive_id, ''), n.generation
		FROM nodes n
		WHERE n.dirty = 1 AND n.trashed = 0 AND n.is_dir = 0 AND n.is_workspace_stub = 0
			AND NOT EXISTS (
				SELECT 1 FROM upload_queue q
				WHERE q.node_id = n.node_id AND q.op_type IN ('create', 'update')
			)
		ORDER BY n.node_id ASC`,
	)
	if err != nil {
		return 0, fmt.Errorf("query dirty nodes missing upload ops: %w", err)
	}

	type pendingRecover struct {
		nodeID  int64
		driveID string
		gen     int64
	}
	var recover []pendingRecover
	for rows.Next() {
		var item pendingRecover
		if scanErr := rows.Scan(&item.nodeID, &item.driveID, &item.gen); scanErr != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("scan dirty recovery row: %w", scanErr)
		}
		recover = append(recover, item)
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		_ = rows.Close()
		return 0, fmt.Errorf("iterate dirty recovery rows: %w", rowsErr)
	}
	if closeErr := rows.Close(); closeErr != nil {
		return 0, fmt.Errorf("close dirty recovery rows: %w", closeErr)
	}

	nowNano := time.Now().UnixNano()
	for _, item := range recover {
		opType := UploadOpCreate
		if item.driveID != "" {
			opType = UploadOpUpdate
		}
		nid := item.nodeID
		if _, insErr := insertUploadOpTx(ctx, tx, UploadOp{
			OpType:       opType,
			NodeID:       &nid,
			OpGeneration: item.gen,
			PayloadJSON:  "{}",
			CreatedAt:    nowNano,
			RetryAfter:   nowNano,
		}); insErr != nil {
			return 0, insErr
		}
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit ReconcileDirtyUploadQueue: %w", err)
	}
	return len(recover), nil
}

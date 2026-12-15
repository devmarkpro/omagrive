package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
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

// RemoteFileMeta carries normalized Google Drive metadata used by Store/BlobStore
// conflict and upload-commit handlers without importing package drive.
type RemoteFileMeta struct {
	ID                   string
	Name                 string
	MimeType             string
	Size                 int64
	ModifiedTimeUnixNano int64
	Trashed              bool
	WebViewLink          string
	MD5Checksum          string
	HeadRevisionID       string
	CanEdit              bool
	CanDownload          bool
	CanTrash             bool
}

func lookupUploadSnapKeyTx(ctx context.Context, tx *sql.Tx, opID int64) ([]uploadSnapKey, error) {
	var opType string
	var gen int64
	err := tx.QueryRowContext(ctx, `SELECT op_type, op_generation FROM upload_queue WHERE op_id = ?`, opID).Scan(&opType, &gen)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("lookup upload snapshot key for op %d: %w", opID, err)
	}
	if opType == UploadOpCreate || opType == UploadOpUpdate {
		return []uploadSnapKey{{opID: opID, gen: gen}}, nil
	}
	return nil, nil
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

	var (
		superseded []uploadSnapKey
		committed  bool
	)
	defer func() {
		if committed {
			s.notifyUploadOpsSuperseded(superseded)
		}
	}()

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
	if !node.Dirty {
		cleanRows, qErr := tx.QueryContext(
			ctx,
			`SELECT op_id, op_generation, payload_json FROM upload_queue WHERE node_id = ? AND op_type IN ('create', 'update')`,
			nodeID,
		)
		if qErr != nil {
			return 0, fmt.Errorf("query stale content ops for clean node %d: %w", nodeID, qErr)
		}
		var conflictIDs []string
		for cleanRows.Next() {
			var (
				curOpID    int64
				curGen     int64
				curPayload string
			)
			if scanErr := cleanRows.Scan(&curOpID, &curGen, &curPayload); scanErr != nil {
				_ = cleanRows.Close()
				return 0, fmt.Errorf("scan stale content op for clean node %d: %w", nodeID, scanErr)
			}
			superseded = append(superseded, uploadSnapKey{opID: curOpID, gen: curGen})
			if cid := extractConflictCreatedID(curPayload); cid != "" {
				conflictIDs = append(conflictIDs, cid)
			}
		}
		if rErr := cleanRows.Err(); rErr != nil {
			_ = cleanRows.Close()
			return 0, fmt.Errorf("iterate stale content ops for clean node %d: %w", nodeID, rErr)
		}
		if cErr := cleanRows.Close(); cErr != nil {
			return 0, fmt.Errorf("close stale content ops for clean node %d: %w", nodeID, cErr)
		}
		if len(superseded) > 0 || len(conflictIDs) > 0 {
			if _, delErr := tx.ExecContext(
				ctx,
				`DELETE FROM upload_queue WHERE node_id = ? AND op_type IN ('create', 'update')`,
				nodeID,
			); delErr != nil {
				return 0, fmt.Errorf("delete stale content ops for clean node %d: %w", nodeID, delErr)
			}
			nowNano := time.Now().UnixNano()
			for _, cid := range conflictIDs {
				if trashErr := enqueueDetachedTrashTx(ctx, tx, cid, nowNano); trashErr != nil {
					return 0, trashErr
				}
			}
			if comErr := tx.Commit(); comErr != nil {
				return 0, fmt.Errorf("commit clean-node content op prune for node %d: %w", nodeID, comErr)
			}
			committed = true
		}
		return 0, fmt.Errorf("%w: node_id %d", ErrNotDirty, nodeID)
	}

	if (node.DriveID == nil || *node.DriveID == "") && !node.IsDir && IsIgnoredEditorTempName(node.LocalName) {
		nowNano := time.Now().UnixNano()
		keys, deletedCount, _, cancelErr := cancelNodeOpsTx(ctx, tx, nodeID, nowNano, UploadOpCreate, UploadOpUpdate)
		if cancelErr != nil {
			return 0, cancelErr
		}
		if len(keys) > 0 || deletedCount > 0 {
			superseded = append(superseded, keys...)
			if comErr := tx.Commit(); comErr != nil {
				return 0, fmt.Errorf("commit ignored-temp prune for node %d: %w", nodeID, comErr)
			}
			committed = true
		}
		return 0, fmt.Errorf("%w: %q", ErrIgnoredTemp, node.LocalName)
	}

	opType := UploadOpCreate
	if node.DriveID != nil && *node.DriveID != "" {
		opType = UploadOpUpdate
	}

	rows, err := tx.QueryContext(
		ctx,
		`SELECT op_id, op_type, resumable_uri, op_generation, payload_json
		FROM upload_queue
		WHERE node_id = ? AND op_type IN ('create', 'update', 'utimens')
		ORDER BY op_id DESC`,
		nodeID,
	)
	if err != nil {
		return 0, fmt.Errorf("query existing upload ops for node %d: %w", nodeID, err)
	}
	preservedURI := ""
	preservedPayload := "{}"
	var supersededConflictIDs []string
	for rows.Next() {
		var (
			curOpID    int64
			curType    string
			curURI     string
			curGen     int64
			curPayload string
		)
		if scanErr := rows.Scan(&curOpID, &curType, &curURI, &curGen, &curPayload); scanErr != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("scan existing upload op for node %d: %w", nodeID, scanErr)
		}
		if curType == UploadOpCreate || curType == UploadOpUpdate {
			superseded = append(superseded, uploadSnapKey{opID: curOpID, gen: curGen})
		}
		if curType == opType && curGen == node.Generation {
			if preservedURI == "" && curURI != "" {
				preservedURI = curURI
			}
			if preservedPayload == "{}" && strings.TrimSpace(curPayload) != "" && strings.TrimSpace(curPayload) != "{}" {
				preservedPayload = curPayload
			}
		} else if curType == UploadOpUpdate {
			if cid := extractConflictCreatedID(curPayload); cid != "" {
				supersededConflictIDs = append(supersededConflictIDs, cid)
			}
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
	for _, cid := range supersededConflictIDs {
		if trashErr := enqueueDetachedTrashTx(ctx, tx, cid, nowNano); trashErr != nil {
			return 0, trashErr
		}
	}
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
		PayloadJSON:  preservedPayload,
		CreatedAt:    nowNano,
		RetryAfter:   retryAfter,
	})
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit EnqueueOrCoalesceContentUpload for node %d: %w", nodeID, err)
	}
	committed = true
	return id, nil
}

// ListReadyUploadOps returns ready upload_queue entries (retry_after <= nowNano)
// ordered by op_id ASC while skipping any "create" or "move" op whose non-root
// active parent folder still lacks a Drive ID (enforcing parent-before-child ordering).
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
				q.op_type IN ('create', 'move')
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
			AND NOT (
				q.op_type IN ('rename', 'move')
				AND q.node_id IS NOT NULL
				AND EXISTS (
					SELECT 1
					FROM upload_queue q2
					WHERE q2.node_id = q.node_id
						AND q2.op_type IN ('rename', 'move')
						AND q2.op_id < q.op_id
						AND q2.retry_after < ?
				)
			)
		ORDER BY q.op_id ASC
		LIMIT ?`,
		scanUploadOp,
		nowNano, terminalRetryThreshold, limit,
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
// upload_queue entries (excluding child creates/moves waiting on an uncreated
// parent and newer rename/move ops blocked behind an earlier non-terminal rename/move).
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
		WHERE (
			q.op_type NOT IN ('create', 'move')
			OR p.node_id IS NULL
			OR p.node_id <= 1
			OR p.trashed != 0
			OR COALESCE(p.drive_id, '') != ''
		)
		AND NOT (
			q.op_type IN ('rename', 'move')
			AND q.node_id IS NOT NULL
			AND EXISTS (
				SELECT 1
				FROM upload_queue q2
				WHERE q2.node_id = q.node_id
					AND q2.op_type IN ('rename', 'move')
					AND q2.op_id < q.op_id
					AND q2.retry_after < ?
			)
		)`,
		terminalRetryThreshold,
	).Scan(&nextAt); err != nil {
		return 0, false, fmt.Errorf("query next upload retry_after: %w", err)
	}
	if !nextAt.Valid {
		return 0, false, nil
	}
	return nextAt.Int64, true, nil
}

const terminalRetryThreshold = math.MaxInt64 / 2

func (s *Store) hasDirOverwriteTrashBlocker(ctx context.Context, beforeOpID int64) (bool, error) {
	rows, err := s.writer.QueryContext(
		ctx,
		`SELECT op_id, payload_json
		FROM upload_queue
		WHERE op_id != ?
			AND op_type = 'trash'
			AND retry_after < ?`,
		beforeOpID, terminalRetryThreshold,
	)
	if err != nil {
		return false, fmt.Errorf("check trash blockers for dir overwrite %d: %w", beforeOpID, err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var (
			opID int64
			raw  string
		)
		if scanErr := rows.Scan(&opID, &raw); scanErr != nil {
			return false, fmt.Errorf("scan trash blocker for dir overwrite %d: %w", beforeOpID, scanErr)
		}
		if opID < beforeOpID {
			return true, nil
		}
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" || trimmed == "{}" {
			return true, nil
		}
		var payload dirOverwriteTrashPayload
		if jErr := json.Unmarshal([]byte(trimmed), &payload); jErr != nil || !payload.CheckEmpty {
			return true, nil
		}
	}
	if rErr := rows.Err(); rErr != nil {
		return false, fmt.Errorf("iterate trash blockers for dir overwrite %d: %w", beforeOpID, rErr)
	}
	return false, nil
}

// HasEarlierDirOverwriteBlockers reports whether a guarded directory-overwrite
// CheckEmpty trash op (beforeOpID) must wait on an earlier non-terminal op for
// the overwriting dir, a non-CheckEmpty (or earlier) non-terminal trash op, or a
// non-terminal move op relocating a child out of dstNodeID/dstDriveID.
func (s *Store) HasEarlierDirOverwriteBlockers(ctx context.Context, replacedByNodeID, dstNodeID int64, dstDriveID string, beforeOpID int64) (bool, error) {
	if ctx == nil {
		return false, errors.New("HasEarlierDirOverwriteBlockers: context must not be nil")
	}
	if beforeOpID <= 0 {
		return false, nil
	}
	if replacedByNodeID > RootNodeID {
		var hasSrcOp bool
		if err := s.writer.QueryRowContext(
			ctx,
			`SELECT EXISTS(
				SELECT 1
				FROM upload_queue
				WHERE node_id = ?
					AND op_id < ?
					AND op_type IN ('create', 'rename', 'move')
					AND retry_after < ?
			)`,
			replacedByNodeID, beforeOpID, terminalRetryThreshold,
		).Scan(&hasSrcOp); err != nil {
			return false, fmt.Errorf("check earlier ops for replacing dir %d before %d: %w", replacedByNodeID, beforeOpID, err)
		}
		if hasSrcOp {
			return true, nil
		}
	}
	hasTrashBlocker, err := s.hasDirOverwriteTrashBlocker(ctx, beforeOpID)
	if err != nil {
		return false, err
	}
	if hasTrashBlocker {
		return true, nil
	}
	if dstNodeID <= RootNodeID && dstDriveID == "" {
		return false, nil
	}
	rows, err := s.writer.QueryContext(
		ctx,
		`SELECT payload_json
		FROM upload_queue
		WHERE op_id != ?
			AND op_type = 'move'
			AND retry_after < ?`,
		beforeOpID, terminalRetryThreshold,
	)
	if err != nil {
		return false, fmt.Errorf("check earlier move ops from dir %d before %d: %w", dstNodeID, beforeOpID, err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var raw string
		if sErr := rows.Scan(&raw); sErr != nil {
			return false, fmt.Errorf("scan earlier move payload before %d: %w", beforeOpID, sErr)
		}
		if strings.TrimSpace(raw) == "" || strings.TrimSpace(raw) == "{}" {
			continue
		}
		var payload metadataMovePayload
		if jErr := json.Unmarshal([]byte(raw), &payload); jErr != nil {
			continue
		}
		if dstNodeID > RootNodeID && payload.OldParentNodeID != nil && *payload.OldParentNodeID == dstNodeID {
			return true, nil
		}
		if dstDriveID != "" && slices.Contains(payload.RemoveParents, dstDriveID) {
			return true, nil
		}
	}
	if rErr := rows.Err(); rErr != nil {
		return false, fmt.Errorf("iterate earlier move ops before %d: %w", beforeOpID, rErr)
	}
	return false, nil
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

// BeginInFlightUploadOp marks opID as currently executing in Uploader and
// returns a release hook that clears the mark.
func (s *Store) BeginInFlightUploadOp(opID int64) func() {
	if s == nil || opID <= 0 {
		return func() {}
	}
	s.inFlightUploadOpID.Store(opID)
	return func() {
		s.inFlightUploadOpID.CompareAndSwap(opID, 0)
	}
}

// LoadUploadOpWithNode atomically loads opID and its associated node (when
// node_id is non-nil) inside one serialized writer transaction so Uploader
// never mixes an older op row with a newer node snapshot across Outcome B.
func (s *Store) LoadUploadOpWithNode(ctx context.Context, opID int64) (op UploadOp, node Node, opExists, nodeExists bool, err error) {
	if ctx == nil {
		return UploadOp{}, Node{}, false, false, errors.New("LoadUploadOpWithNode: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return UploadOp{}, Node{}, false, false, err
	}
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return UploadOp{}, Node{}, false, false, fmt.Errorf("begin LoadUploadOpWithNode tx for op %d: %w", opID, err)
	}
	defer func() { _ = tx.Rollback() }()

	op, err = scanUploadOp(tx.QueryRowContext(
		ctx,
		`SELECT
			op_id, op_type, node_id, target_drive_id, resumable_uri,
			op_generation, payload_json, created_at, retry_after, attempts, last_error
		FROM upload_queue
		WHERE op_id = ?`,
		opID,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return UploadOp{}, Node{}, false, false, nil
	}
	if err != nil {
		return UploadOp{}, Node{}, false, false, fmt.Errorf("load upload op %d: %w", opID, err)
	}
	if op.NodeID == nil {
		return op, Node{}, true, false, nil
	}
	node, err = getNodeWith(ctx, tx, *op.NodeID)
	if errors.Is(err, ErrNotFound) {
		return op, Node{}, true, false, nil
	}
	if err != nil {
		return UploadOp{}, Node{}, false, false, fmt.Errorf("load node %d for op %d: %w", *op.NodeID, opID, err)
	}
	return op, node, true, true, nil
}

// RefreshDirCreateOpGeneration updates an existing directory create op to
// newGen and clears stale payload/retry metadata prior to CreateFolder.
func (s *Store) RefreshDirCreateOpGeneration(ctx context.Context, nodeID, opID, newGen int64) error {
	if ctx == nil {
		return fmt.Errorf("refresh dir create op %d: context must not be nil", opID)
	}
	res, err := s.writer.ExecContext(
		ctx,
		`UPDATE upload_queue
		SET op_generation = ?, payload_json = '{}', attempts = 0, last_error = ''
		WHERE op_id = ? AND node_id = ? AND op_type = 'create'`,
		newGen, opID, nodeID,
	)
	if err != nil {
		return fmt.Errorf("refresh dir create op %d for node %d: %w", opID, nodeID, err)
	}
	rows, raErr := res.RowsAffected()
	if raErr != nil {
		return fmt.Errorf("rows affected refreshing dir create op %d: %w", opID, raErr)
	}
	if rows == 0 {
		return fmt.Errorf("%w: upload op %d", ErrUploadOpNotFound, opID)
	}
	return nil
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
		return fmt.Errorf("%w: upload op %d", ErrUploadOpNotFound, opID)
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
		return fmt.Errorf("%w: upload op %d", ErrUploadOpNotFound, opID)
	}
	return nil
}

// DeferUploadOp updates retry_after on opID without incrementing attempts or
// setting last_error, used when a dependency-blocked op waits for earlier queue work.
func (s *Store) DeferUploadOp(ctx context.Context, opID, nextRetryNano int64) error {
	if ctx == nil {
		return errors.New("DeferUploadOp: context must not be nil")
	}
	res, err := s.writer.ExecContext(
		ctx,
		`UPDATE upload_queue
		SET retry_after = ?, last_error = ''
		WHERE op_id = ?`,
		nextRetryNano, opID,
	)
	if err != nil {
		return fmt.Errorf("defer upload op %d: %w", opID, err)
	}
	rows, raErr := res.RowsAffected()
	if raErr != nil {
		return fmt.Errorf("rows affected deferring upload op %d: %w", opID, raErr)
	}
	if rows == 0 {
		return fmt.Errorf("%w: upload op %d", ErrUploadOpNotFound, opID)
	}
	return nil
}

// CompleteUploadOp removes opID from upload_queue and retires any associated snapshot.
func (s *Store) CompleteUploadOp(ctx context.Context, opID int64) error {
	if ctx == nil {
		return errors.New("CompleteUploadOp: context must not be nil")
	}
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin CompleteUploadOp tx for op %d: %w", opID, err)
	}
	defer func() { _ = tx.Rollback() }()

	superseded, err := lookupUploadSnapKeyTx(ctx, tx, opID)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM upload_queue WHERE op_id = ?`, opID); err != nil {
		return fmt.Errorf("complete upload op %d: %w", opID, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit complete upload op %d: %w", opID, err)
	}
	s.notifyUploadOpsSuperseded(superseded)
	return nil
}

func extractConflictCreatedID(payloadJSON string) string {
	trimmed := strings.TrimSpace(payloadJSON)
	if trimmed == "" || trimmed == "{}" {
		return ""
	}
	var p struct {
		ConflictCreatedID string `json:"conflict_created_id"`
	}
	if err := json.Unmarshal([]byte(trimmed), &p); err != nil {
		return ""
	}
	return strings.TrimSpace(p.ConflictCreatedID)
}

func scanCancelOpsRowsTx(rows *sql.Rows, opDesc string) (keys []uploadSnapKey, conflictIDs []string, err error) {
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var (
			opID       int64
			opType     string
			opGen      int64
			payloadRaw string
		)
		if scanErr := rows.Scan(&opID, &opType, &opGen, &payloadRaw); scanErr != nil {
			return nil, nil, fmt.Errorf("scan %s: %w", opDesc, scanErr)
		}
		if opType == UploadOpCreate || opType == UploadOpUpdate {
			keys = append(keys, uploadSnapKey{opID: opID, gen: opGen})
		}
		if opType == UploadOpUpdate {
			if cid := extractConflictCreatedID(payloadRaw); cid != "" {
				conflictIDs = append(conflictIDs, cid)
			}
		}
	}
	if rErr := rows.Err(); rErr != nil {
		return nil, nil, fmt.Errorf("iterate %s: %w", opDesc, rErr)
	}
	return keys, conflictIDs, nil
}

func cancelNodeOpsTx(ctx context.Context, tx *sql.Tx, nodeID, nowNano int64, opTypes ...string) (superseded []uploadSnapKey, totalDeleted int64, queuedTrash bool, err error) {
	var conflictIDs []string
	if len(opTypes) == 0 {
		rows, qErr := tx.QueryContext(
			ctx,
			`SELECT op_id, op_type, op_generation, payload_json FROM upload_queue WHERE node_id = ?`,
			nodeID,
		)
		if qErr != nil {
			return nil, 0, false, fmt.Errorf("query cancel upload ops for node %d: %w", nodeID, qErr)
		}
		keys, cids, sErr := scanCancelOpsRowsTx(rows, fmt.Sprintf("cancel upload ops for node %d", nodeID))
		if sErr != nil {
			return nil, 0, false, sErr
		}
		superseded = append(superseded, keys...)
		conflictIDs = append(conflictIDs, cids...)

		res, delErr := tx.ExecContext(ctx, `DELETE FROM upload_queue WHERE node_id = ?`, nodeID)
		if delErr != nil {
			return nil, 0, false, fmt.Errorf("cancel upload ops for node %d: %w", nodeID, delErr)
		}
		if ra, raErr := res.RowsAffected(); raErr == nil {
			totalDeleted = ra
		}
	} else {
		for _, opType := range opTypes {
			rows, qErr := tx.QueryContext(
				ctx,
				`SELECT op_id, op_type, op_generation, payload_json FROM upload_queue WHERE node_id = ? AND op_type = ?`,
				nodeID, opType,
			)
			if qErr != nil {
				return nil, 0, false, fmt.Errorf("query cancel %s upload ops for node %d: %w", opType, nodeID, qErr)
			}
			keys, cids, sErr := scanCancelOpsRowsTx(rows, fmt.Sprintf("cancel %s upload ops for node %d", opType, nodeID))
			if sErr != nil {
				return nil, 0, false, sErr
			}
			superseded = append(superseded, keys...)
			conflictIDs = append(conflictIDs, cids...)

			res, delErr := tx.ExecContext(
				ctx,
				`DELETE FROM upload_queue WHERE node_id = ? AND op_type = ?`,
				nodeID, opType,
			)
			if delErr != nil {
				return nil, 0, false, fmt.Errorf("cancel %s upload ops for node %d: %w", opType, nodeID, delErr)
			}
			if ra, raErr := res.RowsAffected(); raErr == nil {
				totalDeleted += ra
			}
		}
	}
	for _, cid := range conflictIDs {
		if tErr := enqueueDetachedTrashTx(ctx, tx, cid, nowNano); tErr != nil {
			return nil, 0, false, tErr
		}
		queuedTrash = true
	}
	return superseded, totalDeleted, queuedTrash, nil
}

func cancelNonTrashOpsTx(ctx context.Context, tx *sql.Tx, nodeID, nowNano int64) ([]uploadSnapKey, bool, error) {
	keys, _, queuedTrash, err := cancelNodeOpsTx(ctx, tx, nodeID, nowNano, UploadOpCreate, UploadOpUpdate, UploadOpRename, UploadOpMove, UploadOpUtimens)
	return keys, queuedTrash, err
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

	superseded, totalDeleted, _, err := cancelNodeOpsTx(ctx, tx, nodeID, time.Now().UnixNano(), opTypes...)
	if err != nil {
		return 0, err
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit CancelPendingUploadOpsForNode: %w", err)
	}
	s.notifyUploadOpsSuperseded(superseded)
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

func resetOrDeleteSupersededUploadOpTx(ctx context.Context, tx *sql.Tx, nodeID, opID int64, opType string, newGen, nowNano int64) ([]uploadSnapKey, error) {
	oldKeys, err := lookupUploadSnapKeyTx(ctx, tx, opID)
	if err != nil {
		return nil, err
	}
	var hasNewer int
	if err := tx.QueryRowContext(
		ctx,
		`SELECT CASE WHEN EXISTS(
			SELECT 1 FROM upload_queue
			WHERE node_id = ? AND op_id != ? AND op_type IN ('create', 'update')
		) THEN 1 ELSE 0 END`,
		nodeID, opID,
	).Scan(&hasNewer); err != nil {
		return nil, fmt.Errorf("check newer upload op for node %d: %w", nodeID, err)
	}
	if hasNewer != 0 {
		if _, delErr := tx.ExecContext(ctx, `DELETE FROM upload_queue WHERE op_id = ?`, opID); delErr != nil {
			return nil, fmt.Errorf("delete superseded %s op %d: %w", opType, opID, delErr)
		}
		return oldKeys, nil
	}
	res, updErr := tx.ExecContext(
		ctx,
		`UPDATE upload_queue
		SET resumable_uri = '', payload_json = '{}', op_generation = ?, attempts = 0, last_error = '', retry_after = ?
		WHERE op_id = ?`,
		newGen, nowNano, opID,
	)
	if updErr != nil {
		return nil, fmt.Errorf("reset stale %s op %d: %w", opType, opID, updErr)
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
			return nil, insErr
		}
	}
	var retired []uploadSnapKey
	for _, k := range oldKeys {
		if k.gen != newGen {
			retired = append(retired, k)
		}
	}
	return retired, nil
}

func resolveUploadCommitMTime(currentNodeMTime, metaMTimeNano, opMTime int64) (effectiveMTime int64, needUtimens bool) {
	if currentNodeMTime != opMTime {
		return currentNodeMTime, true
	}
	if metaMTimeNano != 0 {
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
func (s *Store) withUploadCommitTx(
	ctx context.Context,
	nodeID int64,
	opName string,
	resolveUndo bool,
	fn func(tx *sql.Tx) (staleOrSuperseded bool, retiredSnaps []uploadSnapKey, err error),
) (bool, error) {
	if ctx == nil {
		return false, fmt.Errorf("%s: context must not be nil", opName)
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}

	var (
		retiredSnaps []uploadSnapKey
		committed    bool
	)
	defer func() {
		if committed {
			s.notifyUploadOpsSuperseded(retiredSnaps)
		}
	}()

	lockFn, resolveFn := s.getBlobCommitHooks()
	if nodeID >= RootNodeID {
		var unlock func()
		if lockFn != nil {
			unlock = lockFn(nodeID)
		} else {
			unlock = s.LockNode(nodeID)
		}
		defer unlock()
	}

	if err := s.pinGate.acquireExclusive(ctx); err != nil {
		return false, err
	}
	defer s.pinGate.releaseExclusive()

	if resolveUndo && resolveFn != nil && nodeID >= RootNodeID {
		if err := resolveFn(ctx, nodeID); err != nil {
			return false, err
		}
	}

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin %s tx: %w", opName, err)
	}
	defer func() { _ = tx.Rollback() }()

	res, retired, err := fn(tx)
	if err != nil {
		return false, err
	}
	retiredSnaps = retired
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit %s: %w", opName, err)
	}
	committed = true
	return res, nil
}

func (s *Store) ApplyUploadCreateResult(
	ctx context.Context,
	nodeID, opID, opGeneration int64,
	createdDriveID, revID, md5Hex, webViewLink string,
	size, mtimeNano, uploadedSize, opMTime int64,
	isDir bool,
) (superseded bool, err error) {
	return s.withUploadCommitTx(ctx, nodeID, "ApplyUploadCreateResult", !isDir, func(tx *sql.Tx) (bool, []uploadSnapKey, error) {
		node, getErr := getNodeWith(ctx, tx, nodeID)
		missing := errors.Is(getErr, ErrNotFound)
		if getErr != nil && !missing {
			return false, nil, getErr
		}

		nowNano := time.Now().UnixNano()
		alreadyAssigned := !missing && node.DriveID != nil && *node.DriveID != ""
		ignoredTemp := !missing && !node.IsDir && IsIgnoredEditorTempName(node.LocalName)
		if missing || node.Trashed || alreadyAssigned || ignoredTemp {
			keys, kErr := lookupUploadSnapKeyTx(ctx, tx, opID)
			if kErr != nil {
				return false, nil, kErr
			}
			if _, delErr := tx.ExecContext(ctx, `DELETE FROM upload_queue WHERE op_id = ?`, opID); delErr != nil {
				return false, nil, fmt.Errorf("delete superseded create op %d: %w", opID, delErr)
			}
			if trashErr := enqueueDetachedTrashTx(ctx, tx, createdDriveID, nowNano); trashErr != nil {
				return false, nil, trashErr
			}
			return true, keys, nil
		}

		if node.Generation != opGeneration {
			if trashErr := enqueueDetachedTrashTx(ctx, tx, createdDriveID, nowNano); trashErr != nil {
				return false, nil, trashErr
			}
			keys, resetErr := resetOrDeleteSupersededUploadOpTx(ctx, tx, nodeID, opID, UploadOpCreate, node.Generation, nowNano)
			if resetErr != nil {
				return false, nil, resetErr
			}
			return true, keys, nil
		}

		if createdDriveID == "" {
			return false, nil, errors.New("ApplyUploadCreateResult requires non-empty createdDriveID")
		}

		effectiveMTime, needUtimens := resolveUploadCommitMTime(node.MTime, mtimeNano, opMTime)
		effectiveSize := size
		if isDir {
			effectiveSize = 0
		}

		keys, kErr := lookupUploadSnapKeyTx(ctx, tx, opID)
		if kErr != nil {
			return false, nil, kErr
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
			return false, nil, fmt.Errorf("apply create result to node %d: %w", nodeID, err)
		}

		if err := finalizeUploadOutcomeTx(ctx, tx, nodeID, opID, effectiveSize, uploadedSize, isDir, needUtimens, effectiveMTime, nowNano); err != nil {
			return false, nil, err
		}
		return false, keys, nil
	})
}

// ApplyUploadUpdateResult atomically commits a completed "update" upload under
// pinGate.acquireExclusive. If nodeID is missing/trashed, it deletes the stale op.
// If node.Generation != opGeneration and uploadedDriveID matches node.DriveID, it
// advances base/remote revision and MD5 (and clears remote_changed) so the newer
// local generation uploads cleanly against the committed revision without false
// conflict forks, while preserving dirty=1, size, mtime, generation, and local blob.
func (s *Store) ApplyUploadUpdateResult(
	ctx context.Context,
	nodeID, opID, opGeneration int64,
	uploadedDriveID, revID, md5Hex string,
	size, mtimeNano, uploadedSize, opMTime int64,
) (stale bool, err error) {
	return s.withUploadCommitTx(ctx, nodeID, "ApplyUploadUpdateResult", true, func(tx *sql.Tx) (bool, []uploadSnapKey, error) {
		node, getErr := getNodeWith(ctx, tx, nodeID)
		missing := errors.Is(getErr, ErrNotFound)
		if getErr != nil && !missing {
			return false, nil, getErr
		}

		if missing || node.Trashed || node.IsDir || node.IsWorkspaceStub || node.DriveID == nil || *node.DriveID == "" || (uploadedDriveID != "" && *node.DriveID != uploadedDriveID) {
			keys, kErr := lookupUploadSnapKeyTx(ctx, tx, opID)
			if kErr != nil {
				return false, nil, kErr
			}
			if _, delErr := tx.ExecContext(ctx, `DELETE FROM upload_queue WHERE op_id = ?`, opID); delErr != nil {
				return false, nil, fmt.Errorf("delete stale update op %d: %w", opID, delErr)
			}
			return true, keys, nil
		}

		nowNano := time.Now().UnixNano()
		if node.Generation != opGeneration {
			if uploadedDriveID != "" && node.DriveID != nil && *node.DriveID == uploadedDriveID {
				if _, updErr := tx.ExecContext(
					ctx,
					`UPDATE nodes SET
						base_revision_id = CASE WHEN ? != '' THEN ? ELSE base_revision_id END,
						base_md5 = CASE WHEN ? != '' THEN ? ELSE base_md5 END,
						remote_revision_id = CASE WHEN ? != '' THEN ? ELSE remote_revision_id END,
						remote_md5 = CASE WHEN ? != '' THEN ? ELSE remote_md5 END,
						remote_changed = 0
					WHERE node_id = ?`,
					revID, revID,
					md5Hex, md5Hex,
					revID, revID,
					md5Hex, md5Hex,
					nodeID,
				); updErr != nil {
					return false, nil, fmt.Errorf("advance base lineage on superseded update node %d: %w", nodeID, updErr)
				}
			}
			keys, resetErr := resetOrDeleteSupersededUploadOpTx(ctx, tx, nodeID, opID, UploadOpUpdate, node.Generation, nowNano)
			if resetErr != nil {
				return false, nil, resetErr
			}
			return true, keys, nil
		}

		effectiveMTime, needUtimens := resolveUploadCommitMTime(node.MTime, mtimeNano, opMTime)

		keys, kErr := lookupUploadSnapKeyTx(ctx, tx, opID)
		if kErr != nil {
			return false, nil, kErr
		}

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
			return false, nil, fmt.Errorf("apply update result to node %d: %w", nodeID, err)
		}

		if err := finalizeUploadOutcomeTx(ctx, tx, nodeID, opID, size, uploadedSize, false, needUtimens, effectiveMTime, nowNano); err != nil {
			return false, nil, err
		}
		return false, keys, nil
	})
}

// ApplyUtimensResult removes completed utimens opID from upload_queue.
func (s *Store) ApplyUtimensResult(ctx context.Context, opID int64) error {
	return s.CompleteUploadOp(ctx, opID)
}

// ReconcileDirtyUploadQueue enqueues "create" or "update" upload_queue rows for
// any active, non-dir, non-stub node marked dirty=1 that currently lacks a pending
// "create"/"update" operation (CR thread 3 startup recovery), excluding local-only
// transient editor temp filenames.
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
		`SELECT n.node_id, COALESCE(n.drive_id, ''), n.local_name, n.generation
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
		nodeID    int64
		driveID   string
		localName string
		gen       int64
	}
	var recover []pendingRecover
	for rows.Next() {
		var item pendingRecover
		if scanErr := rows.Scan(&item.nodeID, &item.driveID, &item.localName, &item.gen); scanErr != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("scan dirty recovery row: %w", scanErr)
		}
		if item.driveID == "" && IsIgnoredEditorTempName(item.localName) {
			continue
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

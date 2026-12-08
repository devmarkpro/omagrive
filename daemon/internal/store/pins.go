package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

var (
	// ErrPinnedByAncestor indicates an operation was refused because an active ancestor folder is directly pinned.
	ErrPinnedByAncestor = errors.New("store: item is pinned by an ancestor folder")
	// ErrUnsyncedChanges indicates an operation was refused because local unsynced changes exist.
	ErrUnsyncedChanges = errors.New("store: unsynced local changes exist")
)

// PinnedByAncestorError describes a refusal caused by an active directly pinned ancestor folder.
type PinnedByAncestorError struct {
	NodeID       int64
	AncestorID   int64
	AncestorName string
}

func (e *PinnedByAncestorError) Error() string {
	if e == nil {
		return ErrPinnedByAncestor.Error()
	}
	if e.AncestorName != "" {
		return fmt.Sprintf("item (node_id %d) inherits pin from pinned ancestor folder %q (node_id %d)", e.NodeID, e.AncestorName, e.AncestorID)
	}
	return fmt.Sprintf("item (node_id %d) inherits pin from pinned ancestor folder (node_id %d)", e.NodeID, e.AncestorID)
}

func (e *PinnedByAncestorError) Unwrap() error {
	return ErrPinnedByAncestor
}

// UnpinDescendant classifies an active non-directory, non-stub descendant of an unpinned folder.
type UnpinDescendant struct {
	NodeID         int64
	DirtyOrPending bool
	StillPinned    bool
	HasChunks      bool
}

// SubtreePinSummary summarizes active file and pinned subfolder counts in a directory subtree.
type SubtreePinSummary struct {
	NonStubFiles            int
	PinnedNonStubFiles      int
	UnpinnedFiles           int
	PinnedSubdirs           int
	DirectPinnedDescendants int
}

func (s *Store) withPinGateTx(ctx context.Context, op string, fn func(*sql.Tx) error) error {
	if ctx == nil {
		return fmt.Errorf("%s: context must not be nil", op)
	}
	if err := s.pinGate.acquireExclusive(ctx); err != nil {
		return err
	}
	defer s.pinGate.releaseExclusive()

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin %s tx: %w", op, err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit %s: %w", op, err)
	}
	return nil
}

// SetDirectPin sets or clears direct_pin on nodeID without materializing pins
// onto descendants.
func (s *Store) SetDirectPin(ctx context.Context, nodeID int64, pinned bool) error {
	if nodeID < RootNodeID {
		return fmt.Errorf("invalid node_id %d", nodeID)
	}

	return s.withPinGateTx(ctx, "SetDirectPin", func(tx *sql.Tx) error {
		var trashed int
		if err := tx.QueryRowContext(ctx, `SELECT trashed FROM nodes WHERE node_id = ?`, nodeID).Scan(&trashed); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("%w: node_id %d: %w", ErrNotFound, nodeID, sql.ErrNoRows)
			}
			return fmt.Errorf("query node %d: %w", nodeID, err)
		}
		if pinned && trashed != 0 {
			return fmt.Errorf("cannot pin trashed node %d", nodeID)
		}

		if _, err := tx.ExecContext(ctx, `UPDATE nodes SET direct_pin = ? WHERE node_id = ?`, boolToInt(pinned), nodeID); err != nil {
			return fmt.Errorf("update direct_pin on %d: %w", nodeID, err)
		}
		return nil
	})
}

// HasPinnedAncestor reports whether any active ancestor folder of nodeID has
// direct_pin = 1, evaluated atomically with the node's active status in a
// single SQLite read snapshot.
func (s *Store) HasPinnedAncestor(ctx context.Context, nodeID int64) (bool, error) {
	_, inherited, err := s.IsEffectivelyPinned(ctx, nodeID)
	return inherited, err
}

// IsEffectivelyPinned returns whether nodeID is directly pinned and/or inherits
// a pin from an active ancestor folder, read atomically from a single SQLite
// snapshot (INV-DATA-02).
func (s *Store) IsEffectivelyPinned(ctx context.Context, nodeID int64) (direct bool, inherited bool, err error) {
	if ctx == nil {
		return false, false, errors.New("query effective pin state: context must not be nil")
	}
	if nodeID < RootNodeID {
		return false, false, fmt.Errorf("invalid node_id %d", nodeID)
	}

	var (
		trashed   int
		directPin int
		hasAnc    bool
	)
	err = s.reader.QueryRowContext(
		ctx,
		`WITH RECURSIVE ancestors(node_id, parent_id, direct_pin) AS (
			SELECT p.node_id, p.parent_id, p.direct_pin
			FROM nodes n
			JOIN nodes p ON p.node_id = n.parent_id
			WHERE n.node_id = ? AND n.trashed = 0 AND p.trashed = 0
			UNION
			SELECT p.node_id, p.parent_id, p.direct_pin
			FROM ancestors a
			JOIN nodes p ON p.node_id = a.parent_id
			WHERE p.trashed = 0
		)
		SELECT
			n.trashed,
			n.direct_pin,
			EXISTS(SELECT 1 FROM ancestors WHERE direct_pin = 1)
		FROM nodes n
		WHERE n.node_id = ?`,
		nodeID, nodeID,
	).Scan(&trashed, &directPin, &hasAnc)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, false, fmt.Errorf("%w: node_id %d: %w", ErrNotFound, nodeID, sql.ErrNoRows)
		}
		return false, false, fmt.Errorf("query effective pin state for %d: %w", nodeID, err)
	}
	if trashed != 0 {
		return false, false, nil
	}
	return directPin != 0, hasAnc, nil
}

const (
	pinnedSubtreeBody = `pinned_subtree(node_id) AS (
			SELECT node_id
			FROM nodes
			WHERE direct_pin = 1 AND trashed = 0
			UNION
			SELECT c.node_id
			FROM pinned_subtree p
			JOIN nodes c ON c.parent_id = p.node_id
			WHERE c.trashed = 0
		)`

	pinnedSubtreeCTE = `WITH RECURSIVE ` + pinnedSubtreeBody

	subtreeCTEBody = `subtree(node_id) AS (
			SELECT node_id
			FROM nodes
			WHERE node_id = ? AND trashed = 0
			UNION
			SELECT c.node_id
			FROM subtree s
			JOIN nodes c ON c.parent_id = s.node_id
			WHERE c.trashed = 0
		)`

	cleanUnpinnedFileFilter = `n.trashed = 0
		AND n.dirty = 0
		AND n.is_dir = 0
		AND n.is_workspace_stub = 0
		AND n.node_id NOT IN (SELECT node_id FROM pinned_subtree)`

	evictableCleanUnpinnedFileFilter = cleanUnpinnedFileFilter + `
		AND NOT EXISTS(SELECT 1 FROM upload_queue q WHERE q.node_id = n.node_id AND q.op_type != 'trash')`

	findNearestPinnedAncestorSQL = `WITH RECURSIVE ancestors(node_id, parent_id, direct_pin, depth, path) AS (
			SELECT
				p.node_id,
				p.parent_id,
				p.direct_pin,
				1 AS depth,
				',' || CAST(n.node_id AS TEXT) || ',' || CAST(p.node_id AS TEXT) || ',' AS path
			FROM nodes n
			JOIN nodes p ON p.node_id = n.parent_id
			WHERE n.node_id = ?
				AND n.trashed = 0
				AND p.trashed = 0
				AND p.node_id != n.node_id
			UNION ALL
			SELECT
				p.node_id,
				p.parent_id,
				p.direct_pin,
				a.depth + 1,
				a.path || CAST(p.node_id AS TEXT) || ','
			FROM ancestors a
			JOIN nodes p ON p.node_id = a.parent_id
			WHERE p.trashed = 0
				AND instr(a.path, ',' || CAST(p.node_id AS TEXT) || ',') = 0
		),
		nearest AS (
			SELECT node_id
			FROM ancestors
			WHERE direct_pin = 1
			ORDER BY depth ASC, node_id ASC
			LIMIT 1
		)
		SELECT
			target.trashed,
			COALESCE(anc.node_id, 0),
			anc.parent_id,
			anc.drive_id,
			COALESCE(anc.drive_name, ''),
			COALESCE(anc.local_name, ''),
			COALESCE(anc.mime_type, ''),
			COALESCE(anc.size, 0),
			COALESCE(anc.mtime, 0),
			COALESCE(anc.can_edit, 0),
			COALESCE(anc.can_download, 0),
			COALESCE(anc.can_trash, 0),
			COALESCE(anc.base_revision_id, ''),
			COALESCE(anc.base_md5, ''),
			COALESCE(anc.remote_revision_id, ''),
			COALESCE(anc.remote_md5, ''),
			COALESCE(anc.remote_changed, 0),
			COALESCE(anc.is_dir, 0),
			COALESCE(anc.is_workspace_stub, 0),
			COALESCE(anc.web_view_link, ''),
			COALESCE(anc.shortcut_target_id, ''),
			COALESCE(anc.direct_pin, 0),
			COALESCE(anc.dirty, 0),
			COALESCE(anc.generation, 0),
			COALESCE(anc.trashed, 0),
			COALESCE(anc.last_accessed, 0)
		FROM nodes target
		LEFT JOIN nodes anc ON anc.node_id = (SELECT node_id FROM nearest) AND target.trashed = 0
		WHERE target.node_id = ?`

	estimatePendingPinBytesWithTargetSQL = `WITH RECURSIVE
		pinned_subtree(node_id) AS (
			SELECT node_id FROM nodes WHERE direct_pin = 1 AND trashed = 0
			UNION SELECT c.node_id FROM pinned_subtree p JOIN nodes c ON c.parent_id = p.node_id WHERE c.trashed = 0
		),
		subtree(node_id) AS (
			SELECT node_id FROM nodes WHERE node_id = ? AND trashed = 0
			UNION SELECT c.node_id FROM subtree s JOIN nodes c ON c.parent_id = s.node_id WHERE c.trashed = 0
		),
		combined(node_id) AS (SELECT node_id FROM pinned_subtree UNION SELECT node_id FROM subtree),
		cached AS (
			SELECT c.node_id, SUM(c.byte_len) AS bytes
			FROM chunks c
			WHERE c.node_id IN (SELECT node_id FROM combined)
			GROUP BY c.node_id
		),
		pending AS (
			SELECT n.node_id, MAX(0, n.size - COALESCE(cached.bytes, 0)) AS remaining
			FROM nodes n
			LEFT JOIN cached ON cached.node_id = n.node_id
			WHERE n.node_id IN (SELECT node_id FROM combined)
				AND n.trashed = 0 AND n.is_dir = 0 AND n.is_workspace_stub = 0
				AND n.dirty = 0 AND n.can_download = 1
				AND n.drive_id IS NOT NULL AND n.drive_id != ''
		)
		SELECT
			target.trashed,
			COALESCE((SELECT SUM(remaining) FROM pending WHERE node_id IN (SELECT node_id FROM subtree)), 0),
			COALESCE((SELECT SUM(remaining) FROM pending), 0)
		FROM nodes target
		WHERE target.node_id = ?`

	prepareFolderUnpinSQL = `WITH RECURSIVE
		subtree(node_id) AS (
			SELECT node_id FROM nodes WHERE node_id = ? AND trashed = 0
			UNION SELECT c.node_id FROM subtree s JOIN nodes c ON c.parent_id = s.node_id WHERE c.trashed = 0
		),
		pinned_subtree(node_id) AS (
			SELECT node_id FROM nodes WHERE direct_pin = 1 AND trashed = 0
			UNION SELECT c.node_id FROM pinned_subtree p JOIN nodes c ON c.parent_id = p.node_id WHERE c.trashed = 0
		)
		SELECT
			n.node_id,
			CASE WHEN n.dirty != 0 OR EXISTS(
				SELECT 1 FROM upload_queue q WHERE q.node_id = n.node_id AND q.op_type != 'trash'
			) THEN 1 ELSE 0 END,
			CASE WHEN n.node_id IN (SELECT node_id FROM pinned_subtree) THEN 1 ELSE 0 END,
			EXISTS(SELECT 1 FROM chunks ch WHERE ch.node_id = n.node_id)
		FROM nodes n
		WHERE n.node_id IN (SELECT node_id FROM subtree)
			AND n.trashed = 0
			AND n.is_dir = 0
			AND n.is_workspace_stub = 0
		ORDER BY n.node_id ASC`

	inspectSubtreePinStateSQL = `WITH RECURSIVE
		pinned_subtree(node_id) AS (
			SELECT node_id FROM nodes WHERE direct_pin = 1 AND trashed = 0
			UNION SELECT c.node_id FROM pinned_subtree p JOIN nodes c ON c.parent_id = p.node_id WHERE c.trashed = 0
		),
		subtree(node_id) AS (
			SELECT node_id FROM nodes WHERE node_id = ? AND trashed = 0
			UNION SELECT c.node_id FROM subtree s JOIN nodes c ON c.parent_id = s.node_id WHERE c.trashed = 0
		)
		SELECT
			target.trashed,
			COALESCE(agg.non_stub_files, 0),
			COALESCE(agg.pinned_non_stub_files, 0),
			COALESCE(agg.unpinned_files, 0),
			COALESCE(agg.pinned_subdirs, 0),
			COALESCE(agg.direct_pinned_descendants, 0)
		FROM nodes target
		LEFT JOIN (
			SELECT
				SUM(CASE WHEN n.is_dir = 0 AND n.is_workspace_stub = 0 THEN 1 ELSE 0 END) AS non_stub_files,
				SUM(CASE WHEN n.is_dir = 0 AND n.is_workspace_stub = 0 AND n.node_id IN (SELECT node_id FROM pinned_subtree) THEN 1 ELSE 0 END) AS pinned_non_stub_files,
				SUM(CASE WHEN n.is_dir = 0 AND n.is_workspace_stub = 0 AND n.node_id NOT IN (SELECT node_id FROM pinned_subtree) THEN 1 ELSE 0 END) AS unpinned_files,
				SUM(CASE WHEN n.is_dir = 1 AND n.node_id != ? AND n.node_id IN (SELECT node_id FROM pinned_subtree) THEN 1 ELSE 0 END) AS pinned_subdirs,
				SUM(CASE WHEN n.node_id != ? AND n.direct_pin = 1 THEN 1 ELSE 0 END) AS direct_pinned_descendants
			FROM nodes n
			WHERE n.node_id IN (SELECT node_id FROM subtree)
				AND n.trashed = 0
		) agg ON target.trashed = 0
		WHERE target.node_id = ?`

	listDirectPinsSQL = `SELECT ` + nodeSelectColumns + ` FROM nodes WHERE direct_pin = 1 AND trashed = 0 ORDER BY node_id ASC`

	listEffectivelyPinnedFilesSQL = pinnedSubtreeCTE + `
		SELECT ` + nodeSelectColumns + `
		FROM nodes
		WHERE node_id IN (SELECT node_id FROM pinned_subtree)
			AND trashed = 0
			AND is_dir = 0
			AND is_workspace_stub = 0
		ORDER BY node_id ASC`

	listSubtreeNodesSQL = `WITH RECURSIVE ` + subtreeCTEBody + `
		SELECT ` + nodeSelectColumns + `
		FROM nodes
		WHERE node_id IN (SELECT node_id FROM subtree)
			AND trashed = 0
		ORDER BY node_id ASC`

	listCleanUnpinnedCachedNodeIDsSQL = pinnedSubtreeCTE + `
		SELECT n.node_id
		FROM nodes n
		WHERE ` + cleanUnpinnedFileFilter + `
			AND EXISTS(SELECT 1 FROM chunks c WHERE c.node_id = n.node_id)
		ORDER BY n.node_id ASC`

	listCleanUnpinnedNodesSQL = pinnedSubtreeCTE + `
		SELECT n.node_id, n.last_accessed
		FROM nodes n
		WHERE ` + cleanUnpinnedFileFilter + `
		ORDER BY n.last_accessed ASC, n.node_id ASC`

	listEvictableCleanUnpinnedNodesSQL = pinnedSubtreeCTE + `
		SELECT n.node_id, n.last_accessed
		FROM nodes n
		WHERE ` + evictableCleanUnpinnedFileFilter + `
		ORDER BY n.last_accessed ASC, n.node_id ASC`

	listEvictableCleanUnpinnedChunksSQL = pinnedSubtreeCTE + `
		SELECT c.node_id, c.chunk_index, c.last_accessed
		FROM chunks c
		JOIN nodes n ON n.node_id = c.node_id
		WHERE ` + evictableCleanUnpinnedFileFilter + `
		ORDER BY c.last_accessed ASC, c.node_id ASC, c.chunk_index ASC`
)

// EvictionNodeCandidate identifies a clean unpinned cached file ordered for LRU blob eviction.
type EvictionNodeCandidate struct {
	NodeID       int64
	LastAccessed int64
}

// EvictionChunkCandidate identifies a clean unpinned cached chunk ordered for LRU hole punching.
type EvictionChunkCandidate struct {
	NodeID       int64
	ChunkIndex   int64
	LastAccessed int64
}

func validateNodeReadTarget(ctx context.Context, op string, nodeID int64) error {
	if ctx == nil {
		return fmt.Errorf("%s: context must not be nil", op)
	}
	if nodeID < RootNodeID {
		return fmt.Errorf("invalid node_id %d", nodeID)
	}
	return nil
}

func checkTargetNotTrashedErr(op string, nodeID int64, trashed int, err error) error {
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: node_id %d: %w", ErrNotFound, nodeID, sql.ErrNoRows)
		}
		return fmt.Errorf("%s for %d: %w", op, nodeID, err)
	}
	if trashed != 0 {
		return fmt.Errorf("cannot %s for trashed node %d", op, nodeID)
	}
	return nil
}

// FindNearestPinnedAncestor returns the closest active (trashed = 0) ancestor
// folder of nodeID with direct_pin = 1 using a single cycle-safe UNION ALL
// snapshot query. Returns ErrNotFound if nodeID does not exist, and
// (Node{}, false, nil) if nodeID is trashed or has no active pinned ancestor.
func (s *Store) FindNearestPinnedAncestor(ctx context.Context, nodeID int64) (Node, bool, error) {
	return findNearestPinnedAncestorWith(ctx, s.reader, nodeID)
}

func findNearestPinnedAncestorWith(ctx context.Context, q queryRunner, nodeID int64) (Node, bool, error) {
	if err := validateNodeReadTarget(ctx, "find nearest pinned ancestor", nodeID); err != nil {
		return Node{}, false, err
	}

	var targetTrashed int
	anc, err := scanNodeWithPrefix(
		q.QueryRowContext(ctx, findNearestPinnedAncestorSQL, nodeID, nodeID),
		&targetTrashed,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Node{}, false, fmt.Errorf("%w: node_id %d: %w", ErrNotFound, nodeID, sql.ErrNoRows)
		}
		return Node{}, false, fmt.Errorf("find nearest pinned ancestor for %d: %w", nodeID, err)
	}
	if targetTrashed != 0 || anc.NodeID == 0 {
		return Node{}, false, nil
	}
	return anc, true, nil
}

// EstimateRemainingPinBytes walks the active subtree rooted at rootNodeID and
// sums max(0, size - cached_bytes) across active, downloadable, Drive-backed,
// non-directory, non-stub, non-dirty files (matching Hydrator.scanPinnedFiles).
func (s *Store) EstimateRemainingPinBytes(ctx context.Context, rootNodeID int64) (int64, error) {
	targetRemaining, _, err := s.EstimatePendingPinBytesWithTarget(ctx, rootNodeID)
	if err != nil {
		return 0, err
	}
	return targetRemaining, nil
}

// EstimatePendingPinBytesWithTarget computes remaining uncached downloadable
// bytes for subtree(rootNodeID) (targetRemaining) and for the deduplicated
// union of currently pinned_subtree and subtree(rootNodeID) (totalRemaining)
// in a single SQLite read snapshot so accepted pins reserve disk space against
// subsequent Pin requests until hydrated or unpinned (INV-DATA-04).
func (s *Store) EstimatePendingPinBytesWithTarget(ctx context.Context, rootNodeID int64) (targetRemaining int64, totalRemaining int64, err error) {
	if err := validateNodeReadTarget(ctx, "estimate pending pin bytes", rootNodeID); err != nil {
		return 0, 0, err
	}

	var trashed int
	scanErr := s.reader.QueryRowContext(ctx, estimatePendingPinBytesWithTargetSQL, rootNodeID, rootNodeID).Scan(&trashed, &targetRemaining, &totalRemaining)
	if err := checkTargetNotTrashedErr("estimate pin bytes", rootNodeID, trashed, scanErr); err != nil {
		return 0, 0, err
	}
	return targetRemaining, totalRemaining, nil
}

func hasPendingNonTrashUploadWith(ctx context.Context, q queryRunner, nodeID int64) (bool, error) {
	var pending bool
	if err := q.QueryRowContext(
		ctx,
		`SELECT EXISTS(SELECT 1 FROM upload_queue WHERE node_id = ? AND op_type != 'trash')`,
		nodeID,
	).Scan(&pending); err != nil {
		return false, fmt.Errorf("check upload_queue for node %d: %w", nodeID, err)
	}
	return pending, nil
}

// HasPendingNonTrashUpload reports whether nodeID currently has a pending
// non-trash operation in upload_queue.
func (s *Store) HasPendingNonTrashUpload(ctx context.Context, nodeID int64) (bool, error) {
	if err := validateNodeReadTarget(ctx, "has pending non-trash upload", nodeID); err != nil {
		return false, err
	}
	return hasPendingNonTrashUploadWith(ctx, s.reader, nodeID)
}

func refuseIfPinnedAncestorTx(ctx context.Context, tx *sql.Tx, nodeID int64) error {
	anc, hasAnc, err := findNearestPinnedAncestorWith(ctx, tx, nodeID)
	if err != nil {
		return err
	}
	if hasAnc {
		return &PinnedByAncestorError{
			NodeID:       nodeID,
			AncestorID:   anc.NodeID,
			AncestorName: anc.LocalName,
		}
	}
	return nil
}

// PrepareSingleFileUnpin atomically validates an active non-directory node for
// Remove Local Copy, refusing with *PinnedByAncestorError if an active pinned
// ancestor exists or ErrUnsyncedChanges if dirty or pending upload ops exist,
// clears direct_pin = 0, and reports whether SQLite chunks rows exist.
func (s *Store) PrepareSingleFileUnpin(ctx context.Context, nodeID int64) (Node, bool, error) {
	if nodeID < RootNodeID {
		return Node{}, false, fmt.Errorf("invalid node_id %d", nodeID)
	}

	var (
		out       Node
		hasChunks bool
	)
	err := s.withPinGateTx(ctx, "PrepareSingleFileUnpin", func(tx *sql.Tx) error {
		node, err := getNodeWith(ctx, tx, nodeID)
		if err != nil {
			return err
		}
		if node.Trashed {
			return fmt.Errorf("cannot unpin trashed node %d", nodeID)
		}
		if node.IsDir {
			return fmt.Errorf("node_id %d is a directory", nodeID)
		}
		if err := refuseIfPinnedAncestorTx(ctx, tx, nodeID); err != nil {
			return err
		}
		pending, err := hasPendingNonTrashUploadWith(ctx, tx, nodeID)
		if err != nil {
			return err
		}
		if node.Dirty || pending {
			return fmt.Errorf("%w: node_id %d has unsynced local changes", ErrUnsyncedChanges, nodeID)
		}
		if node.DirectPin {
			if _, err := tx.ExecContext(ctx, `UPDATE nodes SET direct_pin = 0 WHERE node_id = ?`, nodeID); err != nil {
				return fmt.Errorf("clear direct_pin on node %d: %w", nodeID, err)
			}
			node.DirectPin = false
		}
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM chunks WHERE node_id = ?)`, nodeID).Scan(&hasChunks); err != nil {
			return fmt.Errorf("check chunks for node %d: %w", nodeID, err)
		}
		out = node
		return nil
	})
	if err != nil {
		return Node{}, false, err
	}
	return out, hasChunks, nil
}

// PrepareFolderUnpin atomically validates an active directory for Remove Local
// Copy, refuses with *PinnedByAncestorError if an active pinned ancestor exists,
// clears ONLY folderID's direct_pin = 0, and classifies all active non-dir,
// non-stub descendants within the same snapshot transaction.
func (s *Store) PrepareFolderUnpin(ctx context.Context, folderID int64) ([]UnpinDescendant, error) {
	if folderID < RootNodeID {
		return nil, fmt.Errorf("invalid node_id %d", folderID)
	}

	var descendants []UnpinDescendant
	err := s.withPinGateTx(ctx, "PrepareFolderUnpin", func(tx *sql.Tx) error {
		folder, err := getNodeWith(ctx, tx, folderID)
		if err != nil {
			return err
		}
		if folder.Trashed {
			return fmt.Errorf("cannot unpin trashed folder %d", folderID)
		}
		if !folder.IsDir {
			return fmt.Errorf("node_id %d is not a directory", folderID)
		}
		if err := refuseIfPinnedAncestorTx(ctx, tx, folderID); err != nil {
			return err
		}
		if folder.DirectPin {
			if _, err := tx.ExecContext(ctx, `UPDATE nodes SET direct_pin = 0 WHERE node_id = ?`, folderID); err != nil {
				return fmt.Errorf("clear direct_pin on folder %d: %w", folderID, err)
			}
		}

		var qErr error
		descendants, qErr = queryRows(
			ctx,
			tx,
			"prepare folder unpin descendants",
			prepareFolderUnpinSQL,
			func(r rowScanner) (UnpinDescendant, error) {
				var (
					d              UnpinDescendant
					dirtyOrPending int
					stillPinned    int
				)
				scanErr := r.Scan(&d.NodeID, &dirtyOrPending, &stillPinned, &d.HasChunks)
				d.DirtyOrPending = dirtyOrPending != 0
				d.StillPinned = stillPinned != 0
				return d, scanErr
			},
			folderID,
		)
		return qErr
	})
	if err != nil {
		return nil, err
	}
	return descendants, nil
}

// InspectSubtreePinState summarizes active descendant file and subfolder pin
// states under rootNodeID in a single snapshot read.
func (s *Store) InspectSubtreePinState(ctx context.Context, rootNodeID int64) (SubtreePinSummary, error) {
	if err := validateNodeReadTarget(ctx, "inspect subtree pin state", rootNodeID); err != nil {
		return SubtreePinSummary{}, err
	}

	var (
		trashed int
		sum     SubtreePinSummary
	)
	err := s.reader.QueryRowContext(
		ctx,
		inspectSubtreePinStateSQL,
		rootNodeID, rootNodeID, rootNodeID, rootNodeID,
	).Scan(&trashed, &sum.NonStubFiles, &sum.PinnedNonStubFiles, &sum.UnpinnedFiles, &sum.PinnedSubdirs, &sum.DirectPinnedDescendants)
	if err := checkTargetNotTrashedErr("inspect subtree pin state", rootNodeID, trashed, err); err != nil {
		return SubtreePinSummary{}, err
	}
	return sum, nil
}

// MoveNodeParent moves an active node (nodeID > RootNodeID) under an active
// directory newParentID, allocating a disambiguated local_name on collision
// and rejecting directory cycles. It also returns whether nodeID was
// effectively pinned immediately before the move inside the same transaction.
func (s *Store) MoveNodeParent(ctx context.Context, nodeID, newParentID int64) (Node, bool, error) {
	if nodeID <= RootNodeID {
		return Node{}, false, fmt.Errorf("cannot move invalid or root node_id %d", nodeID)
	}
	if newParentID < RootNodeID {
		return Node{}, false, fmt.Errorf("invalid new_parent_id %d", newParentID)
	}

	var (
		updated   Node
		wasPinned bool
	)
	err := s.withPinGateTx(ctx, "MoveNodeParent", func(tx *sql.Tx) error {
		node, err := getNodeWith(ctx, tx, nodeID)
		if err != nil {
			return err
		}
		if node.Trashed {
			return fmt.Errorf("cannot move trashed node %d", nodeID)
		}
		if err := ensureDirParentTx(ctx, tx, newParentID); err != nil {
			return err
		}
		var parentTrashed int
		if err := tx.QueryRowContext(ctx, `SELECT trashed FROM nodes WHERE node_id = ?`, newParentID).Scan(&parentTrashed); err != nil {
			return fmt.Errorf("query parent trashed state %d: %w", newParentID, err)
		}
		if parentTrashed != 0 {
			return fmt.Errorf("cannot move node %d under trashed parent %d", nodeID, newParentID)
		}
		if node.IsDir {
			if err := checkDirMoveCycleTx(ctx, tx, nodeID, newParentID); err != nil {
				return err
			}
		}

		wasPinned = node.DirectPin
		if !wasPinned {
			_, hasAnc, ancErr := findNearestPinnedAncestorWith(ctx, tx, nodeID)
			if ancErr != nil {
				return ancErr
			}
			wasPinned = hasAnc
		}

		if node.ParentID == nil || *node.ParentID != newParentID {
			localName, allocErr := AllocateUniqueLocalNameTx(ctx, tx, newParentID, node.LocalName, nodeID)
			if allocErr != nil {
				return allocErr
			}
			if _, err := tx.ExecContext(
				ctx,
				`UPDATE nodes SET parent_id = ?, local_name = ? WHERE node_id = ?`,
				newParentID, localName, nodeID,
			); err != nil {
				return fmt.Errorf("update parent_id for node %d: %w", nodeID, err)
			}
		}

		var getErr error
		updated, getErr = getNodeWith(ctx, tx, nodeID)
		return getErr
	})
	if err != nil {
		return Node{}, false, err
	}
	return updated, wasPinned, nil
}

// ListDirectPins returns all non-trashed nodes with direct_pin = 1.
func (s *Store) ListDirectPins(ctx context.Context) ([]Node, error) {
	return s.queryNodes(ctx, "list direct pins", listDirectPinsSQL)
}

// ListEffectivelyPinnedFiles returns every active, non-directory, non-Workspace-stub
// file that is directly pinned or descends from a directly pinned folder,
// evaluated in a single deduplicated UNION CTE pass.
func (s *Store) ListEffectivelyPinnedFiles(ctx context.Context) ([]Node, error) {
	return s.queryNodes(ctx, "list effectively pinned files", listEffectivelyPinnedFilesSQL)
}

// ListSubtreeNodes returns all active (non-trashed) nodes in the subtree rooted
// at rootNodeID (inclusive of rootNodeID) via a cycle-safe UNION recursive CTE.
func (s *Store) ListSubtreeNodes(ctx context.Context, rootNodeID int64) ([]Node, error) {
	if err := validateNodeReadTarget(ctx, "list subtree nodes", rootNodeID); err != nil {
		return nil, err
	}
	return s.queryNodes(
		ctx,
		fmt.Sprintf("list subtree nodes of %d", rootNodeID),
		listSubtreeNodesSQL,
		rootNodeID,
	)
}

// ListCleanUnpinnedCachedNodeIDs returns node_ids of all active, clean,
// unpinned, non-directory, non-stub files that currently have cached chunks.
func (s *Store) ListCleanUnpinnedCachedNodeIDs(ctx context.Context) ([]int64, error) {
	return queryRows(
		ctx,
		s.reader,
		"list clean unpinned cached node ids",
		listCleanUnpinnedCachedNodeIDsSQL,
		func(r rowScanner) (int64, error) {
			var id int64
			err := r.Scan(&id)
			return id, err
		},
	)
}

func (s *Store) listCleanNodes(ctx context.Context, op, query string) ([]EvictionNodeCandidate, error) {
	return queryRows(ctx, s.reader, op, query, func(r rowScanner) (EvictionNodeCandidate, error) {
		var c EvictionNodeCandidate
		err := r.Scan(&c.NodeID, &c.LastAccessed)
		return c, err
	})
}

// ListCleanUnpinnedNodes returns active, clean, unpinned, non-directory,
// non-stub files ordered least-recently-accessed first, regardless of whether
// SQLite chunks rows still remain (to capture post-failure leftover blobs).
func (s *Store) ListCleanUnpinnedNodes(ctx context.Context) ([]EvictionNodeCandidate, error) {
	return s.listCleanNodes(ctx, "list clean unpinned nodes", listCleanUnpinnedNodesSQL)
}

// ListEvictableCleanUnpinnedNodes returns clean, unpinned, non-trashed, non-dir,
// non-stub files with no pending non-trash upload_queue ops, ordered
// least-recently-accessed first (including zero-chunk nodes whose blob file may
// still exist on disk).
func (s *Store) ListEvictableCleanUnpinnedNodes(ctx context.Context) ([]EvictionNodeCandidate, error) {
	return s.listCleanNodes(ctx, "list evictable clean unpinned nodes", listEvictableCleanUnpinnedNodesSQL)
}

// ListEvictableCleanUnpinnedChunks returns cached chunks belonging to clean,
// unpinned, non-trashed, non-dir, non-stub files with no pending non-trash
// upload_queue ops, ordered least-recently-accessed first.
func (s *Store) ListEvictableCleanUnpinnedChunks(ctx context.Context) ([]EvictionChunkCandidate, error) {
	return queryRows(ctx, s.reader, "list evictable clean unpinned chunks", listEvictableCleanUnpinnedChunksSQL, func(r rowScanner) (EvictionChunkCandidate, error) {
		var c EvictionChunkCandidate
		err := r.Scan(&c.NodeID, &c.ChunkIndex, &c.LastAccessed)
		return c, err
	})
}

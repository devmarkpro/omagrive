package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// SetDirectPin sets or clears direct_pin on nodeID without materializing pins
// onto descendants.
func (s *Store) SetDirectPin(ctx context.Context, nodeID int64, pinned bool) error {
	if nodeID < RootNodeID {
		return fmt.Errorf("invalid node_id %d", nodeID)
	}

	if err := s.pinGate.acquireExclusive(ctx); err != nil {
		return err
	}
	defer s.pinGate.releaseExclusive()

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin SetDirectPin tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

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
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit SetDirectPin: %w", err)
	}
	return nil
}

// HasPinnedAncestor reports whether any active ancestor folder of nodeID has
// direct_pin = 1, evaluated atomically with the node's active status in a
// single SQLite read snapshot.
func (s *Store) HasPinnedAncestor(ctx context.Context, nodeID int64) (bool, error) {
	if nodeID < RootNodeID {
		return false, fmt.Errorf("invalid node_id %d", nodeID)
	}

	var (
		trashed int
		has     bool
	)
	err := s.reader.QueryRowContext(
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
			EXISTS(SELECT 1 FROM ancestors WHERE direct_pin = 1)
		FROM nodes n
		WHERE n.node_id = ?`,
		nodeID, nodeID,
	).Scan(&trashed, &has)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, fmt.Errorf("%w: node_id %d: %w", ErrNotFound, nodeID, sql.ErrNoRows)
		}
		return false, fmt.Errorf("query pinned ancestors for %d: %w", nodeID, err)
	}
	if trashed != 0 {
		return false, nil
	}
	return has, nil
}

// IsEffectivelyPinned returns whether nodeID is directly pinned and/or inherits
// a pin from an active ancestor folder, read atomically from a single SQLite
// snapshot (INV-DATA-02).
func (s *Store) IsEffectivelyPinned(ctx context.Context, nodeID int64) (direct bool, inherited bool, err error) {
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
	pinnedSubtreeCTE = `WITH RECURSIVE pinned_subtree(node_id) AS (
			SELECT node_id
			FROM nodes
			WHERE direct_pin = 1 AND trashed = 0
			UNION
			SELECT c.node_id
			FROM pinned_subtree p
			JOIN nodes c ON c.parent_id = p.node_id
			WHERE c.trashed = 0
		)`

	cleanUnpinnedFileFilter = `n.trashed = 0
		AND n.dirty = 0
		AND n.is_dir = 0
		AND n.is_workspace_stub = 0
		AND n.node_id NOT IN (SELECT node_id FROM pinned_subtree)`

	evictableCleanUnpinnedFileFilter = cleanUnpinnedFileFilter + `
		AND NOT EXISTS(SELECT 1 FROM upload_queue q WHERE q.node_id = n.node_id AND q.op_type != 'trash')`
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

// ListDirectPins returns all non-trashed nodes with direct_pin = 1.
func (s *Store) ListDirectPins(ctx context.Context) ([]Node, error) {
	return s.queryNodes(
		ctx,
		"list direct pins",
		`SELECT `+nodeSelectColumns+` FROM nodes WHERE direct_pin = 1 AND trashed = 0 ORDER BY node_id ASC`,
	)
}

// ListEffectivelyPinnedFiles returns every active, non-directory, non-Workspace-stub
// file that is directly pinned or descends from a directly pinned folder,
// evaluated in a single deduplicated UNION CTE pass.
func (s *Store) ListEffectivelyPinnedFiles(ctx context.Context) ([]Node, error) {
	return s.queryNodes(
		ctx,
		"list effectively pinned files",
		pinnedSubtreeCTE+`
		SELECT `+nodeSelectColumns+`
		FROM nodes
		WHERE node_id IN (SELECT node_id FROM pinned_subtree)
			AND trashed = 0
			AND is_dir = 0
			AND is_workspace_stub = 0
		ORDER BY node_id ASC`,
	)
}

// ListSubtreeNodes returns all active (non-trashed) nodes in the subtree rooted
// at rootNodeID (inclusive of rootNodeID) via a cycle-safe UNION recursive CTE.
func (s *Store) ListSubtreeNodes(ctx context.Context, rootNodeID int64) ([]Node, error) {
	if ctx == nil {
		return nil, errors.New("list subtree nodes: context must not be nil")
	}
	if rootNodeID < RootNodeID {
		return nil, fmt.Errorf("invalid node_id %d", rootNodeID)
	}
	return s.queryNodes(
		ctx,
		fmt.Sprintf("list subtree nodes of %d", rootNodeID),
		`WITH RECURSIVE subtree(node_id) AS (
			SELECT node_id
			FROM nodes
			WHERE node_id = ? AND trashed = 0
			UNION
			SELECT c.node_id
			FROM subtree s
			JOIN nodes c ON c.parent_id = s.node_id
			WHERE c.trashed = 0
		)
		SELECT `+nodeSelectColumns+`
		FROM nodes
		WHERE node_id IN (SELECT node_id FROM subtree)
			AND trashed = 0
		ORDER BY node_id ASC`,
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
		pinnedSubtreeCTE+`
		SELECT n.node_id
		FROM nodes n
		WHERE `+cleanUnpinnedFileFilter+`
			AND EXISTS(SELECT 1 FROM chunks c WHERE c.node_id = n.node_id)
		ORDER BY n.node_id ASC`,
		func(r rowScanner) (int64, error) {
			var id int64
			err := r.Scan(&id)
			return id, err
		},
	)
}

func queryEvictable[T any](
	ctx context.Context,
	s *Store,
	op string,
	selectSQL string,
	scan func(rowScanner) (T, error),
) ([]T, error) {
	return queryRows(
		ctx,
		s.reader,
		op,
		pinnedSubtreeCTE+" "+selectSQL,
		scan,
	)
}

func (s *Store) listCleanNodesByFilter(ctx context.Context, op, whereClause string) ([]EvictionNodeCandidate, error) {
	sqlQuery := `SELECT n.node_id, n.last_accessed
		FROM nodes n
		WHERE ` + whereClause + `
		ORDER BY n.last_accessed ASC, n.node_id ASC`
	return queryEvictable(ctx, s, op, sqlQuery, func(r rowScanner) (EvictionNodeCandidate, error) {
		var c EvictionNodeCandidate
		err := r.Scan(&c.NodeID, &c.LastAccessed)
		return c, err
	})
}

// ListCleanUnpinnedNodes returns active, clean, unpinned, non-directory,
// non-stub files ordered least-recently-accessed first, regardless of whether
// SQLite chunks rows still remain (to capture post-failure leftover blobs).
func (s *Store) ListCleanUnpinnedNodes(ctx context.Context) ([]EvictionNodeCandidate, error) {
	return s.listCleanNodesByFilter(ctx, "list clean unpinned nodes", cleanUnpinnedFileFilter)
}

// ListEvictableCleanUnpinnedNodes returns clean, unpinned, non-trashed, non-dir,
// non-stub files with no pending non-trash upload_queue ops, ordered
// least-recently-accessed first (including zero-chunk nodes whose blob file may
// still exist on disk).
func (s *Store) ListEvictableCleanUnpinnedNodes(ctx context.Context) ([]EvictionNodeCandidate, error) {
	return s.listCleanNodesByFilter(ctx, "list evictable clean unpinned nodes", evictableCleanUnpinnedFileFilter)
}

// ListEvictableCleanUnpinnedChunks returns cached chunks belonging to clean,
// unpinned, non-trashed, non-dir, non-stub files with no pending non-trash
// upload_queue ops, ordered least-recently-accessed first.
func (s *Store) ListEvictableCleanUnpinnedChunks(ctx context.Context) ([]EvictionChunkCandidate, error) {
	sqlQuery := `SELECT c.node_id, c.chunk_index, c.last_accessed
		FROM chunks c
		JOIN nodes n ON n.node_id = c.node_id
		WHERE ` + evictableCleanUnpinnedFileFilter + `
		ORDER BY c.last_accessed ASC, c.node_id ASC, c.chunk_index ASC`
	return queryEvictable(ctx, s, "list evictable clean unpinned chunks", sqlQuery, func(r rowScanner) (EvictionChunkCandidate, error) {
		var c EvictionChunkCandidate
		err := r.Scan(&c.NodeID, &c.ChunkIndex, &c.LastAccessed)
		return c, err
	})
}

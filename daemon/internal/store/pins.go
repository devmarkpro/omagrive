package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

const maxPinTreeDepth = 1024

// SetDirectPin sets or clears direct_pin on nodeID without materializing pins
// onto descendants.
func (s *Store) SetDirectPin(ctx context.Context, nodeID int64, pinned bool) error {
	if nodeID < RootNodeID {
		return fmt.Errorf("invalid node_id %d", nodeID)
	}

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
// direct_pin = 1, using a bounded recursive CTE cycle guard.
func (s *Store) HasPinnedAncestor(ctx context.Context, nodeID int64) (bool, error) {
	if nodeID < RootNodeID {
		return false, fmt.Errorf("invalid node_id %d", nodeID)
	}

	var trashed int
	if err := s.reader.QueryRowContext(ctx, `SELECT trashed FROM nodes WHERE node_id = ?`, nodeID).Scan(&trashed); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, fmt.Errorf("%w: node_id %d: %w", ErrNotFound, nodeID, sql.ErrNoRows)
		}
		return false, fmt.Errorf("lookup node %d: %w", nodeID, err)
	}
	if trashed != 0 {
		return false, nil
	}

	var has bool
	err := s.reader.QueryRowContext(
		ctx,
		`WITH RECURSIVE ancestors(node_id, parent_id, direct_pin, depth) AS (
			SELECT p.node_id, p.parent_id, p.direct_pin, 1
			FROM nodes n
			JOIN nodes p ON p.node_id = n.parent_id
			WHERE n.node_id = ? AND p.trashed = 0
			UNION ALL
			SELECT p.node_id, p.parent_id, p.direct_pin, a.depth + 1
			FROM ancestors a
			JOIN nodes p ON p.node_id = a.parent_id
			WHERE a.depth < ? AND p.trashed = 0
		)
		SELECT EXISTS(SELECT 1 FROM ancestors WHERE direct_pin = 1)`,
		nodeID, maxPinTreeDepth,
	).Scan(&has)
	if err != nil {
		return false, fmt.Errorf("query pinned ancestors for %d: %w", nodeID, err)
	}
	return has, nil
}

// IsEffectivelyPinned returns whether nodeID is directly pinned and/or inherits
// a pin from an active ancestor folder.
func (s *Store) IsEffectivelyPinned(ctx context.Context, nodeID int64) (direct bool, inherited bool, err error) {
	n, err := s.GetNode(ctx, nodeID)
	if err != nil {
		return false, false, err
	}
	if n.Trashed {
		return false, false, nil
	}
	direct = n.DirectPin
	if n.ParentID == nil {
		return direct, false, nil
	}
	inherited, err = s.HasPinnedAncestor(ctx, nodeID)
	if err != nil {
		return false, false, err
	}
	return direct, inherited, nil
}

// ListDirectPins returns all non-trashed nodes with direct_pin = 1.
func (s *Store) ListDirectPins(ctx context.Context) ([]Node, error) {
	rows, err := s.reader.QueryContext(
		ctx,
		`SELECT `+nodeSelectColumns+` FROM nodes WHERE direct_pin = 1 AND trashed = 0 ORDER BY node_id ASC`,
	)
	if err != nil {
		return nil, fmt.Errorf("list direct pins: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []Node
	for rows.Next() {
		n, scanErr := scanNode(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan direct pin: %w", scanErr)
		}
		out = append(out, n)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate direct pins: %w", err)
	}
	return out, nil
}

// ListEffectivelyPinnedFiles returns every active, non-directory, non-Workspace-stub
// file that is directly pinned or descends from a directly pinned folder,
// deduplicated when nested folders are directly pinned.
func (s *Store) ListEffectivelyPinnedFiles(ctx context.Context) ([]Node, error) {
	rows, err := s.reader.QueryContext(
		ctx,
		`WITH RECURSIVE pinned_subtree(node_id, depth) AS (
			SELECT node_id, 0
			FROM nodes
			WHERE direct_pin = 1 AND trashed = 0
			UNION ALL
			SELECT c.node_id, p.depth + 1
			FROM pinned_subtree p
			JOIN nodes c ON c.parent_id = p.node_id
			WHERE p.depth < ? AND c.trashed = 0
		)
		SELECT `+nodeSelectColumns+`
		FROM nodes
		WHERE node_id IN (SELECT node_id FROM pinned_subtree)
			AND trashed = 0
			AND is_dir = 0
			AND is_workspace_stub = 0
		ORDER BY node_id ASC`,
		maxPinTreeDepth,
	)
	if err != nil {
		return nil, fmt.Errorf("list effectively pinned files: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []Node
	for rows.Next() {
		n, scanErr := scanNode(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan effectively pinned file: %w", scanErr)
		}
		out = append(out, n)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate effectively pinned files: %w", err)
	}
	return out, nil
}

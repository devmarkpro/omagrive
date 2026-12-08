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
// evaluated in a single deduplicated UNION CTE pass.
func (s *Store) ListEffectivelyPinnedFiles(ctx context.Context) ([]Node, error) {
	rows, err := s.reader.QueryContext(
		ctx,
		`WITH RECURSIVE pinned_subtree(node_id) AS (
			SELECT node_id
			FROM nodes
			WHERE direct_pin = 1 AND trashed = 0
			UNION
			SELECT c.node_id
			FROM pinned_subtree p
			JOIN nodes c ON c.parent_id = p.node_id
			WHERE c.trashed = 0
		)
		SELECT `+nodeSelectColumns+`
		FROM nodes
		WHERE node_id IN (SELECT node_id FROM pinned_subtree)
			AND trashed = 0
			AND is_dir = 0
			AND is_workspace_stub = 0
		ORDER BY node_id ASC`,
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

package store

import (
	"context"
	"fmt"
	"time"
)

// TouchAccess coalesces a node access timestamp in memory so frequent FUSE
// reads do not contend on SQLite write transactions.
func (s *Store) TouchAccess(nodeID int64, at int64) {
	if nodeID < RootNodeID {
		return
	}
	if at <= 0 {
		at = time.Now().UnixNano()
	}

	s.accessMu.Lock()
	if cur, ok := s.pendingAccess[nodeID]; !ok || at > cur {
		s.pendingAccess[nodeID] = at
	}
	s.accessMu.Unlock()
}

// FlushAccessTimes atomically drains coalesced access timestamps and commits
// them to SQLite in a single writer transaction serialized with Store.Close.
func (s *Store) FlushAccessTimes(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.flushGate != nil {
		acquired := false
		select {
		case <-s.flushGate:
			acquired = true
		default:
		}
		if !acquired {
			if s.flushBeforeGateWaitHook != nil {
				s.flushBeforeGateWaitHook()
			}
			select {
			case <-s.flushGate:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		defer func() { s.flushGate <- struct{}{} }()
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return s.flushAccessTimesLocked(ctx)
}

func (s *Store) flushAccessTimesLocked(ctx context.Context) error {
	s.accessMu.Lock()
	if len(s.pendingAccess) == 0 {
		s.accessMu.Unlock()
		return nil
	}
	batch := s.pendingAccess
	s.pendingAccess = make(map[int64]int64)
	s.accessMu.Unlock()

	restore := func() {
		s.accessMu.Lock()
		for id, ts := range batch {
			if cur, ok := s.pendingAccess[id]; !ok || ts > cur {
				s.pendingAccess[id] = ts
			}
		}
		s.accessMu.Unlock()
	}

	if s.flushBeforeWriteHook != nil {
		if err := s.flushBeforeWriteHook(ctx); err != nil {
			restore()
			return err
		}
	}

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		restore()
		return fmt.Errorf("begin FlushAccessTimes tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.PrepareContext(
		ctx,
		`UPDATE nodes
		SET last_accessed = CASE WHEN last_accessed < ? THEN ? ELSE last_accessed END
		WHERE node_id = ?`,
	)
	if err != nil {
		restore()
		return fmt.Errorf("prepare FlushAccessTimes stmt: %w", err)
	}
	defer func() { _ = stmt.Close() }()

	for nodeID, at := range batch {
		if _, execErr := stmt.ExecContext(ctx, at, at, nodeID); execErr != nil {
			restore()
			return fmt.Errorf("update last_accessed for %d: %w", nodeID, execErr)
		}
	}

	if err := tx.Commit(); err != nil {
		restore()
		return fmt.Errorf("commit FlushAccessTimes: %w", err)
	}
	return nil
}

package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

func recordMaxTimestamp[K comparable](m map[K]int64, key K, at int64) {
	if cur, ok := m[key]; !ok || at > cur {
		m[key] = at
	}
}

func restoreTimestampBatch[K comparable](dst, src map[K]int64) {
	for k, ts := range src {
		recordMaxTimestamp(dst, k, ts)
	}
}

func normalizeAccessTime(at int64) int64 {
	if at <= 0 {
		return time.Now().UnixNano()
	}
	return at
}

// TouchAccess coalesces a node access timestamp in memory so frequent FUSE
// reads do not contend on SQLite write transactions.
func (s *Store) TouchAccess(nodeID int64, at int64) {
	if nodeID < RootNodeID {
		return
	}
	at = normalizeAccessTime(at)

	s.accessMu.Lock()
	recordMaxTimestamp(s.pendingAccess, nodeID, at)
	s.accessMu.Unlock()
}

// TouchChunkAccess coalesces a cached chunk access timestamp in memory so
// frequent cached reads update sliding-window LRU without SQLite write contention.
func (s *Store) TouchChunkAccess(nodeID, chunkIndex, at int64) {
	if nodeID <= RootNodeID || chunkIndex < 0 {
		return
	}
	at = normalizeAccessTime(at)
	key := chunkAccessKey{nodeID: nodeID, chunkIndex: chunkIndex}

	s.accessMu.Lock()
	recordMaxTimestamp(s.pendingChunkAccess, key, at)
	s.accessMu.Unlock()
}

// FlushAccessTimes atomically drains coalesced access timestamps and commits
// them to SQLite in a single writer transaction serialized with Store.Close.
func (s *Store) FlushAccessTimes(ctx context.Context) error {
	if ctx == nil {
		return errors.New("flush access times: context must not be nil")
	}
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

func flushTimestampBatch[K comparable](
	ctx context.Context,
	tx *sql.Tx,
	query, label string,
	batch map[K]int64,
	execFn func(*sql.Stmt, K, int64) error,
) error {
	if len(batch) == 0 {
		return nil
	}
	stmt, err := tx.PrepareContext(ctx, query)
	if err != nil {
		return fmt.Errorf("prepare %s stmt: %w", label, err)
	}
	defer func() { _ = stmt.Close() }()

	for k, at := range batch {
		if err := execFn(stmt, k, at); err != nil {
			return fmt.Errorf("update %s for %v: %w", label, k, err)
		}
	}
	return nil
}

func (s *Store) flushAccessTimesLocked(ctx context.Context) error {
	s.accessMu.Lock()
	if len(s.pendingAccess) == 0 && len(s.pendingChunkAccess) == 0 {
		s.accessMu.Unlock()
		return nil
	}
	nodeBatch := s.pendingAccess
	s.pendingAccess = make(map[int64]int64)
	chunkBatch := s.pendingChunkAccess
	s.pendingChunkAccess = make(map[chunkAccessKey]int64)
	s.accessMu.Unlock()

	restore := func() {
		s.accessMu.Lock()
		restoreTimestampBatch(s.pendingAccess, nodeBatch)
		restoreTimestampBatch(s.pendingChunkAccess, chunkBatch)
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

	if err := flushTimestampBatch(
		ctx, tx,
		`UPDATE nodes
		SET last_accessed = MAX(last_accessed, ?)
		WHERE node_id = ?`,
		"node last_accessed",
		nodeBatch,
		func(stmt *sql.Stmt, nodeID, at int64) error {
			_, execErr := stmt.ExecContext(ctx, at, nodeID)
			return execErr
		},
	); err != nil {
		restore()
		return err
	}

	if err := flushTimestampBatch(
		ctx, tx,
		`UPDATE chunks
		SET last_accessed = MAX(last_accessed, ?)
		WHERE node_id = ? AND chunk_index = ?`,
		"chunk last_accessed",
		chunkBatch,
		func(stmt *sql.Stmt, key chunkAccessKey, at int64) error {
			_, execErr := stmt.ExecContext(ctx, at, key.nodeID, key.chunkIndex)
			return execErr
		},
	); err != nil {
		restore()
		return err
	}

	if err := tx.Commit(); err != nil {
		restore()
		return fmt.Errorf("commit FlushAccessTimes: %w", err)
	}
	return nil
}

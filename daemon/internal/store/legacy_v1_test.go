package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"path/filepath"

	sqlite "modernc.org/sqlite"
)

func seedLegacyV1DBForTest(ctx context.Context, dbPath string, stmts []string) error {
	writerDSN, _ := buildDSNs(filepath.Clean(dbPath))
	var drv sqlite.Driver
	conn, err := drv.Open(writerDSN)
	if err != nil {
		return fmt.Errorf("open legacy v1 db: %w", err)
	}
	defer func() { _ = conn.Close() }()

	execer, ok := conn.(driver.ExecerContext)
	if !ok {
		return errors.New("sqlite driver connection does not implement ExecerContext")
	}
	beginner, ok := conn.(driver.ConnBeginTx)
	if !ok {
		return errors.New("sqlite driver connection does not implement ConnBeginTx")
	}

	tx, err := beginner.BeginTx(ctx, driver.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin v1 seed tx: %w", err)
	}
	rolledBack := false
	defer func() {
		if !rolledBack {
			_ = tx.Rollback()
		}
	}()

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
		if _, err := execer.ExecContext(ctx, stmt, nil); err != nil {
			return fmt.Errorf("exec v1 schema stmt: %w", err)
		}
	}
	for _, stmt := range stmts {
		if _, err := execer.ExecContext(ctx, stmt, nil); err != nil {
			return fmt.Errorf("exec v1 seed stmt: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit v1 seed tx: %w", err)
	}
	rolledBack = true
	return nil
}

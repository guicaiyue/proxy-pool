package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

// migrateSourcesKindSchema drops the 0001 CHECK constraint on sources.kind so
// new source kinds (starting with "manual") never require another table rebuild.
// It also guarantees the content column exists.
//
// Rebuild order (create sources_new -> copy -> drop sources -> rename to sources)
// never renames `sources` itself, so foreign keys in source_runs/source_nodes
// keep referencing sources(id) and cannot cascade-delete child rows. Only a
// single pinned connection has foreign_keys toggled, restored before release.
func migrateSourcesKindSchema(ctx context.Context, db *sql.DB) error {
	var ddl string
	if err := db.QueryRowContext(ctx,
		`SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'sources'`,
	).Scan(&ddl); err != nil {
		return fmt.Errorf("store: read sources schema: %w", err)
	}
	compact := strings.ToLower(strings.Join(strings.Fields(ddl), ""))
	if !strings.Contains(compact, "check(kindin(") {
		return nil
	}
	hasContent, err := tableHasColumn(ctx, db, "sources", "content")
	if err != nil {
		return err
	}
	if !hasContent {
		if _, err := db.ExecContext(ctx,
			`ALTER TABLE sources ADD COLUMN content TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("store: add sources.content before rebuild: %w", err)
		}
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("store: pin connection for sources rebuild: %w", err)
	}
	defer func() { _ = conn.Close() }()

	if _, err := conn.ExecContext(ctx, `PRAGMA foreign_keys = OFF`); err != nil {
		return fmt.Errorf("store: disable foreign keys for sources rebuild: %w", err)
	}
	fkOn := func() error {
		_, err := conn.ExecContext(context.Background(), `PRAGMA foreign_keys = ON`)
		return err
	}
	defer func() { _ = fkOn() }()

	const cols = `id, name, url, kind, enabled, schedule_interval_s, priority, options, headers,
		etag, last_modified, last_run_id, last_sha256, last_ok_at, node_count, next_attempt_at, last_error,
		created_at, updated_at, revision, content`
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: begin sources rebuild: %w", err)
	}
	stmts := []string{
		`CREATE TABLE sources_new (
			id                  INTEGER PRIMARY KEY AUTOINCREMENT,
			name                TEXT NOT NULL UNIQUE,
			url                 TEXT NOT NULL,
			kind                TEXT NOT NULL,
			enabled             INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
			schedule_interval_s INTEGER NOT NULL DEFAULT 0,
			priority            INTEGER NOT NULL DEFAULT 100,
			options             TEXT NOT NULL DEFAULT '{}',
			headers             TEXT NOT NULL DEFAULT '{}',
			etag                TEXT NOT NULL DEFAULT '',
			last_modified       TEXT NOT NULL DEFAULT '',
			last_run_id         INTEGER,
			last_sha256         TEXT NOT NULL DEFAULT '',
			last_ok_at          TEXT,
			node_count          INTEGER NOT NULL DEFAULT 0,
			next_attempt_at     TEXT,
			last_error          TEXT NOT NULL DEFAULT '',
			created_at          TEXT NOT NULL,
			updated_at          TEXT NOT NULL,
			revision            INTEGER NOT NULL DEFAULT 1,
			content             TEXT NOT NULL DEFAULT ''
		)`,
		`INSERT INTO sources_new (` + cols + `) SELECT ` + cols + ` FROM sources`,
		`DROP TABLE sources`,
		`ALTER TABLE sources_new RENAME TO sources`,
		`CREATE INDEX IF NOT EXISTS idx_sources_priority ON sources (priority, id)`,
	}
	for _, stmt := range stmts {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("store: rebuild sources table: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store: commit sources rebuild: %w", err)
	}
	if err := fkOn(); err != nil {
		return fmt.Errorf("store: re-enable foreign keys after sources rebuild: %w", err)
	}

	rows, err := conn.QueryContext(ctx, `PRAGMA foreign_key_check`)
	if err != nil {
		return fmt.Errorf("store: foreign_key_check after sources rebuild: %w", err)
	}
	defer func() { _ = rows.Close() }()
	if rows.Next() {
		var table string
		var rowid any
		var parent string
		var fkid int
		if err := rows.Scan(&table, &rowid, &parent, &fkid); err != nil {
			return fmt.Errorf("store: scan foreign_key_check row: %w", err)
		}
		return fmt.Errorf("store: foreign_key_check violation after sources rebuild: table=%s parent=%s fk=%d", table, parent, fkid)
	}
	return rows.Err()
}

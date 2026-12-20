-- 0005_entry_categories.sql — port entry categories.
--
-- Categories are labels for the panel; an entry belongs to at most one. The
-- system category (system = 1) is seeded by the Go code right after migrations
-- and can never be deleted; the unique partial index keeps exactly one row.
--
-- entries.category_id is added idempotently in Go (ensureColumns) because
-- SQLite has no "ALTER TABLE ... ADD COLUMN IF NOT EXISTS"; its index is
-- created in ensureIndexes for the same reason.

CREATE TABLE IF NOT EXISTS entry_categories (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    name       TEXT NOT NULL UNIQUE,
    system     INTEGER NOT NULL DEFAULT 0 CHECK (system IN (0, 1)),
    sort_order INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    revision   INTEGER NOT NULL DEFAULT 1
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_entry_categories_system
    ON entry_categories (system) WHERE system = 1;

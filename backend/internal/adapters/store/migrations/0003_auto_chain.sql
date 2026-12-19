-- 0003_auto_chain.sql — automatic chain candidates and rolling candidate health.
--
-- SQLite cannot add columns idempotently, so the new chains columns (mode,
-- filter, min_hops, max_hops, candidate_limit, probe_url) are added in Go by
-- ensureColumns (see store.go). The tables below use IF NOT EXISTS so opening
-- a database that was partially upgraded by hand remains safe.
--
-- chain_candidates:
--   one row per (chain_id, path_key); slot is the engine candidate slot.
-- chain_candidate_health:
--   keyed by (chain_id, path_key), not candidate_id, so replacing candidate
--   rows for the same path preserves measurements.

CREATE TABLE IF NOT EXISTS chain_candidates (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    chain_id   INTEGER NOT NULL REFERENCES chains(id) ON DELETE CASCADE,
    slot       INTEGER NOT NULL,
    hops       TEXT NOT NULL DEFAULT '[]',
    path_key   TEXT NOT NULL,
    active     INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0, 1)),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE (chain_id, path_key),
    UNIQUE (chain_id, slot)
);

CREATE INDEX IF NOT EXISTS idx_chain_candidates_chain ON chain_candidates(chain_id);

CREATE TABLE IF NOT EXISTS chain_candidate_health (
    chain_id             INTEGER NOT NULL REFERENCES chains(id) ON DELETE CASCADE,
    path_key             TEXT NOT NULL,
    state                TEXT NOT NULL DEFAULT 'unknown' CHECK (state IN ('unknown', 'healthy', 'degraded', 'down')),
    latency_ms           INTEGER,
    ewma_ms              REAL NOT NULL DEFAULT 0,
    p95_ms               REAL NOT NULL DEFAULT 0,
    jitter_ms            REAL NOT NULL DEFAULT 0,
    success_count        INTEGER NOT NULL DEFAULT 0,
    failure_count        INTEGER NOT NULL DEFAULT 0,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    sample_count         INTEGER NOT NULL DEFAULT 0,
    last_error           TEXT NOT NULL DEFAULT '',
    checked_at           TEXT,
    stale                INTEGER NOT NULL DEFAULT 0 CHECK (stale IN (0, 1)),
    source               TEXT NOT NULL DEFAULT '',
    cooldown_until       TEXT,
    updated_at           TEXT NOT NULL,
    PRIMARY KEY (chain_id, path_key)
);

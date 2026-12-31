-- 0010_node_access_landings_paths.sql
-- Node-access landings and materialized (landing, relay) paths.
-- Legacy tables chains / chain_candidates / chain_candidate_health are NOT dropped
-- or modified here; new code stops reading/writing them and they remain for
-- backup-verified rollback until step 5 cleanup.

-- 1. One row per optimized landing. No id/name/enabled/mode/managed columns:
--    landing_node_key IS the primary key. Deliberately NO foreign key to nodes:
--    managed landings do not pin nodes (store/sources.go:770-774); node rows can
--    be deleted and re-added by source refresh, and Reconcile owns landing deletion.
CREATE TABLE IF NOT EXISTS node_access_landings (
    landing_node_key TEXT PRIMARY KEY,
    hops             TEXT NOT NULL DEFAULT '[]',
    paths_updated_at TEXT,
    revision         INTEGER NOT NULL DEFAULT 1,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL
);

-- 2. Active and retained-inactive paths per landing.
--    Direct landing path has relay_node_key = '' and tag = 'n:<landing>'.
--    One-hop relay path has relay_node_key = R and tag = 'p:<R>/<landing>'.
--    PK (landing_node_key, tag); no surrogate id, no slot, no path_key, no chain_id.
CREATE TABLE IF NOT EXISTS node_access_paths (
    landing_node_key TEXT NOT NULL REFERENCES node_access_landings(landing_node_key) ON DELETE CASCADE,
    relay_node_key   TEXT NOT NULL DEFAULT '',
    hops             TEXT NOT NULL DEFAULT '[]',
    tag              TEXT NOT NULL,
    active           INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0, 1)),
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL,
    PRIMARY KEY (landing_node_key, tag)
);
CREATE INDEX IF NOT EXISTS idx_node_access_paths_landing_active
    ON node_access_paths (landing_node_key, active);
CREATE INDEX IF NOT EXISTS idx_node_access_paths_relay
    ON node_access_paths (relay_node_key);

-- 3. Path health keyed by (landing_node_key, tag).
--    FK points ONLY to node_access_landings (NOT to node_access_paths), matching
--    legacy 0003_auto_chain.sql:30 semantics: removing a path (soft active=0 or
--    hard delete) keeps its health row so re-adding the path reuses history;
--    deleting the landing row cascades both paths and path health.
--    recent_samples is a first-class column here (no ensureColumns needed for it).
CREATE TABLE IF NOT EXISTS node_access_path_health (
    landing_node_key    TEXT NOT NULL REFERENCES node_access_landings(landing_node_key) ON DELETE CASCADE,
    tag                 TEXT NOT NULL,
    state               TEXT NOT NULL DEFAULT 'unknown' CHECK (state IN ('unknown', 'healthy', 'degraded', 'down')),
    latency_ms          INTEGER,
    ewma_ms             REAL NOT NULL DEFAULT 0,
    p95_ms              REAL NOT NULL DEFAULT 0,
    jitter_ms           REAL NOT NULL DEFAULT 0,
    success_count       INTEGER NOT NULL DEFAULT 0,
    failure_count       INTEGER NOT NULL DEFAULT 0,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    sample_count        INTEGER NOT NULL DEFAULT 0,
    last_error          TEXT NOT NULL DEFAULT '',
    checked_at          TEXT,
    stale               INTEGER NOT NULL DEFAULT 0 CHECK (stale IN (0, 1)),
    source              TEXT NOT NULL DEFAULT '',
    cooldown_until      TEXT,
    updated_at          TEXT NOT NULL,
    recent_samples      TEXT NOT NULL DEFAULT '[]',
    PRIMARY KEY (landing_node_key, tag)
);

-- 4. Rebuild target_health to widen CHECK(target_kind) from ('node','chain') to
--    ('node','chain','landing'). SQLite cannot ALTER a CHECK constraint.
--    Safe inside the migrate transaction with foreign_keys=ON because:
--      * no table REFERENCES target_health;
--      * target_health itself has no outbound FKs and no secondary indexes/triggers.
--    NOTE: do NOT write PRAGMA foreign_keys=OFF here -- it is a silent no-op inside
--    a transaction.
CREATE TABLE target_health_new (
    target_kind    TEXT NOT NULL CHECK (target_kind IN ('node', 'chain', 'landing')),
    target_id      TEXT NOT NULL,
    state          TEXT NOT NULL DEFAULT 'unknown' CHECK (state IN ('unknown', 'healthy', 'degraded', 'down')),
    latency_ms     INTEGER,
    checked_at     TEXT,
    success_streak INTEGER NOT NULL DEFAULT 0,
    fail_streak    INTEGER NOT NULL DEFAULT 0,
    last_error     TEXT NOT NULL DEFAULT '',
    stale          INTEGER NOT NULL DEFAULT 0 CHECK (stale IN (0, 1)),
    source         TEXT NOT NULL DEFAULT '',
    cooldown_until TEXT,
    updated_at     TEXT NOT NULL,
    PRIMARY KEY (target_kind, target_id)
);

-- Keep all existing node and legacy chain aggregate health rows untouched.
INSERT INTO target_health_new (
    target_kind, target_id, state, latency_ms, checked_at,
    success_streak, fail_streak, last_error, stale, source, cooldown_until, updated_at
)
SELECT
    target_kind, target_id, state, latency_ms, checked_at,
    success_streak, fail_streak, last_error, stale, source, cooldown_until, updated_at
FROM target_health
WHERE target_kind IN ('node', 'chain');

-- Seed 'landing' aggregate health (and its scheduling-anchor checked_at) from the
-- existing chain health of every remaining mode='node' chain. Legacy 'chain' rows
-- above are kept frozen until step 5 so the old table state is preserved.
INSERT OR IGNORE INTO target_health_new (
    target_kind, target_id, state, latency_ms, checked_at,
    success_streak, fail_streak, last_error, stale, source, cooldown_until, updated_at
)
SELECT
    'landing', c.landing_node_key, h.state, h.latency_ms, h.checked_at,
    h.success_streak, h.fail_streak, h.last_error, h.stale, h.source, h.cooldown_until, h.updated_at
FROM target_health h
JOIN chains c ON h.target_kind = 'chain' AND h.target_id = CAST(c.id AS TEXT)
WHERE c.mode = 'node'
  AND TRIM(COALESCE(c.landing_node_key, '')) <> ''
ORDER BY c.id;

DROP TABLE target_health;
ALTER TABLE target_health_new RENAME TO target_health;

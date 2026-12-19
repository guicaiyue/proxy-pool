-- 0004_node_quality.sql — node quality/tier state for tiered scheduling.
--
-- Stored separately from nodes so periodic quality evaluation never bumps
-- nodes.revision or triggers an engine rebuild. The chains.landing_node_key
-- and chains.candidates_updated_at columns are added idempotently in Go by
-- ensureColumns, because SQLite cannot add columns with IF NOT EXISTS.

CREATE TABLE IF NOT EXISTS node_quality_state (
    node_key            TEXT PRIMARY KEY REFERENCES nodes(node_key) ON DELETE CASCADE,
    tier                INTEGER NOT NULL DEFAULT 2 CHECK (tier IN (1, 2, 3)),
    quality_score       REAL NOT NULL DEFAULT 0,
    purity_norm         REAL NOT NULL DEFAULT 0,
    stability_norm      REAL NOT NULL DEFAULT 0,
    bandwidth_mbps      REAL,
    last_probe_at       TEXT,
    last_tier_change_at TEXT,
    reason              TEXT NOT NULL DEFAULT '',
    updated_at          TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_node_quality_state_tier ON node_quality_state(tier);

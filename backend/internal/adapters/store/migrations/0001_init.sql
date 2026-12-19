-- 0001_init.sql — proxy-pool initial schema (SQLite).
--
-- Timestamps are TEXT in fixed-width UTC form
-- "2006-01-02T15:04:05.000000000Z" so SQL ordering is chronological.
-- JSON columns hold compact JSON text. Secrets (source headers, account
-- passwords, settings pepper) live in dedicated columns and are never exposed
-- by list/get reads except through the explicit reveal/header accessors.

-- Control-plane settings: a single row keyed "control" holds the typed
-- settings document (including the node_key HMAC pepper). settings is kept as
-- a KV table so future keys can be added without migrations.
CREATE TABLE settings (
    key        TEXT PRIMARY KEY,
    value      TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE sources (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    name                TEXT NOT NULL UNIQUE,
    url                 TEXT NOT NULL,
    kind                TEXT NOT NULL CHECK (kind IN ('url', 'file')),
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
    revision            INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX idx_sources_priority ON sources (priority, id);

CREATE TABLE source_runs (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id       INTEGER NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    state           TEXT NOT NULL CHECK (state IN ('queued', 'running', 'applied', 'suspect', 'approved', 'failed', 'not_modified')),
    trigger_kind    TEXT NOT NULL DEFAULT 'manual',
    started_at      TEXT NOT NULL,
    finished_at     TEXT,
    fetched_bytes   INTEGER NOT NULL DEFAULT 0,
    sha256          TEXT NOT NULL DEFAULT '',
    node_count      INTEGER NOT NULL DEFAULT 0,
    prev_node_count INTEGER NOT NULL DEFAULT 0,
    diff            TEXT NOT NULL DEFAULT '{}',
    skipped         TEXT NOT NULL DEFAULT '[]',
    error           TEXT NOT NULL DEFAULT '',
    not_modified    INTEGER NOT NULL DEFAULT 0 CHECK (not_modified IN (0, 1)),
    etag            TEXT NOT NULL DEFAULT '',
    last_modified   TEXT NOT NULL DEFAULT '',
    candidate_nodes TEXT NOT NULL DEFAULT '[]',
    updated_at      TEXT NOT NULL
);
CREATE INDEX idx_source_runs_source ON source_runs (source_id, id DESC);

CREATE TABLE source_nodes (
    source_id     INTEGER NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    node_key      TEXT NOT NULL,
    present       INTEGER NOT NULL DEFAULT 1 CHECK (present IN (0, 1)),
    position      INTEGER NOT NULL DEFAULT 0,
    record        TEXT NOT NULL DEFAULT '{}',
    config_hash   TEXT NOT NULL DEFAULT '',
    first_seen_at TEXT NOT NULL,
    last_seen_at  TEXT NOT NULL,
    last_run_id   INTEGER,
    PRIMARY KEY (source_id, node_key)
);
CREATE INDEX idx_source_nodes_node ON source_nodes (node_key);

CREATE TABLE nodes (
    node_key       TEXT PRIMARY KEY,
    name           TEXT NOT NULL,
    protocol       TEXT NOT NULL,
    server         TEXT NOT NULL,
    port           INTEGER NOT NULL,
    transport      TEXT NOT NULL DEFAULT '{"type":"","path":"","host":"","service_name":""}',
    security       TEXT NOT NULL DEFAULT '{"type":"none","sni":""}',
    config         TEXT NOT NULL DEFAULT '{}',
    country        TEXT NOT NULL DEFAULT '',
    country_source TEXT NOT NULL DEFAULT '',
    disabled       INTEGER NOT NULL DEFAULT 0 CHECK (disabled IN (0, 1)),
    tags           TEXT NOT NULL DEFAULT '[]',
    note           TEXT NOT NULL DEFAULT '',
    first_seen_at  TEXT NOT NULL,
    last_seen_at   TEXT NOT NULL,
    updated_at     TEXT NOT NULL,
    revision       INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX idx_nodes_country ON nodes (country);
CREATE INDEX idx_nodes_protocol ON nodes (protocol);
CREATE INDEX idx_nodes_disabled ON nodes (disabled);

CREATE TABLE chains (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    name       TEXT NOT NULL UNIQUE,
    enabled    INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    hops       TEXT NOT NULL DEFAULT '[]',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    revision   INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE entries (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    name           TEXT NOT NULL,
    listen_host    TEXT NOT NULL,
    port           INTEGER NOT NULL CHECK (port BETWEEN 1 AND 65535),
    enabled        INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    mode           TEXT NOT NULL CHECK (mode IN ('random', 'sticky', 'specify', 'chain')),
    strategy       TEXT NOT NULL DEFAULT '',
    filter         TEXT NOT NULL DEFAULT '{}',
    chain_id       INTEGER REFERENCES chains(id) ON DELETE SET NULL,
    listener_state TEXT NOT NULL DEFAULT '',
    listener_error TEXT NOT NULL DEFAULT '',
    listener_since TEXT,
    created_at     TEXT NOT NULL,
    updated_at     TEXT NOT NULL,
    revision       INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX idx_entries_port ON entries (port);
CREATE INDEX idx_entries_chain ON entries (chain_id);

CREATE TABLE accounts (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    entry_id        INTEGER NOT NULL REFERENCES entries(id) ON DELETE CASCADE,
    username        TEXT NOT NULL,
    password        TEXT NOT NULL,
    enabled         INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    target_kind     TEXT NOT NULL DEFAULT '' CHECK (target_kind IN ('', 'node', 'chain')),
    target_node_key TEXT NOT NULL DEFAULT '',
    target_chain_id INTEGER REFERENCES chains(id) ON DELETE SET NULL,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    revision        INTEGER NOT NULL DEFAULT 1,
    UNIQUE (entry_id, username)
);
CREATE INDEX idx_accounts_entry ON accounts (entry_id);
CREATE INDEX idx_accounts_target_node ON accounts (target_node_key);
CREATE INDEX idx_accounts_target_chain ON accounts (target_chain_id);

CREATE TABLE target_health (
    target_kind    TEXT NOT NULL CHECK (target_kind IN ('node', 'chain')),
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

CREATE TABLE node_profiles (
    node_key             TEXT PRIMARY KEY REFERENCES nodes(node_key) ON DELETE CASCADE,
    exit_ip              TEXT NOT NULL DEFAULT '',
    country              TEXT NOT NULL DEFAULT '',
    city                 TEXT NOT NULL DEFAULT '',
    asn                  INTEGER NOT NULL DEFAULT 0,
    org                  TEXT NOT NULL DEFAULT '',
    purity_score         INTEGER NOT NULL DEFAULT 0,
    purity_label         TEXT NOT NULL DEFAULT '',
    purity_factors       TEXT NOT NULL DEFAULT '[]',
    purity_rules_version TEXT NOT NULL DEFAULT '',
    updated_at           TEXT NOT NULL
);

CREATE TABLE operations (
    id              TEXT PRIMARY KEY,
    kind            TEXT NOT NULL,
    state           TEXT NOT NULL CHECK (state IN ('queued', 'running', 'succeeded', 'failed', 'canceled')),
    progress_done   INTEGER NOT NULL DEFAULT 0,
    progress_total  INTEGER NOT NULL DEFAULT 0,
    result          TEXT NOT NULL DEFAULT 'null',
    error           TEXT NOT NULL DEFAULT 'null',
    idempotency_key TEXT NOT NULL DEFAULT '',
    created_at      TEXT NOT NULL,
    started_at      TEXT,
    finished_at     TEXT,
    updated_at      TEXT NOT NULL
);
CREATE UNIQUE INDEX idx_operations_idempotency ON operations (idempotency_key) WHERE idempotency_key <> '';
CREATE INDEX idx_operations_state_kind ON operations (state, kind, created_at DESC);

CREATE TABLE events (
    seq        INTEGER PRIMARY KEY AUTOINCREMENT,
    type       TEXT NOT NULL,
    data       TEXT NOT NULL DEFAULT '{}',
    at         TEXT NOT NULL
);
CREATE INDEX idx_events_type_seq ON events (type, seq);

CREATE TABLE logs (
    seq     INTEGER PRIMARY KEY AUTOINCREMENT,
    at      TEXT NOT NULL,
    level   TEXT NOT NULL,
    message TEXT NOT NULL,
    attrs   TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX idx_logs_level_seq ON logs (level, seq);

CREATE TABLE zones (
    country    TEXT PRIMARY KEY,
    zone       TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

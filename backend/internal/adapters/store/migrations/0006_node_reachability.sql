-- 0006_node_reachability.sql — latest AI-entry reachability result per node.
--
-- One row per node (primary key + cascade delete): a new check replaces the
-- previous result, so there is no history table and no list/all join. The JSON
-- items column holds the per-target array produced by domain.ReachabilityItem
-- (http_status/latency_ms are JSON null when no measurement exists). exit_ip /
-- exit_country capture the routing context of the check so a later different
-- exit IP can mark the stored result stale.
--
-- Nothing here feeds node health, quality/tier state or routing; the table only
-- backs the on-demand "check AI entries" action and its read endpoint.

CREATE TABLE IF NOT EXISTS node_reachability (
    node_key     TEXT PRIMARY KEY REFERENCES nodes(node_key) ON DELETE CASCADE,
    checked_at   TEXT NOT NULL,
    status       TEXT NOT NULL CHECK (status IN ('pass', 'warn', 'fail', 'challenge', 'unknown')),
    items        TEXT NOT NULL DEFAULT '[]',
    exit_ip      TEXT NOT NULL DEFAULT '',
    exit_country TEXT NOT NULL DEFAULT '',
    updated_at   TEXT NOT NULL
);

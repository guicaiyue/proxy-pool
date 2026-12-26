-- 0007_port_pool_failover.sql — custom-port pool failover policy and account
-- switch history.
--
-- entries.failover holds the optional per-entry EntryFailover policy as JSON
-- (empty string = failover disabled). Only custom specify entries may set it;
-- existing specify entries stay strictly fixed until explicitly configured.
--
-- account_failover_switches records every committed automatic rebinding: the
-- account's old and new landing node keys, the machine reason, the selection
-- basis and the commit time. It is append-only history; the current binding
-- remains the single source of truth on accounts.target_*.

ALTER TABLE entries ADD COLUMN failover TEXT NOT NULL DEFAULT '';

CREATE TABLE IF NOT EXISTS account_failover_switches (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    entry_id     INTEGER NOT NULL REFERENCES entries(id) ON DELETE CASCADE,
    account_id   INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    old_node_key TEXT NOT NULL,
    new_node_key TEXT NOT NULL,
    reason       TEXT NOT NULL,
    basis        TEXT NOT NULL DEFAULT '',
    created_at   TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_account_failover_switches_account
    ON account_failover_switches (account_id, id DESC);

CREATE INDEX IF NOT EXISTS idx_account_failover_switches_entry
    ON account_failover_switches (entry_id, id DESC);

-- 0008_entry_mode_removal.sql — ports lose their mode and account targets
-- become landing nodes only.
--
-- The entries.mode CHECK constraint and the entries.chain_id foreign key/index
-- stay in the schema: rebuilding entries with foreign_keys enabled would
-- cascade-delete accounts. Both columns are deprecated and kept at the only
-- values the new model allows: mode='random', chain_id=NULL. New writes always
-- set them explicitly (see adapters/store/entries.go).
--
-- 1. Every port gets an explicit strategy; the empty legacy value becomes the
--    default rotate.
-- 2. Every port becomes mode='random' and chain_id=NULL.
--
-- Account targets are converted by migrateLegacyChainAccountTargets in
-- store.go, right after ensureColumns adds the chains.mode/landing_node_key
-- columns: those columns are not part of the SQL migration set, so a fresh
-- database would not have them yet while this file runs.
--
-- The manual chain rows themselves are removed by a later step, not here.

UPDATE entries SET strategy = 'rotate' WHERE TRIM(COALESCE(strategy, '')) = '';

UPDATE entries SET mode = 'random', chain_id = NULL;

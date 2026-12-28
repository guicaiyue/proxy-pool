-- 0009_manual_chain_removal.sql — delete user-managed chains and their
-- candidate/health rows. Only system-maintained managed node-access chains
-- (managed=1) remain.
--
-- Ordering: this file is applied by the second migrate() call in store.Open,
-- after ensureColumns and migrateLegacyChainAccountTargets. Fixed/node chain
-- account targets must be converted to their exit/landing node while the
-- chain rows still exist; running this delete first would lose that target.
--
-- entries.chain_id and accounts.target_chain_id were already cleared by 0008
-- and the Go account-target migration, so deleting chains cannot cascade into
-- entries or accounts. chain_candidates and chain_candidate_health cascade on
-- chain delete; they are deleted explicitly first so the intent is visible.

DELETE FROM chain_candidate_health
 WHERE chain_id IN (SELECT id FROM chains WHERE managed = 0);

DELETE FROM chain_candidates
 WHERE chain_id IN (SELECT id FROM chains WHERE managed = 0);

DELETE FROM target_health
 WHERE target_kind = 'chain'
   AND target_id IN (SELECT CAST(id AS TEXT) FROM chains WHERE managed = 0);

DELETE FROM chains WHERE managed = 0;

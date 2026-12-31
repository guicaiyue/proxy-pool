---
paths:
  - backend/internal/adapters/store
  - backend/internal/adapters/store/migrations/0001_init.sql
  - backend/internal/adapters/store/migrate_baseline.go
  - backend/internal/adapters/store/node_access_paths.go
  - backend/internal/domain/settings.go
---

## 概要

- SQLite 唯一权威（`store/store.go:35-41,90-170`）：写池 1 连接 + 读池默认 4（`query_only(1)` 只读）；写 DSN 带 `busy_timeout(5000)`、`journal_mode(WAL)`、`synchronous(NORMAL)`、`foreign_keys(1)`、`_txlock=immediate`；目录 `0700`、库文件（及存在的 `-wal`/`-shm`）`0600`。
- pepper 首次启动生成：`domain.GeneratePepper` 生成随机字节后以 base64 存进 `settings` 表 `key='control'` JSON 的 `pepper` 字段（`store/settings.go:151-175`）；丢 pepper 会让所有 `node_key` 变化。settings 只有业务 JSON 键 `node_access_tolerance_ms`/`node_access_probe_interval_s`（不再读 `auto_chain_*` 回退键，`decodeSettings` 只读新键，`store/settings.go:177-189`）；迁移用的 `migration.node_access_tables` marker 行已删除。
- **单基线迁移**：内嵌目录只剩 `migrations/0001_init.sql`（20 张业务表 + 21 个显式索引，`go:embed migrations/*.sql`）；`schema_migrations` 由 `migrate()` 创建（`store/store.go:380-446`）。`Open` 顺序：开写池 → `migrate(ctx, writeDB)`（新库执行基线，记 `(1,'0001_init.sql')`、`PRAGMA user_version=1`；已记录 version=1 的库跳过基线）→ `upgradeLegacySchema(ctx, writeDB)` → `fixFilePerms` → 开只读池 → `ensureSettings` + `ensureSystemCategory`（`store/store.go:124-137`）。
- **节点访问三表**（`0001_init.sql`）：`node_access_landings`（PK `landing_node_key`，无外键到 `nodes`）；`node_access_paths`（PK `(landing_node_key, tag)`，FK→`node_access_landings` ON DELETE CASCADE，索引 `(landing_node_key, active)`、`(relay_node_key)`）；`node_access_path_health`（PK `(landing_node_key, tag)`，18 列自带 `recent_samples`，FK 只指 `node_access_landings` 不指 `node_access_paths`，路径软删/删除保留健康、删落地级联删健康）。`target_health` 的 `target_kind` CHECK 只有 `('node','landing')`；`entries` 只有 16 列（无 `mode`/`chain_id`）；`accounts` 无 `target_chain_id`，`target_kind` CHECK 为 `('', 'node')`；`sources` 无 `kind` CHECK（`manual` 可用，`content` 列内联正文）。旧 `chains`/`chain_candidates`/`chain_candidate_health` 三表及其索引已彻底删除，路径模型无 `id/slot/path_key`。

## 踩坑

- **只支持从 v10（v2026.12.31）收敛到第五步基线，不支持更老库**：`migrate()` 看到旧库 `schema_migrations` 已有 version=1 会跳过 `0001_init.sql`，随后 `upgradeLegacySchema`（`store/migrate_baseline.go:77-223`）收敛旧形状。若库缺最终必需表（如 pre-v10 库缺 `node_access_*` 三表），`checkBaselineRequiredTables` 在任何破坏性改动前返回明确错误（提示先用 v2026.12.31 打开一次），事务回滚，磁盘库保持原样不半残（`:307-324`）。
- **幂等与失败重试**：检测条件（任一成立即需清理，`:226-279`）为 `chains` 表存在、`entries` 有 `mode`/`chain_id`、`accounts` 有 `target_chain_id` 或 `target_kind` CHECK 含 `'chain'`、`target_health` CHECK 含 `'chain'` 或有 `'chain'` 行、有 `migration.node_access_tables` 行、`schema_migrations` 有 `version<>1` 行；全新基线库与已收敛库全不满足，直接返回。清理在单条固定连接（`db.Conn`）上进行：事务外 `PRAGMA foreign_keys=OFF` → 单事务内重建/删除 → commit → 事务外恢复 `foreign_keys=ON`、`user_version=1`、`foreign_key_check` 0 行 → `VACUUM`（`:88-223`）。崩溃/中途失败回滚事务，下次启动重试。注意 pin 住连接后查表信息必须继续用该 `conn`，不能再用 `db`（写池只有 1 连接，会自锁）。
- **表重建与 FK**：`entries`/`accounts`/`target_health` 用建 `*_new` → 按显式列复制 → `DROP` → `RENAME` → 重建索引（FK OFF 下子表引用不受 DROP/RENAME 影响，`accounts` 指向重命名后的 `entries`）。`accounts` 中残留 `target_kind='chain'` 的行规整为 `target_kind='', target_node_key=''`；`target_health` 只复制 `node`/`landing` 行；`settings.control` JSON 去掉 `auto_chain_*` 两键但保留其它键与 revision。`VACUUM` 只在本次真做过清理时执行（事务外，报错则下次启动因无遗留跳过 VACUUM 正常打开）。
- **保留 `active=0` 路径与健康是产品决策，不是旧表残留**：软删路径保留 `node_access_path_health` 供重加同 tag 复用历史样本；`DeleteNodeAccessLanding` 只删 `'landing'` 聚合健康与落地行，靠 FK 级联清理（`store/node_access_paths.go:252-274`）。
- **回滚**：第五步库已删旧 `chains` 三表、`entries.mode/chain_id` 和 `accounts.target_chain_id`，v2026.12.31 及更早二进制打不开（SQL 引用已删列/表）。回滚必须 `docker compose down` 停容器后用升级前冷备份的整个 `data` 目录（含 `pool.db-wal`/`pool.db-shm` 与 `blobs/`）整体替换，再切旧 tag；只换镜像 tag 不可行。

## 关键变更

- 第五步清理（2026-12-31 后）：将 `0001..0010` 折叠为单一基线 `0001_init.sql`，删除 `ensureColumns`/`ensureIndexes`/`columnMigrations`/`indexMigrations`/`migrateLegacyChainAccountTargets`/`migrateSourcesKindSchema`/`migrateNodeAccessTables` 与两段式 `upTo` 迁移；旧链数据在 v2026.12.31 已一次性搬进 `node_access_*`（旧三表冻结），第五步直接删旧三表而不再做搬迁；`decodeSettings` 去掉 `auto_chain_*` 双读回退。生产拷贝（455,622,656 B）实测收敛+VACUUM 约 1.20s、二次 Open 约 1.1ms、清理后 441,184,256 B。

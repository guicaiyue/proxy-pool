---
paths:
  - backend/internal/adapters/store
  - backend/internal/adapters/store/migrations/0001_init.sql
  - backend/internal/adapters/store/migrate_baseline.go
  - backend/internal/adapters/store/node_access_paths.go
  - backend/internal/domain/settings.go
---

## 概要

- SQLite 唯一权威（`store/store.go`）：写池 1 连接 + 读池默认 4（`query_only(1)` 只读）；写 DSN 带 `busy_timeout(5000)`、`journal_mode(WAL)`、`synchronous(NORMAL)`、`foreign_keys(1)`、`_txlock=immediate`；目录 `0700`、库文件（及存在的 `-wal`/`-shm`）`0600`。
- `settings.control` 的 pepper 首次生成且只存服务端，丢失会改变全部 `node_key`。`store/settings.go` 读取中继规则 `relay_*` 与节点探测阶梯 `node_probe_ladder_s`，不回退 `auto_chain_*`。旧 JSON 缺池容量/触发门槛/周期间隔/阶梯时由 `decodeSettings` 补默认 10、700ms、14400s、`[5,20,60,600,3600]`，不改表（`store/relay_settings_test.go`）；语义为池按 `target_health.latency_ms` 升序取前 `relay_pool_size` 个（`relay_max_latency_ms` 仅保留字段，不参与准入）、当前路径延迟 `>=700ms`/超端口限值/失败才做池前 3 链比选。迁移 marker 已删。
- **单基线迁移**：内嵌目录只剩 `migrations/0001_init.sql`（19 张业务表 + 22 个显式索引，`go:embed migrations/*.sql`）；`schema_migrations` 由 `migrate()` 创建。`Open` 顺序：开写池 → `migrate(ctx, writeDB)`（新库执行基线，记 `(1,'0001_init.sql')`、`PRAGMA user_version=1`；已记录 version=1 的库跳过基线）→ `upgradeLegacySchema(ctx, writeDB)` → `fixFilePerms` → 开只读池 → `ensureSettings` + `ensureSystemCategory`。
- **节点访问两表 + 节点级健康**（`0001_init.sql`）：`node_access_landings`（PK `landing_node_key`，无外键到 `nodes`，不带聚合健康）；`node_access_paths`（PK `(landing_node_key, tag)`，FK→`node_access_landings` ON DELETE CASCADE，无持久化排名字段，**部分唯一索引 `idx_node_access_paths_one_active ON (landing_node_key) WHERE active=1` 保证每落地只有 1 条 active 路径**，列含 `latency_ms/checked_at`；`relay_node_key` 存 `hops[0]`，`hops` 最多 3 个节点）。`node_access_path_health` 整表已删。`target_health` 只有 `target_kind='node'` 行（CHECK `target_kind = 'node'`），列 `latency_ms/checked_at/fail_streak/last_error/disabled_until/updated_at`——`disabled_until` 是异常禁用结束时间（NULL=未禁用），API 的 `health.state` 由它和 `fail_streak`/`latency_ms`/`checked_at` 派生、不落库。`paths_updated_at` 是最近一次换链/比选提交时间（keep 轮、手动复测、路径裁剪均不推进），`paths_updated_at IS NULL` 表示从未比选提交过；下轮到期由该路径 `checked_at` 锚定。样本不按年龄自动过期。`entries` 只有 16 列（无 `mode`/`chain_id`）；`accounts` 无 `target_chain_id`，`target_kind` CHECK 为 `('', 'node')`；`sources` 无 `kind` CHECK（`manual` 可用，`content` 列内联正文）。旧 `chains`/`chain_candidates`/`chain_candidate_health` 三表及其索引已彻底删除，路径模型无 `id/slot/path_key`。

## 踩坑

- **旧版单基线与 v10 可一次性收敛，更老库不支持**：`migrate()` 看到旧库 `schema_migrations` 已有 version=1 会跳过 `0001_init.sql`，随后 `upgradeLegacySchema`（`store/migrate_baseline.go`）收敛旧形状。若库缺最终必需表（如 pre-v10 库缺 `node_access_*`），`checkBaselineRequiredTables` 在任何破坏性改动前返回明确错误（提示先用 v2026.12.31 打开一次），事务回滚，磁盘库保持原样不半残。
- **幂等与失败重试**：检测条件（任一成立即需清理）为 `node_access_paths` 仍含退役排名字段 `scan_rank`、缺 `latency_ms`/`checked_at`、或同一落地有多条 `active=1`；`node_access_path_health` 表仍存在；缺 `idx_node_access_paths_one_active`；`target_health` 缺 `disabled_until`、仍带旧状态/样本列、CHECK 含 `'landing'`/`'chain'` 或有非 `node` 行；`chains` 表存在；`entries` 有 `mode`/`chain_id`；`accounts` 有 `target_chain_id` 或 CHECK 含 `'chain'`；有 `migration.node_access_tables` 行；`schema_migrations` 有 `version<>1` 行；全新基线库与已收敛库全不满足，直接返回。清理在单条固定连接（`db.Conn`）上进行：事务外 `PRAGMA foreign_keys=OFF` → 单事务内重建/删除 → commit → 事务外恢复 `foreign_keys=ON`、`user_version=1`、`foreign_key_check` 0 行 → `VACUUM`。崩溃/中途失败回滚事务，下次启动重试。注意 pin 住连接后查表信息必须继续用该 `conn`，不能再用 `db`（写池只有 1 连接，会自锁）。
- **表重建与 FK**：`entries`/`accounts`/`target_health`/`node_access_paths` 都用建 `*_new` → 按显式列复制 → `DROP` → `RENAME` → 重建索引（FK OFF 下子表引用不受 DROP/RENAME 影响）。`accounts` 中残留 `target_kind='chain'` 的行规整为 `target_kind='', target_node_key=''`；`target_health` 只复制 `node` 行并随后删非 `node` 行；`node_access_paths` 每落地只留 1 条 active（按 `latency_ms` 升序、`updated_at DESC`、`tag` 取第一条，并用旧 `node_access_path_health` 回填 `latency_ms/checked_at`）；`settings.control` JSON 去掉 `auto_chain_*`、`node_access_tolerance_ms`、`node_access_probe_interval_s`、`probe_down_after` 等已退役键但保留其它键与 revision。`VACUUM` 只在本次真做过清理时执行（事务外，报错则下次启动因无遗留跳过 VACUUM 正常打开）。
- **不保留候选集合与旧路径健康**：收敛只保留每落地最快的那条 active 路径，旧 `active=0` 软删路径与旧路径健康行随旧表丢弃；`DeleteNodeAccessLanding` 只删落地行，靠 FK 级联删 `node_access_paths`（不再触碰 `target_health`，节点健康行独立保留）。
- **回滚**：旧库升级后已删 `chains` 三表、`entries.mode/chain_id`、`accounts.target_chain_id` 与 `node_access_path_health`，v2026.12.31 及更早二进制打不开（SQL 引用已删列/表）。回滚必须 `docker compose down` 停容器后用升级前冷备份的整个 `data` 目录（含 `pool.db-wal`/`pool.db-shm` 与 `blobs/`）整体替换，再切旧 tag；只换镜像 tag 不可行。

## 关键变更

- 第五步（2026-12-31，`2ab1033`，已上线 `v2026.12.31-1`）：`0001..0010` 折叠为单基线 `0001_init.sql`；旧链遗留代码（`ensureColumns`/`ensureIndexes`/`columnMigrations`/`indexMigrations`/`migrateLegacyChainAccountTargets`/`migrateSourcesKindSchema`/`migrateNodeAccessTables`/两段式 `upTo`）与 `decodeSettings` 的 `auto_chain_*` 双读一并删除；旧三表直接 DROP（v2026.12.31 已把数据搬进 `node_access_*`）。生产拷贝实测收敛+VACUUM 约 1.2s、二次 Open 约 1.1ms。

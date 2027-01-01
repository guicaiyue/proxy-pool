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
- `settings.control` 的 pepper 首次生成且只存服务端，丢失会改变全部 `node_key`。`store/settings.go` 读取中继规则 `relay_*`，不回退 `auto_chain_*`。旧 JSON 缺池容量、准入延迟、落地优化触发门槛或周期检测间隔时，由 `decodeSettings` 分别补 10、400ms、700ms、14400s，不改表（`store/relay_settings_test.go`）；语义为池准入看当前最优路径健康 `<400ms`、非池节点当前最优路径延迟 `>=700ms`/超端口限值/失败才做池前 3 链比选。迁移 marker 已删。
- **单基线迁移**：内嵌目录只剩 `migrations/0001_init.sql`（20 张业务表 + 21 个显式索引，`go:embed migrations/*.sql`）；`schema_migrations` 由 `migrate()` 创建（`store/store.go:380-446`）。`Open` 顺序：开写池 → `migrate(ctx, writeDB)`（新库执行基线，记 `(1,'0001_init.sql')`、`PRAGMA user_version=1`；已记录 version=1 的库跳过基线）→ `upgradeLegacySchema(ctx, writeDB)` → `fixFilePerms` → 开只读池 → `ensureSettings` + `ensureSystemCategory`（`store/store.go:124-137`）。
- **节点访问三表**（`0001_init.sql`）：`node_access_landings`（PK `landing_node_key`，无外键到 `nodes`）；`node_access_paths`（PK `(landing_node_key, tag)`，FK→`node_access_landings` ON DELETE CASCADE，`scan_rank` 0..4，索引 `(landing_node_key, active)`、`(relay_node_key)`；`relay_node_key` 对单/双中转链均存 `hops[0]`，`hops` 最多 3 个节点）；`node_access_path_health`（PK `(landing_node_key, tag)`，18 列自带 `recent_samples`，FK 只指 `node_access_landings` 不指 `node_access_paths`，路径软删/删除保留健康、删落地级联删健康）。本轮周期语义调整**未新增或修改表列**，只改字段含义：`paths_updated_at` 是最近一次成功**中继比选提交**时间（keep 保测、手动复测、离池裁剪均不推进它），`paths_updated_at IS NULL` 表示从未比选落排名；`target_health('landing', L).checked_at` 记录最近一次周期检测完成时间，作为下一轮 `relayScanDue` 调度锚点。样本不按年龄自动过期，`node_access_path_health.stale` 只存显式写入标记，不会被周期/手动测量因样本老旧写成 1。`target_health` 的 `target_kind` CHECK 只有 `('node','landing')`；`entries` 只有 16 列（无 `mode`/`chain_id`）；`accounts` 无 `target_chain_id`，`target_kind` CHECK 为 `('', 'node')`；`sources` 无 `kind` CHECK（`manual` 可用，`content` 列内联正文）。旧 `chains`/`chain_candidates`/`chain_candidate_health` 三表及其索引已彻底删除，路径模型无 `id/slot/path_key`。

## 踩坑

- **旧版单基线与 v10 可一次性收敛，更老库不支持**：`migrate()` 看到旧库 `schema_migrations` 已有 version=1 会跳过 `0001_init.sql`，随后 `upgradeLegacySchema`（`store/migrate_baseline.go:77-223`）收敛旧形状。若库缺最终必需表（如 pre-v10 库缺 `node_access_*` 三表），`checkBaselineRequiredTables` 在任何破坏性改动前返回明确错误（提示先用 v2026.12.31 打开一次），事务回滚，磁盘库保持原样不半残（`:307-324`）。
- **幂等与失败重试**：检测条件（任一成立即需清理，`:226-279`）为 `node_access_paths` 缺少 `scan_rank`、`chains` 表存在、`entries` 有 `mode`/`chain_id`、`accounts` 有 `target_chain_id` 或 `target_kind` CHECK 含 `'chain'`、`target_health` CHECK 含 `'chain'` 或有 `'chain'` 行、有 `migration.node_access_tables` 行、`schema_migrations` 有 `version<>1` 行；全新基线库与已收敛库全不满足，直接返回。清理在单条固定连接（`db.Conn`）上进行：事务外 `PRAGMA foreign_keys=OFF` → 单事务内重建/删除 → commit → 事务外恢复 `foreign_keys=ON`、`user_version=1`、`foreign_key_check` 0 行 → `VACUUM`（`:88-223`）。崩溃/中途失败回滚事务，下次启动重试。注意 pin 住连接后查表信息必须继续用该 `conn`，不能再用 `db`（写池只有 1 连接，会自锁）。
- **表重建与 FK**：`entries`/`accounts`/`target_health` 用建 `*_new` → 按显式列复制 → `DROP` → `RENAME` → 重建索引（FK OFF 下子表引用不受 DROP/RENAME 影响，`accounts` 指向重命名后的 `entries`）。`accounts` 中残留 `target_kind='chain'` 的行规整为 `target_kind='', target_node_key=''`；`target_health` 只复制 `node`/`landing` 行；`settings.control` JSON 去掉 `auto_chain_*` 两键但保留其它键与 revision。`VACUUM` 只在本次真做过清理时执行（事务外，报错则下次启动因无遗留跳过 VACUUM 正常打开）。
- **保留 `active=0` 路径与健康是产品决策，不是旧表残留**：软删路径保留 `node_access_path_health` 供重加同 tag 复用历史样本；`DeleteNodeAccessLanding` 只删 `'landing'` 聚合健康与落地行，靠 FK 级联清理（`store/node_access_paths.go:252-274`）。
- 例外：首次从无 `scan_rank` 的库升级时，`store/migrate_baseline.go:resetUnrankedAccessPaths` 一次性清空旧路径和路径/落地健康，保留落地、节点及节点健康，重置比选时间。不能从旧排名推断端到端顺序。此后启动保留排名。
- **回滚**：第五步库已删旧 `chains` 三表、`entries.mode/chain_id` 和 `accounts.target_chain_id`，v2026.12.31 及更早二进制打不开（SQL 引用已删列/表）。回滚必须 `docker compose down` 停容器后用升级前冷备份的整个 `data` 目录（含 `pool.db-wal`/`pool.db-shm` 与 `blobs/`）整体替换，再切旧 tag；只换镜像 tag 不可行。

## 关键变更

- 第五步（2026-12-31，`2ab1033`，已上线 `v2026.12.31-1`）：`0001..0010` 折叠为单基线 `0001_init.sql`；旧链遗留代码（`ensureColumns`/`ensureIndexes`/`columnMigrations`/`indexMigrations`/`migrateLegacyChainAccountTargets`/`migrateSourcesKindSchema`/`migrateNodeAccessTables`/两段式 `upTo`）与 `decodeSettings` 的 `auto_chain_*` 双读一并删除；旧三表直接 DROP（v2026.12.31 已把数据搬进 `node_access_*`）。生产拷贝实测收敛+VACUUM 约 1.2s、二次 Open 约 1.1ms。

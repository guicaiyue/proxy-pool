---
paths:
  - backend/internal/adapters/store
  - backend/internal/adapters/store/migrations
  - backend/internal/adapters/store/migrations/0010_node_access_landings_paths.sql
  - backend/internal/adapters/store/migrate_node_access.go
  - backend/internal/adapters/store/node_access_paths.go
  - backend/internal/domain/settings.go
---

## 概要

- SQLite 唯一权威（`store/store.go:35-41,90-170`）：写池 1 连接 + 读池默认 4（`query_only(1)` 只读）；写 DSN 带 `busy_timeout(5000)`、`journal_mode(WAL)`、`synchronous=NORMAL`、`foreign_keys(1)`、`_txlock=immediate`，读 DSN 带 `query_only(1)`；目录 `0700`、库文件（及存在的 `-wal`/`-shm`）`0600`。
- pepper 首次启动生成：`domain.GeneratePepper` 取 32 随机字节再 hex 编码为 64 字节（`domain/settings.go:232-240`），再以 base64 存进 `settings` 表 `key='control'` JSON 文档的 `pepper` 字段（`store/settings.go:15,64,141-164`）；`node_key` 由节点配置 + 以 pepper 为 key 的凭证 HMAC 派生，丢 pepper 会让所有 `node_key` 变化。`settings` 表另有**独立 KV 行** `key='migration.node_access_tables'`（不在 `control` JSON 内）。
- 迁移：`go:embed migrations/*.sql`（`store.go:44-45`）+ `schema_migrations` + `PRAGMA user_version`，每文件单事务、每次打开幂等。`Open` 执行顺序（`store.go:128-159`）：
  1. SQL 迁移 ≤`0008`（`legacyChainRemovalCutoff=8`）→ `ensureColumns`（`columnMigrations`）→ `migrateLegacyChainAccountTargets`（账号链目标转节点，`store.go:136,581`）；
  2. 剩余 SQL 迁移（`0009` 删手动链、`0010` 建新三表）→ `migrateSourcesKindSchema`（去 `sources.kind` CHECK、保 manual 支持）→ **`migrateNodeAccessTables`** → `ensureIndexes`（含旧 `idx_chains_managed_landing`）→ 开只读池。
- **`0010_node_access_landings_paths.sql` 建三表 + 重建 `target_health`**（`store/migrations/0010_node_access_landings_paths.sql:11-118`）：
  - `node_access_landings`（`:11-18`）：PK `landing_node_key`，列 `hops`（默认 `'[]'`）、`paths_updated_at`（可空）、`revision`（默认 1）、`created_at/updated_at`；**没有** `id/name/enabled/mode/managed`，**无外键到 `nodes`**（落地不锁定节点，来源刷新可删节点行，Reconcile 管落地删除）。
  - `node_access_paths`（`:24-37`）：PK `(landing_node_key, tag)`，`landing_node_key` FK→`node_access_landings` `ON DELETE CASCADE`，`relay_node_key`（直连 `''`）、`hops`、`tag`、`active`（`CHECK (active IN (0,1))`）、时间戳；索引 `(landing_node_key, active)`、`(relay_node_key)`；**没有** `id/slot/chain_id/path_key`。
  - `node_access_path_health`（`:45-65`）：共 18 列（含 PK `landing_node_key, tag` 与 `recent_samples`），`state` 四态 CHECK；FK **只指 `node_access_landings` `ON DELETE CASCADE`**、**不指 `node_access_paths`**——路径软删 `active=0` 或删除不丢健康（重加同 tag 复用历史），删落地级联删路径与健康；`recent_samples` 是表定义自带一等列（不需 `ensureColumns`）。
  - `target_health`（`:67-118`）：重建 `target_health_new` 把 `target_kind` CHECK 扩为 `('node','chain','landing')` 后 `DROP`+`RENAME`；保留全部原 `'node'` 与 `'chain'` 行不动，并从 `chains.mode='node'` 链的 `'chain'` 健康行播种 `'landing'` 行（`INSERT OR IGNORE`、`ORDER BY c.id`），旧 `'chain'` 行保留冻结到第五步。
- **Go 搬迁与 marker**（`migrateNodeAccessTables`，`store/migrate_node_access.go:87-265`）：一次性、单事务；唯一跳过判据是 `settings` 表里存在 `migration.node_access_tables` 行（marker 值是搬迁统计 summary JSON，`Store` 内不被 `settingsDoc` 读写触碰），marker 与拷贝数据同事务提交。`chains` 表不存在则只打 marker 退出。搬迁只读 `mode='node'` 且非空落地行：每落地取最小旧 chain id 为 winner（重复落地计数跳过）；`active=0` 候选与健康照迁（仅跳过无效 hops/非 winner 链），tag 由 `PathTerminalTag(hops)` 重算；`recent_samples` 解析截断到 ≤20 条、失败兜底 `[]`；反推不出 tag 的孤儿健康（及未映射候选的健康）不迁、留旧表并计数；提交前跑 `PRAGMA foreign_key_check`（失败整事务回滚）。
- **第五步前保留的旧兼容设施**（新代码对它们只读或不碰）：
  - 旧三表 `chains`/`chain_candidates`/`chain_candidate_health` 与旧 `target_health('chain')` 行保留不删、新代码不写（`0010:1-5`；`store/node_access_paths.go` 全文件只操作新三表与 `'landing'` 健康）。`chain_candidates.slot` 列及 `UNIQUE(chain_id, slot)`/`path_key` 随旧表一起只剩历史（`store/migrations/0003_auto_chain.sql:14-25`），新模型无槽位与 `path_key`。
  - `columnMigrations` 里旧 `chains` 全部补列（含 `candidate_limit` 默认 8 等）和 `chain_candidate_health.recent_samples` 保留（`store.go:491-512`）；部分唯一索引 `idx_chains_managed_landing` 仍由 `ensureIndexes` 建（`:517-523`）；`migrateLegacyChainAccountTargets` 与 0001..0009 迁移都保留（其 SQL 幂等，后续 Open 无行可改）。
  - 新代码写 `node_access_*` 设置键（`node_access_tolerance_ms`、`node_access_probe_interval_s`），读库 `decodeSettings` 只读回退旧 JSON `auto_chain_*` 键（新键存在含 0 优先；读不改盘，下次写只写新键，`store/settings.go:189-207`）。
- 新存储层写入语义（`store/node_access_paths.go`）：`app.Store` 11 个方法；`ReplaceNodeAccessPaths` 单事务校验 `expectRevision` 后 upsert 传入 active 路径、差集软删 `active=0`、写 `paths_updated_at`，`revision` 不自增（`:139-250`）；`GetNodeAccessPathHealth` 返回键为 `tag` 的 `PathHealthIndex` 且只含 active 路径（`:392-418`）；`SetNodeAccessPathHealth`/`Batch` 要求目标路径 `active=1` 且 tag 匹配 hops 才写（`:481-501`）；`DeleteNodeAccessLanding` 删 `'landing'` 健康行和落地行并靠 FK 级联删路径/路径健康（`:256-276`）。

## 踩坑

- **marker 唯一跳过判据**：绝不能改成「`node_access_landings` 非空就不迁」——用户把落地全删后重启会撞上 marker 已写（安全）但若改成看新表为空且删了 marker/首迁失败就会从冻结旧表复活已删落地；反过来若删掉 marker 表行才会重跑。保留 `ON CONFLICT DO NOTHING` 也防止半重入重复覆盖。
- **回滚必须恢复整个 data 冷备份（含 WAL/SHM）**：升级后新代码只写 `node_access_*` 三表、`target_health('landing')` 与 `node_access_*` 设置键，旧 `chains` 三表和 `'chain'` 健康行**冻结在升级时点**；旧二进制只读旧三表/`'chain'` 健康/旧 `auto_chain_*` JSON 键，且旧版保存 `settings` 会把 `node_access_*` 新键丢掉。所以回滚旧二进制必须：先 `docker compose down`（或停 systemd）→ 用**升级前 `down` 后冷备份的整个 `data` 目录**整体替换（含备份内 `pool.db-wal`/`pool.db-shm` 与 `blobs/`，严禁只拷 `pool.db` 却留着新版 `-wal`/`-shm`）→ 再切旧 tag/二进制启动；只换镜像 tag 不够（详见 `docs/deploy.md`）。
- 改带 CHECK 的表（如 `sources.kind`、`target_health.target_kind`）用「建新表 → 复制 → `DROP` → `RENAME`」；在有 outbound FK 子表时不能在表名已存在的事务里乱 `RENAME` 导致子表 FK 改指旧表名，并注意事务内 `PRAGMA foreign_keys=OFF` 是 no-op（`0010:69-73` 注释与 `migrateSourcesKindSchema` 的事务外写法分别处理）。

## 关键变更

- 历史：`0008`/`0009` 端口去模式化与删手动链；手动来源 `migrateSourcesKindSchema` 去 `kind` CHECK。
- 步骤 3d（S1/S3，未提交）：新增 `0010`（三表 + `target_health` 扩 `'landing'`）与 `migrateNodeAccessTables`（marker `migration.node_access_tables` 单次搬迁）；存储层旧链 CRUD、`chain_candidates.go`、旧链健康写入全删，换 11 个 `NodeAccess*` 接口；旧三表/`'chain'` 健康/`columnMigrations`/`idx_chains_managed_landing`/`migrateLegacyChainAccountTargets` 保留到第五步再清理。

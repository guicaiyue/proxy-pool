---
paths:
  - backend/internal/adapters/store
  - backend/internal/adapters/store/migrations
  - backend/internal/domain/settings.go
---

## 概要

- SQLite 唯一权威（`docs/data.md:9-31`）：写池 1 连接 + 读池默认 4（只读）；DSN 带 `busy_timeout(5000)`、WAL、`synchronous=NORMAL`、`foreign_keys(1)`、`_txlock=immediate`；目录 `0700`、库文件 `0600`。
- pepper 首次启动随机生成、存在 `settings.control` 文档（`store/settings.go:20`、`:142-162`）；`node_key` 由节点配置 + 以 pepper 为 key 的凭证 HMAC 派生，丢 pepper 会让所有 `node_key` 变化。
- 迁移是 `go:embed migrations/*.sql`（`store.go:44-45`）+ `schema_migrations` + `PRAGMA user_version`，每次打开幂等（`docs/data.md:23-31`）。
- 旧库补列不写在迁移文件里：`ensureColumns`/`ensureIndexes` 幂等补 `nodes.dns_servers`、`chains.mode/landing_node_key/managed`、`entries.category_id/system_slot` 等（`store.go:512-521`，`docs/data.md:25-30`）。
- 去模式化迁移 `0008` 是 SQL + Go 两段：`Open` 先跑 ≤0008，再跑账号目标转换（fixed/node→节点，auto/悬空清空），最后跑 `0009` 删手动链（`docs/data.md:30-31`）；`entries` 表不重建，避免外键级联删账号。
- `sources` 表：0001 带 `CHECK (kind IN ('url','file'))`。`Open` 在 `migrate(...,0)` 后、`ensureIndexes` 前跑 Go 迁移 `migrateSourcesKindSchema`（`migrate_sources.go`），幂等去掉 kind CHECK 并加 `content` 列，支持 `kind='manual'`（`docs/data.md:32`）。
- 错误映射：`ErrNotFound`/`ErrConflict`/`ErrInvalid`；带 `expectRevision` 的冲突是 `*domain.PreconditionError`，由 app 映射 412（`docs/data.md:19`）。

## 踩坑

- 改库/设置必须兼容迁移，不能只改 `0001`：老库靠 `ensureColumns` 补列，新列要同时进迁移与补列。
- 含 CHECK 的表要放开取值时，`migrateSourcesKindSchema` 用「建 `sources_new` → 复制 → `DROP TABLE sources` → `RENAME sources_new TO sources`」顺序，且单连接 `PRAGMA foreign_keys=OFF` 在事务外执行、提交后恢复 ON 并跑 `foreign_key_check`；绝不能 `ALTER TABLE sources RENAME TO old`（SQLite 会改写子表 FK 指向旧表名）。
- 回滚旧版本**必须同时恢复升级前的数据备份**：旧版本读迁移后的库会把原 `specify` 端口当作随机端口，出口会变且不报错（`AGENTS.md` 当前状态节）。
- `settings.revision` 是文档规范化 JSON 的 sha256 截断；`probe_latency_urls`/`probe_ip_urls` 是权威列表、单值只是首项镜像，读写与算 revision 前统一 `normalizeProbeDoc`（`docs/data.md:101`）。

## 关键变更

- `046fc6d`：`0008_entry_mode_removal` + `0009_manual_chain_removal`；旧列留作废弃列。

---
paths:
  - backend/internal/adapters/store
  - backend/internal/adapters/store/migrations/0001_init.sql
  - backend/internal/adapters/store/migrate_baseline.go
  - backend/internal/adapters/store/node_access_paths.go
  - backend/internal/domain/settings.go
---

## 概要

- SQLite 唯一权威（`store/store.go`）：写池 **1 连接** + 读池 4（`query_only(1)` 只读）；PRAGMA、目录/库权限与错误映射见 `docs/data.md:11-19`。
- `settings.control` 的 pepper 只存服务端，丢失即改变全部 `node_key`。`store/settings.go` 只读 `relay_*` 与 `node_probe_ladder_s`（不回退 `auto_chain_*`）；旧 JSON 缺字段由 `decodeSettings` 补默认 10、700ms、14400s、`[5,20,60,600,3600]`，不改表（`store/relay_settings_test.go`）。
- 单基线 `migrations/0001_init.sql`、`Open` 顺序、`target_health` 列与派生 `state`、`paths_updated_at`/`checked_at` 语义见 `docs/data.md:23-32,179`。本叶子只留行为约束：**每落地恒 1 条 active 路径**（`idx_node_access_paths_one_active`）；路径延迟只有 `latency_ms/checked_at`，样本不按年龄过期；`paths_updated_at` 只由换链/比选提交推进（keep 轮、手动复测、裁剪都不推进）；`sources` 无 `kind` CHECK。

## 踩坑

- **pin 住 `db.Conn` 后查表信息必须继续用该 `conn`**，改用 `db` 会自锁——写池只 1 条连接。
- pre-v10 老库缺必需表时 `checkBaselineRequiredTables` 在破坏性改动前报错（提示先用 v2026.12.31 打开），事务回滚、磁盘库不半残；检测条件见 `docs/data.md:26-30`。
- **回滚**：收敛后 v2026.12.31 及更早二进制打不开（SQL 引用已删表/列），须停容器用升级前冷备份整个 `data`（含 `-wal`/`-shm`、`blobs/`）替换，只换 tag 不可行（`docs/deploy.md:219-221`）。

## 关键变更

- 第五步（2026-12-31，`2ab1033`，上线 `v2026.12.31-1`）：`0001..0010` 折叠为单基线，旧链迁移代码与 `auto_chain_*` 双读删除。生产拷贝实测收敛 + `VACUUM` 约 1.2s、二次 `Open` 约 1.1ms。

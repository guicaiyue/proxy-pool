---
paths:
  - docker-compose.yml
  - backend/deploy
  - docs/deploy.md
  - .dsh/skills/proxy-pool-ops
---

## 概要

- 运行参数（默认只监听 `127.0.0.1:8080`、`--data-dir`、`POOL_ADMIN_TOKEN`/`POOL_ADMIN_TOKEN_FILE`、`--log-level`、`--healthcheck`）、`/healthz` 恒 200 与 `/readyz` 条件、compose 加固项（`read_only`、`tmpfs: /tmp`、`cap_drop: ALL`、`no-new-privileges`、`user 65532:65532`、`init`、`stop_grace_period: 30s`）、`listen_host` 必须 `0.0.0.0` 且无 `CAP_NET_BIND_SERVICE` 只能绑 ≥1024、数据目录唯一权威（`pool.db`+pepper+`blobs/sha256/`，丢 pepper 会让所有 `node_key` 变化）、关停顺序（HTTP 15s → 调度器 → listener → 引擎排空 → SQLite）全部见 `docs/deploy.md:11-41,150-152,231-233,270-276`。
- **token 用环境变量而不是 `secrets:` 文件**：`chmod 600` 的 root 文件在容器内 65532 读不到（`docs/deploy.md:152`）。
- 运维 skill：`.dsh/skills/proxy-pool-ops/SKILL.md`，实现 `.dsh/skills/proxy-pool-ops/scripts/pp`（Python 3 标准库，只走 HTTP API）；回归 `make check-skill`（`docs/deploy.md:301-303`）。

## 踩坑

- 反代必须给 SSE 关缓冲并放长读超时（`docs/deploy.md:34-36`）。
- **表结构变更后回滚**：停容器后用升级前冷备份的整个 `data`（含 `-wal`/`-shm`、`blobs/`）整目录替换再切旧 tag，只换镜像/旧 tag 会读残缺库；第五步后 v2026.12.31 及更早二进制 SQL 引用已删表/列、打不开（`docs/deploy.md:91,219-221`）。
- 旧 mihomo-pool 运行态不读取、不兼容，升级用全新空目录；宿主机绑定挂载要先 `chown -R 65532:65532`，否则 SQLite 建库失败（`docs/deploy.md:168,264`）。

## 关键变更

- 生产发布记录（版本、回滚点、备份路径）不进项目库，见 Horon 记忆里的上线记录节点。

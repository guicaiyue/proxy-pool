---
paths:
  - docker-compose.yml
  - backend/deploy
  - docs/deploy.md
  - .dsh/skills/proxy-pool-ops
---

## 概要

- 运行参数：默认只监听 `127.0.0.1:8080`、`--data-dir`（目录 `0700`/库 `0600`）、`POOL_ADMIN_TOKEN`/`POOL_ADMIN_TOKEN_FILE`、`--log-level`、`--healthcheck`（`docs/deploy.md:11-23`）。`/healthz` 恒 200；`/readyz` 能读 settings 且引擎非 `failed` 才 200（`:27-28`）。
- compose（仓库根 `docker-compose.yml`）：`read_only`、`tmpfs: /tmp`、`cap_drop: ALL`、`no-new-privileges`、`user 65532:65532`、`init`、`stop_grace_period: 30s`，`POOL_ADMIN_TOKEN` 必填（`docs/deploy.md:150`）。**用环境变量而不是 `secrets:` 文件**：`chmod 600` 的 root 文件在容器内 65532 读不到（`docs/deploy.md:152`）。
- 入口端口：`listen_host` 必须是 `0.0.0.0` 才被端口映射转发；无 `CAP_NET_BIND_SERVICE` 时只能绑 ≥1024（`docs/deploy.md:37-41`）。
- 数据目录是唯一权威：`pool.db`（含 pepper）+ `-wal`/`-shm` + `blobs/sha256/...`；备份整目录，丢 pepper 会让所有 `node_key` 变化（`docs/deploy.md:225-229`）。
- 关停顺序：HTTP shutdown（15s）→ 停调度器 → 关 listener → 引擎排空 → SQLite（`docs/deploy.md:266-274`）。
- 运维 skill：`.dsh/skills/proxy-pool-ops/SKILL.md`，实现是 `.dsh/skills/proxy-pool-ops/scripts/pp`（Python 3 标准库，只走 HTTP API）；回归 `make check-skill`（`docs/deploy.md:297-299`）。

## 踩坑

- 反代必须给 SSE 关缓冲并放长读超时（`docs/deploy.md:34-36`）。
- **回滚跨数据库迁移时必须同时恢复升级前的数据备份**，只换旧镜像不够（`docs/deploy.md:218`）。
- 旧 mihomo-pool 的运行态数据不读取、不兼容，升级用全新空数据目录（`docs/deploy.md:260`）。
- 宿主机绑定挂载要先 `chown -R 65532:65532`，否则 SQLite 建库失败（`docs/deploy.md:167`）。

## 关键变更

- 生产发布记录（版本、回滚点、备份路径）不维护在本项目库，见 Horon 记忆里的上线记录节点。

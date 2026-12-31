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
- 数据目录是唯一权威：`pool.db`（含 pepper）+ `-wal`/`-shm` + `blobs/sha256/...`；备份整目录，丢 pepper 会让所有 `node_key` 变化（`docs/deploy.md:231-233`）。
- 关停顺序：HTTP shutdown（15s）→ 停调度器 → 关 listener → 引擎排空 → SQLite（`docs/deploy.md:270-276`）。
- 运维 skill：`.dsh/skills/proxy-pool-ops/SKILL.md`，实现是 `.dsh/skills/proxy-pool-ops/scripts/pp`（Python 3 标准库，只走 HTTP API）；回归 `make check-skill`（`docs/deploy.md:301-303`）。

## 踩坑

- 反代必须给 SSE 关缓冲并放长读超时（`docs/deploy.md:34-36`）。
- **回滚跨数据库迁移（尤其 `0010` node_access 新三表）必须停容器后用升级前冷备份的整个 `data` 目录（含备份内 `-wal`/`-shm` 与 `blobs/`）整体替换数据目录，再切旧 tag 启动**，只换旧镜像/旧 tag 不够：新版只写新三表、`target_health('landing')` 与 `node_access_*` 设置键，旧 `chains` 三表与 `'chain'` 健康行冻结，旧二进制只读旧表/旧健康/旧 `auto_chain_*` 键且保存 settings 会丢 `node_access_*` 键；升级前也要先 `down` 冷备份整个 `data` 目录（`docs/deploy.md:91,158-164,219-223,234-262`）。
- 旧 mihomo-pool 的运行态数据不读取、不兼容，升级用全新空数据目录（`docs/deploy.md:264`）。
- 宿主机绑定挂载要先 `chown -R 65532:65532`，否则 SQLite 建库失败（`docs/deploy.md:168`）。

## 关键变更

- 生产发布记录（版本、回滚点、备份路径）不维护在本项目库，见 Horon 记忆里的上线记录节点。

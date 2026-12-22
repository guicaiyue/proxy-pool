# proxy-pool

单机多出口代理池：Go 后端（outbound-only 嵌入 sing-box）+ React 管理面板；分支 `rewrite/go` 是零兼容重写，旧 Python/mihomo 实现只在 `master` 历史，不迁移旧数据。

## 怎么跑

- 全量检查：`make check`（Go gofmt/vet/golangci-lint/archtest/unit + 前端 pnpm check）。
- 构建配置/镜像/skill：`make check-build-config`、`make check-skill`、`make image`、`make image-smoke`。
- 端到端：`make e2e`；构建二进制（内嵌前端）：`make build`。
- 前端：`cd frontend && pnpm dev|check|e2e`；Node 版本以 `frontend/.nvmrc` 为准，pnpm 由 `frontend/package.json` 的 `packageManager` 固定；`golangci-lint` 需在 PATH。
- 不引入 Nx/Turbo/Bazel；Makefile 是任务入口，CI 在 `.github/workflows/ci.yml`（PR/分支只构建+冒烟，`v*` tag 或手动 dispatch `publish=true` 才推 GHCR）。

## 结构

- 契约唯一源：`backend/api/openapi.yaml`；改后跑 `make gen-api` 与 `cd frontend && pnpm gen`，不要手改生成物。
- 后端：`cmd/poold` 唯一装配；`internal/domain` 纯逻辑，`app` 用例，`runtime`/`entry`/`adapters/*` 分层由 `backend/tools/archtest` 强制；说明见 `docs/architecture.md`、`docs/data.md`、`docs/engine.md`。
- 链路：`fixed`（显式 hops）、`auto`（整路径自动组合、端到端探测与容差滞回，opt-in）与 `node`（固定落地节点、只优化中转前缀、T1/T2/T3 分层调度）；设计与现状见 `docs/plans/chain-optimizer.md`、`docs/plans/node-chain-optimization.md`，API 以 `backend/api/openapi.yaml` 为准。
- 前端：`apps/console`（路由 + features）与 `packages/{api-client,ui,config}`；features 只能通过 `index.ts` 对外。
- 部署/CI/skill 见 `docs/deploy.md`；Agent skill 位于 `.dsh/skills/proxy-pool-ops/`，`pp` 只通过 HTTP API 操作。

## 约定

- 不改 `master` 旧实现，不做旧数据兼容。
- 不提交 `.env`、`secrets/`、token 或运行态数据；根 compose 通过 `.env` 的 `POOL_ADMIN_TOKEN` 提供 token（不要用 0600 root 文件 secret，容器 65532 读不到）。
- 不自行 `git commit/push`，除非用户明确要求；提交前跑相关门禁。
- 旧目录 `bin/`、`configs/`、`runtime/`、`tests/`、`tools/`、`.local/`、`.venv/` 与 `dev-screens/` 是旧实现残留/验证截图，不是本分支代码；不要删除或纳入构建（`.gitignore`/`.dockerignore` 已处理）。
- 数据库/设置变更必须兼容迁移；DNS 优先级为节点 > 第一个非空来源 > 全局 > local，变更需使 `EngineHash` 改变。

## 当前状态（2026-12-22）

- `v2026.12.22`（commit `5f6d0b6`）已提交、打 tag 并推送，且部署到 NAS：容器 `proxy-pool:v2026.12.22`，`/healthz`、`/readyz` 均 200，engine ready；12 个条目全部 running（20000 + 6 个系统地区口 20001-20006 + 24110/24111/24113/24114/24116），289 节点 / 2 来源与 4 个 specify 账号保留。
- 连接表已端到端实测：经 24110 的 HTTPS 连接被记录（出口国家 tw、双向字节），`POST /connections/{id}/close` 返回 204 且状态转 `closed by operator`。
- 升级前备份在 NAS：`data.backup-20261222-1613`、`.env.bak-20261222-1613`；回滚先恢复该数据备份为 `data`（新版本已加 `entries.system_slot` 列），再把 `.env` 的 `PROXY_POOL_TAG` 改回 `v2026.12.21`，最后 `docker compose --env-file .env -f docker-compose.yaml up -d`；旧镜像仍在 NAS 本地。
- 已跑门禁：`make check`、`make e2e`、`make check-api`、`make check-skill`、`make check-build-config`、`make image-smoke`。
- 待办：确认 tag 触发的 GitHub Actions 全绿与 GHCR 镜像；长稳观察（连接表只保留最近 200 条已关闭记录，重启清空）。

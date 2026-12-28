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
- 链路：只剩系统按落地节点维护的 managed node 访问路径（`mode=node`、`managed=true`、固定落地、只优化中转前缀、T1/T2/T3 分层调度），用户不可创建、修改或删除，也没有 `/chains*` 接口（`/snapshot` 仍带 managed 链行）；节点详情用 `GET /nodes/{key}/access` 查看当前路径。端口只有过滤条件、策略（`rotate` 默认/`random`/`least_conn`）与可选 `failover`，账号只有可选的指定节点。历史设计见 `docs/plans/node-chain-optimization.md`，当前模型与迁移见 `docs/plans/entry-mode-removal.md`，API 以 `backend/api/openapi.yaml` 为准。
- 前端：`apps/console`（路由 + features）与 `packages/{api-client,ui,config}`；features 只能通过 `index.ts` 对外。
- 部署/CI/skill 见 `docs/deploy.md`；Agent skill 位于 `.dsh/skills/proxy-pool-ops/`，`pp` 只通过 HTTP API 操作。

## 约定

- 不改 `master` 旧实现，不做旧数据兼容。
- 不提交 `.env`、`secrets/`、token 或运行态数据；根 compose 通过 `.env` 的 `POOL_ADMIN_TOKEN` 提供 token（不要用 0600 root 文件 secret，容器 65532 读不到）。
- 不自行 `git commit/push`，除非用户明确要求；提交前跑相关门禁。
- 旧目录 `bin/`、`configs/`、`runtime/`、`tests/`、`tools/`、`.local/`、`.venv/` 与 `dev-screens/` 是旧实现残留/验证截图，不是本分支代码；不要删除或纳入构建（`.gitignore`/`.dockerignore` 已处理）。
- 数据库/设置变更必须兼容迁移；DNS 优先级为节点 > 第一个非空来源 > 全局 > local，变更需使 `EngineHash` 改变。

## 当前状态（2026-12-28）

- **未发布（2026-12-28 分支 `rewrite/go`，已提交、未部署；线上仍是 `v2026.12.28`）**：端口去模式化与链路收敛（方案 `docs/plans/entry-mode-removal.md`）：端口只剩过滤条件、策略与可选 `failover`，账号只有可选指定节点，手动链路与 `auto` 链删除，`/chains*` 接口与面板链路页移除，只保留系统维护的 managed node 链；迁移 `0008`/`0009`（`entries.mode`/`chain_id` 保留为废弃列，账号链路目标转节点，手动链及其候选/健康删除）。**升级行为变化**：有账号的端口现在也接受匿名连接（原 `specify` 端口监听 `0.0.0.0` 时匿名可达；HTTP 不再先回 407，依赖 407 才发凭据的客户端会变成匿名请求）。**回滚必须同时恢复升级前的数据备份**：旧版本读迁移后的库会把原 `specify` 端口当作随机端口，账号出口会改变且不报错。
- **2026-12-28 已发布 `v2026.12.28`（commit `d9719ea`，`rewrite/go` 与 tag 已推 origin，并部署到 NAS）**：本轮上线节点自动访问调度重构与第八/九轮复核修复（单一快照/规划/差集执行、空池轮转与共享落地配额、统一探索覆盖集合、待复测保护与删除前当前证据复核、specify 与普通端口共享当前准入证据、持续空池重试让位后台探索、账号编辑冲突刷新列表并保留草稿、节点页生效延迟/直连基线展示），包含此前 2026-12-26 未发布的功能与复核修复；方案与验收见 `~/.codex/plans/proxy-pool-90fdec0/node-access-scheduler/README.md`、`node-access-scheduler-recheck/README.md`、`node-access-scheduler-recheck2/README.md`。
- **线上实测（2026-12-28 14:39–14:40）**：容器 `proxy-pool:v2026.12.28` healthy；`/healthz` version=v2026.12.28、`/readyz` 200（engine ready，generation=1，outbounds=730）、`/api/v1/status` commit=d9719ea…；13 个条目全部 running，282 节点 / 2 来源 / 13 条目 / 65 链（64 managed + 1 显式，`include_managed=true` 核对），3 个 specify 端口共 12 个账号 / 12 个 target 保留；面板 `http://192.168.1.4:8006/` 与 tailnet `https://xrznas.tail1eeff.ts.net:8007/` 均 200。
- **备份与回滚**：升级前备份在 NAS `data.backup-20261228-1439`、`.env.bak-20261228-1439`；回滚把 `.env` 的 `PROXY_POOL_TAG` 改回 `v2026.12.26`（必要时恢复数据备份），再 `docker compose --env-file .env -f docker-compose.yaml up -d`；旧镜像仍在 NAS 本地。
- **本轮验收（最终代码）**：`make check`（console 271）、`make e2e`（91.7s）、`frontend` `pnpm e2e`（26 passed / 2 skipped）、`make build`、`git diff --check`、`go test -race -count=2`（第九轮复现与正式回归）全绿；第九轮三项复现、第八轮与 `node-access-scheduler`/`scheduler-review`/`discovery` 第三至第六轮及 `port-pool` 历史 replay 全部 exit 0；镜像 `make image` + `image-smoke` 通过后经 `docker save | ssh nas docker load` 上线（未走 GHCR）。
- **历史记录**：`v2026.12.26`（`73a6795`）曾部署，`v2026.12.23`（`294c838`）曾部署；发布与回滚流程按 `docs/deploy.md`。

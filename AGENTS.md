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

## 当前状态（2026-12-26）

- **2026-12-26 已发布 `v2026.12.26`（commit `73a6795`，`rewrite/go` 与 tag 已推 origin，并部署到 NAS）**：本轮合并上线定制端口落地池与账号自动换绑、节点自动访问（managed node 链，`docs/plans/node-chain-optimization.md` §10）以及 2026-12-26 第三/四轮与 port-pool 三轮复核修复（可达性中途禁用、tier 探测名额、显式 node 链更新/创建原子、目录刷新 revision 守卫、探测拨号随 pctx 取消；写事务来源/国家准入、换绑发布窗口 gate、服务证据时钟与路由复核、并发 gate 与服务索引有序发布、2× 延迟独立触发、自动挑选冲突重选）；包含此前 `bfaf642`（第一/二轮精简）、`678b0ef` 等未发布提交。方案与验收见 `docs/plans/port-pool-failover.md`、`docs/plans/node-chain-optimization.md`、`~/.codex/plans/proxy-pool-90fdec0/port-pool-third-review/README.md`。
- **线上实测（2026-12-26 22:20）**：容器 `proxy-pool:v2026.12.26` healthy；`/healthz` version=v2026.12.26、`/readyz` 200（engine ready）、`/api/v1/status` commit=73a6795…；13 个条目全部 running（新增系统高质量 T1 `id=20`），300 节点 / 2 来源，1 条显式链 + managed node 链按需创建（managed：部署验收 22:20 8 条、22:34 12 条；23:12 `/api/v1/status` chains=38 即 37 条；`include_managed=true`），3 个 specify 端口共 10 个账号 / 10 个 target 保留；面板 `http://192.168.1.4:8006/` 与 tailnet `https://xrznas.tail1eeff.ts.net:8007/` 均 200。
- **备份与回滚**：升级前备份在 NAS `data.backup-20261226-2220`、`.env.bak-20261226-2220`；回滚把 `.env` 的 `PROXY_POOL_TAG` 改回 `v2026.12.23`（必要时恢复数据备份），再 `docker compose --env-file .env -f docker-compose.yaml up -d`；旧镜像仍在 NAS 本地。
- **本轮验收（最终代码）**：`make check`（console 234）、`make e2e`、`pnpm check`（234）、`pnpm e2e`（26 passed / 2 skipped）、`make check-build-config`（17）、`make check-skill`（65）、`make build`、`git diff --check`、`go test -race -count=3`（domain/store/app/runtime/httpapi/probe/scheduler/cmd/poold）全绿；第三轮 `port-pool-third-review/replay.sh` 与 `previous.sh` 各两轮 exit 0；镜像 `make image` + `image-smoke` 通过后经 `docker save | ssh nas docker load` 上线（未走 GHCR）。
- **历史记录**：`v2026.12.23`（`294c838`）曾部署；第一/二轮精简重构于 `bfaf642`；高质量 T1 系统口、探测回退、候选一致性与 AI 入口可达性在 `678b0ef`，均已随本轮上线。发布与回滚流程按 `docs/deploy.md`。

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

## 当前状态（2026-12-25）

- **两轮改动已提交在 `rewrite/go`（未打 tag、未推送、未部署）**，基线 `678b0ef` + 本次提交：
  - 第一轮七项精简（方案 `~/.codex/plans/proxy-pool-90fdec0/plan.md`）：端口表单模式规则、可达性任务与回读分离、契约检查只读、node 链候选去重、探测层只收有序列表、六处操作查询统一、协调阶段复用同次构建的节点配置。
  - 第二轮六项（方案 `~/.codex/plans/proxy-pool-90fdec0/next-plan.md`，2026-12-25 完成）：所有策略发布共用一把发布锁（P1-A）、防抖撤销与待处理标志（P1-B）、候选与刷新时间同事务提交（P1-C）、慢刷新按最后成功刷新时间（P2-A）、检测任务归属发起节点与出口变化刷新（P2-B）、断言归位（P3）。`make check` 包含只读 `check-api`。
  - 2026-12-25 验收：`make check`、`make check-build-config`、`make check-skill`、`make e2e`、`pnpm e2e`（23 passed / 2 skipped）、`make build`、`git diff --check`、`go test -race -count=3 ./internal/app ./internal/runtime ./internal/adapters/store` 全绿。
- `v2026.12.23`（commit `294c838`）已提交、打 tag 并推送，且部署到 NAS：容器 `proxy-pool:v2026.12.23`，`/healthz` 200（version=v2026.12.23）、`/readyz` 200，`/api/v1/status` commit `294c838…`、engine ready；13 个条目全部 running，294 节点 / 2 来源，账号与 target 保留。
- 本次上线内容：端口页账号侧边栏——编辑表单改为在被编辑账号自己的行里就地展开（原先插在列表上方，窄屏/滚动后点「编辑」表单位于视口外）；节点选择改为可搜索选择器，选项带地区/延迟/质量徽标、按延迟升序，悬停出详情；specify 账号目标只保留节点，去掉节点/链路选择。线上 584 宽实测选项显示 `JP/TW/HK` + `181 ms` + `95 · T1`，无链路控件、无横向溢出。
- 升级前备份在 NAS：`data.backup-20261224-0155`、`.env.bak-20261224-0155`；回滚把 `.env` 的 `PROXY_POOL_TAG` 改回 `v2026.12.22`（必要时恢复数据备份），再 `docker compose --env-file .env -f docker-compose.yaml up -d`；旧镜像仍在 NAS 本地。
- 已跑门禁：`make check`、`pnpm e2e`（23 passed / 2 skipped）、`make check-api`、`make check-build-config`、`make image-smoke`。
- 待办：确认 tag 触发的 GitHub Actions 与 GHCR 镜像；长稳观察（连接表只保留最近 200 条已关闭记录，重启清空）。
- 另有一组**未发布**改动已提交在 `rewrite/go`（未打 tag、未部署）：高质量 T1 系统口与 `quality_tiers` 轴、常规探测回退（`probe_latency_urls` / `probe_ip_urls`）、候选视图与运行时一致性（`view_source` / `quality_state`、503 `quality_unavailable`、出口画像变化才重发策略）、按需 AI 入口可达性（`0006_node_reachability`、`/nodes/{key}/reachability(-check)`）。方案与验收见 `docs/plans/node-quality-and-reachability.md`（§8 实施状态）；发布与回滚按 `docs/deploy.md`。

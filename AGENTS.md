# proxy-pool

单机多出口代理池：Go 后端（outbound-only 嵌入 sing-box）+ React 管理面板；`master` 是零兼容重写（2026-12-29 由 `rewrite/go` 快进覆盖，两分支同指一个提交），旧 Python/mihomo 实现只在历史与旧分支，不迁移旧数据。

## 怎么跑

- 全量检查：`make check`（Go gofmt/vet/golangci-lint/archtest/unit + 前端 pnpm check + 契约生成物 `check-api`；不含下面两行的 `check-build-config`/`check-skill`，CI 里它们是独立 job）。
- 构建配置/镜像/skill：`make check-build-config`、`make check-skill`、`make image`、`make image-smoke`。
- 端到端：`make e2e`（Go e2e）；前端 Playwright 是 `cd frontend && pnpm e2e`，只在本地跑，CI 不跑它；构建二进制（内嵌前端）：`make build`。
- 前端：`cd frontend && pnpm dev|check|e2e`；Node 版本以 `frontend/.nvmrc` 为准，pnpm 由 `frontend/package.json` 的 `packageManager` 固定；`golangci-lint` 需在 PATH。
- 不引入 Nx/Turbo/Bazel；Makefile 是任务入口，CI 在 `.github/workflows/ci.yml`（PR/分支只构建+冒烟，`v*` tag 或手动 dispatch `publish=true` 才推 GHCR）。

## 结构

- 契约唯一源：`backend/api/openapi.yaml`；改后跑 `make gen-api` 与 `cd frontend && pnpm gen`，不要手改生成物。
- 后端：`cmd/poold` 唯一装配；`internal/domain` 纯逻辑，`app` 用例，`runtime`/`entry`/`adapters/*` 分层由 `backend/tools/archtest` 强制；说明见 `docs/architecture.md`、`docs/data.md`、`docs/engine.md`。
- 链路：只剩系统按落地节点维护的自动访问落地与路径（`node_access_landings` 行存在即纳管，主键 `landing_node_key`，无 `mode`/`managed`/`enabled`/`id`/`name`；路径表 `node_access_paths` 主键 `(landing_node_key, tag)`，**每落地只保留 1 条 active 路径**（部分唯一索引保证），支持直连 `[L]`、一跳 `[R,L]` 与双中转链 `[R1,X,L]`（`NodeAccessMaxHops=3`，前缀取池成员当前路径），内容 tag 为 `n:<L>`/`p:<R>/<L>`/`p:<R1>/<X>/<L>`，只优化中转前缀，不存排名、选路按该路径 `latency_ms` 实时排序，无分层保活，样本不按时间自动过期。所有有效落地均纳管；默认每 `relay_scan_interval_s`（14400s/4h）先测当前路径：测通且未超阈值/端口限值只 keep 刷新 `latency_ms/checked_at`、不改路径集合与 `paths_updated_at`；当前路径延迟达到 `relay_landing_min_latency_ms`（默认 700，含等于）、超匹配端口限值或失败时，才用直连 + 池内前 3 个非自身中继链比选并只写最快 1 条（池成员同样参与）；中继池按节点 `target_health.latency_ms` 升序取前 `relay_pool_size` 个（`relay_max_latency_ms` 仅保留字段，不再做准入过滤）。异常即换、阶梯恢复：直连连续 2 次失败禁用落地（账号侧走 `failover` 规则），中转链连续 2 次失败禁用链首中继并按最快可用中继换链（不重新测量），被禁节点各起一个 goroutine 按 `disabled_until` 阶梯探测恢复（`node_probe_ladder_s` 默认 `[5,20,60,600,3600]` 秒）；健康只存节点级 `target_health`（`disabled_until` + 延迟/失败计数，API 的 `state` 是派生值），路径健康表与样本窗口/EWMA/P95 已删除。新节点先排队空池直连 seed/首轮测量；正式中继发布上限默认 2048 个落地（每落地最多 2 个专用出站槽，`4096/(3-1)=2048`，不限制比选，超额只发直连），用户不可通过 API 创建、修改或删除，也没有 `/chains*` 接口（`/snapshot` 带轻量 `node_access_landings` 数组与 `counts.node_access_landings`）；节点详情用 `GET /nodes/{key}/access` 查看当前路径。端口只有过滤条件、策略（`rotate` 默认/`random`/`least_conn`）与可选 `failover`，账号只有可选的指定节点。历史设计见 `docs/plans/node-chain-optimization.md` 与 `docs/plans/entry-mode-removal.md`，当前表模型与迁移见 `docs/data.md` 和单基线迁移 `migrations/0001_init.sql`（旧 v10 库由 `upgradeLegacySchema` 一次性收敛，更旧库不支持），API 以 `backend/api/openapi.yaml` 为准。
- 前端：`apps/console`（路由 + features）与 `packages/{api-client,ui,config}`；features 只能通过 `index.ts` 对外。
- 部署/CI/skill 见 `docs/deploy.md`；Agent skill 位于 `.dsh/skills/proxy-pool-ops/`，`pp` 只通过 HTTP API 操作。

## 约定

- 不维护旧 Python/mihomo 实现（只在历史与 `backup/master-before-rewrite` 等旧分支），不做旧数据兼容。
- 不提交 `.env`、`secrets/`、token 或运行态数据；根 compose 通过 `.env` 的 `POOL_ADMIN_TOKEN` 提供 token（不要用 0600 root 文件 secret，容器 65532 读不到）。
- 不自行 `git commit/push`，除非用户明确要求；提交前跑相关门禁。
- 旧实现残留目录（`bin/`、`configs/`、`runtime/`、`tests/`、`tools/`、`.local/`、`.venv/`、`dev-screens/`）已于 2026-12-31 清理删除；`.gitignore`/`.dockerignore` 仍保留对应忽略规则兜底。
- 数据库迁移只维护单一基线 `migrations/0001_init.sql`（新库直接建最终形状）加只兼容上一版的启动收敛逻辑，不再支持任意旧库升级；DNS 优先级为节点 > 第一个非空来源 > 全局 > local，变更需使 `EngineHash` 改变。

## 当前状态（2027-01-02）

- **2027-01-02 已发布 `v2027.01.02`（commit `ab7f95f`，`master` 与 tag 已推 origin，并部署到 NAS）**：节点健康简化为「节点禁用结束时间 + 延迟」，每落地单路径 + 异常即换 + 阶梯恢复。**含表结构迁移**：删 `node_access_path_health` 整表与三层健康（落库 `state`/`stale`/`source`/`success_streak`/`ewma_ms`/`p95_ms`/`jitter_ms`/`sample_count`/`recent_samples`、`PathHealthIndex`、证据规则 `candidateSampleLatencyMS`、`ApplyDialFailure`/`MarkStale`、`ProbeDownAfter`/`NextCooldown`/`ProbePolicy`、路径健康推送与 `node.access_measured` 事件）；`target_health` 只剩 `node` 行 8 列（`latency_ms/checked_at/fail_streak/last_error/disabled_until/updated_at`，`cooldown_until`→`disabled_until`）；`node_access_paths` 增 `latency_ms/checked_at` 并加部分唯一索引 `idx_node_access_paths_one_active`（每落地 1 条 active，迁移按旧路径健康保留最快 1 条并回填延迟）。语义：连续 1 次失败只记录、**连续 2 次**判异常 → `disabled_until = now + ladder[0]`；直连失败禁用落地（账号侧走 `failover` 规则，未开 failover 的端口不换只报错），中转链失败禁用**链首中继 `Hops[0]`** 并换到「非当前链、`disabled_until` 未到期」中按节点 `latency_ms` 最快的中继（**不重新测量**，拼接 `[R,L]`/`[R1,X,L]`，无可用中继退直连），且不累加落地 `fail_streak`；被禁节点各起 1 个 goroutine 按 `node_probe_ladder_s`（新增，默认 `[5,20,60,600,3600]` 秒，1..8 档、每档 1..86400、严格递增，PATCH 非法 400）探测恢复，成功清 `disabled_until/fail_streak`，失败进下一档并停在最后一档，进程启动按 DB 重建，人工禁用/删除/清空禁用时间时收敛退出（`app/recovery.go`）。中继池改为按 `target_health.latency_ms` 升序取前 `relay_pool_size`（去掉留任、两坏样本淘汰与 400ms 准入门槛；`relay_max_latency_ms` 保留字段但不参与准入）；`NodeAccessCandidateLimit`/4 候选删除，`candidates` 恒 ≤1；正式中继发布预算 512→**2048** 落地（`4096/(3-1)`，每落地 1 路径最多 2 个专用出站槽，超额只发直连）；4h 周期保留（到期锚点改为当前路径 `checked_at`，keep 只刷延迟不改路径集合/`paths_updated_at`，达阈值/超端口限/失败才用直连 + 池前 3 非自身中继比选且只写最快 1 条，池成员同样参与）。同时修复：引擎重建窗口内 `EffectivePaths` 曾报「确认不可用」导致 failover 误切账号（改为 `evidence_missing`，窗口结束恢复）、中转链失败曾只换链不禁用中继（会把坏中继重选回来）、提交路径后批上下文取消曾跳过策略发布（store 与引擎分叉、落地永久 `pending_engine`）。契约/前端/文档同步（`api.gen.go`/`schema.d.ts`、节点页「异常禁用中，下次探测 hh:mm:ss（第 N 档）」、设置页 `node_probe_ladder_s` 校验）。
- **线上实测（v2027.01.02，2027-01-02 14:39–14:45）**：停机冷备份后上线。容器 `proxy-pool:v2027.01.02` healthy（restarts=0）；`/healthz` version=`v2027.01.02`、`/readyz` 200、`/api/v1/status` commit=`ab7f95f918`、counts 15 条目 / **528 `node_access_landings`** / 535 节点 / 6 来源；engine ready（generation=1、outbounds **802**，升级前 1647，单路径所致）；15 个入口 listener 全 running；回环 SOCKS5 系统口 `20000/20001/20002` 打 `generate_204` 全 204；日志 0 WARN/ERROR（仅 INFO）。线上库核对：`node_access_path_health` 已无；`target_health` 8 列且 `target_kind` 仅 `('node',532)`；`node_access_landings` 528，active 路径 528 行、分布 `1 条/落地`，其中 499 条带 `latency_ms`；`settings` 里 `probe_down_after` 已清、`node_probe_ladder_s` 取默认 `[5,20,60,600,3600]`。上线后 3 分钟内 49→46 个节点处于 `disabled_until`（真实失败：`context deadline exceeded`/`EOF`/`HTTP 429`/`connection refused`，`fail_streak` 2–4，阶梯从 +5s 到 +3600s），随后按档探测回落；中继池 10 个成员 `healthy`、延迟 165–276ms；active 路径 `checked_at` 在首发轮推进后 60s 内无新测量，说明 4h 周期没有空转。
- **备份与回滚（v2027.01.02）**：升级前停机冷备份在 NAS `data.backup-20270102-1434`（625M）与 `.env.bak-20270102-1434`；本次**有表结构变更**（删 `node_access_path_health`、重建 `target_health`/`node_access_paths`），回滚必须 `docker compose down` → 用该备份**整目录替换** `data`（含 `-wal`/`-shm`）→ `.env` 改回 `PROXY_POOL_TAG=v2027.01.01-1` → `docker compose --env-file .env -f docker-compose.yaml up -d`（只切 tag 会读残缺库）。本轮门禁：`make check`、`make e2e`（race 62.2s）、`make check-skill`（58 tests）、`git diff --check`、`make image` + `image-smoke`（poold `v2027.01.02` / commit `ab7f95f…` / sing-box `v1.14.9`）全通过，镜像经 `docker save | ssh nas docker load` 上线（未走 GHCR）；上线前另用 NAS 升级前冷备份库在本地跑新二进制验证迁移收敛（表结构/计数/`foreign_key_check`/API 默认值）。
- **历史发布记录**：`v2027.01.01-1` 及更早的发布、线上实测与备份回滚记录见 [docs/releases.md](docs/releases.md)。

- **2026-12-31 清理**：删 5 个已合并 worktree 与 46 个已合入本地分支（保留未合入的 `backup/master-before-rewrite` 等旧分支）、39 个已删 remote `https-origin` 的残留 ref；项目根旧实现残留目录已删；NAS 旧备份只留 `data.backup-20261231-1536` 与 `.env.bak-20261231-1536`、旧镜像只留 `v2026.12.31-1`；临时报告目录 `~/work/tmp/2026-12-30/pp-refactor` 已删。

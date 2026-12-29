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
- 链路：只剩系统按落地节点维护的 managed node 访问路径（`mode=node`、`managed=true`、固定落地、只优化中转前缀、T1/T2/T3 分层调度），用户不可创建、修改或删除，也没有 `/chains*` 接口（`/snapshot` 仍带 managed 链行）；节点详情用 `GET /nodes/{key}/access` 查看当前路径。端口只有过滤条件、策略（`rotate` 默认/`random`/`least_conn`）与可选 `failover`，账号只有可选的指定节点。历史设计见 `docs/plans/node-chain-optimization.md`，当前模型与迁移见 `docs/plans/entry-mode-removal.md`，API 以 `backend/api/openapi.yaml` 为准。
- 前端：`apps/console`（路由 + features）与 `packages/{api-client,ui,config}`；features 只能通过 `index.ts` 对外。
- 部署/CI/skill 见 `docs/deploy.md`；Agent skill 位于 `.dsh/skills/proxy-pool-ops/`，`pp` 只通过 HTTP API 操作。

## 约定

- 不维护旧 Python/mihomo 实现（只在历史与 `backup/master-before-rewrite` 等旧分支），不做旧数据兼容。
- 不提交 `.env`、`secrets/`、token 或运行态数据；根 compose 通过 `.env` 的 `POOL_ADMIN_TOKEN` 提供 token（不要用 0600 root 文件 secret，容器 65532 读不到）。
- 不自行 `git commit/push`，除非用户明确要求；提交前跑相关门禁。
- 旧目录 `bin/`、`configs/`、`runtime/`、`tests/`、`tools/`、`.local/`、`.venv/` 与 `dev-screens/` 是旧实现残留/验证截图，不是本分支代码；不要删除或纳入构建（`.gitignore`/`.dockerignore` 已处理）。
- 数据库/设置变更必须兼容迁移；DNS 优先级为节点 > 第一个非空来源 > 全局 > local，变更需使 `EngineHash` 改变。

## 当前状态（2026-12-29）

- **2026-12-29 仓库定位变更（解除 fork + 主分支换成重写版）**：仓库已按独立项目对待，本地删掉 `upstream`（`qq928820655/mihomo-pool`）远程；GitHub 侧的 fork 标记要手动点 Settings → Danger Zone → **Leave fork network**（不满足自服务条件时走 support 的 detach 工单）。`master` 快进到 `8f611cf`（整部 Go 重写 + `docs/horon`），`rewrite/go` 与 `master` 同指；覆盖前的旧实现留在本地分支 `backup/master-before-rewrite`（`f09bfdc`），远端仍可由 `refactor/*`、`fix/*` 等分支追到。
- **2026-12-29 已发布 `v2026.12.29-2`（commit `a6358d0`，`master` 与 tag 已推 origin，并部署到 NAS）**：1) AI 入口可达性新增第 5 个内置目标 `workbuddy`（`https://www.workbuddy.ai/`，判据 200 + `data-wb-injected`/canonical 标记，`domain.hasWorkBuddyPageFeature`；旧记录只有 4 项，缺 workbuddy 项按缺证据处理）；2) `filter.required_services` 接受 `workbuddy`（`domain.BuiltinServiceKeys` 增项 + `ValidRequiredService`），服务证据沿用 `node_reachability` 同名 target，面板勾选项/徽章/校验与 e2e mock 同步。测试里写死的「4 个目标」全部改为按 `len(domain.DefaultReachabilityTargets())` 计算。**无数据库迁移**。
- **线上实测（v2026.12.29-2，2026-12-29 15:07–15:16）**：容器 `proxy-pool:v2026.12.29-2` healthy；`/healthz` version=v2026.12.29-2、`/readyz` 200、`/api/v1/status` commit=a6358d0…、292 节点 / 3 来源 / 12 条目（全部 running）/ 289 链、engine ready（generation=1，outbounds=2315）；节点 `SG-Singapore-33510711-yuyt` 强制检测返回 5 项（openai/anthropic/grok pass、gemini warn、**workbuddy pass 200/1423ms**）；经条目 9（wb2api-5）打 `www.workbuddy.ai` 3/3 200；条目 9 的 6 个账号仍在（全部 keep）。**未做**：条目 9 的 `required_services` 仍为空——证据 TTL 600s 且没有全池定时检测，直接打开会让候选先被判缺证据（先让候选落地有工作集或用 failover 的复测暖机再开）。
- **备份与回滚（v2026.12.29-2）**：升级前备份在 NAS `data.backup-20261229-1513`、`.env.bak-20261229-1513`；无迁移，回滚把 `.env` 的 `PROXY_POOL_TAG` 改回 `v2026.12.29-1` 后 `docker compose --env-file .env -f docker-compose.yaml up -d`（data 备份留着，旧镜像仍在 NAS 本地）。本轮验收：`make check`、`make e2e`（race 96.5s）、`make check-skill`、`make check-build-config`、`git diff --check`、`make image` + `image-smoke`（poold v2026.12.29-2 / commit a6358d0 / sing-box v1.14.9）全通过；镜像经 `docker save | ssh nas docker load` 上线（未走 GHCR）。
- **2026-12-29 已发布 `v2026.12.29-1`（commit `17a30af`，`master` 与 tag 已推 origin，并部署到 NAS）**：新增手动节点来源 `kind=manual`（`Source.content` 内联分享链接/Clash YAML/裸节点 YAML 或单个映射），不调 Fetcher、不定时抓取（`interval_seconds` 恒 0）、不走 suspect 审批；Create/Update 先预转换（失败 400 不落库），启用时保存即应用并返回最新 revision/state。兼容迁移 `migrate_sources.go` 重建 `sources` 去掉 0001 的 `kind` CHECK（不改动子表 FK）并补 `content` 列；`Converter` 支持裸 YAML 列表/单映射且只裁首尾 `\r\n` 保住首行缩进。
- **线上实测（v2026.12.29-1，2026-12-29 13:35–13:40）**：容器 `proxy-pool:v2026.12.29-1` healthy（内存约 140MiB），`/readyz` 200、engine ready（generation=3 稳定无重建，outbounds=2309）；`commit=17a30af…`、293 节点 / 3 来源 / 12 条目（全部 running）/ 288 managed 链；原两个 URL 来源（`L站的` 264、`infiniPort` 23）不变。新建手动来源 `xirizhi-us`（source id=3，`node_count=1`），节点 `nk_6a7ab3db73ad09d5454fb4211d360d2a`（vless）；经 `POST /nodes/{key}/access/measure` 建受管链（chain id=4465）后初始选中 degraded 直连，2 分钟 dwell 后自动切到 `optimized`（`direct_unavailable`），当前路径 `SG-Singapore-h-8210216-ccbl → xirizhi-us`（healthy，延迟约 1088ms；NAS 直连 VPS 丢包且延迟约 1.2s 导致直探超时，属预期）。面板 `http://192.168.1.4:8006/` 与 tailnet `https://xrznas.tail1eeff.ts.net:8007/` 均 200。
- **备份与回滚（v2026.12.29-1）**：升级前备份在 NAS `data.backup-20261229-1335`、`.env.bak-20261229-1335`；回滚把 `.env` 的 `PROXY_POOL_TAG` 改回 `v2026.12.29` 并**同时恢复该 `data` 备份**（不恢复备份直接降级时旧版不认 `kind=manual`，手动来源刷新报 unknown kind，存量节点保留），再 `docker compose --env-file .env -f docker-compose.yaml up -d`（NAS 部署目录 `/vol1/1000/docker/proxy-pool` 内 compose 文件名是 `docker-compose.yaml`）；`v2026.12.29` 旧镜像仍在 NAS 本地。本次验收：`make check`、`make e2e`（race 95.4s）、`make check-build-config`、`make check-skill`、`git diff --check`、`make image` + `image-smoke`（poold v2026.12.29-1 / commit 17a30af / sing-box v1.14.9）全通过；镜像经 `docker save | ssh nas docker load` 上线（未走 GHCR）。
- **2026-12-29 已发布 `v2026.12.29`（commit `3053311`，`rewrite/go` 与 tag 已推 origin，并部署到 NAS）**：本轮包含 1) 受管 node 链上限由固定 64 放开为出站预算可容纳链数 `NodeChainOutboundBudget/(candidate_limit×max_hops)=512`，落地数不超过上限时全部各自持有受管链、不再轮转/排队（`Deps.NodeAccessMaxLandings` 仅供测试下调；超限仍按原规则截断轮转）；2) 节点链探测到期修正：已探测链在槽位边界过去后即到期、不再因启动晚于槽位多等一个周期，漏拍 tick 下一 tick 补测；catalog/节点健康导致的复用缓存失效保留调度起点（空闲 >1h 丢弃）；3) 此前已提交未发布的端口去模式化与链路收敛（`docs/plans/entry-mode-removal.md`）及引擎换代排空只回收空闲连接（`9525340`）。**升级行为变化（端口去模式化）**：有账号的端口现在也接受匿名连接（原 `specify` 端口监听 `0.0.0.0` 时匿名可达；HTTP 不再先回 407，依赖 407 才发凭据的客户端会变成匿名请求）。**回滚必须同时恢复升级前的数据备份**：旧版本读迁移后的库会把原 `specify` 端口当作随机端口，账号出口会改变且不报错。
- **线上实测（2026-12-29 10:34–10:50）**：容器 `proxy-pool:v2026.12.29` healthy；`/healthz` version=v2026.12.29、`/readyz` 200（engine ready，generation=2 稳定 15min 无重建，outbounds=2297）、`/api/v1/status` commit=3053311…、288 节点 / 2 来源 / 12 条目 / 287 链（全部 managed；288 节点中 1 个 `no_source` 无链）；12 个条目全部 running，原 3 个 specify 端口（现普通端口 5/9/12）12 账号 / 12 个指定节点保留；`GET /nodes/{key}/access` 全量核对 287 managed、0 `cap_exceeded`（升级前 221 个 capped），状态 optimized 160 / direct 68 / unavailable 60，候选样本年龄中位 153s / p90 402s / max 803s（T2 TTL 900s）；容器内存约 110–120MiB、CPU 2–20%；面板 `http://192.168.1.4:8006/` 与 tailnet `https://xrznas.tail1eeff.ts.net:8007/` 均 200。
- **探测负载观测**：287 条链后 T2 每轮（10s tick、每 tick 上限 32 链）在启动后约 10 分钟内因 223 条新链首轮/补测集中到期多次满载（due=32、单轮 10–36s，与节点 sweep 重叠时偶发 50s+），随后回落到 due≈14–21、单轮 11–16s；样本年龄仍在 T2 TTL 内。若后续节点数接近 512 或探测耗时上升，需评估提高 `probe_concurrency`/`nodeChainMaxDuePerTick` 或错开节点 sweep。
- **备份与回滚**：升级前备份在 NAS `data.backup-20261229-1034`、`.env.bak-20261229-1034`；回滚把 `.env` 的 `PROXY_POOL_TAG` 改回 `v2026.12.28` 并**同时恢复 `data` 备份**（旧版本读迁移后的库会把端口当随机端口），再 `docker compose --env-file .env -f docker-compose.yml up -d`（仓库内 compose 文件名是 `docker-compose.yml`）；旧镜像仍在 NAS 本地。
- **本轮验收**：`make check`（Go gofmt/vet/golangci-lint/archtest/unit + console + API 生成物）、`make check-go`、`make e2e`（race，95.3s）、`git diff --check`、`make image` + `image-smoke`（poold v2026.12.29 / commit 3053311 / sing-box v1.14.9）全通过；镜像经 `docker save | ssh nas docker load` 上线（未走 GHCR）。
- **历史记录**：`v2026.12.28`（`d9719ea`，含节点自动访问调度重构与第八/九轮复核修复）、`v2026.12.26`（`73a6795`）、`v2026.12.23`（`294c838`）曾部署；发布与回滚流程按 `docs/deploy.md`。

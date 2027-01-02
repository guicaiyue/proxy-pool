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

## 当前状态（2027-01-01）

- **2027-01-01 已发布 `v2027.01.01-1`（commit `075c2fd`，`master` 与 tag 已推 origin，并部署到 NAS）**：节点自动访问改为「周期先测当前最优路径、样本不过期、双中继链」。周期按 `relay_scan_interval_s`（默认 14400s）先测当前最优路径：测通且未达 `relay_landing_min_latency_ms`（默认 700，含等于）、未超端口最严 `max_latency_ms` 只 keep 更新样本与落地健康（`CheckedAt` 为下轮锚点，不改 `scan_rank`/`paths_updated_at`），非池节点超阈值/超端口限或失败才用直连 + 池前 3 非自身链比选；池成员豁免二次优化。池准入看成员当前最优路径健康严格 `<relay_max_latency_ms`（默认 400）且不做年龄 cutoff，保留两坏样本淘汰；支持双中转链 `[R1, X, L]`（`NodeAccessMaxHops=3`，前缀取池成员当前最优路径 hops），正式中继发布预算按每落地 8 槽预留（默认上限 512 个落地，超额只发直连）；`NodeAccessSampleTTL=0` 样本不按时间自动过期（`stale` 仅显式标记），手动 `POST /nodes/{key}/access/measure` 只复测已发布路径不改排名/`paths_updated_at`；`pruneRelayPaths` 仅按失效/禁用节点裁剪，`probe_interval_s` 等旧键 PATCH 400。**无表结构或迁移变更**。
- **线上实测（v2027.01.01-1，2027-01-01 22:01–22:06）**：容器 `proxy-pool:v2027.01.01-1` healthy（restarts=0）；`/healthz` version=`v2027.01.01-1`、`/readyz` 200、`/api/v1/status` commit=`075c2fd75af9bde66734754fe7de219f7c2f3335`；counts 不变（15 条目 / 527 落地 / 534 节点 / 6 来源），15 个入口 listener 全 running；engine ready（**部署当时** generation=1、outbounds=1627、hash `c5e0158e927f…`；截至 2027-01-01 23:2x 复测 generation 已随新路径发布增长到 23、outbounds 1647，属正常发布换代）；经回环 SOCKS5 访问系统口 `20000/20001/20002` `generate_204` 全部 204；面板 `http://192.168.1.4:8006/healthz` 与 tailnet `https://xrznas.tail1eeff.ts.net:8007/healthz` 均 200 返回新版本；`GET /relays` 10 个在池成员 `healthy` 且延迟全部 113–228ms（均为 `<400ms` 当前最优路径口径，替换旧版 healthy 却显示 2116ms 的异常），2 个池成员当前路径为 2 跳中转前缀；手动 `POST .../access/measure` 对落地 `nk_017b4b8ece88c896b4f20e80de25a61c` 实测 Operation `succeeded` 且 `paths_updated_at`、`scan_rank`、引擎 hash 均不变、候选 `stale` 全 false；启动后容器日志 0 WARN/ERROR。**截至 2027-01-01 23:2x 复测**（`ssh nas 'docker ps --filter name=proxy-pool'` 与 `/healthz`）：容器仍 `healthy`、`restarts=0`、`version=v2027.01.01-1`；527 个落地中 200 个在重启后完成了新一轮 `paths_updated_at` 推进；抽 60 个落地看候选路径，`hops` 分布 `1:60 / 2:99 / 3:11`，且已有落地当前选择 3 跳路径，说明双中转链 `[R1, X, L]` 在线上真实生效；容器日志仅 INFO 328 条、0 WARN/ERROR。注意：GitHub 仓库 Actions workflow 虽 active，但 GitHub 侧自 2026-12-19 起未为新 push/tag 触发运行记录；镜像沿用本机 `make image`+`image-smoke` 后 `docker save | ssh nas docker load` 上线（未走 GHCR）。
- **备份与回滚（v2027.01.01-1）**：升级前停机冷备份在 NAS `/vol1/1000/docker/proxy-pool/data.backup-20270101-2201` 与 `.env.bak-20270101-2201`；本次无表结构变更，回滚将 `.env` 的 `PROXY_POOL_TAG` 改回 `v2027.01.01`（旧镜像仍保留在 NAS 本地）后 `docker compose --env-file .env -f docker-compose.yaml up -d`，跨数据写入回滚时停容器整目录恢复该 `data` 备份。本轮门禁：`make check`、`make e2e`（race 66.15s）、`make check-build-config`（17 项）、`make check-skill`（58 tests）、`git diff --check`、`make image` + `image-smoke`（poold `v2027.01.01-1` / commit `075c2fd…` / sing-box `v1.14.9`）全通过。
- **历史发布记录**：`v2026.12.31-1` 及更早的发布、线上实测与备份回滚记录见 [docs/releases.md](docs/releases.md)。

- **2026-12-31 清理**：删 5 个已合并 worktree 与 46 个已合入本地分支（保留未合入的 `backup/master-before-rewrite` 等旧分支）、39 个已删 remote `https-origin` 的残留 ref；项目根旧实现残留目录已删；NAS 旧备份只留 `data.backup-20261231-1536` 与 `.env.bak-20261231-1536`、旧镜像只留 `v2026.12.31-1`；临时报告目录 `~/work/tmp/2026-12-30/pp-refactor` 已删。

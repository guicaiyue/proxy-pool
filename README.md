# proxy-pool

单机多出口代理池（原 mihomo-pool 彻底重构版）：Go 后端 + 最新 sing-box 官方 Go 库（outbound-only 嵌入）+ React 管理面板。

> 主分支 `master` 就是这次零兼容重构的产物（2026-12-29 由原 `rewrite/go` 分支快进覆盖，两分支同指一个提交）。旧 Python/mihomo 实现只留在历史与旧分支里；不迁移旧数据，不兼容旧 API/面板。

## 能力边界（v1）

- 订阅来源：URL / 文件拉取、条件请求、Clash YAML / 分享链接解析（`github.com/xmdhs/clash2singbox`）、diff、历史、suspect 审批。
- 节点：稳定 `node_key` 指纹、延迟/出口 IP/地理/ASN/网络类型（家宽/机房/移动/代理）/纯度、单/批探测、启停、画像。健康只存节点级（`disabled_until` + 延迟/失败计数；API 的 `state` 是由它派生的展示值），连续 2 次失败判异常并进入阶梯探测恢复（`node_probe_ladder_s`，默认 `[5,20,60,600,3600]` 秒）。
- 节点自动访问优化：端口按策略或账号指定选定落地节点 `L` 后，自动使用程序为该落地维护的自动访问落地行与路径（`node_access_landings` 以 `landing_node_key` 为主键、行存在即纳管，无 `id/name/enabled/mode/managed`；`node_access_paths` 主键 `(landing_node_key, tag)`，**每落地只保留 1 条 active 路径**（部分唯一索引保证；不再有候选集合、4 条候选与 `NodeAccessCandidateLimit`），可为直连 `[L]`、一跳中转 `[R, L]` 或双中转 `[R1, X, L]`（`NodeAccessMaxHops=3`），内容 `tag` 为 `n:<L>`/`p:<R>/<L>`/`p:<R1>/<X>/<L>`，无 `slot`/`path_key`；路径延迟直接存该路径的 `latency_ms/checked_at`，旧的路径健康表与样本窗口/EWMA/P95 已整表删除；正式中继发布预算 `4096/(NodeAccessMaxHops-1) = 2048` 个落地，每落地最多占 2 个专用出站槽，超额只发布直连）。链路对用户不可建、不可管理、不可选：没有 `/chains*` 接口和面板链路页（`/snapshot` 带轻量 `node_access_landings` 数组，项内仅 `landing_node_key/hops/paths_updated_at/revision`，`counts.node_access_landings` 计落地行数）；节点详情展示「自动路径优化」：当前新连接路径、路径延迟、唯一候选路径与测量时间，以及未测/不可用原因；`GET /nodes/{key}/access` 提供同一视图（`managed` 表示该落地是否存在自动路径配置行，`gain_ms/gain_percent` 恒 `null`，兼容字段 `stale` 恒 `false`）。异常即换、阶梯恢复：直连连续 2 次失败禁用落地（账号侧按 `failover` 规则，未开启的端口报 `target_unavailable`），中转链连续 2 次失败禁用链首中继并按 `target_health.latency_ms` 选最快可用中继换链（不重新测量，无可用中继退直连），被禁节点各起一个 goroutine 按 `disabled_until` 直连探测恢复。节点 `health`（直连基线）与路径测量分离：路径不可用只由节点 `disabled_until` 与失效 hop 决定（中转样本不能再放行被禁落地，换链只解决链首中继损坏）；可达性检查走当前有效路径，禁用节点在检测入口与每次拨号均本地拒绝（不建 Operation、不发目标请求，旧结果保留可读）；检测中途若拨号被本地策略拒绝则终止整批、Operation 以 `target_unavailable` 失败，保留旧结果/时间戳且不发布完成事件；HTTP Transport 底层拨号绑定本次探测上下文，批次取消/超时时在途拨号同步停止并释放探测并发。节点详情的 `current` 是 runtime 与真实拨号共用的只读下一条连接预测（读取不写选择状态/不发事件/不登记需求）。端口无候选时拒绝连接，不登记探索需求。新节点立即排队全池比选，无需等待业务请求。候选出站 tag 由路径内容决定（第 0 跳复用节点出站 `n:<h0>`，其后为 `p:<h0>/…/<hi>`），待重建期间旧引擎代里没有对应 tag 的路径不就绪，不会把新路径拨到旧槽位；路径探测按内容 `tag` 走 `DialTag`。节点巡检（sweep）与单节点探测会把可比的直连心跳样本复用刷新到当前直连路径的 `latency_ms/checked_at`。
- 常规探测回退：心跳地址 `settings.probe_latency_urls` 与出口 IP 查询地址 `settings.probe_ip_urls` 各是一组有序目标（每组 1–8 个 http(s) 地址）；**列表是权威**，`probe_latency_url` / `probe_ip_url` 只是首项镜像。心跳按序 GET、只认 200/204、首个成功即停；出口画像按序尝试，兼容 JSON 与单个纯文本 IP，无有效 IP 就继续回退；心跳与画像各有一份独立总超时（默认各 8 秒，按「剩余预算 ÷ 剩余目标数」分配），延迟只记成功那次。入口探针与节点访问路径测量都只用全局首项心跳目标。
- AI 入口可达性：在节点详情对单个节点按需检测 OpenAI、Anthropic、Gemini、Grok、WorkBuddy 五个公共入口（匿名 GET、经该节点当前有效路径、不跟随重定向、不重试、不带凭据；有 managed 优化路径时经其选中的终端 tag，无则直连出站），逐项返回状态（`pass/warn/fail/challenge/unknown`）、HTTP 状态、延迟与说明；结果按节点保留最新一条并缓存 600s，已知出口 IP 或选路用出口国家变化后标 `stale`（`stale_reason=exit_changed`）而不是删除。**能力边界**：一次 `pass` 只说明匿名请求到达了预期入口，不代表任何账号、API Key、套餐、额度或模型权限可用；检测不写健康/画像/质量，不参与选路，也不进周期 sweep；此版本不提供全池定时 AI 检测、历史趋势或自动解锁，面板不收集 AI 账号或密钥。
- 自动换绑（`failover`，端口级开关，任何端口含系统端口都可开启，默认关）：只作用于**指定了节点的账号**；未指定节点的账号按「端口 ID + 用户名」哈希自然换节点。策略 `rank_by=latency|country|quality`、`minimize_reuse`、保序 `country_order`，可按 `filter.required_services` 要求 OpenAI/Anthropic/Gemini/Grok/WorkBuddy 单项检测新鲜 `pass`；候选视图与账号预览共用同一份生效路径快照。准入 `<= max_latency_ms`，已绑定延迟 `>= 2 × L` 或硬条件失败才换绑，延迟/服务证据缺失进入 `waiting_data` 并触发复测（`RetestOnce` 与 `Reconcile` 同轮，合并去重、复用现有探测并发/冷却），不把未知当 0 ms、不批量迁移；关闭 `failover` 时指定节点的账号严格固定（目标不可用即报错、不退回节点池）。开启最低重复率时按规范化出口 IP 统计本端口其他账号占用（同 IP 多 node_key 合计），未知出口排在已知出口之后；无候选不清空账号、不跨端口借节点、不回退全局随机。换绑是单事务：校验端口 revision、账号 revision/旧 target 与观测代次，更新 `accounts.target_*` 并追加 `account_failover_switches` 表，提交后发布策略与 dial gate；新连接在 gate `wait/deny` 时拒绝并最多重新决策一次，不重放已转发流量。面板端口表单支持服务要求与自动换绑字段，候选抽屉显示节点池/已知独立出口/占用/服务证据/预览，账号抽屉显示生效延迟、上次换绑原因与待复测/缺失证据，并支持“自动挑选”（`auto_assign`，所有端口可用）。
- DNS：全局 / 来源 / 节点三级 DNS 服务器配置（system/udp/tcp/tls/https），节点域名解析随 EngineHash 重建。
- 端口条目：端口只有过滤条件、策略（`rotate` 默认 / `random` / `least_conn`，决定匿名或未指定节点的连接在过滤后节点池里如何选节点）与可选的自动换绑（`failover`）；每端口自持 SOCKS5/HTTP CONNECT mixed 入口、可选账号认证、凭据 reveal/rotate。认证规则：没有账号的端口匿名放行并忽略凭据；有账号的端口不带凭据也匿名放行，凭据正确按账号规则选节点（指定节点，否则按「端口 ID + 用户名」哈希），用户不存在/已停用/密码错误拒绝（SOCKS5 客户端同时支持两种方式时选用户名密码；HTTP CONNECT 有 `Proxy-Authorization` 才校验）。账号只有一个可选属性：指定节点。条目可按分类分组；分类只是面板标签，另有一个播种的**系统分类**（不可删除，其端口不可删除/不可移出）。系统分类下按 `system_slot` 播种八个永久端口：`low_latency`（低延迟）+ 六个地区口 `hk/sg/tw/us/jp/other`（香港/新加坡/台湾/美国/日本/其它）+ `high_quality`（高质量 T1）。低延迟口与地区口 `max_latency_ms=500`，高质量口 `max_latency_ms=1000` 且 `quality_tiers=[1]`（只收质量层级 T1 的节点，未评估节点不计入）；地区口用 `countries` 白名单，`other` 用 `exclude_countries` 排除前五个地区；端口从 `20000-20999` 中按槽位顺序取空闲且可绑定的（`high_quality` 追加在最后，已有库升级后拿到第一个空闲口），监听 `127.0.0.1`。槽位是稳定身份：改名/改过滤不会重复播种，停用后重启不重建。端口选定落地后自动使用该落地的 managed 优化路径。
- 条目过滤（`EntryFilter`）：`countries`（配置国家优先，缺失时回落到实测出口国家）、`exclude_countries`、`protocols`、`source_ids`、`tags`、`max_latency_ms`、`ip_families`（按实测出口 IP 的 `v4/v6` 收口；不勾=不限，勾选后未测出出口 IP 的节点不计入）、`quality_tiers`（按节点已评估的质量层级收口，1=T1 高价值、2=T2 普通、3=T3 不可用；不勾=不限，勾选后未评估质量的节点不计入）。
- 中继池与周期检测：默认每 `relay_scan_interval_s`（默认 14400s/4h）先测每个纳管落地当前那条路径并写回 `latency_ms/checked_at`（作为下轮调度锚点）。测通且延迟低于 `relay_landing_min_latency_ms`（默认 700ms，含等于触发）、未超匹配端口最严 `max_latency_ms` 时只 keep 刷新、不改路径集合与 `paths_updated_at`（当前为直连时同时刷新节点 `target_health`）。测不通、达阈值或超端口限值时，本轮用直连 + 池内**前 3 个非自身**中继链比选（池成员链 = 成员当前路径前缀 + `[L]`，可为双中转 `[R1, X, L]`，超 3 跳退化 `[Q, L]`），**只落最快的那 1 条**并推进 `paths_updated_at`；不存排名，选路按该路径实测延迟（未测排后，当前路径满足端口最严限值时保持）。中继池按节点 `target_health.latency_ms` 升序取前 `relay_pool_size` 个（默认 10、上限 16），不再有留任、坏样本淘汰或 400ms 准入门槛（`relay_max_latency_ms` 字段保留但不参与准入）；池成员不再豁免二次比选。新节点空池先直连 seed 组池再首轮检测，不等待业务流量。手动「复测当前路径」（`POST /nodes/{key}/access/measure`）只重测该路径、不改路径集合与 `paths_updated_at`；无分层保活，也不再有周期 `probe.sweep`。
- 引擎：`Policy` 与 `Engine` 双快照；仅 `EngineHash`（出站集合/规格、DNS 与 builder/sing-box 版本）变化才重建 sing-box Box（`EngineHash` 按 tag 规范化排序，与出站顺序无关）；旧 Box 排空（30s，只回收空闲连接）后关闭；监听层不随重建中断。
- 状态：SQLite（`modernc.org/sqlite`，WAL）唯一权威；来源原文按 sha256 存 blob；无哈希映射表、无 outbox。
- 面板：登录（Bearer token）、概览（合并原状态页 + 3D 节点地球仪，支持亮/暗/跟随系统主题）、来源、节点（详情含「自动路径优化」（当前路径/直连/路径延迟/唯一候选与原因码）与「检测 AI 入口」（经当前有效路径的检测：五项结果、检测时间、过期提示与主动重测））、端口（按分类分组；每个口可查看「当前候选节点」——请求时现算的过滤 ∧ 健康 ∧ 引擎出站快照，候选行显示国家与出口 IP 版本；质量数据不可用时给出明确提示，候选视图与选路共用运行时已发布的状态；开启自动换绑时显示账号影响预览；账号管理里账号的目标节点显示出口 IP/国家/网络类型/延迟/健康/质量档/纯度）、日志（默认是连接表：主机/类型/条目/代理链/下载上传速度与总量/连接时长，可逐条关闭；「原始日志」页签保留 channels=logs 流）、事件、诊断、设置、API 接入。
- 明确不做：rule-set/route 规则路由、旧数据迁移、CF-WS 本机节点、LLM 自愈、旧兼容层、Nx/Turbo/Bazel。

### 字段与存储约定

- **API 字段 ≠ 落库字段**：`GET /api/v1/nodes/{key}/reachability` 的 `stale` / `stale_reason` 是读取时按节点当前出口计算的，不落库；`node_reachability` 只存 `node_key/checked_at/status/items/exit_ip/exit_country/updated_at`，其中 `exit_ip`、`exit_country` 是判断过期的依据，不下发 API。同理 `probe_latency_urls` / `probe_ip_urls` 才是权威落库字段，单值是首项镜像。
- **探测地址的 PATCH 规则**：只发列表=整组替换并把单值写成首项；只发单值=用该值替换整组（旧客户端改地址会清掉该组备用项）；同一组的单值和列表一起提交返回 400；只改其它设置时保留原列表。旧库升级时用原单值构造单元素列表，保留用户自定义地址，不会被新默认列表覆盖。
- **节点健康 ≠ 路径测量**：节点 `health`/延迟是直连探测（及被动拨号）的基线，只存在节点级 `target_health`（`disabled_until` 是异常禁用结束时间，`state` 是派生展示值）；路径的端到端测量只写 `node_access_paths.latency_ms/checked_at`，不回写节点健康。`GET /nodes/{key}/access` 的 `current` 来自 runtime 下一条连接预测（与真实拨号同函数），`gain_ms/gain_percent` 恒 `null`（每落地只存当前路径，没有直连基线可比）；连接记录 `route` 反映建立时的路径（`node_key/tag/country`，含 `managed`/`hops`，`tag` 即内容路径 tag），与详情反映的当前选择不同。
- 其余设置项与端点字段见 [docs/api.md](docs/api.md) 与契约唯一源 [backend/api/openapi.yaml](backend/api/openapi.yaml)。

## 环境

- Go 1.26+（当前本机 1.27.4）；`sing-box v1.14.9`（最新稳定版，见 `backend/go.mod`）。
- Node 24（以 `frontend/.nvmrc` 为准；`frontend/package.json` 的 `engines` 要求 >=22.12）、pnpm 12.16.1（`frontend/package.json` 的 `packageManager`，由 corepack 固定）。
- `golangci-lint` v2（`make check-go` 需要；CI 已配置）。
- Docker + buildx（`make image` / `make image-smoke` 需要）。

## 快速开始

```bash
# 全部检查（后端 + 契约漂移 + 前端；后端需 PATH 中有 golangci-lint）
make check

# 单独运行
PATH="$HOME/.local/bin:$PATH" make check-go   # gofmt/vet/lint/archtest/unit
make check-api                                # 只读：生成器输出与 api/gen 逐字节比对
make check-web                                # pnpm gen:check/lint/lint:deps/typecheck/test
make e2e                                      # 真实适配器端到端（CGO_ENABLED=1，需 gcc）

# 构建：前端产物 embed 进 Go 二进制
make build                                    # → backend/bin/poold

# 构建配置单一来源检查（Node/Go/sing-box tags/pnpm/CI）
make check-build-config

# Agent skill 回归测试（scripts/ci/test_skill_pp.py）
make check-skill

# 容器镜像：构建 + 冒烟（健康检查/鉴权/--version/OCI labels）
make image                                    # → proxy-pool:dev
make image-smoke                              # 冒烟 proxy-pool:dev
```

运行：

```bash
export POOL_ADMIN_TOKEN=$(openssl rand -hex 32)
backend/bin/poold --listen 127.0.0.1:8080 --data-dir ./data
# 浏览器打开 http://127.0.0.1:8080 ，在登录页粘贴上面的 token
curl -H "Authorization: Bearer $POOL_ADMIN_TOKEN" http://127.0.0.1:8080/api/v1/status
```

环境变量/flag：`--listen`/`POOL_LISTEN_ADDR`（默认 `127.0.0.1:8080`）、`--data-dir`/`POOL_DATA_DIR`、`--admin-token` 或 `POOL_ADMIN_TOKEN`/`POOL_ADMIN_TOKEN_FILE`、`--log-level`/`POOL_LOG_LEVEL`、`POOL_CORS_ORIGINS`。`--version` 输出构建信息，`--healthcheck` 用于容器健康检查。

前端开发：

```bash
cd frontend
pnpm install
pnpm dev        # Vite dev server，/api 代理到 127.0.0.1:8080
pnpm check      # gen:check + lint + lint:deps + typecheck + vitest
pnpm e2e        # Playwright（默认 Vite dev + mock API；真实后端见 apps/console/e2e/README.md）
```

## 文档

- [docs/architecture.md](docs/architecture.md) — 后端分层、双快照、选路、数据与观测。
- [docs/api.md](docs/api.md) — OpenAPI 契约与鉴权/错误/分页约定。
- [docs/data.md](docs/data.md) — SQLite 表、来源转换、探测与健康。
- [docs/engine.md](docs/engine.md) — sing-box v1.14.9 嵌入实测、入口协议与快照排空。
- [docs/deploy.md](docs/deploy.md) — Docker / systemd / NAS 部署、备份恢复与优雅关停。
- [docs/plans/entry-mode-removal.md](docs/plans/entry-mode-removal.md) — 端口去模式化与链路收敛（端口无模式、账号可选指定节点、只保留 managed node 链）的方案与验收。
- [docs/plans/chain-optimizer.md](docs/plans/chain-optimizer.md) — 自动链路（fixed/auto）与显式链路的历史设计，已被 `entry-mode-removal.md` 取代。
- [docs/plans/node-chain-optimization.md](docs/plans/node-chain-optimization.md) — 节点链路优化（固定落地 node 链）与节点自动访问优化（managed node 链）的设计与实施记录；用户链路部分已被 `entry-mode-removal.md` 取代。
- [docs/plans/node-chain-loadtest.md](docs/plans/node-chain-loadtest.md) — 292/289 节点压测与 v2/v3 复测记录。
- [docs/plans/node-quality-and-reachability.md](docs/plans/node-quality-and-reachability.md) — 高质量端口、常规探测回退、运行时一致性与 AI 入口可达性的整合方案与验收项。
- [.github/workflows/ci.yml](.github/workflows/ci.yml) — CI：push/PR 全量检查 + 镜像构建冒烟；仅 `v*` tag 或手动 dispatch `publish=true` 才推 GHCR（完整 40 位 sha / `latest` / `v*`），无自动部署；发布与回滚流程见 [docs/deploy.md](docs/deploy.md)。
- [.dsh/skills/proxy-pool-ops/SKILL.md](.dsh/skills/proxy-pool-ops/SKILL.md) — Agent skill：`pp` CLI（配置、快捷命令、退出码、挂载）；部署文档第 8 节有简版说明。
- [docs/REFACTOR.md](docs/REFACTOR.md) — 重构初版的历史共享决策基线（当前实现以 README / docs 与代码为准）。
- 契约唯一源：`backend/api/openapi.yaml`（OpenAPI 3.0.3）；前端类型由 `pnpm gen` 生成到 `frontend/packages/api-client/src/schema.d.ts`。

## 许可与命名

- 内核 `github.com/sagernet/sing-box v1.14.9` 为 GPL-3.0-or-later，并带名称/关联限制条款；分发本二进制需遵守 GPL 义务，且不得使用 `sing-box` 名义暗示官方关联。
- 项目已更名为 `proxy-pool`，不再使用 `mihomo-pool` 名称。

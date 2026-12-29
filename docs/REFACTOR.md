# proxy-pool rewrite — working decisions (2026-12-18)

本文件是本轮重构的共享决策记录，供编码代理直接执行。仓库已从 mihomo-pool 改名为 proxy-pool，当时在分支 `rewrite/go` 上重写（2026-12-29 该分支已快进到 `master`，两分支同指一个提交），旧实现留在历史分支，不做任何兼容。

> 历史状态说明（2026-12-18）：本文是 v1 重构开始时的决策基线，保留当时的目录/路由/CI 规划作历史证据；其中部分计划已在实现中演进（例如原 `/status` 页已合并进概览、`backend.yml`/`web.yml` 已合并为 `.github/workflows/ci.yml`、DNS/geo 与 `proxy-pool-ops` skill 为后续新增）。当前行为与命令以 `README.md`、`docs/architecture.md`、`docs/data.md`、`docs/engine.md`、`docs/deploy.md` 和代码为准。

## 0. 硬约束
- 后端：Go（本机 1.27.4，module `github.com/guicaiyue/proxy-pool/backend`）。**sing-box 官方 Go 库用最新正式版 `v1.14.9`**（不用 beta）。
- 内核嵌入方式：**outbound-only**，不配 inbounds / cache_file / PlatformLogWriter / clash_api / 规则；每个 Box 用独立 context（`include.Context` + `service.ExtendContext`）。`Box.Outbound().Outbound(tag).DialContext(ctx, network, dest)`，域名用 `M.ParseSocksaddrHostPort` 保留 Fqdn。
- 不做：rule-set / route 规则、旧数据迁移、CF-WS 本机节点、LLM 自愈、旧 outbox/legacy 导出、Nx/Turborepo/Bazel、旧 API/面板兼容、旧测试移植。
- 前后端解耦：契约唯一源 `backend/api/openapi.yaml`（OpenAPI 3.0.3）；前端从该路径生成 TS 类型。

## 1. 最终目录
```text
proxy-pool/
  Makefile                         # check-go / check-web / check / e2e / build
  .github/workflows/{backend,web}.yml
  docs/                            # architecture.md、api.md、adr/、deploy.md
  backend/
    go.mod go.sum .golangci.yml
    cmd/poold/main.go              # 唯一装配点，端口断言集中在此
    api/{openapi.yaml, oapi-codegen.yaml, gen/, examples/}
    internal/
      domain/                      # 纯逻辑，仅 stdlib
      app/                         # 用例；ports.go 接口定义在消费方
      runtime/                     # 快照 Manager、Policy/Engine、drain、routing
      entry/                       # listener + SOCKS5/HTTP 协议层
      adapters/{singbox,store,source,probe,httpapi,scheduler}/
      web/{embed.go, dist/.gitkeep}
      buildinfo/
    tools/archtest/                # go list -json 依赖方向断言
    tests/e2e/                     # build tag e2e
    deploy/                        # Dockerfile/compose/systemd
  frontend/                        # pnpm workspace，无 Go 文件
    pnpm-workspace.yaml package.json pnpm-lock.yaml
    eslint.config.js .dependency-cruiser.cjs tsconfig.base.json
    apps/console/                  # React 19 + Vite 8 + TS + TanStack
    packages/{api-client,ui,config}/
```

依赖方向（archtest 断言）：
- `domain`：仅 stdlib
- `app`：stdlib + domain
- `runtime`：stdlib + app + domain
- `entry`：stdlib + app + domain + `github.com/sagernet/sing/...`
- `adapters/*`：互不导入；各只依赖 app/domain 与自身三方库（`httpapi` 可依赖 `api/gen`；`singbox` 可依赖 runtime）
- 非 cmd 包不得导入 `internal/adapters/...`
- `domain`/`app` 不出现 sing-box、SQLite、net/http、os.Getenv、time.Now 直接调用（时钟注入）

## 2. 后端核心设计
### 2.1 端口条目四模式（全部由 Go 控制面决定 outbound tag）
- 每端口条目一个自持 mixed listener（SOCKS5/HTTP，用户名密码认证）；**不把监听交给 sing-box**。建议复用 `github.com/sagernet/sing/protocol/socks.HandleConnectionEx` + `github.com/sagernet/sing-box/transport/http` 的 Server/HandleConnectionEx 做协议握手（P0 验证签名；不行则备选 `things-go/go-socks5` + `elazarl/goproxy`，必须在 `internal/entry` 内封装）。
- `random`：候选按 `node_key` 排序，策略 `rotate`（每 entry 原子计数取模）/ `random`（math/rand/v2）/ `least_conn`（活跃连接最少，平局随机）。排除 `down` 节点，`unknown`/`stale`/`degraded` 可用。
- `sticky`：按 `(entryID, username)` 对 `node_key` 做 HRW/rendezvous：`score = SHA256("sticky:v1\0"+entryID+"\0"+username+"\0"+nodeKey)` 取最大；无状态、不存映射表；节点集合变化最小迁移；恢复自动回原桶；首选 down 取次高。
- `specify`：`account.target`（node 或 chain）显式；目标不可用报错（不回退）。
- `chain`：entry.chain_id → 链（1..4 跳，无重复/无环）。编译 Engine 时为每条链生成独立 tag：`c:<chainID>:<i>`，`i>0` 的 outbound 写 `"detour":"c:<chainID>:<i-1>"`，终端 tag 为最后一跳。条目或 account 指向终端 tag。链健康按整链探测（`target_health(kind=chain)`）。
- 认证：用户名即路由键；密码按条目/账号生成保存（DB 明文/可逆），常量时间比较；sticky 接受配置的账号，specify 按账号表，random/chain 可匿名。端口条目列表永远不返回密码。

### 2.2 两个快照分离 + 热重建
- `Policy`（便宜）：entries/accounts/chains 引用、模式/策略、认证、过滤、候选集合；原子指针替换；映射/策略/健康变化**不重建 Box**。
- `Engine`（`Box`）：只在 `EngineSpec`（启用节点 outbounds + 被引用链的 hop outbounds）规范化 hash（`EngineHash`，含 builder/sing-box 版本，tag 排序、options 键序归一）变化时重建。
- `Engine` 生命周期：`atomic.Pointer[Snapshot]`；每代 Engine 维护 refcount + 已跟踪连接集合；连接 Acquire/Release；被替换后 drain（默认 30s，可配），refs==0 且无连接即 `Cancel()+Box.Close()`；超时强制关闭跟踪连接后 Close。构建失败保留旧 Engine 并记录事件/退避重试。
- 单飞 + 防抖（约 300ms 合并）；新连接用新快照，旧连接保持旧 Engine 直到结束/超时。
- listener 独立管理：仅条目端口/启停变化才开关 listener；bind 失败记录状态并 5s→60s 退避，不影响其他条目/Engine。

### 2.3 数据与来源
- SQLite 唯一权威（`modernc.org/sqlite`，WAL、`synchronous=NORMAL`、`busy_timeout=5000`、外键开、单写连接 + 只读池、`_txlock=immediate`）；无 outbox/无 legacy 导出。
- 核心表：settings、sources、source_state、source_runs、source_nodes、nodes、entries、accounts、chains、target_health、node_profiles、operations、events、zones、api_tokens（P3 再做）；schema 用 `schema_migrations`/`PRAGMA user_version`。
- 订阅原文按 sha256 存 `data/blobs/sha256/...`（先写临时文件再 rename，再入库引用）。
- 转换依赖：`github.com/xmdhs/clash2singbox`（MIT，`convert.ParseURL`/`convert.Clash2sing`；仅 proxies/relay/分享链接，不转 rules/providers）。格式探测：Clash YAML（含 proxies）→ clash2sing；否则整段 base64/逐行 `ParseURL`；不支持格式明确报错（可选外挂 subconverter-ng，不内嵌）。无效节点进 `skipped[]` 不拖垮整源。
- 节点稳定身份 `node_key`：`nk_` + sha256(规范化 `{v:"nk1",type,server,port,network,tls{enabled,sni},transport{type,path,host,service_name},credTag}`) 前 16B；name/tag/来源顺序不参与；`credTag = HMAC-SHA256(pepper, canonical(secrets))[:8]`，pepper 存 settings 首次随机生成。
- `diff`（added/removed/changed/unchanged）+ 按 source priority 选节点配置（小者胜）+ 被引用节点保护；`suspect`：上轮有节点且新节点数 < prev*0.6（默认）或 0 → 保存 run 但不应用，需 approve/force。
- 抓取：URL/文件，条件请求 ETag/Last-Modified、UA 可配、20s 超时、大小上限（默认 4MB）、重定向 ≤3 仅 http/https；304=not_modified；失败保留旧数据并 backoff 1m..30m。
- 健康三层：可达/延迟（`probe.latency_url` 200/204）、出口画像（`probe.ip_url` JSON → ip/country/city/asn/org/hosting/proxy）、纯度（规则分数 0..100 + label + factors）。状态机：`unknown | healthy | degraded | down`，`down_after` 默认 3；`down` 冷却指数退避；`unknown`/`stale` 可用；被动拨号失败只标 degraded/记录，不直接 down；一轮探测失败率 >80% 且样本 ≥5 → 环境可疑不应用状态。修正：`probe` 只测启用且有来源的节点；单飞/并发限制。

### 2.4 契约（OpenAPI 3.0.3，`/api/v1`）
- 鉴权：除 `/healthz`、`/readyz` 外全部 `Authorization: Bearer <admin token>`（env `POOL_ADMIN_TOKEN` 或 `POOL_ADMIN_TOKEN_FILE`）；无 cookie/CSRF；v1 单管理员 token，`/tokens` CRUD 延后。`GET /api/v1/auth/session` 返回 `{authenticated,kind:"bootstrap"}` 或 401。
- 错误：`application/problem+json` RFC 9457：`{type,title,status,code,detail,instance,errors?:[{path,message}],trace_id}`；稳定 code 枚举（validation_failed, not_found, conflict, precondition_failed, unauthenticated, forbidden, source_suspect, conversion_empty, engine_build_failed, no_available_node, target_unavailable, chain_unavailable, port_in_use, listener_failed, operation_failed, internal）。401 带 `WWW-Authenticate: Bearer`；429 带 `Retry-After`；412 带当前 revision。
- 并发：可写资源 GET/list 返回不透明字符串 `revision`；PATCH 必须 `If-Match: "<revision>"`（412 返回当前 revision/`ETag`）；DELETE 带 `If-Match` 则校验。
- 分页：`?limit=1..200(默认50)&cursor=` → `{items, next_cursor}`；排序稳定。
- 长操作：`202 + Location: /api/v1/operations/{id} + Idempotency-Key`（24h）；Operation `{id,kind,state(queued/running/succeeded/failed/canceled),progress{done,total},result,error,created_at,started_at,finished_at}`；同步短操作直接返回资源。
- 时间：RFC 3339 UTC；时长字段 `_ms`/`_s`；`null` 表示未知/未测，不写 0。
- SSE：单端点 `GET /api/v1/stream?channels=events,operations[,logs]`（默认 events,operations；日志页单独开 channels=logs）。Bearer 鉴权，前端用 fetch + ReadableStream 解析。响应头 `text/event-stream`、`Cache-Control: no-cache`、`X-Accel-Buffering: no`；15s `: ping`；持久事件 `id:<seq>` 支持 `Last-Event-ID` 回放，超窗先发 `event: stream.gap`；日志事件 `event: log` 无 id/不重放；事件名：`engine.rebuilt`、`engine.build_failed`、`source.run_finished`、`source.suspect`、`node.catalog_changed`、`node.health_changed`、`node.profile_updated`、`entry.listener_changed`、`operation.updated`、`probe.sweep_finished`、`settings.changed`、`stream.gap`、`log`。慢消费者缓冲满即断开。
- 资源端点：
  - `GET /healthz /readyz /status /engine /diagnostics /openapi.yaml /snapshot /node-status /events?after_seq=&limit= /logs?after=&limit=&level= /stream`
  - `POST /engine/reconcile`（202 op）
  - sources：`GET/POST /sources`，`GET/PATCH/DELETE /sources/{id}`，`POST /sources/{id}/refresh`（202 op），`GET /sources/{id}/runs`，`GET /sources/{id}/runs/{runId}`（含 diff/skipped/error），`POST /sources/{id}/runs/{runId}/approve`（202）
  - nodes：`GET /nodes`（q/country/protocol/source_id/health/disabled/tag + cursor），`GET/PATCH /nodes/{key}`，`POST /nodes/{key}/probe`（202），`POST /nodes/probe`（批量 202），`GET /nodes/{key}/profile`，`POST /nodes/bulk`（批量 disabled/tags/note）
  - entries：`GET/POST /entries`，`GET/PATCH/DELETE /entries/{id}`，`POST /entries/{id}/probe`（202 测通），accounts：`GET/POST /entries/{id}/accounts`，`GET/PATCH/DELETE /entries/{id}/accounts/{accountId}`，`POST .../rotate-password`，`POST .../reveal`（返回 `{username,password}`，`Cache-Control: no-store`，写审计事件）
  - chains：`GET/POST /chains`，`GET/PATCH/DELETE /chains/{id}`，`POST /chains/{id}/probe`（202）
  - zones：`GET /zones`，`PATCH /zones/{country}`，`POST /zones/sync`（202）
  - settings：`GET/PATCH /settings`（白名单键 + revision；密钥脱敏，支持保留/替换语义）
  - operations：`GET /operations/{id}`，`GET /operations?state=&kind=`
- 凭据：Account 列表/详情**不含 password**；只有 `POST .../reveal` 与 `rotate-password`（新密码一次，no-store）返回；source headers 只回 `header_names`；日志/事件/SSE 永不出现密码/token。
- `/snapshot`：目录快照（`revision, generated_at, engine{hash,state}, nodes[NodeBase], entries, chains, zones, counts`，ETag `W/"catalog-<rev>"`）**不含**健康/画像；`/node-status`：`{revision, items:[{node_key, health, profile}]}` 独立 ETag；`/nodes` 分页仍保留。
- 时间/字段：NodeBase `{key,name,protocol,server,port,transport{type,path,host,service_name},security{type,sni},sources[{source_id,present}],country,country_source,disabled,tags,note,first_seen_at,last_seen_at,revision}`；Node=NodeBase+health{state,latency_ms,checked_at,success_streak,fail_streak,last_error,stale,source,cooldown_until}+profile{exit_ip,country,city,asn,org,purity{score,label,factors,rules_version},updated_at}；Entry `{id,name,listen_host,port,enabled,mode,strategy,filter{countries,protocols,source_ids,tags},chain_id,listener{state,error,since},revision,created_at,updated_at}`；Account `{id,entry_id,username,enabled,target{kind,node_key?,chain_id?}|null,revision}`；Chain `{id,name,enabled,hops[],revision,health{...}}`；Source `{id,name,url,kind,enabled,schedule,priority,options{user_agent,timeout_ms,max_bytes,header_names[],suspect_min_ratio},state{etag,last_modified,last_run_id,last_sha256,last_ok_at,node_count,next_attempt_at},revision}`。
- 请求体/ID：entry/account/chain/source 用整数 id；node 用 node_key；operation id 字符串。

## 3. 前端（React 19 + Vite 8 + TS 6.0.3 + TanStack Router/Query/Table/Virtual + Tailwind v4 + Radix + RHF/Zod + openapi-typescript/openapi-fetch + Vitest/RTL/MSW/openapi-msw + Playwright）
- `frontend/` pnpm workspace：`apps/console`、`packages/api-client`（生成 schema.d.ts，从 `../../backend/api/openapi.yaml` 生成；薄 fetch client 封装 + MSW mocks/fixtures）、`packages/ui`（Radix+Tailwind 基础组件/DataTable/VirtualList/LogViewer/theme tokens）、`packages/config`（eslint/tsconfig/vitest）。
- 路由与页面：`/login`、`/` 概览、`/status`、`/sources`(+`/sources/$id`)、`/nodes`、`/ports`、`/logs`、`/events`、`/diagnostics`、`/settings`、`/api`。路由级代码分割；feature 目录结构 `pages/components/api/queries/schemas/__tests__`，`features/*` 只能通过 `index.ts` 对外，不允许 feature 间互相 import；共享走 `shared/` 与 packages。
- 状态：TanStack Query 管服务端状态；筛选/分页/tab/抽屉放 URL search params（Zod）；局部 UI state 用 useState；无 Redux/Zustand。SSE：单例连接管理器，Bearer fetch-stream，断线指数退避，`Last-Event-ID`，`stream.gap` 后 refetch `/snapshot`+`/node-status`；日志页单独 `channels=logs` 连接 + 首次 `GET /logs` 补洞；降级轮询。
- 鉴权：仅 Bearer；token 存内存/sessionStorage（不 localStorage、不进 URL）；`GET /api/v1/auth/session` 校验；401 清 token → `/login`；无 cookie/CSRF。
- 凭据：Account 无 password；复制/显示时调用 reveal 端点，不缓存不落 localStorage。
- 测试：Vitest + RTL + MSW（openapi-msw）单元/组件/页面；`--changed` 本地；Playwright 关键 E2E（登录、来源刷新、节点测速、端口新建/启停、日志流）；对比度 token 测试 + axe 可选。
- 目录与守卫：`eslint-plugin-boundaries`（route→feature/shared/app、feature→自身+shared、shared→shared；feature entry 只允许 index.ts）+ `dependency-cruiser`（无环、packages 不指向 apps）；packages 是源码包（无构建）；pnpm catalog 统一版本；`gen:check` 校验生成物漂移。

## 4. 开发代理与写入范围（互不重叠）
- **A core-contract**：`backend/go.mod|go.sum|.golangci.yml`、`backend/api/**`、`backend/internal/domain/**`、`backend/internal/app/**`、`backend/internal/buildinfo/**`、`backend/cmd/poold/**`、`backend/tools/archtest/**`、根 `Makefile`、`.github/**`、`docs/architecture.md`。唯一可改契约/domain/app 接口。
- **B engine**：`backend/internal/adapters/singbox/**`、`backend/internal/runtime/**`、`backend/internal/entry/**`、`docs/engine.md`。
- **C data-probe**：`backend/internal/adapters/store/**`、`backend/internal/adapters/source/**`、`backend/internal/adapters/probe/**`、`docs/data.md`。
- **D api-ops**：`backend/internal/adapters/httpapi/**`、`backend/internal/adapters/scheduler/**`、`backend/tests/e2e/**`、`backend/deploy/**`、`Dockerfile`、`docker-compose.yml`、`docs/deploy.md`。
- **FE-lead**：`frontend/` 根配置、`apps/console/src/app/**`、`routes/__root.tsx`/`_auth.tsx`、`shared/**`、`packages/api-client/**`、`packages/config/**`。
- **UI**：`frontend/packages/ui/**`、theme。
- **F1**：`features/auth/**`、`features/overview/**`、`features/status/**` + 对应 routes。
- **F2**：`features/sources/**`、`features/settings/**`、`features/api-access/**` + routes。
- **F3**：`features/nodes/**` + routes。
- **F4**：`features/ports/**` + routes。
- **F5**：`features/logs/**`、`features/events/**`、`features/diagnostics/**` + routes。
- **QA**：`frontend/apps/console/e2e/**`、`playwright.config.ts`、`frontend/tools/**`。

规则：不碰别人写入范围；需要接口变更向 A（后端）或 FE-lead（前端）提请求；不跑全仓格式化；不自行 `git commit/push`。

## 5. 门禁与命令
- `make check-go`：`cd backend && test -z "$(gofmt -l .)" && go vet ./... && golangci-lint run && go test -race -count=1 -short ./...`（目标 <60s）
- `make check-web`：`cd frontend && pnpm gen:check && pnpm lint && pnpm typecheck && pnpm test`
- `make check`：两者都跑；`make e2e`：`cd backend && CGO_ENABLED=0 go test -tags e2e -race -count=1 -timeout 120s ./tests/e2e`
- `make build`：build web → copy `frontend/apps/console/dist` 到 `backend/internal/web/dist` → `cd backend && CGO_ENABLED=0 go build -trimpath -o bin/poold ./cmd/poold`
- CI：`backend.yml`（paths backend/**）与 `web.yml`（paths frontend/** + backend/api/openapi.yaml）；e2e 条件/夜跑。
- 子代理完成：给出改动文件、测试/门禁结果、未完成项；不 commit。

## 6. 全队不变量
- Policy 变化、健康变化不触发 Box 重建；映射变更不能使 EngineHash 变化。
- 旧 Engine 排空后才能 Close；构建失败保留旧 Engine；监听端口不因 Engine 重建而中断。
- 节点身份用稳定 node_key；EngineHash 规范化与键序无关；`unknown`/`stale`/`degraded` 可用，`down` 排除；Specify 不回退。
- 域名透传给 outbound（不本地解析）；凭据/token 不进日志/事件/SSE；token 不进 URL。
- 不引入 Nx/Turbo/Bazel；不移植旧代码/测试/文档计划。

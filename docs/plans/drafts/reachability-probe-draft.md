# 节点质量检测优化方案（草案 v3）：探测目标回退 + AI 入口可达性
状态：草案（2026-12-24，已吸收两轮独立评审）。范围：`~/Projects/proxy-pool`，分支 `rewrite/go`；只定方案，不改业务代码。契约唯一源为 `backend/api/openapi.yaml`；代码引用以当前工作树为准。

## 0. 背景与缺口
现状（`app/probes.go`、`adapters/probe/probe.go`、`app/node_tier.go`）：
- 节点 sweep 每 `probe_interval_s`（默认 300s）对全部启用且有来源的节点测心跳：经节点出站 GET `probe_latency_url`（默认 gstatic 204），只认 200/204；连续 3 次失败判 down。
- 心跳成功后再取出口 IP（`probe_ip_url`，默认 ipify），geo/纯度由控制面批量补全；画像完整且在 `min(probe_geo_ttl_s, 1h)` 内跳过重复拉取。
- 质量分/T1T2T3 由探测结果派生；健康是可用性唯一权威。

三个缺口：
1. 探测目标是单值：节点屏蔽 gstatic 会被判 down（即使对 AI 可用）；ipify 失败会丢出口 IP，被 `ip_families` 过滤悄悄排除。
2. 没有“AI 入口可达性”维度：心跳 204 不能回答“这个出口能不能到 OpenAI/Anthropic/Gemini/Grok”。
3. 状态码语义过窄：目标探测只认 2xx；401/403/405、429、Cloudflare 挑战都会被判成失败。

目标（可验证）：
- 单个探测目标失败不再单独判死节点；同一用途支持有序回退并记录命中目标。
- 节点详情可一键查看 4 个 AI 入口的可达性（逐项状态、延迟、cf-ray、检测时间）；**不进 health、不进周期 sweep**。
- 不改变健康状态机、质量分、T1/T2/T3、纯度规则与选路语义。
- 预算可控：单次可达性检测固定 4 个请求；心跳正常轮请求数不变，失败轮最多 N 个候选，心跳与画像各自的超时预算不合并。

非目标（v1）：全量周期 AI 探测；历史趋势；账号/Key/套餐/模型可用性；新依赖；`domain.Filter` 新轴（若做，按 524 的教训一次改全 `cloneFilter`）；可配置探测目标（v1 写死 4 个，去掉 SSRF 与设置契约扩张）。

## 1. 方案 A：探测目标列表化与失败分类

### A1. 设置模型与契约工作
- `domain.Settings` 新增 `ProbeLatencyURLs []string`、`ProbeIPURLs []string`；保留 `ProbeLatencyURL`/`ProbeIPURL` 作为**兼容镜像**（`urls[0]`）。
- 语义：**列表是权威，单值是镜像**。`probeOptions()`：列表为空时用单值填列表；保存时把 `urls[0]` 写回单值。
- PATCH 语义：改单值 = 覆盖整表（`list=[value]`）；改列表 = 校验后写列表并把 `list[0]` 写回单值。列表非空，最多 8 条，去重，每条 http/https + host。
- 读取兼容：`adapters/store/settings.go` 的 `settingsDoc`、`settingsFromDoc`、`docFromSettings`（约 19-104）同时加两个字段；旧 doc 只有单值时填成单元素列表。
- 契约改动（PR1 必做，不能只改 domain/settingsKeys）：
  - `backend/api/openapi.yaml` 的 `Settings`（约 3113）与 `SettingsPatch`（约 3197，`additionalProperties:false`）；
  - `adapters/httpapi/convert.go` 的 `settingsToGen`（约 587）与 `settingsFromGen`（约 980）；
  - `store/settings.go` 的 revision 哈希（整份 doc 参与）；
  - `make gen-api` + `pnpm gen`；前端 `SettingsPage.tsx`（约 37-44）与 settings fixtures。
- `app/settings.go` 用现有 `asStringSlice`（`app/settings.go:256`），没有 `asStrings`；`domain.Settings` 没有 `Normalize()`，兼容逻辑放 `settingsFromDoc`/`Validate`。
- 面板：v1 仍编辑单值输入（等价于覆盖为单元素列表）；列表编辑另开前端小项。
- 回滚：旧二进制忽略未知字段，保存一次后列表丢失、settings revision 变化、回落单值；需重新保存列表。写进发布说明。

### A2. probe 执行语义
- `app.ProbeOptions` 增加 `LatencyURLs []string`、`IPURLs []string`；`probeOptions()` 从设置填充，同时保留单值字段。
- `adapters/probe.Probe`：候选 = 列表非空则用列表，否则用单值（再否则默认）。**链级覆盖必须同时改列表**：
  - `app/probe_auto_chain.go:126` 与 `app/node_chain_probe.go:736`：`opts.LatencyURL = chain.ProbeURL` 之外，加 `opts.LatencyURLs = []string{chain.ProbeURL}`。
  - 跳过画像的 4 处 `opts.IPURL = ""`（`app/probes.go:623,647`、`app/probe_auto_chain.go:131`、`app/node_chain_probe.go:741`）：同时 `opts.IPURLs = nil`。
  - 同步改测试：`app/probes_sweep_v3_test.go`（恢复探测）、`app/node_chain_probe_test.go`（链探测）。
- 预算（沿用现状的两个独立超时，不要合并）：
  - 心跳：候选共享 `opts.TimeoutMS`；每次尝试预算 `min(剩余, max(500ms, timeout/len))`，保证首条慢时仍能回退。
  - 画像：保持 `adapters/probe/probe.go:146` 的独立 timeout，不受心跳候选数影响。
- 保持：心跳只有 200/204 算可达；全部候选失败才 `OK=false`；IP 全失败不影响 health（与现状一致），只影响画像。
- 观测：`ProbeOutcome` 新增 `LatencyURL`/`ProfileURL`（仅日志，不持久化）；sweep 日志加 `latency_fallback_used`、`ip_fallback_used`。不加 `ProfileError`（无消费方）。

### A3. 状态码分类（domain 纯函数，B 复用）
- `domain.ClassifyTargetProbe(target ReachabilityTarget, statusCode int, header map[string][]string, body []byte) (status ReachabilityStatus, message, cfRay string)`。
- **不得 import `net/http`**（`backend/tools/archtest/rules.go:144` 禁止 domain/app 引 `net/http`）；header 用 `map[string][]string`。
- 判定：
  - `challenge`：状态 403/503 且命中 Cloudflare 特征——**以 `cf-mitigated: challenge` 或 body 含 `_cf_chl_opt`/`cf-chl`/`Just a moment` 为准**；仅 `server: cloudflare` + `cf-ray` 不足以判挑战（很多正常 403 也带）。提取 `cf-ray`。
  - `pass`：状态码 ∈ `target.AllowedStatuses`。
  - `warn`：429。
  - `fail`：其它状态码；网络/读响应错误由调用方记 fail。
- 单测覆盖 200/204/401/403(CF challenge)/403(普通)/429/5xx/超大 body/网络错误。

## 2. 方案 B：AI 入口可达性（按需检测）

### B1. 数据模型
新表（`migrations/0006_node_reachability.sql`）：
```sql
CREATE TABLE node_reachability (
    node_key   TEXT PRIMARY KEY REFERENCES nodes(node_key) ON DELETE CASCADE,
    checked_at TEXT NOT NULL,
    status     TEXT NOT NULL,
    items      TEXT NOT NULL DEFAULT '[]',
    updated_at TEXT NOT NULL
);
```
只保留最新一条（upsert）；不做历史；节点删除级联清理。不引入 targets_version（v1 目标写死，TTL 短）。

### B2. domain 类型与内置目标
- `ReachabilityTarget{Key, Name, URL, Method, AllowedStatuses []int, TimeoutMS}`；`DefaultReachabilityTargets()` 写死 4 个：

| key | URL | 期望状态 |
| --- | --- | --- |
| `openai` | `https://api.openai.com/v1/models` | 401 |
| `anthropic` | `https://api.anthropic.com/v1/messages` | 400/401/404/405 |
| `gemini` | `https://generativelanguage.googleapis.com/$discovery/rest?version=v1beta` | 200 |
| `grok` | `https://api.x.ai/v1/models` | 401 |

- `NodeReachability{NodeKey, CheckedAt, Status, Items}`；`ReachabilityItem{Target, Status, HTTPStatus, LatencyMS, Message, CFRay}`。
- 总状态：全 pass→`pass`；否则取最差（`challenge` > `fail` > `warn`）；无结果→`unknown`。
- 不配置目标：无设置键、无 SSRF 面；e2e 由服务注入目标（见 §4）。

### B3. 执行
新增 `app.ReachabilityService`（窄依赖，避免给 `app.Store`/`app.Prober` 加方法）：
- 依赖：
  - `ReachabilityStore`（`Get/PutNodeReachability`，由 `adapters/store.Store` 实现）；
  - `TargetURLProber`（`ProbeTargetURLs(ctx, target, specs, opts)`，由 `ProbeService` 实现：内部走 `probeLimited` 取 `probeLimiter` 槽，再调 `URLProber.ProbeURLs`；`probeLimiter` 是 ProbeService 私有，不能让新 service 自己玩一套预算）；
  - `Clock`、`EventBus`、`Store`（读节点）、可选 `EngineRuntime`。
- `app.New` 里用类型断言构造（可选能力模式，参考 `EngineOutboundSource`，`app/ports.go:261`）；能力缺失时 `App.Reachability = nil`，handler 返回 503 `target_unavailable`（现有 code，`app/errors.go:22`）。
- `Check(ctx, key, force)`：
  - `GetNode` 404 语义；禁用节点允许手动检测（与 `ProbeNode` 一致，不额外 409）。
  - per-node single-flight：**锁内只登记/查缓存，不持锁探测**（照 `app/node_chain_flight.go:49-58` 模式）。leader 探测，follower 等结果；TTL 命中直接返回缓存。
  - TTL 常量 600s（v1 不进设置）；`force` 绕过。
  - 并发 3、每目标总超时 10s/响应头 6s、body 8KB、Chrome UA + `Accept`；经节点出站。
  - 分类用 `domain.ClassifyTargetProbe`；组装结果、`PutNodeReachability`、publish `node.reachability_checked`。
  - **绝不调用 `applyOutcome`/`ApplyProbe`**，不写 health/profile，不触发 tier。
  - 节点无出站/拨号失败：逐项记 fail（message 写明），不抛接口错误。
- operation 与 single-flight 关系：`startOperation` 先建 operation；fn 内 `Check` 命中 TTL 或等待 leader 结果后立即完成（operation 记录缓存结果，不重复探测）；不同 `Idempotency-Key` 的并发请求由 single-flight 合并，operation 各自完成。
- 限流：每节点 10s 内最多 1 次；operation 幂等键由现有 `Operations.Start` 处理。

### B4. API（先改 openapi，再生成）
- `POST /api/v1/nodes/{key}/reachability-check`：202 Operation（kind `node.reachability`，支持 `Idempotency-Key`），body `{force?: boolean}`；结果写 operation result。同步只校验节点存在（404）。
- `GET /api/v1/nodes/{key}/reachability`：200 返回最新；无记录 404（`node reachability is not available`）。
- **没有同步 500/409**：执行失败进 operation；不新造 `engine_unavailable`（现有 code 没有）。
- 不改 `Node`/`NodeList` schema（避免列表 join）；前端按需单独取。
- `make gen-api` + `pnpm gen`；补 httpapi 契约测试。

### B5. UI
- `NodeDetailDrawer.tsx` 新增「AI 入口可达性」：目标/状态/HTTP/延迟/说明/cf-ray；「检测」按钮提交 operation，**沿用现有 operation 轮询模式**（参考 `NodeChainsSection.tsx:78-113`）；显示 `checked_at` 与 TTL 过期提示。
- 接入点：`features/nodes/queries.ts` 增加 query key/queryOptions；404 展示照 `NodeDetailDrawer.tsx:46-55` 的“未测”模式，不报错。nodes 侧没有 SSE 订阅白名单（`overview/realtime.ts:10-24`），不要新增事件分支。
- 候选抽屉 v1 不加列（避免 25 节点 × 请求）；后续做批量 GET 再加。
- 文案：只验证“出口到入口可达”，不代表账号/Key/套餐可用。

### B6. 事件
`domain.EventNodeReachabilityChecked = "node.reachability_checked"`，payload `{node_key, status, checked_at}`；沿用 `publish`。事件可供日志/后续消费，前端 v1 用轮询。

## 3. 调度与预算
- **不进 300s sweep**：289 节点 × 4 目标 ≈ 1156 请求/轮，且无实时消费方。
- v1 只在点击时执行；TTL 600s 常量；`force` 可绕过。
- 后续可选：只对“被启用条目/链引用的 T1”做低频（默认关闭），与 probe 限流共用预算。

## 4. 验证计划
- domain：分类表测（200/204/401/403 CF/403 普通/429/5xx/网络错误）、总状态聚合。
- adapter：多 URL 回退（本地 httptest + fake dialer；验证每次预算/首个成功/心跳与画像超时互不影响）、`ProbeURLs` 的 UA/超时/body 上限。
- app：TTL/force、single-flight（并发只探测一次）、节点缺失、持久化与事件；fake clock + fake `TargetURLProber`。
- httpapi：202 operation + GET 200/404；`make check-api`。
- 前端：NodeDetailDrawer 渲染/按钮/404/过期。
- e2e：服务注入测试目标指向本地 `httptest.NewServer`（HTTP），经真实 sing-box 节点验证；若运行时禁止回环，则降级为 app 层 fake `TargetURLProber` 覆盖 operation 接线，分类仍由 domain 单测保证。不依赖外网、不需要 TLS mock/CA 注入。
- 门禁：`make check`（含 check-web）、`make e2e`、`make check-api`、`make check-build-config`（涉及 skill 文档时加 `make check-skill`）。

## 5. 迁移、兼容与回滚
- 新表 migration 0006；旧库启动即建，空表时 GET 404、UI 隐藏区块。
- 设置新增字段为可选；单值镜像继续写。**回滚代价**：旧二进制忽略未知字段，保存后列表丢失、revision 变、回落单值；需重新保存列表。
- 回滚可达性：下线 endpoint/UI 即可，新表不参与 health/tier；删除表也不影响旧逻辑。

## 6. 风险与边界
- 401/403 语义随供应商与 Cloudflare 策略变化；datacenter 出口被 CF 拦显示 `challenge` 而非 `fail`；目标写死，改目标需改 domain + 测试（v1 取舍）。
- 经节点出站的 TLS 指纹/SNI 沿用现有实现；上游按指纹拦截时只说明“经该节点不可达”，不代表账号不可用。
- 单实例假设：single-flight/TTL 是进程内缓存，多实例不共享；TTL 短、可 force，v1 可接受。
- 结果不代表账号/Key/套餐可用；UI 与文档写清。

## 7. 落地拆分与验收
| 步骤 | 内容 | 验收 |
| --- | --- | --- |
| PR1（A） | 设置列表+镜像（domain/openapi/convert/settingsDoc/前端 fixtures/生成物）、probe 回退、链覆盖 4 处、分类函数、sweep 日志 | 两个回退用例可复现；正常轮请求数不变；health 回归无变化；旧库/旧设置可跑 |
| PR2（B） | 窄接口+service+migration+openapi/handler+UI+事件 | 节点详情显示 4 项与时间戳；health/tier 不被写入；operation 幂等；404 正常 |

两个 PR 均需跑对应门禁；PR1 的契约改动与 PR2 的 API 改动都要先改 `openapi.yaml` 再生成。

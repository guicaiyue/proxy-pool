# proxy-pool 架构

本文件描述 `rewrite/go` 分支的后端结构。历史决策基线见 `docs/REFACTOR.md`
（v1 初始规划；与现状不一致处以本文、README、docs 与代码为准）；契约唯一源是
`backend/api/openapi.yaml`。

## 分层与依赖方向

```text
cmd/poold               唯一装配点（可导入全部内部包与 adapters）
  └─ internal/adapters/httpapi     HTTP 路由与 Problem 渲染（依赖 api/gen）
  └─ internal/adapters/scheduler   定时任务（调用 app 用例）
  └─ internal/adapters/store       SQLite 持久化（实现 app.Store）
  └─ internal/adapters/source      抓取（SourceFetcher）+ 订阅转换（Converter）
  └─ internal/adapters/probe       主动探测（Prober）
  └─ internal/adapters/geo         控制面出口画像补齐（批量 + fallback + TTL 缓存）
  └─ internal/adapters/singbox     outbound 编译与 Box 生命周期（实现 EngineRuntime）
internal/runtime         快照/引擎/路由/排空（B）
internal/entry           listener + SOCKS5/HTTP 协议层（B）
internal/app             用例与 ports.go 接口（A）
internal/domain          纯逻辑，仅 stdlib（A）
internal/web             embed 前端产物
internal/buildinfo       版本信息
tools/archtest           依赖方向 + 直接调用断言
```

依赖方向由 `backend/tools/archtest` 用 `go list -json` 强制：

- `domain` 仅 stdlib；
- `app` 仅 stdlib + `domain`；
- `runtime` 仅 stdlib + `app` + `domain`（以及自身子包）；
- `entry` 仅 stdlib + `app` + `domain` + `github.com/sagernet/sing/...`；
- `adapters/*` 互不导入，只能依赖 `app`/`domain`、自身子包和第三方库；
  `httpapi` 可额外依赖 `api/gen`，`singbox` 可额外依赖 `runtime`；
- 只有 `cmd/**` 可以导入 `internal/adapters/**`；
- `domain`/`app` 不导入 `net/http`，源码不直接调用 `os.Getenv` 或 `time.Now`
  （时钟通过 `app.Clock` 注入）。

## 控制面数据流

1. **Store 是唯一权威**：SQLite（WAL、单写连接 + 只读池、`busy_timeout=5000`、
  外键开）保存 settings、sources、source runs、source_nodes、nodes、entries、
   accounts、chains、chain_candidates、chain_candidate_health、target_health、
   node_profiles、node_reachability、zones、operations、events。
   订阅原文按 sha256 存 `data/blobs/sha256/...`。
2. **Source 刷新**（`app.SourceService.Refresh`）：抓取 → 转换 → 与上一轮
   source 节点做 diff → 节点数骤降（默认 `< prev * 0.6` 或 0）判为 suspect，
   保存 run 等待 `Approve`；否则 `Store.ApplySourceRun` 按 source priority
   （小者胜）合并节点并保护仍被 entry/account/chain 引用的节点。成功、失败、
   304 都会写 run 并发出 `source.*` 事件。失败保留旧数据。抓取到的原文先写入
   内容寻址 blob（`source.BlobStore` → `<dataDir>/blobs/sha256/<hex>`，先写
   临时文件再 rename），再进入转换/run 事务；同一来源的并发刷新由
   `source.FlightGroup[domain.SourceRun]` 单飞合并（未注入时 app 内有等价单飞）。
3. **快照分离**（`app.CatalogService`）：
   - `PolicySnapshot`：entries/accounts/chains/zones + 节点路由属性
     （protocol/country/source_ids/tags/disabled）。revision 由内容规范化哈希
     得出，健康不参与。
   - `EngineSpec`：启用节点的 outbound + 被引用链的 hop outbound。固定链 tag 为
     `c:<chainID>:<i>`，自动链候选 tag 为 `ac:<chainID>:<slot>:<hop>`；`i>0`
     或 `hop>0` 带 `detour` 指向前一跳。
     同时包含生效 DNS 配置（`DNS`）；每个节点/链式 hop outbound 写入
     `domain_resolver`，解析优先级为节点 `dns_servers` > 第一个非空来源
     `dns_servers` > 全局 `settings.dns_servers` > `local`，DNS 配置参与
     `EngineHash`，变更会触发重建。出口画像由 `geo` 适配器在探测后按唯一
     出口 IP 批量补齐并缓存（TTL 见 `probe_geo_ttl_s`）。
     `domain.EngineHash` 对 builder/sing-box 版本与规范化 outbound 求哈希，
     与 map 键序、outbound 顺序无关。
   - 映射/策略/健康变化只推送 `EngineRuntime.SetPolicy`/`SetHealth`；节点质量
     层级通过可选的 `QualityIndexSetter`（`SetQuality`）单独发布，自动链候选健康
     通过可选的 `PathHealthSetter` 推送 `PathHealthIndex`（并按设置推送
     `auto_chain_tolerance_ms`），都不改变 `EngineHash`、不重建引擎。健康、质量、
     路径健康三类推送彼此独立：质量表读取失败只记限频告警，不会跳过路径健康、
     容差更新和 node 链选路评估（每 concern 首次即 warn，持续期间每 5 分钟至多一次
     并带 `suppressed` 计数，恢复时记 `runtime state push recovered`）。
     只有 `EngineService.Reconcile` 发现 `EngineHash` 变化才调用
     `EngineRuntime.Apply`。
   - 候选视图与选路共用运行时已发布的状态（`RoutingView`：节点路由、健康、质量、
     活动代节点出站）；运行时视图读不到才回查存储并标 `view_source=store`。出口画像
     只在「实测出口 IP 或选路用出口国家」变化时通过 `PublishPolicy` 重发策略
     （单节点探测后及时发、批量 sweep 每轮至多一次，发送失败留待下一轮重试），
     不改变 `EngineHash`。
   - **AI 入口可达性**（`ReachabilityService`）是按需只读能力：经节点出站探测四个
     内置目标、每节点只留最新一条结果（`node_reachability`），不写健康/画像/质量、
     不参与选路与周期 sweep，结果变化不触发策略或引擎变更。
   - **node 链（节点链路优化）**：`Chain.Mode=node` 固定 `landing_node_key`，候选恒为
     `前缀 + [landing]`，只优化中转前缀；节点质量/层级（T1/T2/T3）由节点探测后评估，
     语义探测周期为 T1 60s / T2 300s / T3 900s（T3 跳过候选优化，节点恢复依赖节点
     sweep）。scheduler job tick 为 T1/T2 10s、T3 900s（no-op）；app 按 chainID 的
     FNV-1a 确定性槽位（槽数 `interval/tick`）分桶，槽位匹配且
     `now >= lastProbeStart + interval` 才到期（无状态时按槽位在首个周期内分散），
     每 tick 最多处理 32 条到期链；空轮只读链列表与落地 tier，不读
     refs/settings/configs/health，有到期链才补读完整快照。同链 single-flight：
     并发手动 probe 合并为一次真实探测，手动 probe 在 5s 内复用最近结果（仅写
     `node chain probe reused` 日志，不改变 Operation result 契约），tier 遇到
     in-flight 直接跳过；leader 拿到 per-chain 锁后重读链（存在/启用/mode/landing）
     与落地可用性，等待者不写库/不发事件。每轮每链候选探测预算为 2：槽 1 为当前
     选中候选（runtime 只读接口 `CurrentNodeChainPath`，无实现时回退评分最佳候选；
     degraded 也测），槽 2 排除槽 1 后优先未测或 `now-checkedAt >= staleAfter` 的
     最老候选，否则选最佳挑战者；失败候选按
     `cooldown = min(interval*2^min(failures,3), 30m, staleAfter/2)` 退避，cooldown
     跳过不写样本且保留 `Stale`，预算跳过仍按既有规则标 stale；全部候选 cooldown
     时本轮 0 探测且不推进 lastProbeStart，下一到期取最早 cooldown 到期与 interval
     的较小值。候选集合、slot、path_key 与 `EngineHash` 不变；链更新/删除、候选
     刷新、catalog 刷新与节点健康变化会失效复用缓存（节点健康单次/整轮 sweep 后
     批量失效一次；慢刷新自身通过 generation 豁免）。落地不可用返回
     `target_unavailable`，不换出口、不回落 auto。选中前缀变化发布
     `chain.node_switched`，节点 tier 变化发布 `node.tier_changed`。
   - **节点健康 sweep 稳态降耗（v3 Phase A）**：`ProbeService.Sweep` 按节点现有
     profile 选择探测选项。profile 新鲜且完整（`exit_ip` 非空、`network_type` 非空
     且非 `unknown`、至少一个 geo 标识 `country`/`asn`/`latitude`、`updated_at`
     非零且不在未来）时跳过出口 IP/profile/geo 请求（`withoutProfile` 只清空画像
     列表 `IPURLs`），只测延迟；
     既有 profile 保留、不写 `node_profiles`、不发 `node.profile_updated`，健康与
     tier 仍正常更新。新鲜度上限为 `min(probe_geo_ttl_s, 1h)`（`probe_geo_ttl_s<=0`
     视为总是刷新）；profile 缺失、不完整（例如 geo 失败导致 `network_type=unknown`
     或缺少 geo 标识）、过期、`updated_at` 为零/未来时仍走完整探测。down/T3 节点
     使用关闭画像目标的快速恢复探测：超时 `min(probe_timeout_ms, 2000ms)`；每个
     节点每 4 次恢复探测使用一次完整 `probe_timeout_ms`，且历史 `latency_ms` 大于
     短超时时立即使用完整超时，避免慢节点被短超时永久挡住（仍走真实代理延迟探测）。
     空 `exit_ip` 的探测结果不会
     覆盖既有 profile。每次 sweep 通过 `node probe sweep finished` 结构化日志输出
     全路径分段耗时（`setup_ms/probe_ms/geo_ms/apply_ms/health_ms/auto_ms/total_ms`）、
     计数（`total/succeeded/failed/suspect/applied`、`profile_fetched*`、
     `profile_skipped_*` 原因、`recovery_probes/recovery_short_timeout/recovery_full_timeout`）
     与配置快照（`probe_timeout_ms`、`probe_concurrency`、
     `profile_max_age_ms`），零目标/suspect/错误路径也记录；不改变 Operation result
     与 API 字段。tier 轮次空轮/无实际工作只写进程 debug logger，不发布到日志总线；
     scheduler 的 tier job 成功日志同样仅 debug logger，错误/告警保留 warn/info
     总线日志。
   - **自动链**：`Chain.Mode=auto` 的候选路径由 app 层按过滤条件、跳数上限和
     候选上限生成并写入 `chain_candidates`（创建/更新及节点探测 sweep 的自动链
     阶段刷新）。生成时用节点健康延迟作为先验做
     beam search（仅决定候选顺序，不是实测结论）；最终选路只看候选路径的
     端到端探测健康（`chain_candidate_health`：EWMA、真实 p95、失败率、样本数、最近 20 条样本等）；
     选中路径变化时发布 `chain.auto_switched` 事件。
     节点探测 sweep 也会刷新并端到端探测启用的自动链候选；手动 probe 只探测
     当前 active 候选。
     候选集合变化会改变 `EngineHash` 并触发重建；仅候选健康更新不会。
     固定链 `Mode=fixed` 的路径和 tag 保持不变。
4. **Engine 生命周期**（由 B 的 `internal/runtime` 实现）：`atomic.Pointer`
   指向当前快照；每条连接 Acquire/Release；旧代被替换后进入 drain（默认 30s），
   refs==0 且连接清空后 `Cancel()+Box.Close()`；超时强制关闭跟踪连接。构建失败
   保留旧 Engine 并发出 `engine.build_failed`。listener 独立于 Engine 生命周期，
   只在条目端口/启停变化时 `ListenerManager.Sync`。
   当 `EngineRuntime` 实现可选的 `app.RequestReconciler`（`runtime.Manager`
   已实现）时，`EngineService.Reconcile` 把目标 spec 交给其防抖/单飞 worker
   （`RequestReconcile`），由 worker 通过 `Options.OnEvent` 发布事件并在失败时
   按退避自动重试，不再同步走 `Apply`。`engine_drain_timeout_s` 当前只在进程
   启动时读取并传给 runtime，运行期修改保存后于下次启动生效（runtime 无热
   更新 setter）。
5. **健康**：`domain.Health` 状态机 `unknown|healthy|degraded|down`，
   `down_after` 默认 3 次连续失败；`down` 冷却指数退避 30s→1h；被动拨号失败
   只降级为 `degraded`；一轮探测失败率 >80% 且样本 ≥5 时整轮不应用。
   路由只排除 `down`，`unknown`/`stale`/`degraded` 仍可用。自动链候选健康独立
   存储；单次 timeout 只更新本次统计，不会把候选从列表静默删除，候选仍可探测
   恢复。
6. **事件/SSE**：`app.Hub` 实现 `EventBus`，事件通过 Store 分配 seq 后广播；
   单个 `GET /api/v1/stream`，`Last-Event-ID` 在窗口内回放，超窗先发
   `stream.gap`；日志事件无 id 不重放；慢消费者缓冲满即断开。
7. **listener 错误码**：`ListenerManager.Sync` 只返回最小状态；`entry.Manager`
   的详细码（`port_in_use`/`listener_failed`）通过可选的
   `app.ListenerDetailSource`（`cmd/poold` 适配 `DetailOf`）注入，app 在
   `App.ListenerStatuses`、`EntryService.List/Get` 与 `entry.listener_changed`
   事件中附带 `code`/`addr`（OpenAPI 中为可选字段）。

## 路由模式

- `random`：候选按 `node_key` 排序，策略 `rotate`（`RotatePick`，计数取模）/
  `random`（`math/rand/v2`）/`least_conn`（活跃连接最少，平局随机）。
- `sticky`：按 `(entryID, username)` 对候选 `node_key` 做 HRW/rendezvous
  （`domain.StickyPick`），无状态；节点集合变化只迁移原本选中该节点的用户。
- `specify`：`account.target` 显式指向 node 或 chain，不可用时报错不回退。
- `chain`：固定链为 `entry.chain_id` 指定的 1..4 跳、无重复路径；自动链在候选
  路径中按候选健康评分选择（最近成功样本 ≥5 时用真实 p95，否则用 EWMA，加失败/连续失败/stale
  惩罚），并用 `auto_chain_tolerance_ms` 做滞回：当前候选仍可用且新最优没有
  超过容差时保持当前候选，当前候选不可用或优势超过容差才切换。选择状态按
  entry（以及 specify 账号）隔离；无可用候选返回 `chain_unavailable`。
- `chain`（node）：固定落地节点，只在前缀候选间按同一评分/滞回选择；选择状态按链共享
  （runtime key `n:<chainID>`），路由与 `chain.node_switched` 事件共用同一状态/函数。
  落地节点缺失/禁用/非 Usable 返回 `target_unavailable`；无可用前缀返回 `chain_unavailable`。

## 凭据处理

- 仅 Bearer 管理员 token（`POOL_ADMIN_TOKEN` 或 `POOL_ADMIN_TOKEN_FILE`）。
- Account 的列表/详情永不包含 password；只有 `reveal`/`rotate-password`
  返回明文并带 `Cache-Control: no-store`，同时写审计事件（无密码值）。
- Source 的 `headers` 为只写字段，响应只返回 `options.header_names`。
- 事件、SSE、日志、Problem 中永不写入密码/token/header 值；token 不进 URL。

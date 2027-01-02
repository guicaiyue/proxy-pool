# proxy-pool 架构

本文件描述 `master`（原 `rewrite/go` 分支，2026-12-29 已快进合入）的后端结构。历史决策基线见 `docs/REFACTOR.md`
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
    accounts、node_access_landings、node_access_paths、target_health、
    node_profiles、node_reachability、zones、operations、events、logs、account_failover_switches 等。
    新库使用单一基线 `migrations/0001_init.sql`。每落地只存 1 条当前路径与节点级健康（`target_health`），不存持久化名次。
   订阅原文按 sha256 存 `data/blobs/sha256/...`。
2. **Source 刷新**（`app.SourceService.Refresh`）：抓取 → 转换 → 与上一轮
   source 节点做 diff → 节点数骤降（默认 `< prev * 0.6` 或 0）判为 suspect，
   保存 run 等待 `Approve`；否则 `Store.ApplySourceRun` 按 source priority
   （小者胜）合并节点并保护仍被账号节点目标引用的节点（端口只通过过滤条件引用节点，
   自动访问落地不锁定节点，`node_access_landings` 无外键指向 `nodes`）。成功、失败、
   304 都会写 run 并发出 `source.*` 事件。失败保留旧数据。抓取到的原文先写入
   内容寻址 blob（`source.BlobStore` → `<dataDir>/blobs/sha256/<hex>`，先写
   临时文件再 rename），再进入转换/run 事务；同一来源的并发刷新由
   `source.FlightGroup[domain.SourceRun]` 单飞合并（未注入时 app 内有等价单飞）。
3. **快照分离**（`app.CatalogService`）：
   - `PolicySnapshot`：entries/accounts/`node_access_landings`（每个落地附 active `Paths`）/zones + 节点路由属性
     （protocol/country/source_ids/tags/disabled，`Nodes` 为 `NodeRoute` 不含节点直连健康）。revision 由内容规范化哈希
     （去 `GeneratedAt`/`Revision`）得出；落地行**不带**聚合健康，active `Paths` 自带
     `latency_ms/checked_at`（节点健康单独走 `SetHealth`）。
   - `EngineSpec`：启用节点的 outbound + `PolicySnapshot.NodeAccessLandings` 所有 active 路径的 hop outbound
     （落地按 `LandingNodeKey`、路径按 `Tag` 排序后遍历，端口隐式使用）。候选第 0 跳复用节点出站 `n:<h0>`，`i≥1` 跳 tag 为
     `p:<h0>/…/<hi>`（`domain.PathHopTag`），`detour` 指向前一跳 tag；直连 `[L]` 无专属出站。
     同时包含生效 DNS 配置（`DNS`）；每个节点/链式 hop outbound 写入
     `domain_resolver`，解析优先级为节点 `dns_servers` > 第一个非空来源
     `dns_servers` > 全局 `settings.dns_servers` > `local`，DNS 配置参与
     `EngineHash`，变更会触发重建。出口画像由 `geo` 适配器在探测后按唯一
     出口 IP 批量补齐并缓存（TTL 见 `probe_geo_ttl_s`）。
     `domain.EngineHash` 对 builder/sing-box 版本与规范化 outbound 求哈希，
     与 map 键序、outbound 顺序无关；候选 tag 由路径内容决定且按 tag 去重（规格冲突报
     `engine_build_failed`），路径集合与出站规格不变时 hash 不变（hash 对规范化出站按 tag 排序，与顺序无关）。
     runtime `outboundView`/`candidateReady` 以「候选每一跳 tag 在当前代存在」
     统一校验路由、可达性、候选探测、`DialNodeAccess` 和节点详情的候选就绪；
     旧代仅有节点出站时直连候选 `[L]` 因 `n:<L>` 存在而就绪。
   - 映射/策略/健康变化只推送 `EngineRuntime.SetPolicy`/`SetHealth`；节点质量
      层级通过可选的 `QualityIndexSetter`（`SetQuality`）单独发布，都不改变
      `EngineHash`、不重建引擎。落地路径健康推送（`PathHealthSetter`/`PathHealthIndex`/
      `UpdatePathHealth`）已随 `node_access_path_health` 表一起删除，路径延迟只存在
      `node_access_paths.latency_ms/checked_at` 并随策略快照发布。健康、质量两类推送彼此独立：
      质量表读取失败只记限频告警（每 concern 首次即 warn，持续期间每 5 分钟至多一次
      并带 `suppressed` 计数，恢复时记 `runtime state push recovered`），不中断健康推送与
      落地选路评估。只有 `EngineService.Reconcile` 发现 `EngineHash` 变化才调用
      `EngineRuntime.Apply`。
   - 候选视图与选路共用运行时已发布的状态（`RoutingView`：节点路由、健康、质量、
      活动代节点出站与各节点的生效路径 `Effective`）；运行时
      视图读不到才回查存储并标 `view_source=store`。出口画像
     只在「实测出口 IP 或选路用出口国家」变化时通过 `PublishPolicy` 重发策略
     （单节点探测后及时发、批量 sweep 每轮至多一次，发送失败留待下一轮重试），
     不改变 `EngineHash`。
   - **AI 入口可达性**（`ReachabilityService`）是按需只读能力：探测执行层保留本地策略不可用错误
     （`target_unavailable`）——批次中任一次拨号被本地策略拒绝即终止整批、返回 `target_unavailable`，
     保留旧结果与时间戳且不发布完成事件（节点已重新启用也以拨号时的拒绝为准）；真实目标的 HTTP/网络错误
     仍按 per-target 分类。HTTP Transport 的底层拨号直接绑定本次探测的 `pctx`（而非 net/http 用
     `context.WithoutCancel` 派生的拨号上下文），批次取消/超时时在途拨号同步退出并释放并发槽位。经该节点**当前有效路径**
     探测内置目标 `openai/anthropic/gemini/grok/workbuddy`（该落地有可用受管路径时用其选中内容 tag，否则用 `n:` 直连 tag；
     经 runtime 的 `DialNodeAccess` 或等价接口），每节点只留最新一条结果
      （`node_reachability`），不写健康/画像/质量、不参与选路与周期 sweep，
     结果变化不触发策略或引擎变更。
   - **端口节点池与自动换绑**（`FailoverService`）：任意端口（含系统端口）可用
     `filter.required_services` 与 `failover` 策略；自动换绑只作用于指定了节点的账号。
     `RefreshServices` 把 `node_reachability`
     的单项结果发布为 runtime 服务索引（要求记录出口 IP/国家与节点当前一致且样本未过期）；
     候选与账号状态共用同一份落地观测快照。账号的新绑定或替补须满足原始准入门槛
     （`<= max_latency_ms`、国家、服务、质量、可用性），已绑定账号只在延迟 `>= 2 × L`
     或硬条件失败时换绑，延迟/服务证据缺失进入 `waiting_data` 并触发复测，不当作
     0 ms 或强制迁移。`Reconcile` 按端口串行生成本批换绑，提交前校验端口 revision、
     账号 revision/target 与观测代次，单事务通过 `ApplyAccountFailoverSwitches` 更新
     `accounts.target_*` 并追加 `account_failover_switches`，随后发布策略与 dial gate；
     线上一份绑定事实仍是 `accounts.target_*`。`RetestOnce`（scheduler 每 10s 与
     `Reconcile` 同轮触发）按“已绑定优先、潜在池节点随后、前 5 个未知延迟候选”合并去重后
     复测，复用现有探测并发/冷却与 `node_reachability` 过期规则；disable 服务过滤的端口不
     触发额外服务探测。换绑提交后异步唤醒节点访问落地重算，使节点访问路径与保护目标
     跟随新绑定；节点访问的选路本身仍由 `runtime` 按生效路径决定。
   - **落地访问路径与周期检测（node-access）**：每个纳管落地一行 `node_access_landings`
     （PK `landing_node_key`，行存在即纳管，无 `mode`/`enabled`/`managed`/`name`/`id`），**只保留 1 条 active 路径**存
     `node_access_paths`（PK `(landing_node_key, tag)`；部分唯一索引 `idx_node_access_paths_one_active ON (landing_node_key) WHERE active=1`
     保证每落地 1 条；`tag` 即内容标签 `PathTerminalTag`：直连 `n:<L>`、一跳中转 `p:<R>/<L>`、双中转 `p:<R1>/<X>/<L>`，`NodeAccessMaxHops=3`）。
     路径延迟由 `node_access_paths.latency_ms/checked_at` 承载；`node_access_path_health` 整表与 `PathHealthIndex` 已删除，
     没有 4 条候选、`NodeAccessCandidateLimit`、样本窗口/EWMA/P95、样本 `source` 与显式 `stale`。
     `poold` 使用进程内稳定中继池（`app/relay_pool.go`），只接纳有现存来源、配置有效、启用且健康可用的节点：
     按 `target_health.latency_ms` 升序取前 `relay_pool_size` 个（默认 10、上限 16，同延迟按 key；未测延迟不入池）。
     没有留任、坏样本淘汰或收紧准入；`relay_max_latency_ms` 字段保留但**不再**参与池准入。
     新纳管落地立即排队；空池时先跑 `job.seed` 当前路径测量让池成形（同一落地 1 分钟内不重复 seed），
     此后每 `relay_scan_interval_s`（默认 14400s/4h）按各落地当前路径 `checked_at` 到期。
     `app/relay_scan.go` 每个周期批次两阶段（`runRelayBatch`）：Phase 1 所有到期落地先测当前路径；
     测通且未达 `relay_landing_min_latency_ms`（默认 700ms，含等于触发）、未超匹配端口最严 `max_latency_ms` 时只走 keep 轮
     （刷新该路径 `latency_ms/checked_at`；当前路径恰为直连时同步刷新节点 `target_health`，不改路径集合与 `paths_updated_at`）。
     测不通、达阈值或超端口限值时（**不再区分池成员**，池成员同样参与）Phase 2 用临时引擎测直连 + **池内前 3 个非自身中继链**
     （链 = 成员当前路径前缀 `prefix+[L]`，可为双中转 `[R1,X,L]`，拼接超 3 跳退化 `[Q,L]`），
     **只写端到端最快的那 1 条**并推进 `paths_updated_at`；不写入名次，选路按该路径实测延迟。基础设施失败（`At.IsZero()`）
     不写假健康、保留旧路径，触发批次 1 分钟退避。
     节点质量保留 T1/T2/T3 三档，但**不运行分层路径保活**：上述周期测量 + 换链比选是唯一周期路径测量。
     手动测量只复测当前路径（见下），不重新生成路径。并发手动测量经 `node_access_flight.go` 合并、由
     `lockNodeAccessLanding` 串行写库；样本不按时间自动过期。
     单次路径测量经 `SetNodeAccessPathSample`（按 `(landing, tag)` 只写当前 active 路径的 `latency_ms/checked_at`）落库，
     探测失败不删除路径；选路评估由 `EvaluateNodeAccessSelection` 完成，只在真实切换时发 `node.access_path_switched`。
     探测不改变路径集合、内容 tag 与 `EngineHash`；删除落地/`ErrNotFound` 调 `nodeFlights.forget(landing)`，
     catalog 刷新与节点健康探测后调 `forgetAll`。4h 周期由 `RunRelayScans(ctx, factory)` 独立执行，不持落地锁做网络 I/O；
     正式路径集合变化发布新策略，只有出站规格变化才重建引擎。落地不可用返回 `target_unavailable` 不换出口。
     节点 tier 变化发布 `node.tier_changed`。`ProbeNodeAccessForTier` 只是未挂调度的内部函数，
     不再注册 `node_access_tier1`/`node_access_tier2` 周期任务。
   - **异常与转移（节点级健康 + 换链）**：连续 1 次失败只记 `fail_streak/last_error`；**连续 2 次失败**判异常，
     置 `disabled_until = now + ladder[fail_streak-2]`（`settings.node_probe_ladder_s` 默认 `[5,20,60,600,3600]` 秒，最后一档饱和）。
     直连 `[L]` 失败累加**落地节点**的 `fail_streak` 并在第 2 次禁用落地，账号侧按现有 `failover` 规则处理
     （未启用 failover 的端口不换、报 `target_unavailable`）。中转链失败**不累加落地 `fail_streak`**，而按
     `(landing, tag)` 计连续失败：第 2 次禁用链首中继 `Hops[0]`，并为落地 `reselectRelayPath` **不重新测量**地换链——
     从 `nodes.disabled=0` 且 `disabled_until` 未生效、且不在当前链 transit hops 内的节点里按 `target_health.latency_ms`
     升序取最快 1 个，拼 `[R,L]` 或经该中继当前路径前缀拼 `[R1,X,L]`（≤3 跳）；新路径 `latency_ms` 取所选节点
     `latency_ms`、`checked_at=NULL`；无可用中继则退直连。只有 tag 真变化才写库并推进 `paths_updated_at`。
     被禁节点由 `NodeRecovery`（`app/recovery.go`）**每个节点一个 goroutine**（不做全局定时轮询）按 `disabled_until`
     sleep 到点后直连探测阶梯恢复：成功清 `disabled_until/fail_streak` 并 `PushHealth`+`Reconcile`+`Refresh` 后退出，
     失败按新 ladder 推进 `disabled_until` 继续；进程启动时按 DB 的 `disabled_until` 重建 goroutine，
     节点被人工禁用/删除或 `disabled_until` 被清空时收敛退出。
   - **节点自动访问（落地自动路径配置）**：端口先按策略或账号指定选定落地节点 `L`，再自动
     使用该落地的受管路径（`node_access_landings` 行存在即纳管，PK `landing_node_key`、同落地唯一、无 `id/name/enabled/mode/managed`
     与名称字段；路径存 `node_access_paths`，内容 `tag` 标识路径、无 `slot`/`path_key`，每落地至多 1 条 active）。
     `app.NodeAccessService.Reconcile` 只按节点是否启用、配置有效、有现存来源决定是否纳管。常规定时检查每 10s 一轮，新增节点主动唤醒；创建时原子写直连路径，`paths_updated_at=NULL` 表示待比选。禁用、失去来源或配置失效时按落地加锁复核并清理。账号、端口需求和出站预算不决定数据库记录去留。
     周期测量与比选由独立临时引擎分批执行（`RunRelayScans`），网络测量不持协调锁；比选提交与 `Reconcile` 经 `reconcileMu` 串行。`CommitRelayScan` 校验创建时间、revision 及上轮比选时间（CAS），原子写路径、节点健康与比选时间。`pruneRelayPaths` 只按 `validNodes`（存在且未禁用节点配置）把含失效 hop 的路径换回直连 `[L]`（不推进 `paths_updated_at`），不再因中转退池删除路径。
     正式策略发布时才限制发布中继的落地数（`NodeAccessMaxLandings = 4096/(NodeAccessMaxHops-1) = 2048`，每落地最多 2 个专用出站槽）。超额落地只发布直连，保留已存路径，详情显示 `cap_exceeded`（`c.limited` 在策略发布时更新）。仅直连落地不占中继名额。无端口候选时拒绝连接，不凭失败请求登记使用需求。
     新建首轮不等调度槽位。
     路径样本不按年龄自动过期，也没有路径级显式 `stale`；只有节点自身处于 `disabled_until` 窗口时路径才不可用。
     详情收益字段 `gain_ms`/`gain_percent` 恒 `null`（每落地只存当前路径，没有直连基线可比），兼容字段 `stale` 恒 `false`。
     详情预测与真实拨号共用同一只读选择函数（不写选择状态、不发事件、不登记需求）；有变化时只调用一次 `catalog.Refresh`；路径刷新失败不破坏已有落地行。落地与路径持久化复用
      `node_access_landings`/`node_access_paths` 两表与 `app.Store` 的 `NodeAccess*` 方法（`app/ports.go`），
      出站 tag 复用 `n:<h0>`/`p:<h0>/…/<hi>` 内容 tag；runtime 选择状态在 `Manager.nodeSel` 中按落地 key 保存。落地从策略移除时 `SetPolicy` 里的 `pruneNodeAccessSelections` 静默删除其 runtime 选择状态、不发切换事件。
     落地与路径只供端口隐式使用，没有管理 API（`/chains*` 已删）；`/snapshot` 返回轻量 `node_access_landings`（每项 `landing_node_key`/`hops`（无状态预测的选中路径视图）/`paths_updated_at`/`revision`，**不带聚合健康**）与 `counts.node_access_landings`，节点详情
     用 `GET /nodes/{key}/access`（`NodeAccessView`，其中 `managed` 表示该落地是否存在 `node_access_landings` 行）展示自动优化。选路调用
     `SelectNodeAccessCandidate`/`SelectNodeAccessCandidateLookup`：路径可用要求每一跳（含落地）节点存在、`nodes.disabled=0` 且
     `disabled_until` 未生效；当前路径满足端口最严 `max_latency_ms` 时保持，否则按路径 `latency_ms` 升序（未测排后、同延迟按 tag）。
      选中内容 tag 变化发布 `node.access_path_switched`（payload 为 `landing_node_key/old_tag/new_tag/old_hops/new_hops/old_prefix/new_prefix/old_state/new_state/reason`，`reason` 取 `initial`/`latency_order`/`latency_limit`/`current_unavailable`/`recovered`）。
   - **节点健康 sweep 稳态降耗（v3 Phase A）**：`ProbeService.Sweep` 按节点现有
     **scan-only 变更**：周期 `probe.sweep` 已移除；`Sweep`/`ProbeNode` 只保留手动触发。节点直连健康由直连探测写入
     `UpdateNodeHealth`（首轮/周期 keep 中当前路径恰为直连时，以及手动探测）：连续 1 次失败只记 `fail_streak`，
     **连续 2 次失败置 `disabled_until` 并进入阶梯恢复**，成功清 `fail_streak`/`disabled_until`；中继池只按节点
     `target_health.latency_ms` 排序。下列 sweep 细节只适用于手动探测。
     `ProbeService.Sweep` 按节点现有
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
     覆盖既有 profile。节点健康落库后，`Sweep` 与单节点 `ProbeNode` 还会把可比的节点心跳样本记到
     该落地**当前路径恰为直连 `[L]`** 的路径行上（`recordSweepDirectCandidateSamples`，`app/probe_sweep_direct.go`，调用点 `probes.go` 的 `Sweep`/`ProbeNode`）：成功样本须命中
     第 1 个心跳目标（`LatencyTargetIndex==1`）且 `LatencyURL` 等于路径探测目标（全局第一个心跳目标，
     未配置目标时不复用）；失败样本须使用不小于完整超时的预算（`opts.TimeoutMS` 与 `settings.ProbeTimeoutMS`
     未配置时均按 8000ms 计），down/T3 的 2 秒恢复探测短超时失败因此不计入；探测本身报错、
     基础设施失败（`isNodeAccessProbeInfraFailure`）或整轮可疑（`result.Suspect` 提前返回）都不记。
     巡检复用从 `ListAllNodeAccessPaths` 直接筛出**当前路径恰为直连**的落地，按落地 key 逐个加锁，跳过 `checked_at`
      比已有样本更早的结果，经 `SetNodeAccessPathSample` 只写该路径的 `latency_ms/checked_at`（`app/probe_sweep_direct.go`）；
      整批随后 `notifyFailover`/`notifyFailoverRetest`/`wakeNodeAccess` 各一次（整批唤醒次数与落地数无关），
      原有 `PushHealth` 照常执行；不再有路径健康批量推送，也不发 `node.access_measured`（已退役）。
      每次 sweep 通过 `node probe sweep finished` 结构化日志输出
     全路径分段耗时（`setup_ms/probe_ms/geo_ms/apply_ms/health_ms/auto_ms/total_ms`）、
     计数（`total/succeeded/failed/suspect/applied`、`profile_fetched*`、
     `profile_skipped_*` 原因、`recovery_probes/recovery_short_timeout/recovery_full_timeout`）
     与配置快照（`probe_timeout_ms`、`probe_concurrency`、
     `profile_max_age_ms`），零目标/suspect/错误路径也记录；不改变 Operation result
     与 API 字段。tier 轮次空轮/无实际工作只写进程 debug logger，不发布到日志总线；
     scheduler 的 tier job 成功日志同样仅 debug logger，错误/告警保留 warn/info
     总线日志。
4. **Engine 生命周期**（由 B 的 `internal/runtime` 实现）：`atomic.Pointer`
   指向当前快照；每条连接 Acquire/Release；旧代被替换后进入 drain（默认 30s），
   refs==0 且连接清空后 `Cancel()+Box.Close()`；drain 定时器只回收连续无读写满
   超时的空闲连接，仍在传输数据的连接可以跨任意次重建存活到自然结束；只剩在途
   拨号引用时超时后强制关闭。进程 `Close` 仍强制关闭活动代与仍在 drain 的退休代。
   构建失败保留旧 Engine 并发出 `engine.build_failed`。listener 独立于 Engine
   生命周期，只在条目端口/启停变化时 `ListenerManager.Sync`。
   当 `EngineRuntime` 实现可选的 `app.RequestReconciler`（`runtime.Manager`
   已实现）时，`EngineService.Reconcile` 把目标 spec 交给其防抖/单飞 worker
   （`RequestReconcile`），由 worker 通过 `Options.OnEvent` 发布事件并在失败时
   按退避自动重试，不再同步走 `Apply`。`engine_drain_timeout_s` 是旧代空闲连接
   的回收超时（不影响仍在传输的连接）；当前只在进程启动时读取并传给 runtime，
   运行期修改保存后于下次启动生效（runtime 无热更新 setter）。
5. **健康**：只落**节点级**健康——`target_health` 只有 `target_kind='node'` 行（PK `(target_kind,target_id)`），
   列为 `latency_ms/checked_at/fail_streak/last_error/disabled_until/updated_at`；`disabled_until` 是异常禁用
   结束时间（NULL=未禁用），旧的状态列、样本过期标记、样本来源、成功计数与冷却列全部删除。API 的 `health.state`
   （`unknown|healthy|degraded|down`）与 `HealthCounts` 是 `domain.Health.StateAt` 从
   `disabled_until`/`fail_streak`/`latency_ms`/`checked_at` 派生的展示值，不落库（禁用窗口内 `down`，
   `fail_streak>0` 为 `degraded`，有实测为 `healthy`，从未测为 `unknown`）。连续 1 次失败只记录，
   **连续 2 次失败置 `disabled_until`** 并进入阶梯恢复；成功即清 `fail_streak`/`disabled_until`。一轮探测
   失败率 >80% 且样本 ≥5 时整轮不应用（`ProbeRoundSuspect`）。落地路径没有独立健康：每落地只有 1 条
   路径，延迟存 `node_access_paths.latency_ms/checked_at`，单次失败不删除路径。节点被禁期间端口候选、
   选路与账号准入都按 `Health.UsableAt` 直接排除该落地（中转样本不能再放行被禁落地；换链只解决
   「链首中继坏了」，落地自身被禁只能等阶梯恢复或 `failover` 换绑）。节点详情 `health`/延迟是直连基线。
6. **事件/SSE**：`app.Hub` 实现 `EventBus`，事件通过 Store 分配 seq 后广播；
   单个 `GET /api/v1/stream`，`Last-Event-ID` 在窗口内回放，超窗先发
   `stream.gap`；日志事件无 id 不重放；慢消费者缓冲满即断开。
7. **listener 错误码**：`ListenerManager.Sync` 只返回最小状态；`entry.Manager`
   的详细码（`port_in_use`/`listener_failed`）通过可选的
   `app.ListenerDetailSource`（`cmd/poold` 适配 `DetailOf`）注入，app 在
   `App.ListenerStatuses`、`EntryService.List/Get` 与 `entry.listener_changed`
   事件中附带 `code`/`addr`（OpenAPI 中为可选字段）。

## 路由决策

- 匿名连接（不带凭据）或端口没有任何账号：按端口 `strategy` 在过滤后的节点池中选落地：
  `rotate`（`RotatePick`，计数取模）/ `random`（`math/rand/v2`）/ `least_conn`
  （活跃连接最少，平局随机）。候选集用 `SelectEntryCandidates`（要求节点未禁用、不在
  `disabled_until` 窗口内，按生效路径延迟与必需服务证据筛选），选定落地后经
  `resolveNodeAccess` 使用该落地的 managed 路径或直连。
- 带账号但账号没有指定节点：按 `(entryID, username)` 对候选 `node_key` 做 HRW/rendezvous
  （`domain.StickyPick`），无状态；节点集合变化只迁移原本选中该节点的用户。选定落地后同样经
  `resolveNodeAccess`；优化只换中转前缀，不改变哈希映射的落地。
- 带账号且指定了节点：走该节点，经 `resolveNodeAccess` 使用该落地的 managed 路径或直连
  （落地禁用/缺失、或处于 `disabled_until` 窗口且无可用路径 → `target_unavailable`），不可用时不退回
  节点池。开启 `entry.failover` 的端口（含系统端口）在拨号前读取 `AccountGate`
  （`allow|wait|deny`）：提交中的换绑先 `wait`，确认无可用替补的不可用账号 `deny`；
  新连接发现已提交目标不可用或仍被 gate 时，通知 `FailoverService` 同步重算一次，提交后
  最多重新决策一次。未开启 `failover` 时严格固定（无 gate、无自动换绑）。
  端口没有任何账号时客户端提供的凭据被忽略，仍按 strategy 选节点；有账号的端口收到未知/
  停用用户或错误密码由 entry 认证层直接拒绝。
  面板账号编辑只在详情 revision 与点击的列表行一致后初始化表单，离开页面会取消已废弃的
  账户详情读取，后续列表/详情刷新不重建已开始编辑的表单。详情比已完成列表更新时，
  详情读取触发一次账号列表刷新；未修改表单在列表与详情对齐到新 revision 后自动初始化，
  已编辑草稿保留旧 revision 并提示，只有用户明确重载才丢弃草稿。
- **节点自动访问（落地受管路径）**：端口选落地 `L` 后由
  `resolveNodeAccess` 经 `findAccessLanding` 查落地。已纳管时用 `evalNodeAccess` 按当前引擎各跳 tag 就绪情况、
  路径可用性（每跳节点存在、`nodes.disabled=0` 且不在 `disabled_until`）、路径 `latency_ms`、当前选择与端口限值选出路径，拨其内容 tag（直连 `n:<L>`，中转 `p:<R>/<L>` 或 `p:<R1>/<X>/<L>`）。
  `RuntimeDialers` 对路径探测用 `target.Tag` 直接 `DialTag`，`pathProbeOptions` 只取全局第一个心跳目标并跳过画像。
  tag 不存在视为基础设施失败，跳过样本。路径延迟只存在 `node_access_paths.latency_ms/checked_at`，没有路径健康样本、
  `source` 字段或显式 `stale`（均随已删除的路径健康表一起消失）。
  已纳管但无可用路径时拒绝连接。仅在没有落地行、节点可用且 `n:<L>` 就绪时才允许非受管直连，绝不换落地。
  端口无候选时不登记探索需求。近期使用记录只影响正式中继发布优先级。落地恢复、选路和详情收益不按年龄让样本过期
  （样本不按时间自动过期），路径不可用只由节点 `disabled_until` 或失效 hop 造成。每次拨号
  （含检测）先按当前策略确认落地存在且未禁用，旧引擎代仍带 `n:` 标签也不出站；禁用节点
  的检测请求在本地 `target_unavailable` 拒绝（不建 Operation、不发目标请求），旧结果保留可读。
  `RouteDecision`/`DialRoute` 携带 `Managed`/`Hops`；已建立连接保持原路径，连接记录
  反映建立时 route。

## 凭据处理

- 仅 Bearer 管理员 token（`POOL_ADMIN_TOKEN` 或 `POOL_ADMIN_TOKEN_FILE`）。
- Account 的列表/详情永不包含 password；只有 `reveal`/`rotate-password`
  返回明文并带 `Cache-Control: no-store`，同时写审计事件（无密码值）。
- Source 的 `headers` 为只写字段，响应只返回 `options.header_names`。
- 事件、SSE、日志、Problem 中永不写入密码/token/header 值；token 不进 URL。

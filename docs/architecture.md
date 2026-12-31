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
   accounts、node_access_landings、node_access_paths、node_access_path_health、target_health、
   node_profiles、node_reachability、zones、operations、events、logs、account_failover_switches 等。
   迁移只有单一基线 `migrations/0001_init.sql`；v10 库启动时由 `upgradeLegacySchema` 一次性收敛到最终形状，
   旧 `chains`/`chain_candidates`/`chain_candidate_health` 三表与 `entries.mode/chain_id` 等遗留列已删除。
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
     （去 `GeneratedAt`/`Revision`）得出；落地行与 active `Paths` 附带构建时 store 读到的 `Health` 快照（`app/catalog.go:198-256`）。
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
     层级通过可选的 `QualityIndexSetter`（`SetQuality`）单独发布，落地路径健康
     通过可选的 `PathHealthSetter` 推送 `PathHealthIndex`（键为内容 `tag`，并按设置经
     `NodeAccessToleranceSetter` 推送 `node_access_tolerance_ms`，另推 legacy 全局
     `SetCandidateSampleTTL(3 × nodeChainProbeInterval)`），都不改变 `EngineHash`、不重建引擎。健康、质量、
     路径健康三类推送彼此独立：质量表读取失败只记限频告警，不会跳过路径健康、
     容差更新和落地选路评估（每 concern 首次即 warn，持续期间每 5 分钟至多一次
     并带 `suppressed` 计数，恢复时记 `runtime state push recovered`）。
     只有 `EngineService.Reconcile` 发现 `EngineHash` 变化才调用
     `EngineRuntime.Apply`。
   - 候选视图与选路共用运行时已发布的状态（`RoutingView`：节点路由、健康、质量、
     活动代节点出站，以及 2026-12-25 起的 managed 落地可达性覆盖 `Reachable`）；运行时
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
     （`node_reachability`），不写健康/画像/质量/路径健康、不参与选路与周期 sweep，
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
   - **落地访问路径与分层探测（node-access）**：每个纳管落地一行 `node_access_landings`
     （PK `landing_node_key`，行存在即纳管，无 `mode`/`enabled`/`managed`/`name`/`id`），路径存
     `node_access_paths`（PK `(landing_node_key, tag)`，`tag` 即内容标签 `PathTerminalTag`：直连 `n:<L>`、中转 `p:<R>/<L>`）。
     路径固定为直连 `[L]` 加全局中转排序（`rankNodeChainRelays`）跳过落地自身后前 3 个 `[relay, L]`
     （`domain.NodeAccessCandidateLimit=4`、`domain.NodeAccessMaxHops=2`，`domain/node_access_landing.go:9-16`、`app/node_access_relays.go:46-74`）。
     节点质量/层级（T1/T2/T3）由节点探测后评估，语义探测周期 T1 60s / T2 300s / T3 900s（tick 10s/10s/900s）；
     `domain.NodeAccessSchedulingTier` 使落地 T3 与非法 tier 一律按 T2 调度（`domain/node_access_schedule.go:10-34,61-88`）。
     app 按落地 `landing_node_key` 的 FNV-1a 槽位（哈希输入 `"node-access-probe-slot:" + landing`，槽数 `interval/tick`，
     `domain/node_access_schedule.go:90-117`）分桶；到期判定 `domain.NodeAccessProbeDue`（`:157-171`）结合内存
     coordinator `nodeFlights.due`（`app/node_access_flight.go:94-107`）：未测落地（`l.Health.CheckedAt == nil`）首轮 `forceDue`
     不受槽位/到期限制（`app/node_access_probe.go:271-275,508-509`）；已测落地进入 `lastProbeStart` 之后的新周期（槽位边界已过）
     且距 `lastProbeStart` ≥ `interval/2` 即到期（漏拍下一 tick 补测）；无内存锚点时以持久化落地聚合健康 `target_health('landing').checked_at`
     为回退。每 tick 先收集 due 落地，空轮只读落地列表与 tier（`loadNodeChainProbeLight`，`node_access_probe.go:104-120,246`），
     有 due 才补读完整快照；按 `snap.refs`（`node_access_landings` 非空落地行即被引用，`node_access_probe.go:1012-1019,321-327`）与
     `nodeChainLandingProbeable`（落地存在且未禁用，不看直连健康，`:207-216`）过滤后再应用每 tick 32 落地上限
     （`nodeChainMaxDuePerTick=32`），超限时按落地聚合 `Health.CheckedAt` 最老（缺失优先）再按 `LandingNodeKey` 字典序排序
     （`nodeChainProbeOldestFirst`，`:17,221-234,348-353`）。同落地 single-flight 以 `landing` 为键（`app/node_access_flight.go:73-76`）：
     并发手动 probe 合并为一次真实探测、5s 内复用最近结果（日志 message 为 `node access path probe reused`，键 `landing_node_key` string、
     `source=window|inflight`，不改变 Operation result 契约，`node_access_probe.go:521-547`），tier 遇 in-flight 直接跳过；
     leader 拿包级共享 per-landing 锁 `lockNodeAccessLanding`（`app/node_access_locks.go:11-29`）后重读落地行、落地 config 与节点健康
     （`executeNodeAccessFlight`，`node_access_probe.go:572-633`），等待者不持锁、不写库/不发事件。每轮每落地路径探测预算为 2
     （`nodeChainMaxProbeCandidates=2`）：槽 1 为当前选中内容 tag（runtime 只读接口 `CurrentNodeAccessPath(landing)`，无实现时回退评分最佳，
     degraded 也测），槽 2 排除槽 1 后优先未测或 `now-checkedAt >= staleAfter` 的最老路径、否则最佳挑战者，探索/挑战者同分按
     「直连优先 → `Tag` 字典序」（`node_access_probe_select.go:100-148`）。失败路径按
     `cooldown = min(interval*2^min(failures,3), 30m, staleAfter/2)` 退避（`domain/node_access_schedule.go:177-202`），cooldown 跳过不写样本且保留 `Stale`，
     预算跳过仍标 `Stale`（`node_access_probe.go:870-876`）；全部可选路径 cooldown 时本轮 0 探测、`zeroProbeCooldown=true`、`advanced=false`
     不推进调度起点，下一到期取最早 cooldown 到期与 interval 的较小值（`:775-783,581-592`）。分层探测（`mode=nodeChainProbeTier`）里，
     直连路径 `[L]` 样本够新（有记录、`CheckedAt != nil` 且 `now - CheckedAt < staleAfter`，不看 `Source`）先从 `selectUsable` 移除
     （`node_access_probe.go:746-763`），2 个探测名额留给中转路径，计入 `candidatesReusedSweep` 并在 message 为
     `node chain tier probe round finished` 的日志里以 `*_landings` 系列键与 `reused_sweep_candidates`/`refreshed_landings` 输出（`:279-304`）；
     直连样本过期/缺失照常参与。只剩直连可用且样本够新时本轮 0 次拨号、按既有样本汇总落地健康不判 down。手动探测
     （`ProbeNodeAccessLanding` 与 `POST /nodes/{key}/access/measure` → `MeasureNow`）走 `nodeChainProbeManual` 不移除直连（`:460-477`）。
     路径健康按 `(landing_node_key, tag)` 经 `SetNodeAccessPathHealthBatch` 单事务 upsert（只写 active 且 tag 匹配 hops 的路径，
     `adapters/store/node_access_paths.go:440-479,481-501`），落地聚合健康经 `SetNodeAccessLandingHealth` 写 `target_health('landing')`
     并增量推送 `PushNodeAccessPathHealth`（一次 `UpdatePathHealth` + 单落地选择评估 + 发 `node.access_measured`（data 仅
     `node_key`/`measured_at`）+ 异步 failover/retest/Wake，`app/catalog.go:843-875`）。探测不改变路径集合、内容 tag 与 `EngineHash`；
     删除落地/`ErrNotFound` 调 `nodeFlights.forget(landing)`（连调度锚点一并清，`node_access_flight.go:209-225`），catalog 刷新与
     节点健康探测后调 `forgetAll`（只清复用结果，保留 1h 内空闲落地的 `lastStart` 调度锚点，`node_access_flight.go:237-253`、
     `app/catalog.go:396`、`app/probes.go:515,941`）。慢刷新间隔 `max(10×nodeChainProbeInterval, 600s)`（`nodeChainProbeInterval` 取
     `node_access_probe_interval_s`，0 回退 `probe_interval_s`，再 0 回退 300s，`node_access_probe.go:24-54`），在派发探测前对同调度层
     过期落地（按 `paths_updated_at`）整批刷新：循环外只排一次 `rankNodeChainRelays`，逐落地持 `lockNodeAccessLanding` 调
     `ReplaceNodeAccessPaths`，有活跃 tag 集合变化只调一次 `Catalog.Refresh`（`node_access_probe.go:400-456`）。落地不可用返回
     `target_unavailable` 不换出口。选中内容 tag 变化发布 `node.access_path_switched`，节点 tier 变化发布 `node.tier_changed`。
     scheduler 绑定方法与 job 名保留 `BindNodeChainTierProber`/`ProbeNodeChainsForTier`/`node_chain_tier1|2|3`
     （`adapters/scheduler/scheduler.go:75-76,199,345-347`），scheduler 两条自身日志文案为 `node-access tier probe failed`（总线 warn）与
     `scheduler: node-access tier probe finished`（进程 debug，`scheduler.go:760-768`）。
   - **节点自动访问（落地自动路径配置）**：端口先按策略或账号指定选定落地节点 `L`，再自动
     使用该落地的受管路径（`node_access_landings` 行存在即纳管，PK `landing_node_key`、同落地唯一、无 `id/name/enabled/mode/managed`
     与名称字段；路径存 `node_access_paths`，内容 `tag` 标识路径、无 `slot`/`path_key`）。需求来源为启用端口上
     启用账号的 node target 与端口实际用过的落地（runtime `LandingDemand`，最多 128 个、TTL 15min）；端口冷启动完全
     无候选时还会为“符合过滤规则、仅因直探 down 被排除”的落地登记有界探索需求（每次决策最多 1 个、多候选轮转，禁用/过滤掉的不登记；首次连接仍拒绝，新成功样本出现后才可拨号）；
     `app.NodeAccessService.Reconcile` 由 scheduler job `node_access.reconcile` 定期唤醒（10s，`node_access.go:28-30`），经 `MaybeReconcile`（10s 节流）与 `reconcileMu` 单飞驱动，创建/删除/刷新落地行与路径（路径与 `paths_updated_at` 同事务提交）。
     调度采用每轮从只读快照生成唯一目标集合、按差集执行：`buildNodeAccessSnapshot` 收集配置、路由视图、现有落地行、预算与历史，`nodeAccessAssess`/`planNodeAccessAllocation` 纯规划给出每落地唯一目标、受益端口和等待原因，`Reconcile` 只执行与发布。路径与服务证据按 `(entry, 落地)` 独立判断，开了 `failover` 的端口用 `domain.Admits`，其余用 `domain.SelectEntryCandidates`；候选落地使用单一稳定排序（未看过 → 非待验证 → 最久未尝试），空池按稳定 entryID 轮转并在**实际获配**后推进游标，同一落地共享给多个端口时只记一个主提名者和一份获配，受益端口不推游标；每端口只有一个“本轮需要探索”集合，由 `nodeAccessPairNeedsExploration` 同时供空池提名和覆盖轮次完成判定使用：仅 `ExplorePath` 算未完成，显式服务 FAIL（`Blocked`）、只等服务补测（`RetestService`）和已准入（`Ready`）不占覆盖名额；只有实际获配/已存在落地行才记为已看，获配失败不虚记。失败证据过期或恢复后该配对自动重新进入集合；按端口维护的覆盖轮次在集合内全部看过后重置，配对历史按当前端口/过滤规则签名及当前有效配对裁剪，同一 entry ID 改配清空旧尝试。空池端口完成第一圈覆盖后，重复提名让位于全局从未尝试的后台落地：先由通用轮转覆盖未测节点，容量仍有剩余时再恢复有限重试，不通过固定节点解决。待复测保护按 `(entry, 落地)` 合并：任一对仍在窗口内即保护落地，全部过期后才允许作为 donor；窗口从首次进入时的服务记录版本起算、约 60s 上限，重复 Challenge 不续期；同落地并发手动测量按落地引用计数保护在途。删除提交前对可回收主落地行用一次当前有效读取（路由、质量 tier、有效/直连路径、服务索引）重建该落地的完整复核视图，并在读到最新观测后取判定时间：刚发布的 PASS/质量提升/国家变更都按当前事实重新准入；持久化质量表缺行时预览回退同一当前质量视图。未知路由、质量状态不可用或证据无法对齐时取消本次删除并唤醒下一轮；真实未来时间戳仍按“非新鲜证据”处理，不会一律拒绝回收。结构失效仍按清理处理；有保护或复核失败则取消本次删除并留待下一轮；删除/创建冲突时重读，删除失败不超额创建。最终回读失败时以本轮已确认创建/接管及剩余行作为回退并返回错误；读恢复后的下一轮收敛（`node_access_discovery.go:739-1075`、`node_access_scheduler.go:395,443,594`）。
     落地 T3 时路径一律经 `domain.NodeAccessSchedulingTier` 按 T2 调度、新建首轮（落地 `Health.CheckedAt == nil`）不受槽位/到期限制；
     同时维护的落地行数上限默认等于出站预算可容纳的落地数 `NodeAccessMaxLandings = NodeAccessOutboundBudget/(domain.NodeAccessCandidateLimit×(domain.NodeAccessMaxHops-1)) = 4096/4 = 1024`（每落地至多一行 `node_access_landings`；`app.Deps.NodeAccessMaxLandings` 仅供测试下调；落地数超过上限时仍按上面的规则截断与轮转）、
     候选 outbound 总预留受 `NodeAccessOutboundBudget=4096` 限制（每落地由 `domain.NodeAccessOutboundCost()` 恒按 `NodeAccessCandidateLimit×(NodeAccessMaxHops-1)=4` 预留，`app/node_access_budget.go:9-34`、`domain/node_access_landing.go:61-65`；输入/存储的落地 `hops` 只是只读选中视图，短 hops 不少计）；
     `Reconcile` 在预算门禁 `nodeAccessBudgetGate` 与 `reconcileMu` 下执行（`node_access_discovery.go:748-751`），创建经 `CreateNodeAccessLandingWithPaths`（单事务写落地行、初始 active 路径与 `paths_updated_at`，PK 冲突返回 `domain.ErrConflict`），路径刷新经
     `ReplaceNodeAccessPaths`（单事务校验 `expectRevision` 后 upsert 传入路径并差集软删缺失的 active 路径为 `active=0`，写 `paths_updated_at`；只校验 revision 而**不自增** `revision`，过期快照返回 `*domain.PreconditionError` 不覆盖已提交结果，`adapters/store/node_access_paths.go:98-164,166-250`）；路径软删不删 `node_access_path_health` 行，重加同一 `tag` 直接复用旧健康样本；删除落地经 `DeleteNodeAccessLanding` 校验 `expectRevision` 后删 `target_health('landing')` 行并级联删 `node_access_paths`/`node_access_path_health`（`node_access_paths.go:252-274`）。
     `result.Managed` 按 Reconcile 后实际存在的落地行数统计（`result.Created/Removed/Capped/OverBudget/Failed` 均列 landing node key，`node_access.go:139-151`、`node_access_discovery.go:1028-1052`）；删除阶段后按剩余实际落地行重算 cap/预算（删除失败不超额创建，`node_access_discovery.go:900-953`）；分配同分与驱逐/容量截断按落地 key 字典序（`alloc.Delete` 也按 `LandingNodeKey` 排序，`node_access_scheduler.go:697-707,1087-1106,1126-1136`）；超限或预算耗尽保持直连并给出可观察状态（`reason_code=cap_exceeded`/`budget_exhausted`）；
     样本有效期按实际分层调度推导（`domain.NodeAccessCandidateSampleTTL`：T1 180s、T2 900s、落地 T3 按 T2 900s，`domain/node_access_schedule.go:73-75`；`CandidateSampleFresh`/`CandidateSampleLatency`）：过期、显式 stale 与失败后旧 EWMA
     不能恢复 down 落地、不算已测，且任一侧失效时详情收益 `gain_ms/gain_percent` 双 null
     并给出不可比原因；详情预测与真实拨号共用同一只读选择函数（不写选择状态、不发事件、不登记需求）；有变化时只调用一次 `catalog.Refresh`；路径刷新失败不破坏已有落地行。落地与路径持久化复用
     `node_access_landings`/`node_access_paths`/`node_access_path_health` 三表与 `app.Store` 的 11 个 `NodeAccess*` 方法（`app/ports.go:114-137`），
     出站 tag 复用 `n:<h0>`/`p:<h0>/…/<hi>` 内容 tag；runtime 选择状态在 `Manager.nodeSel` 中按落地 key 存 `tag`（`runtime/manager.go:52`、`runtime/node_access_selection.go:25-39`），共用驻留 120s（`NodeAccessDwell`）/切换冷却 60s（`NodeAccessSwitchCooldown`）与容差机制。落地从策略移除时 `SetPolicy` 里的 `pruneNodeAccessSelections` 静默删除其 runtime 选择状态、不发切换事件（`runtime/manager.go:139`、`runtime/node_access_selection.go:48-66`）。
     落地与路径只供端口隐式使用，没有管理 API（`/chains*` 已删）；`/snapshot` 返回轻量 `node_access_landings`（每项 `landing_node_key`/`hops`（无状态预测的选中路径视图，`catalog.go:301-326`）/`paths_updated_at`/`revision`/`health`）与 `counts.node_access_landings`，节点详情
     用 `GET /nodes/{key}/access`（`NodeAccessView`，其中 `managed` 表示该落地是否存在 `node_access_landings` 行，`node_access.go:708-716`）展示自动优化。选路调用
     `SelectNodeAccessCandidate`/`SelectNodeAccessCandidateLookup`：落地只要求存在且未禁用，中转 hop 仍要求节点 health usable，
     落地 health down 时须有独立有效端到端样本才可参与；候选同分按 `Tag` 字典序（`domain/node_access_path.go:469`）；选中内容 tag 变化发布
     `node.access_path_switched`（payload 为 `landing_node_key/old_tag/new_tag/old_hops/new_hops/old_prefix/new_prefix/old_state/new_state/reason/tolerance_ms`，
     `app/node_access_selection.go:99-113`；DB 历史 `chain.node_switched` 行不改写）。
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
     覆盖既有 profile。节点健康落库后，`Sweep` 与单节点 `ProbeNode` 还会把可比的节点心跳样本记到
     该落地 active 直连路径 `[L]` 上（`recordSweepDirectCandidateSamples`，`app/probe_sweep_direct.go:57-185`；调用点 `probes.go:512,937`）：成功样本须命中
     第 1 个心跳目标（`LatencyTargetIndex==1`）且 `LatencyURL` 等于路径探测目标（全局第一个心跳目标，
     未配置目标时不复用）；失败样本须使用不小于完整超时的预算（`opts.TimeoutMS` 与 `settings.ProbeTimeoutMS`
     未配置时均按 8000ms 计），down/T3 的 2 秒恢复探测短超时失败因此不计入；探测本身报错、
     基础设施失败（`isNodeChainProbeInfraFailure`）或整轮可疑（`result.Suspect` 提前返回）都不记。
     落地列表 `ListNodeAccessLandings` 与全量活跃路径 `ListAllNodeAccessPaths` 每次调用各只读一次，待写直连按 `landing` 字典序排序后
     逐个持 `lockNodeAccessLanding(landing)`、锁内重读路径健康，复用 `applyNodeAccessCandidateSample` 折算并经 `SetNodeAccessPathHealthBatch` 落库，
     健康 `Source` 记为 `"sweep"`（路径自测写 `"active"`，`node_access_candidates.go:134-204`）；写完后经
     `CatalogService.PushNodeAccessPathHealthBatch` 去重排序后一次 `ListAllNodeAccessPaths`、一次 `UpdatePathHealth`
     （不支持增量更新时回退一次全量状态推送）、逐落地评估发 `node.access_path_switched`（若有真实切换）与逐落地 `node.access_measured` 事件（data 仅 `node_key`/`measured_at`），且
     `notifyFailover`/`notifyFailoverRetest`/`wakeNodeAccess` 各一次（整批唤醒次数与落地数无关，`catalog.go:882-935`），
     随后原有的 `PushHealth` 照常执行。每次 sweep 通过 `node probe sweep finished` 结构化日志输出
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
5. **健康**：`domain.Health` 状态机 `unknown|healthy|degraded|down`，
   `down_after` 默认 3 次连续失败；`down` 冷却指数退避 30s→1h；被动拨号失败
   只降级为 `degraded`；一轮探测失败率 >80% 且样本 ≥5 时整轮不应用。
   路由只排除 `down`，`unknown`/`stale`/`degraded` 仍可用。落地路径健康独立
   存储于 `node_access_path_health`（PK `(landing_node_key, tag)`）；单次 timeout 只更新本次统计，不会把路径从列表静默删除，路径仍可探测
   恢复。节点健康（直连探测/被动拨号）与落地路径健康分离，
   路径探测只写 `node_access_path_health` 与落地聚合 `target_health('landing')`、不回写节点 `target_health('node')` 健康；端口选路与候选视图在
   落地有独立有效端到端路径样本时允许 health down 的落地通过健康门禁（`reachable`
   覆盖，仅作用于健康轴，不绕过延迟/质量/IP 版本等过滤，不替换落地）。节点详情
   `health`/延迟仍是直连基线。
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
  （活跃连接最少，平局随机）。候选集用 `SelectEntryCandidates`（按生效路径延迟、`reachable`
  覆盖与必需服务证据筛选），选定落地后经 `resolveNodeAccess` 使用该落地的 managed 路径或直连。
- 带账号但账号没有指定节点：按 `(entryID, username)` 对候选 `node_key` 做 HRW/rendezvous
  （`domain.StickyPick`），无状态；节点集合变化只迁移原本选中该节点的用户。选定落地后同样经
  `resolveNodeAccess`；优化只换中转前缀，不改变哈希映射的落地。
- 带账号且指定了节点：走该节点，经 `resolveNodeAccess` 使用该落地的 managed 路径或直连
  （落地禁用/缺失或 health down 且无可用端到端路径 → `target_unavailable`），不可用时不退回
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
  `resolveNodeAccess` 解析（`runtime/node_access.go:324-344`）：经 `managedChainForLanding` 在
  `Policy.NodeAccessLandings` 按 `LandingNodeKey == L` 找落地行（PK 唯一；索引命中 `policy_index.go:96-112`）；有则用 `evalNodeAccess`（复用
  `SelectNodeAccessCandidateLookup`、runtime `nodeSel[L]` 里按 `tag` 记的选中状态（`current.Tag`/`Since`）、当前引擎代各跳 tag 均存在的
  校验 `outboundView.candidateReadyWithTags` 与额外 60s 切换冷却下限，`runtime/node_access.go:118-212`）选出路径并拨其内容 tag
  `chosen.Tag`（直连 `n:<L>`、中转 `p:<R>/<L>`，`RouteDecision{Tag: chosen.Tag, Node: L, Managed: true, Hops: chosen.Hops}`）；路径探测由
  `RuntimeDialers` 对 `ProbeTargetNodeAccessPath` 用 `target.Tag` 直接 `DialTag`（`adapters/probe/dialers.go:84-98`；`chainCandidateProbeOptions`
  只取全局第一个心跳目标并跳过画像），tag 不存在报
  `outbound not available` 并按基础设施失败跳过样本（`node_access_probe.go:818-824`）；路径健康 `source` 区分自测
  （`active`）与巡检心跳样本复用（`sweep`）。无落地行或无可用选中路径时，仅当
  落地未禁用、节点 health usable 且 `n:<L>` tag 存在才回退直连（`RouteDecision{Tag: "n:"+L, Node: L, Managed: false, Hops: [L]}`，
  无 `ChainID`/`PathKey` 字段，`runtime/types.go:180-193`）；否则 `resolveNodeAccess` 返回
  `target_unavailable`（包装 `ErrTargetUnavailable`；`no_available_node` 只由上游候选池为空/策略选择无结果产生，`runtime/manager.go:1284-1285,1301-1302`），
  绝不换落地、不回退到其它节点。`recordOrdinaryLandingDemand` 在 `d.Managed` 且该落地不在当前策略 `NodeAccessLandings` 里时不记需求（`runtime/node_access.go:586-596`）。端口完全无候选时先拒绝连接，但
  为过滤匹配且仅因直探失败被排除的落地登记有界探索需求，供 Reconcile 建落地路径后
  由探测恢复。落地恢复/选路/驻留/详情收益共用按实际调度层推导的近期成功样本有效期
  （`NodeAccessCandidateSampleTTL`），过期、显式 stale 与失败样本不能作为证据。每次拨号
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

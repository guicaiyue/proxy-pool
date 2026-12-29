# 节点链路优化（固定落地节点）最终开发方案

> 已被 [entry-mode-removal.md](entry-mode-removal.md) 取代（用户链路部分）：显式 `node` 链与 `/chains*` 接口已删除，只保留系统维护的 managed node 链；本文为历史记录。

状态：定稿（2026-12-19）。范围：`~/Projects/proxy-pool`，分支 `rewrite/go`；本文件只定方案，不改业务代码。接口唯一源为 `backend/api/openapi.yaml`；代码引用行号基于编写时工作树，实现时以文件现状为准。

> **2026-12-25 修订（节点自动访问优化 / node access）**：本文 v1 中「仅显式 `entry.mode=chain` 与 `specify` 账号的 chain target 使用 node 链；`random/sticky/specify` 的 node target 不透明替换」的限制已被 `~/.codex/plans/proxy-pool-90fdec0/node-access-plan.md` / `node-access-design.md` 取代。现状：普通端口（`random` / `sticky` / `specify` 的 node target）按原策略选定落地节点 `L` 后，自动使用程序为该落地按需维护的**受管 node 链（managed chain）**；用户无需创建或选择链路。显式 `fixed` / `auto` / `node` 链、`entry.mode=chain` 与 `specify` 账号 chain target 的语义保持不变。本文 §0 非目标、§1 决议、§1.5、§2 节点详情、§3 数据模型/API、§4 运行时/探测、§5 entry/健康、§6 迁移、§8 验收与 §10 已同步；已随 `v2026.12.26`（commit `73a6795`）提交、打 tag 并上线。

## 0. 背景、用户目标与术语

现状：`fixed` 链是显式 1..4 跳；`auto` 链由服务端生成候选路径，按节点先验排序后以端到端候选探测选路（`docs/plans/chain-optimizer.md`）。`auto` 不固定最后一跳，当前候选变化时落地节点/出口 IP 可能变化（`chain-optimizer.md` §0、§8）。用户要求：

- **保留**现有“整路径最快”的 `auto` 链语义与能力；以后要“专门放最快代理的端口”时直接使用 `auto` 链（现有 `entry.mode=chain` 已支持，不新增入口模式）。
- 新增**节点链路优化**：落地节点固定，优化只作用于到达该节点的中转前缀；节点是核心出口身份，任何优化、探测、健康变化、重启或并发操作都不得静默改变落地节点。

| 术语 | 内部/API | 页面文案 | 说明 |
| --- | --- | --- | --- |
| 固定链 | `mode=fixed` + 显式 `hops` | 固定路径 | 最后一跳固定 |
| 整路径自动 | `mode=auto` | 整路径自动（末跳可变） | 候选可更换末跳/出口 |
| 节点链路优化 | `mode=node` + `landing_node_key` | 节点链路优化（落地节点固定） | 下面简称 node 链 |
| 落地节点 | `landing_node_key` | 落地节点 | 完整路径最后一跳，恒为唯一出口节点 |
| 中转前缀 | 候选 `hops` 去掉末项 | 中转前缀 | 可为空（直连落地） |
| 候选路径 | `chain_candidates` 行 | 候选路径 | `H = P ++ [landing]` |

硬不变量：候选 `H=P++[L]`，`1≤|H|≤4`、节点不重复、末跳恒等于 `L`、`L∉P`；`filter`（`countries/protocols/source_ids/tags`）只筛中转，不筛也不替换落地；`min_hops..max_hops` 指**含落地的总跳数**（`min_hops=1` 时 `P=[]` 是合法直连候选）；落地不可用时明确不可用，不换出口、不回落 `auto` 或直连其它节点；节点健康是节点直连可用性的权威基线，路径健康只在同一落地内比较。**2026-12-25 修订**：managed 链允许以独立有效端到端样本恢复直连 `down` 的落地可达性（`reachable` 覆盖，仅作用于健康门禁，不替换落地、不绕过其它过滤轴）；节点健康仍由直连探测/被动拨号维护，路径探测不回写。

**非目标（v1）**：不改变 `fixed/auto` 的 API/tag/探测/选路语义；不新增 `entry` 模式；不做 shadow/ephemeral 探测引擎、负载评分、jitter 进分、探索位、每节点唯一优化器、多链同落地合并、按地区探测 profile、`node_chain_*` 新设置键。**2026-12-25 修订**：原「不让 `random/sticky/specify` 的 node target 透明替换成 node 链」不再是非目标——普通端口按落地节点自动使用 managed node 链（按需、有界，复用同一套候选/探测/健康/选择），显式链语义不变；详见文首修订说明、§1 决议 #14 与 §5。

## 1. 已决议（解决两份互审分歧）

| # | 议题 | 最终决议 |
| --- | --- | --- |
| 1 | 命名 | `mode=node`；落地字段用 `landing_node_key`（与现有 `node_key` 命名一致：`accounts.target.node_key`、`node-status`、OpenAPI 均用 `node_key`），不用 `landing_node`/`exit_node_key`。UI 统一称“落地节点固定”，禁止说“出口固定”：节点自身的出口 IP 仍可能变化，出口 IP 以节点画像与探测时间为准。 |
| 2 | 选择状态 | node 链选择状态**按链共享**（runtime key `n:<chainID>`）；`auto` 仍保持入口/账号隔离（`e:<entry>:<chain>`、`s:<entry>:<user>:<chain>`，`runtime/manager.go:913-921`）。状态只在 runtime 内存，重启后按现状重算；删除/禁用链、entry/account、修改引用时清理。 |
| 3 | 事件 | **新增** `chain.node_switched`，不改 `chain.auto_switched` 的字段与语义，避免按 auto 过滤的消费者误读。payload：`chain_id`、`landing_node_key`、`old_hops/new_hops`（完整路径）、`old_prefix/new_prefix`、`old_path_key/new_path_key`、`old_slot/new_slot`、`old_state/new_state`、`reason`（`initial|faster|current_unavailable|recovered`）、`tolerance_ms`。只有真实选中状态变化（含变为不可用/恢复）才发。一致性：选择状态归 runtime，domain 提供唯一纯函数，app 在推送 policy/health/pathHealth 后经可选接口让 runtime 重算并返回 transition，再发事件；路由决策用同一函数与同一状态，杜绝 `currentPathKey=""` 式的事件/实际分离（现有 `probe_auto_chain.go:223-238` 的问题不在本方案修 auto）。 |
| 4 | 数据/tag/path_key | 复用 `chain_candidates`、`chain_candidate_health` 与 `ac:<chainID>:<slot>:<hop>` tag（chainID 隔离，一条链只有一种 mode），不新建表/前缀。**2026-12-25 复审补**：slot 可在旧引擎代仍存活时被新策略复用给另一条路径，因此 `EngineSpec.CandidatePaths` 记录每个候选/固定链 tag 在该代实际承载的 path 身份（候选 PathKey 或固定链 hop 序列），并参与 `EngineHash`；路由、可达性、候选探测（`DialChainCandidate`）和节点详情统一经 path 身份校验，待重建期间只用已验证且允许的路径，无路明确不可用（回退同落地直连或报错），不再只靠 tag 存在。node 链 `path_key = SHA256("nodev1\0" + chainID + "\0" + landing + "\0" + 各 hop + NUL)`，避免 `PathHealthIndex` 扁平合并时跨链串健康（`app/catalog.go:327-355`）；`auto` 旧 path_key 不变以保留历史健康。`path_key` 对前端不透明。 |
| 5 | slot 与变更判定 | `slot` 按 `path_key` 保留：刷新时已有路径保留原 slot，新路径取最小空槽，删除候选不压缩其余 slot；候选集合变化判定只比较 `active path_key` 集合（及 hopping 末跳校验），**先验重排不触发重建**。现有 `sameAutoChainCandidates` 比较 slot+path_key+hops 且生成器按先验重排分配 slot（`app/auto_chain.go:155-165,277-291`）是 auto 的既有行为，node 分支必须绕开它。 |
| 6 | 刷新时机 | 与每轮探测解耦（现有 `probeAutoChains` 每轮先 `replaceAutoChainCandidates`，`probe_auto_chain.go:19-42`）。node 候选刷新触发：链创建/更新、节点目录变化（增删/配置/key/disabled/tags/country/source/filter 相关属性）去抖后、手动刷新、以及低频慢刷新（每 `max(10×探测间隔, 600s)`，默认节点 sweep 300s 时为 50min）；**探测轮内绝不重生成**。候选刷新时间通过只读 `Chain.candidates_updated_at` 暴露。**2026-12-24 修订**：`candidates_updated_at` 表示最后一次成功刷新时间；每次成功的 node 候选刷新都与候选行同事务写入调用方时钟（集合未变、空集合也写），`changed` 只表示活跃 `path_key` 集合变化并只控制缓存失效/策略发布/统计；auto、模式清空、普通探测与失败不推进时间。原「集合不变不打戳」约定废止，慢刷新以该时间判断 `max(10×探测间隔, 600s)`。**2026-12-25 追加**：managed 链的创建/删除/候选刷新由 `app.NodeAccessService.Reconcile` 驱动（需求变化、scheduler 专用 job `node_access.reconcile`（10s 节流/单飞）、手动运维），与显式链共用同一候选事务与刷新时间语义；有变化时只调用一次 `catalog.Refresh`。 |
| 7 | BuildSpec 范围 | 显式 node 链（`managed=0`）仅构建**启用且被引用**的（被 `entry.mode=chain` 的 `chain_id` 或被 `specify` 账号的 chain target 引用，引用收集见 `runtime/spec.go:95-112`）；未被引用的显式链只保留候选（先验排序、未实测），不建 outbound、不自动探测，被引用后再建。**2026-12-25 追加**：managed node 链（`managed=1`）由普通端口隐式使用，`runtime/spec.go` 的 `refs` 与 `app/node_chain_probe.go` 的 `nodeChainReferences` 都额外包含所有启用 managed 链，构建/探测/预算按一致的需求来源统计（见 §5）。`auto` 仍按现状为所有启用 auto 链预构建（`spec.go:111-149`），不改。 |
| 8 | 预算 | node 链 `candidate_limit` 收紧为 **2..16**（OpenAPI 仍标 2..32 以兼容 auto，服务端按 mode 校验）；节点池仍为 16、beam `max(2K,8)`（`app/auto_chain.go:16-20,104-114`）；所有启用且（被引用 **或 managed**）node 链的候选 outbound 预留总数 `Σ(candidate_limit×max_hops) ≤ NodeChainOutboundBudget`（按最坏生成规模统一预留，见第二次复核），超限在创建/更新时以 `409 conflict` 明确拒绝（不静默截断），UI 展示已用/上限。**2026-12-19 压测校准：两个真实订阅合计 292 个唯一节点，原 512 预算连每节点 K=2/h=1 都放不下（584>512），因此默认常量暂放宽到 4096；最终值待更多压测后再定。**2026-12-25 复审修复**：所有会新增有效显式引用的写入（entry/account create/update、chain create/update 与 Reconcile）纳入同一串行预算门禁（App 共享 `nodeChainBudgetGate`），在检查通过前不提交，重复引用只计一次。**2026-12-25 第二次复核修正**：预算常量恢复为有压测依据的 `4096`（撤回上轮为让旧验收 65 条链全部引用而做的 8192 调整；旧验收已改为边界内成功、首笔超限写入返回预算冲突且不提交、库中引用数不变、受管链不被挤掉、重复引用同一链只计一次）；同时所有 node 链统一按 `candidate_limit × max_hops` 预留（`domain.NodeChainOutboundCost`），输入/存储的 `hops` 只是只读选中视图，短 hops 输入或历史记录不能少计（否则 129 条 hops=[L]/max_hops=4 实际生成 8256 个候选 outbound 却只登记 2064）。2026-12-25 追加**：per-landing managed 链与显式 node 链**共享**该预算；managed 链数量另有上限（2026-12-29 起改为按出站预算推导 `NodeChainOutboundBudget/(candidate_limit×max_hops)=512`，commit `3053311`；此前为固定 64），超限按「pinned 优先 → 直连异常或偏慢优先 → 最近使用优先」截断，其余落地保持直连并给出可观察状态（`reason_code=cap_exceeded`/`budget_exhausted`）。探测复用 `probe_concurrency`（默认 16），同一链刷新/探测串行（per-chain 锁），不同链可并行；同一落地/同链候选串行。 |
| 9 | 落地不可变/模式转换 | `landing_node_key` 创建后不可修改：`ChainPatch` 不提供该字段，尝试携带一律拒绝；`mode` 涉及 `node` 的变更（fixed/auto↔node）一律 `409 conflict`，换落地或换语义须新建链。创建时落地必须存在且未禁用（缺失 `validation_failed`，禁用 `target_unavailable`）。 |
| 10 | 节点引用保护 | `store/sources.go:769-815` 的硬引用检查必须增加 `chains.landing_node_key`（node 链的 `hops` 只是选中视图，可能为空）。落地被禁用/移除/因配置变化导致 node_key 变化时，显式链失效并展示不可用，不自动重绑；2026-12-25 追加：managed 链由 `Reconcile` 在落地缺失/禁用时删除，节点访问视图仍显示 `disabled`/`landing_unavailable`，不自动重绑；删除 node 链不影响节点本身。 |
| 11 | 健康与故障 | 节点健康只由节点探测与被动拨号更新（`target_health/HealthIndex`）；路径探测绝不回写节点。**显式 node 链**：落地禁用/缺失/down → 路由返回 `target_unavailable`（detail 指明 landing）；落地正常但无可用候选/中转/outbound → `chain_unavailable`；落地 down 时跳过该链整轮前缀探测，不记失败；不换出口、不回落 auto。**2026-12-25 追加**：managed 链不因节点 health down 整轮跳过，落地直连 down 时由独立有效端到端样本恢复可达性，直连失败不阻断中转探索（见 §5）。探测基建错误（tag 未就绪/引擎重建中/`ErrClosed`/policy 未加载）按“跳过”处理，不记路径失败；每链按 `ProbeRoundSuspectRatio` 做轮级 suspect 丢弃整轮结果；`checked_at` 超 `stale_after` 标 stale 加罚，不写节点，不切到未测候选。**2026-12-25 复审修复**：最近成功样本有效期统一为**实际分层调度探测周期的 3 倍**（`domain.NodeChainCandidateSampleTTL`：T1 180s、T2 900s、managed T3 按 T2 为 900s、显式 T3 2700s；`CandidateSampleFresh`/`CandidateSampleLatency`；不再用全局 `probe_interval_s`/auto 间隔，auto 链仍用自身探测间隔的 3 倍），要求 `state=healthy`、`success_count>0`、正延迟、非 stale、`checked_at` 在有效期内；失败样本（即使带旧 EWMA）、显式 stale 与过期样本不能证明 down 落地可达、不算已测选路依据、不产生收益比较；历史 EWMA/P95 仍保留用于统计与滚动评分。 |
| 12 | 并发与清理 | 探测/刷新与 `ChainService.Update` 共用 per-chain 串行（锁/单飞）；写候选健康的事务内校验链仍存在、`mode=node`、`landing_node_key` 未变、路径仍是 active，否则丢弃。`autoSel`/node 选择状态在链/入口/账号删除或 policy 重建时按现存集合清理（当前无清理，见 `runtime/manager.go:982-1002`）。 |
| 13 | 直连候选 | v1 直连 `[landing]` 与其他候选一样独立端到端探测，不复用节点探测样本（保证同 URL/同时间窗可比，`source` 不混用）；以后若复用节点基线，必须标 `source=节点探测` 并显示时间。 |
| 14 | 使用范围 | **2026-12-25 修订**：显式 `entry.mode=chain` 与 `specify` 账号的 chain target 继续使用显式 node 链；普通 `random/sticky/specify` 的 node target 选定落地后自动使用该落地的 managed node 链（按需、有界），不透明替换为**同落地**的优化路径，绝不换落地、不回退到其它节点或显式链。managed 链由 `app.NodeAccessService` 维护（`managed=1`、`mode=node`、`filter={}`、`min_hops=1`、`max_hops=2`、`candidate_limit=4`；库内使用保留内部名 `__node_access__:<L>`，API/UI 显示名仍为 `node-access:<L>`），默认不列在 `/chains`（`include_managed=true` 才返回，仅供运维/测试），PATCH/DELETE 返回 409；managed 链不能被 `entry.chain_id` 或 `specify` 账号 chain target 引用（409），只供普通端口隐式使用；用户不创建、不选择链路。同落地可同时存在显式链与 managed 链，互不影响（不按 DB 顺序借显式链、不混用 filter、不绕过显式链 `min_hops>=2` 的禁止直连约束；禁用显式链不影响普通节点自动优化）。“最快代理专属端口”继续用现有 auto 链 + `entry.mode=chain`，只需 UI 分组与快捷创建。 |
| 15 | 设置 | v1 复用 `auto_chain_tolerance_ms`（默认 50）与 `auto_chain_probe_interval_s`（默认 0 = 随节点 sweep），不新增设置键；驻留 120s、切换冷却 60s、stale = `3×（auto_chain_probe_interval_s>0 ? 该值 : probe_interval_s）`、无探索位、jitter/load 权重 0（仅保留计算/展示，不进分）作为代码常量；UI 设置项改称“链路候选探测/切换”并注明同时作用于 auto 与 node。 |
| 16 | API 增补 | 仅做加法：`Chain/ChainCreate` 增 `mode=node` 与可空 `landing_node_key`（node 必填）；`ChainPatch` 不含该字段；`GET /chains` 增可选 `mode`、`landing_node_key` 过滤；新增 `POST /chains/{id}/candidates/refresh`（202 Operation，`changed`+候选）；`POST /chains/{id}/probe` 对 node 链返回候选结果；不新增错误码。**2026-12-25 追加**：`Chain` 增只读 `managed: boolean`；`GET /chains` 增 `include_managed`（boolean，默认 false：只返回显式链）；新增 `GET /nodes/{key}/access`（`NodeAccessView`，节点详情自动优化视图）；`DialRoute` 增可选 `managed`/`hops`；对 managed 链 PATCH/DELETE 返回 409 `conflict`；契约变更后执行 `make gen-api` 与 `cd frontend && pnpm gen`。 |

## 1.5 节点价值分层与分层周期调度（2026-12-19 新增需求）

用户要求把周期性维护按**节点价值/质量**分三层，触发频率不同：

| 层级 | 定位 | 进入条件（默认阈值，待真实数据标定） | 周期任务 | 候选/预算行为 |
| --- | --- | --- | --- | --- |
| **T1 高价值** | 纯净度越高、带宽越高、稳定性越好，越值得快速优化 | 节点健康可用；纯度分高；成功率高、EWMA/P95/抖动稳定；带宽高（带宽未知时按中性，不虚高）；满足阈值并连续保持 | **高频**：节点探测 + 该节点落地链的候选探测（默认 60s） | 优先占用探测并发/预算；允许最大候选预算（`candidate_limit` 最高 16） |
| **T2 普通/待提升** | 质量一般但可用，或新节点试运行 | 可用但未达 T1；新节点初始默认进入 T2 | **中频**（默认 300s） | 常规候选预算（默认 4–8 可配），正常探测/优化 |
| **T3 不可用/坏节点** | 连不上、down、连续失败或质量不可用 | 节点健康连续失败达到 `probe_down_after`/down，或连续多轮不可用 | **低频轻量**：只做可达性/恢复探测（默认 900s），不做完整链路候选优化 | 不生成/不探测候选 outbound；只保留恢复检查 |

**分层不是节点健康本身**：层级是由节点质量/价值派生的**调度属性**，不改变节点 health，不改变“落地节点固定”的硬不变量；节点健康仍是直连可用性的权威基线（2026-12-25：managed 链的 `reachable` 覆盖见硬不变量与 §5，仅健康门禁、不替换落地）。

**质量分（只由节点质量决定，路径探测不回写）**：

```text
quality_score = w_purity * purity_norm
              + w_stability * stability_norm   // 节点探测成功率、EWMA/P95、抖动、连续失败
              + w_bandwidth * bandwidth_norm  // 带宽指标（当前仓库未采集，见下）
              - latency_penalty / failure_penalty
```

- 权重/阈值先给默认常量，真实节点集标定后再调；T1/T2/T3 的周期和阈值均可配置（后续暴露到 settings）。
- **带宽缺口**：当前项目只有纯度、延迟、健康/成功率和画像，没有带宽测量。方案增加可选的 `bandwidth_mbps`（或 `bandwidth_score`）与低频测速探针（只对 T1/T2 节点、低频或手动执行，限制下载字节/时长，避免测速本身拖慢节点），未测显示“未知”并按中性处理；v1 若暂不接测速，则先以纯度 + 稳定性 + 延迟分层，带宽字段预留，不伪造数值。
- 稳定性建议从节点探测的滚动窗口计算（成功率、最近延迟/EWMA、抖动、连续失败次数），不要只看最后一次延迟。

**层级转换（带滞回/驻留，防抖）**：

1. 新节点默认进入 **T2**（试运行）；首次成功探测后计算质量分，满足 T1 阈值且连续 2 轮保持、过驻留时间后升 **T1**。
2. **T1 → T2**：质量分连续 2 轮低于阈值，或纯度/稳定性明显下降；**单次 timeout 不降级**（沿用 419 的教训）。
3. **T1/T2 → T3**：节点健康达到 `down`（连续失败达 `probe_down_after`）；或连续多轮不可达。进入 T3 后只做轻量恢复探测。
4. **T3 → T2**：轻量恢复探测成功（连续 1–2 次）即升回 T2，**不直接升 T1**；之后按正常质量评估再决定是否升 T1。
5. 每次层级变化写事件（建议 `node.tier_changed`，data 含 node_key、old_tier/new_tier、quality_score、reason、metrics 快照），并保留 `tier_changed_at` 防抖；节点删除/禁用时清理层级状态。

**与 node 链的关系**：

- node 链以**落地节点的 tier** 决定该链候选探测/刷新频率：T1 落地链走高频，T2 中频，T3 暂停候选优化（只做节点恢复探测）；恢复为 T2 后重新进入正常优化。**2026-12-25**：managed 链例外——落地 T3（直连 down）时按 T2 中频调度，且新建后的首轮不受槽位/到期限制，以便继续探索中转路径并经有效端到端样本恢复落地可达性；显式 node 链在 T3 仍跳过候选优化。
- 中转候选池仍按节点健康先验排序，tier 可作为先验的一部分（T1 优先），但**最终选路仍只按同落地候选的端到端实测**，不因中转 tier 高就硬选。
- 层级只影响调度频率/预算优先级，不绕过 §1 决议的 outbound 预算（`ΣK×h ≤ NodeChainOutboundBudget`，当前 4096）和并发限制；T1 先跑，T2 随后，T3 轻量任务单独限额。
- 现有 `auto_chain_probe_interval_s`/节点 `probe_interval_s` 语义保留；node 链的分层调度新增 tier 周期，auto 整路径链可后续复用同一 tier 调度，v1 先不改 auto 行为。

**实现落点（P0/P1）**：

- 新增节点质量/层级存储（建议独立表 `node_quality_state` 或 `node_tier_state`，key `node_key` FK→nodes，避免每次探测改 `nodes.revision`）：`tier`（1/2/3）、`quality_score`、`purity_norm`、`stability_norm`、`bandwidth_mbps/score`（可空）、`last_probe_at`、`last_tier_change_at`、`reason`、`updated_at`；迁移走 `ensureColumns` 或新增幂等迁移。
- 调度：按 tier 注册/执行三个周期任务（或一个调度器按 next_due 分桶），每 tier/节点单飞；T1 优先占用全局 `probe_concurrency`，T2 限额，T3 只走轻量探测；任务只对启用且（被引用 **或 managed**）的 node 链做候选探测，预算与引用规则不变（2026-12-25 追加）。
- 节点探测与层级评估：`ProbeService` 在节点探测结果后更新质量统计/评估 tier；T3 恢复探测走轻量路径；层级变化不触发节点 health 的额外变化（除非健康状态机自身判定）。

**实现现状（2026-12-19）**：T1/T2/T3 三个 node-chain 候选探测 job（60s/300s/900s）已实现并按落地节点 tier 过滤；`ProbeNodeChainsForTier` 对 T3 直接跳过（2026-12-25：managed 链在落地 T3 时改按 T2 调度，见 `nodeChainSchedulingTier`）。节点健康 sweep 仍沿用 `probe_interval_s`（未拆成按 tier 的节点健康任务），因此 T3 的恢复检查目前依赖该 sweep；`T3` 的 900s job 当前为轻量 no-op。T2 在 292 节点压测中一轮可能接近 300s，后续需按压测结果调 T2 周期/候选预算或引入 shadow 引擎。

## 2. 产品/页面体验与交互

**/chains 信息架构**：改为三个 Tab（或等价分组）——固定路径 / 整路径自动（末跳可变）/ 节点链路优化（落地固定），支持 `?mode=fixed|auto|node` 深链与摘要计数（现有“共 N 条 · 固定 X · 自动 Y”，`ChainsPage.tsx:121`）。列表模式列用 `fixed/auto/node` 徽标；node 行显示“落地节点：N（固定）”，`当前路径` 取自 runtime 选择视图（未选出为空，不显示 0）。保留候选抽屉入口（当前 `ChainCandidatesDrawer.tsx:47` 仅放行 `auto`，扩展为 `auto|node`）。**2026-12-25**：`/chains` 默认只列显式链（managed 链不出现；API `include_managed=true` 仅供运维/测试），普通端口的自动优化在节点详情「自动路径优化」展示，不要求用户创建链路。

**节点详情「自动路径优化」区块（2026-12-25 新增，普通节点无需建链）**：数据来自 `GET /nodes/{key}/access`（`NodeAccessView`）：状态徽标（已优化/直连/未测/不可用/已停用）+ `reason_code` 文案（区分未探测、无法切换、驻留/容差、直连不可用、无可用路径、待构建、未按需启用、预算受限）；当前新连接路径 `prefix → L`（直连显示“直连落地”）；直连延迟（直连候选）与当前路径延迟 + 各自测量时间；有可比数据时显示收益（同目标、同口径的端到端 EWMA/P95，如 `-240 ms · 86%`），直连失败显示“直连不可用”；候选列表（路径、状态、EWMA/P95、成功率、测量时间、当前选中标记）；订阅 `chain.node_switched`（按 `landing_node_key`）与探测完成事件使 access 查询失效，保留轮询兜底。**当前选择来自 runtime 当前状态，前端不自行重算最佳路径，也不用所有候选最小值冒充当前路径延迟。**

**节点详情「显式链路优化」区块**：保留列出 `landing_node_key=该节点` 的显式 node 链（`managed=0`）：启用/健康、当前前缀、候选数、实测延迟/成功率、上次探测时间、候选刷新时间；空态不再要求用户创建链路，说明“普通端口已自动优化，无需创建链路”，仍可给“创建链路优化”入口直达 `/chains?mode=node&landing_node_key=...`。同一节点多条显式链提示“落地相同、候选与健康独立”。节点禁用/down 时提示“节点不可用，优化不会切换到其他出口”；出口 IP 只取节点画像并标注探测时间，不把候选探测描述为“已验证出口 IP”。按钮提供“刷新候选”“立即探测”。

**节点分层展示**：节点列表/详情增加 tier 徽标（T1 高价值 / T2 普通 / T3 不可用）和悬浮原因（纯度、稳定性、带宽、最近探测、下次计划时间）；支持按 tier 筛选与排序；T3 显示“仅做恢复探测”；层级变化在事件页展示 `node.tier_changed`。节点详情显示该节点作为落地的 node 链当前调度层级（T1 高频 / T2 中频 / T3 暂停优化）。

**创建/编辑表单**：模式单选三态；选 `node` 后显示：落地节点（必填、可搜索、展示健康与禁用状态；禁用不可选）、中转过滤（明确“仅作用于中转，不作用于落地”）、`min_hops`/`max_hops`（提示“总跳数含落地，1=直连”）、`candidate_limit`（2..16，显示预算已用/上限）、`probe_url`（空则用全局 `probe_latency_url`）。编辑时落地节点只读并标“落地固定，需更换请新建链路”。顶部固定说明：“估算只决定候选顺序，实测才决定路径；优化只换中转，不改落地”。保存前前端做存在性/范围校验，服务端仍为准。`min_hops≥2` 且无匹配中转允许保存但提示“当前无可用中转”。

**候选抽屉**：头部固定“落地节点 L（固定）”+ 节点健康/画像时间；每行展示完整路径（前缀 → **L**，L 高亮且各行相同）、slot、当前、状态、EWMA/P95、成功率、样本数、`checked_at`、最近 20 次 sparkline（沿用 `recent_samples` 语义）。无样本显示“未测（按先验排序）”，不写 0，不称“最快”；`stale` 显示“数据过期”和上次探测；基建错误显示“探测跳过（引擎重建中）”而非失败；全前缀慢仍显示实测最佳并归因节点质量。手动“探测全部候选”调用现有 probe，不重新生成候选；“刷新候选”独立按钮并显示刷新时间。

**端口与“最快代理”流程**：`EntryFormDialog` 链选择按模式分组：“节点链路优化（落地固定：L）/ 整路径自动（末跳可变）/ 固定路径”（现有仅二选一文案见 `EntryFormDialog.tsx:475`；`AccountsDrawer.tsx:315` 同步）。端口列表链列加模式徽标，node 显示“落地固定：L”。auto 链行提供“创建最快代理端口”快捷操作：跳 `/ports` 并预填 `mode=chain`、`chain_id`、匿名入口，用户只需设端口/名称/账号；当天现有 auto+chain 即专用最快端口，不新增 entry 模式。node 链行提供“创建固定落地端口”同理。账号 target chain 同样可选 node/auto 链。

**空/错/冲突与文案**：落地不可用 → `target_unavailable`，横幅“落地节点 X 不可用，优化不会切换出口”；无可用中转/全前缀失败 → `chain_unavailable`，“无可用中转前缀，请放宽过滤或设 min_hops=1”；未被引用 → “未被引用，暂无实测，被端口或账号引用后开始探测”；引擎重建中 → “探测跳过”；预算超限 → 409 显示已用/上限并保留表单；落地字段被改/模式转换 → 409；412 用现有 `preconditionMessage` 重载；删除被引用链保持现有 409 并列出引用者。落地慢/全差显示“节点质量问题，不换出口”。

**移动端与无障碍**：表格沿用 `overflow-x-auto` 与最小宽度；窄屏优先路径/当前/延迟/操作列；Tab 用 `role=tablist`/`aria-selected`；状态不只靠颜色；sparkline 保留 `aria-label`/`sr-only` 摘要；表单错误 `aria-invalid`/`aria-describedby`；Drawer/Dialog 焦点陷阱与 Esc 沿用现有实现。

## 3. 数据模型与 API

**Domain**（新增 `internal/domain/node_chain.go`，并改 `chain.go`）：`ChainModeNode="node"`、`Chain.LandingNodeKey NodeKey`；`Chain.Validate` 对 node 校验落地存在/非禁用（由 app 校验节点目录）、`ValidateChainHops` 复用且末跳==landing、前缀不含 landing、`min/max_hops` 1..4 含落地、`candidate_limit` 2..16；新增 `NodeChainPathKey(chainID, landing, hops)`、`ValidateNodeChainCandidate`、共享评分/选择函数 `SelectNodeChainCandidate(...)`（复用 `autoChainScore` 的 p95/EWMA/失败/连续失败/stale 规则与 `Usable` 门禁，增加落地门禁、驻留/冷却状态 `{pathKey, since}`）、`ChainCandidate` 增加只读 `CandidatesUpdatedAt` 到 `Chain` 响应。`auto` 行为不变。**2026-12-25 追加**：`Chain.Managed bool`（只读，默认 false）；`SelectNodeAccessCandidate` 与 `SelectNodeChainCandidate` 分离（显式链语义不变）：落地只要求存在且未禁用，中转 hop 仍要求未禁用且节点 health usable；路径 health `down` 排除；落地节点 health down 时，候选须有独立**近期成功**端到端样本（统一规则 `CandidateSampleFresh`：`state=healthy`、`success_count>0`、正延迟、非 stale、`checked_at` 在按调度层推导的有效期内；仅失败样本、失败后旧 EWMA 或过期样本不算有效）才可参与，从而由成功的路径探测恢复该落地可达性；评分/驻留 120s/冷却 60s/容差复用不变，且评分同样把显式 stale/过期样本视为未测（不信任为已测证据）。`NodeAccessCandidateUsable` 供运行时/可达性覆盖共用；`Filter.MatchesWithReachability` 与 `SelectCandidatesWithReachability` 允许 health down 但 `reachable` 的落地通过健康门禁（`max_latency_ms`/`quality_tiers`/`ip_families` 等其它轴照常生效）；`DialRoute` 增 `Managed bool`、`Hops []NodeKey`。

**Store**：沿用 `ensureColumns`（`store.go:460`）幂等补 `chains.landing_node_key TEXT NOT NULL DEFAULT ''` 及索引，不新增 SQL 迁移文件/表（迁移在 `ensureColumns` 前执行，见 `store.go:124-128`）。`entries.go` 的 chain CRUD 读写该列；`sources.go:769-815` 引用保护纳入 landing；`chain_candidates.go` 的 `ReplaceChainCandidates` 在事务内读取链，node 模式校验每个候选末跳==landing；候选健康沿用现有结构；写健康增加链/模式/landing/候选 active 校验。删除链继续级联清候选与健康。**2026-12-25 追加**：`ensureColumns` 幂等补 `chains.managed INTEGER NOT NULL DEFAULT 0`；`ensureIndexes` 建部分唯一索引 `(landing_node_key) WHERE managed=1`（同落地唯一），应用层再兜底；`GET /chains` 默认 `WHERE managed=0`（`include_managed=true` 才返回）；managed 链的候选生成/替换复用现有事务与健康表；删除 managed 链级联清候选/健康，不触碰任何显式链。

**API/OpenAPI**：`Chain`、`ChainCreate` 的 `mode` enum 增 `node`，增 `landing_node_key`（node 必填；Web 生成类型同步）；`ChainPatch` 不含落地；`listChains` 查询参数；候选 schema 不变；`candidates_updated_at` 可选；`POST /chains/{id}/candidates/refresh` 202 Operation；probe 对 node 链返回 `candidates`（扩展现有 auto 分支 `handlers_chains.go:93-105`）。事件常量加 `chain.node_switched`（`internal/domain/operation.go:73` 附近），前端 `features/events/model.ts` 登记类型与颜色。改 OpenAPI 后执行 `make gen-api` 与 `cd frontend && pnpm gen`，不手改生成物。**2026-12-25 追加**：`Chain` 增只读 `managed`；`listChains` 增 `include_managed`（默认 false）；新增 `GET /nodes/{key}/access`（operationId `getNodeAccess`，返回 `NodeAccessView`/`NodeAccessPath`/`NodeAccessCandidate`）；`DialRoute`/`Connection.route` 增 `managed`/`hops`；对 managed 链 PATCH/DELETE 返回 409 `conflict`。契约以 `docs/api.md`「节点自动访问」一节为准。

## 4. 算法与运行时

**候选生成**：基于 `buildAutoChainCandidates`（`app/auto_chain.go:64-166`）扩模式分支：候选池取有效节点、匹配 filter、排除 landing，按节点健康先验（未知/down 用 `1e9`）排序取最多 16；前缀长度 `0..max_hops-1`，前缀节点不重复且不含 landing，beam 宽 `max(2K,8)`，每增一跳加 50ms 先验（仅排序），各层合并取前 K；`P=[]` 仅在 `min_hops≤1` 时加入；每条 `H=P++[landing]`，path_key 使用带命名空间的哈希；slot 按路径稳定性分配（见已决议 #5）。生成是纯函数、同输入确定性；先验绝不作为选路结论。

**选路与事件**：runtime `Manager` 增加链级选择状态与 `resolveNodeChain`（放在 `resolveChainTarget` 的 mode 分支，`manager.go:913-924`）。过滤：链启用、landing 存在/未禁用/节点健康 `Usable`/outbound tag 已建，否则 `target_unavailable`；候选 active、末跳==landing、每个 hop 节点可用且 `hasTag(AutoChainTag(chainID,slot,i))`；候选健康 `down` 跳过。评分复用 p95(成功≥5 优先)/EWMA/失败率/连续失败/stale 惩罚，未测 +1e9 排后；当前路径仍可用且（未满驻留 120s 或 `bestScore+tolerance < currentScore`）保持，否则切换；无候选 `chain_unavailable`。选择状态由 runtime 持有，app 在 `SetPolicy/SetHealth/SetPathHealth` 后调用可选接口 `EvaluateNodeChainSelection(chainID)`（返回 transition）并发布事件；runtime 路由使用同一状态/函数；Chain/Candidates 读视图优先取 runtime 选择（无 runtime 时回退同一纯函数无状态选择）。重启后 `since` 重置，按当前实测重新选择。

**节点自动访问（managed，2026-12-25 追加）**：普通端口入口统一为「原策略选落地 `L`（`random`/`sticky` 用 `SelectCandidatesWithReachability`，`specify` node 校验落地）→ `resolveNodeAccess(p, health, tags, L, ...)`」：在 `p.Chains` 找 `c.Managed && c.Enabled && c.LandingNodeKey == L`（至多一条）；有则 `evalNodeAccess` 复用 `SelectNodeAccessCandidate` 与 `n:<chainID>` 选择状态（驻留/冷却/容差与 node 链一致）；候选就绪必须同时满足 tag 存在且当前有效引擎代的 `EngineSpec.CandidatePaths` 中该 tag 的 path 身份等于候选 `PathKey`（`outboundView.candidateReady`），待重建期间旧代槽位不会把新路径的流量拨到旧中转；固定链同理校验 `c:` tag 的 hop 序列身份。**2026-12-25 复审补冷启动探索**：`random`/`sticky` 完全没有候选（且没有任何指定账号绑定）时首次仍拒绝连接，但会为「符合全部过滤轴、仅因直探 down 被排除」的落地登记有界探索需求（每次决策最多 1 个、多候选轮转，禁用/过滤掉的节点不登记，复用 128 个/TTL 15min 的 demand 集合）；`Reconcile` 建 managed 链后由 T2 探测拿到新生效端到端样本才使该落地 `reachable`/可拨号；不为健康替代节点或全体 down 节点登记探索。选中且 tag 就绪 → `RouteDecision{Tag: ac:<chainID>:<slot>:<hop>, Node: L, ChainID, CandidateSlot, PathKey, Managed: true, Hops: chosen.Hops}`。managed 链不存在 / 无选择时回退 `n:<L>` 直连（仅当落地未禁用、health usable、`n:` tag 存在；此时 `PathKey=""`、`Managed=false`、`Hops=[L]`）。落地禁用/缺失，或落地 health down 且没有可用端到端路径 → 明确错误：`random/sticky` 候选集已按可达性过滤，空集 `no_available_node`；`specify` `target_unavailable`；绝不用别的落地替换。`reachable` 覆盖：对每个 managed 链，若落地未禁用且存在「可用中转 hop + 有效健康路径样本」的候选，则 `reachable[L]=true`；`SelectCandidatesWithReachability` 允许 health down 但 `reachable` 的节点通过，其它过滤轴照常生效；`EntryService.Candidates` 使用同一覆盖（`RoutingView.Reachable`），保证候选视图与实际拨号一致。显式 `fixed`/`auto`/`node` 链的 `resolveChainTarget` 语义不变；显式链内部每一跳不再展开，避免套链/循环。已建立连接保持原路径（entry tracker 记录拨号当时 route）。`DialRoute`/连接记录携带 `Managed`、`Hops`、`PathKey`、`ChainID`。

**探测**：`ProbeService` 将 node 链纳入链路探测阶段（`probeAutoChains`/`probeAutoChainsOnSweep` 扩展为 auto+node；间隔 0 走节点 sweep，>0 走现有调度 job，二者仍互斥，`probes.go:448-458`）。每轮只探测 active 候选、不重生成；先查落地健康，landing 不可用整轮跳过（手动 probe 返回 `target_unavailable`，定时记诊断日志）；候选经 `ProbeTargetChainCandidate` 携带 `ChainID/Tag/PathKey`，由 `DialChainCandidate` 校验当前引擎代 path 身份后探测完整路径 TTFB（未实现该能力时回退 `DialTag`），`opts.IPURL=""`（沿用只测 TTFB，`probe_auto_chain.go:128-130`；**2026-12-24 起 `ProbeOptions` 只带有序列表 `LatencyURLs`/`IPURLs`，跳过画像改为清空 `IPURLs`，现状见 `docs/data.md` §3**）；区分基建错误（跳过样本）与真实失败（写样本）；成功后更新 EWMA/p95/recent_samples（与 `applyChainCandidateProbe` 同规则），整轮失败占比超阈值且样本≥5 时按 `ProbeRoundSuspect` 丢弃整轮；聚合链 health 仅作展示。候选健康/选择变化不触发 EngineHash 重建；只有候选集合或链/节点配置变化才由 `CatalogService.Refresh` 重建。

**managed 链探测（2026-12-25 追加）**：落地检查只要求节点存在且未禁用（不再因 node health down 整轮跳过；显式链保持原语义）；中转 hop 仍要求未禁用且 usable；direct 候选 `[L]` 照常真实直连探测（`DialTag(ac:...:0)` 无 detour），中转候选走各自指定 tag（禁止递归走路由）；直连失败只记入 direct 候选路径健康，不阻断中转候选探测与选择。其余（选择集合、冷却、预算每轮最多 2、suspect 丢弃、stale 加罚、事务写健康、增量推送、评估事件）全部复用；`ProbeNodeChain` 与 `/chains/{id}/probe` 对 managed 链可用（测试/运维）。节点探测（`ProbeNode`/`Sweep`）仍是直连 `DialNode`；节点详情「健康状态/延迟」是直连基线，不得冒充优化结果。用户触发的可达性检查（`ReachabilityService`）必须走该落地当前有效路径：`DialNodeAccess`（或等价）按 runtime 选择 managed 路径终端 tag（无 managed 路径时用 `n:` 直连 tag），不写回任何 health/path health；`localConditions` 只需确认对应 outbound 存在。

**BuildSpec/路由与清理**：`runtime/spec.go` 的 node 分支复用 `ac:` tag/detour 与 outbound 构建，仅对启用且被引用的 node 链生成候选 outbound，校验末跳==landing；不满足的候选跳过。**2026-12-25 复审补**：BuildSpec 同步写入 `EngineSpec.CandidatePaths`（候选 `ac:` tag → `PathKey`，固定链 `c:` tag → hop 序列身份），随 outbound 一起进入 `EngineHash`；`EngineHandle`/`outboundView` 用它校验当前代的 tag 身份。**2026-12-25 追加**：所有启用 managed node 链也视为被引用（与普通端口的隐式使用一致），同样生成候选 outbound 并参与 `nodeChainReferences`/预算统计；显式 node 链仍只被显式引用时构建。`Populate/ChainService` 的 hops 视图、`catalog.go` 的 PathHealth 推送纳入 node 链（path_key 已带命名空间）；`Candidate` 变更判定与快照隔离沿用现有策略/健康双快照。`PushPathHealth` 含 node 候选；对 `autoSel`、显式与 managed node 选择状态在 policy 更新/删除时清理。`CatalogService`/`ChainService` 需同步 node 模式（`app/chains.go:72-108,140-231`、`app/catalog.go:193-216`）。

## 5. 与现有 fixed/auto、entry/端口、节点健康的关系

- `fixed`：完全不变（`c:` tag、显式 hops、整链探测、`resolveChain`）。
- `auto`：保留整路径最快语义、入口/账号隔离选择、现有 `chain.auto_switched` 与候选刷新行为；node 变更不修改 auto 分支（除共享纯函数与候选表列）。专属最快端口用 `entry.mode=chain` + auto 链。
- `entry/端口`（2026-12-25 修订）：`random`/`sticky`/`specify(node)` 先按原策略选定落地节点，再**自动**使用该落地的 managed node 链（`resolveNodeAccess`）；不要求用户建链，也不读显式链；`random`/`sticky` 候选集使用 `SelectCandidatesWithReachability`（落地 health down 但被有效路径证明可达时仍可选）。`chain` entry 与 specify(chain) 继续按 `mode` 解析到 fixed/auto/node 显式链；显式 node 链的落地固定，端口只是使用方，不持有选路状态。账号 target chain 仍走 `resolveChainTarget`。managed 链由程序维护：需求来源为 `specify` 启用账号的 node target（优先级最高）与普通端口实际用过的落地（runtime `DialWithRoute` 决定落地后记录 `LandingDemand`，最多 128 个、TTL 15min）；受管链数量上限 512（`NodeChainOutboundBudget/(candidate_limit×max_hops)`，commit `3053311`；历史值 64），与显式 node 链共享 outbound 预算 `NodeChainOutboundBudget=4096`（统一按 `candidate_limit×max_hops` 预留）；新增有效显式引用的写入与 `Reconcile` 在同一预算门禁下串行检查，重复引用只计一次，超限不提交；删除失败不占用未释放容量，故障消失后下一轮收敛；超限按「pinned 优先 → 直连异常或偏慢优先 → 最近使用优先」截断，其余保持直连，状态可观察（`reason_code=cap_exceeded`/`budget_exhausted`）。默认 `min_hops=1`（允许直连与中转竞争）、`max_hops=2`、`candidate_limit=4`、`filter={}`、`enabled=1`；库内名 `__node_access__:<L>`（用户新建/改名进入该保留前缀被拒绝；旧库已有同名用户链可禁用/改名，Reconcile 稳定避让 `#2/#3...`），API/UI 显示名 `node-access:<L>`，用户显式链同名不冲突且不被覆盖/删除；同一落地唯一；按落地共享候选/健康/测量/运行时选择状态（复用 `chain_candidates`、`chain_candidate_health`、`n:<chainID>`、`ac:<chainID>:<slot>:<hop>`、BuildSpec 与 probe 调度）。显式链独立：同落地可同时存在显式链与 managed 链，互不影响（不按 DB 顺序借显式链、不混用 filter、不绕过显式链 `min_hops>=2` 禁止直连约束；禁用显式链不影响普通节点自动优化）。`NodeAccessService.Reconcile` 单飞：为缺链的需求落地创建链并生成候选（候选与刷新时间同事务），删除落地缺失/禁用的 managed 链；有变化时只调用一次 `catalog.Refresh`；候选刷新失败不破坏已有链；重启后已存在的 managed 链保留（未观察到需求消失不立即删除），超过 TTL 未再被需求且非 pinned 的可清理（重启后首轮宽限：本进程未见过它被需求则保留，直到超 cap 被 LRU 淘汰）。
- `节点健康`（2026-12-25 修订）：节点探测/被动拨号更新节点 health（直连基线）；路径探测只写 `chain_candidate_health`，**不回写节点 health**。显式 node 链路由对 landing 与所有中转 hop 做节点健康门禁；managed 链路由中落地只要求存在且未禁用，中转 hop 仍要求节点健康 usable，落地 health down 时须有独立近期成功端到端样本（`CandidateSampleFresh`：state healthy、success_count>0、正延迟、非 stale、checked_at 按调度层有效期校验；失败样本、失败后旧 EWMA、过期样本均无效）才可参与，从而由成功的路径探测恢复该落地可达性（直连探测失败不阻断中转探索）。详情与收益比较使用同一有效期：任一侧非近期成功（失败/degraded、显式 stale、过期）时 `gain_ms/gain_percent` 都为 null，并在 `reason_code`/`detail` 说明不可比原因（历史 EWMA 仅保留用于统计与评分）。`reachable` 覆盖只用于健康门禁，不绕过 `max_latency_ms`/`quality_tiers`/`ip_families` 等过滤轴，不替换落地；前缀/路径分只用于同落地候选比较，不参与随机/sticky/specify/节点选择。多入口/账号共享同链候选健康与链级选择，重启后重算。节点详情 `health`/延迟仍为直连基线，不冒充优化结果。

## 6. 迁移与兼容

`landing_node_key` 仅加法列（默认空串），旧 fixed/auto 行零变化；`ensureColumns` 幂等，旧库可打开；老数据无 node 模式。既有 auto 候选/健康/旧 path_key 保留；node 使用新命名空间 path_key，互不串号。API 只追加字段/模式/端点与事件，旧客户端可忽略；前端生成类型需同步。删除 node 链级联清候选/健康；落地不可变意味着不需清理旧落地健康。降级到旧二进制不再支持含 node 数据的库（不承诺向下兼容，符合分支零兼容策略）。**2026-12-25 追加**：`chains.managed` 仅加法列（默认 0）与部分唯一索引（`landing_node_key` WHERE `managed=1`）；旧 fixed/auto/node 显式链行零变化；managed 链是程序派生数据，删除/重建不影响显式链；候选/健康复用现有表，不新增表。

## 7. 分阶段实施

| 阶段 | 改动文件/模块 | 工作内容与验收 | 测试 |
| --- | --- | --- | --- |
| **P0 契约与底层** | `internal/domain/{chain.go,node_chain.go,operation.go}`；`internal/adapters/store/{store.go,entries.go,sources.go,chain_candidates.go}`；`internal/app/chains.go`（校验/不可变/预算/列表过滤）；`internal/adapters/httpapi/handlers_chains.go`；`api/openapi.yaml` + 生成物；前端生成物 | 加 `mode=node`、`landing_node_key`、校验、不可变/模式转换拒绝、预算拒绝（409）、引用保护、迁移列、候选路径命名空间与校验、列表过滤/刷新端点/事件常量。验收：旧库迁移幂等；fixed/auto API 与行为回归；落地被保护不被源刷新删；非法创建/修改/超预算有明确错误；`make gen-api`、`pnpm gen` 无漂移；archtest 通过。 | domain 表驱动（路径/降落/校验/评分/滞回）；store 迁移/并发/引用保护/CRUD；app chains 单测；httpapi 契约与 412/409 测试；`go test -race ./...`、`go run ./tools/archtest` |
| **P1 候选/探测/运行时** | `internal/app/{auto_chain.go 或新 node_chain.go,probe_auto_chain.go 或新 probe_node_chain.go,catalog.go,probes.go,auto_chain_schedule.go,ports.go}`；`internal/runtime/{manager.go,spec.go,ports 适配}`；`internal/adapters/probe/dialers.go`；`tests/e2e`；节点质量/层级存储与调度 | node 候选生成（固定末跳/稳定 slot/先验仅排序）、刷新解耦、探测错误分级/轮级 suspect/stale/落地跳过、链级共享选择与 dwell、事件一致性、BuildSpec 仅启用且被引用、路由错误码与清理、预算/限流；节点质量分/三层转换、tier 存储、分层周期任务（T1/T2/T3 不同频率与预算优先级）。验收：任何场景落地不变；节点 down 不换出口/不回落；健康变化不重建、集合变才重建；事件与实际选择一致且无风暴；fixed/auto 全回归；per-chain 并发安全；T3 仅恢复探测且恢复只升 T2；tier 转换有滞回无抖动。 | domain/app fake clock 测试（含 tier 评分/转换矩阵）；runtime 选路/快照/清理测试；真实 sing-box e2e 新增 `TestNodeChainVerticalSlice`（A/B/E/E2 验证切换前缀后仍走 E、exit down 不拨 E2、健康更新不重建）+ `TestNodeTierScheduling`（T1/T2/T3 探测频率与恢复升层）；httpapi 并发 PATCH 测试；`go test -race`、`make e2e` |
| **P2 前端/文档/全链路** | `frontend/apps/console/src/features/{chains,nodes,ports,events,settings}` 及对应 `index.ts`/api/query；`frontend/apps/console/e2e/*`；`docs/{api.md,data.md,architecture.md}`、`README.md`、`docs/plans/chain-optimizer.md`、`.dsh/skills/proxy-pool-ops` | `/chains` 三 Tab 与深链、表单三态、候选抽屉固定落地/未测/过期/跳过/趋势、节点详情区块、端口分组与“创建最快代理端口”、事件类型、设置文案；补空/错/冲突/移动端/无障碍状态；文档同步。验收：模拟 API 与真实后端页面流程通过；文案不使用“出口固定”；未测不显示数值/最快；候选路径与预算信息可见；`features` 只经 `index.ts`；无 Nx/Turbo。 | 前端 vitest（组件/表单/事件/文案）；Playwright mock `chains.spec.ts`/`nodes.spec.ts`/`ports.spec.ts` 新用例；`real-backend.spec.ts` 或 `real-pages.spec.ts` 真实 API 用例；`make check`、`cd frontend && pnpm check && pnpm e2e` |

## 8. 测试与验收（全局）

1. 任意健康变化、探测失败、节点 down/禁用、重启、多入口并发、PATCH 竞争下，node 链选路落地恒等于 `landing_node_key`，绝不拨其他出口或回落 auto。
2. 落地 down → `target_unavailable` 且暂停前缀探测；无可用中转/全前缀失败 → `chain_unavailable`；两类错误与 UI 文案区分。
3. 路径探测不写节点健康；节点路由/选择不读路径分；多入口共享同链健康但选择一致。
4. 候选健康更新不改 `EngineHash`、不重建；候选集合/配置变化才重建；slot 稳定（先验重排不引起重建）。
5. 探测基建错误不记失败；轮级 suspect 丢弃整轮；单次 timeout 不删候选，连续失败标 down，成功恢复。
6. `chain.node_switched` 只在真实选中变化发，字段/原因与实际路由一致；auto 事件不受影响。
7. 源刷新保护落地节点；落地禁用/缺失/改 key 后链失效不重绑；删除 node 链只清链资源。
8. 预算（K≤16、ΣK·h≤`NodeChainOutboundBudget`，当前 4096；managed 链共享并另有落地数上限 512，commit `3053311`）生效且拒绝明确；迁移幂等、旧库可开、旧 fixed/auto 回归全绿。
9. 前端流程（三 Tab、节点区块、创建/编辑、候选、最快端口、错误/空/冲突、移动端/无障碍）通过 vitest 与 Playwright；真实后端链路通过。
10. 节点分层调度：T1/T2/T3 探测周期不同；T1 质量下降降 T2、T2 改善升 T1、T3 仅轻量恢复探测且成功只升 T2；单次 timeout 不导致 T1 降级；tier 变化发事件、可展示原因；T1/T2/T3 均不绕过 outbound 预算与落地固定约束。
11. **节点自动访问（2026-12-25 追加）**：无手工链、无 chain 端口，从普通端口选节点开始，程序自动生成 managed node 链、完成候选探测并选路；`random`/`sticky`/`specify(node)` 三个普通模式都能使用优化路径且落地不变；多端口/多账号共享同一落地时复用同一条 managed 链与候选测量；同端口两个 `specify` 账号绑定不同落地时分别优化、不串路；用户无需创建、选择链路。
12. 直连快 / 中转快 / 未测 / 驻留期内不切换 / 超过容差切换 / 当前路径失败 / 恢复直连 / 直连超时但中转成功 / 禁用与无路可用 / 移除中转 / 策略更新与重启恢复均符合预期；直连失败只记 direct 候选路径健康，不阻断中转探索；managed 链默认不在 `/chains` 出现，PATCH/DELETE 409；超 cap/预算时按 pinned → 直连异常或偏慢 → 最近使用截断并给出可观察状态；显式 `fixed`/`auto`/`node` 链未被二次优化、行为不变。
13. 节点详情 `GET /nodes/{key}/access` 展示当前新连接路径、直连延迟、当前路径延迟、可比收益（同目标同口径）、候选与测量时间，以及未测/不可用/未切换原因；`current` 来自 runtime 当前选择状态，前端不自行重算；连接记录 `route` 携带 `managed`/`hops`/`path_key`/`tag`，连接反映建立时路径、详情反映当前选择；节点 health（直连探测）与优化路径测量分离；用户触发的可达性检查走当前有效路径。

## 9. 风险与未决（实现前核实）

- **事件一致性接口**：需在 `internal/app/ports.go` 定义可选 `NodeChainSelectionEvaluator/Reader` 并由 `runtime.Manager` 实现，fake runtime 与所有推送点（`CatalogService.Refresh/PushHealth/PublishPolicy/PushPathHealth`、probe 后推送）都必须调用评估；确认无入口绕过后再定稿接口签名，并保证 route 与 event 使用同一状态。
- **非连续 slot**：确认 `BuildSpec`/tag/候选排序/前端均不假设 `slot` 连续为 `0..K-1`；若必须连续才压缩，会引入 tag 变化与重建，需在产品上接受。
- **HTTP 状态映射**：核实 `target_unavailable`/`conflict` 在 `httpapi/problems.go`/`writeProblem` 的现有状态映射，确保 PATCH 不可变/预算/引用错误状态一致。
- **固定常量取值**：驻留/冷却/stale 与慢刷新阈值先用默认常量，压测后可能调优；`auto_chain_probe_interval_s=0` 时 stale 依赖 `probe_interval_s` 的行为需与 sweep 调度一致。
- **既有 auto 遗留**：auto 的“先验重排导致 slot 变动重建”与 `currentPathKey=""` 事件不一致不在本次修复范围，避免回归影响；可在后续单独修。
- **孤儿健康行**：候选路径删除后 `chain_candidate_health` 保留到删链（现有语义），长期可能增长；后续可加 TTL 清理（需兼容同路径重新加入）。
- **成本**：预算 512 下最坏探测/构建时间需基准测试；若引擎构建明显变慢或出口规模扩大，再评估 shadow 引擎方案 B（v1 不做）。
- **节点 key 变化/多链同落地**：源刷新导致 node_key 变化时链失效需 UI 明确提示重建；同一落地多链的探测串行化可能降低吞吐，需观察并决定是否放宽为每落地并发 1 或节点令牌桶。
- **带宽指标缺口**：当前仓库无带宽测量；若 T1 必须按带宽分层，需新增低频测速探针/手动录入，并评估测速流量对节点的影响；未测按中性，禁止伪造。
- **tier 阈值与周期标定**：T1/T2/T3 的纯度/稳定性/带宽阈值、探测周期、驻留与滞回需用真实节点集压测；T1 高频任务与 T2/T3 任务共享全局并发预算，需验证数百节点下不会互相饿死。

## 10. 实现与压测记录（2026-12-19）

后端 P0/P1 与前端 P2 已落地：`mode=node` + `landing_node_key`（不可变）、候选只含前缀+固定落地、稳定 slot/path_key、刷新与探测解耦、按链共享选择、`chain.node_switched`、`node.tier_changed`、T1/T2/T3 质量分层与分层调度、节点质量展示字段、三 Tab 页面/节点区块/端口分组/最快代理快捷入口、mock/Playwright 与真实 sing-box e2e（`TestNodeChainVerticalSlice`、`TestNodeTierScheduling`）。详细压测数据见 `docs/plans/node-chain-loadtest.md`。

压测暴露的关键点：

- 两个真实订阅合计 **292 个唯一节点**；`probe_interval_s=300` 下节点 sweep 一轮约 **54s**（158 成功 / 134 失败），因此 512 预算不够，已放宽到 4096（2026-12-25 第二次复核恢复该有依据上限）。
- 292 条 node 链（K=4、max_hops=2）创建 p50 **0.12s**、p95 **0.18s**；引擎 **2336 outbounds**，构建/就绪等待约 **2.5s**。
- 292 条链并发探测（16 并发、3s 超时）总墙钟 **161s**，单链 p50 **8.3s**、p95 **12.3s**；候选 676 healthy / 492 degraded；抽检 200 个候选落地不变量 0 违规。
- 连续 4 轮节点 sweep 后 tier 分布 T1=23 / T2=166 / T3=103，升降级在真实节点上生效；T2 候选探测任务在 292 节点规模下接近/超过 300s 周期，需要继续调参或评估 shadow 引擎。
- 当前未完成：节点健康探测本身的按 tier 拆分（仍全局 `probe_interval_s`）、真实后端页面闭环、`next_probe_at` 展示字段填充。

### 2026-12-24 修订：候选与刷新时间一次提交 / 慢刷新节奏

- `app.Store.ReplaceChainCandidates(ctx, chainID, candidates, refreshedAt *time.Time)` 取代独立的 `SetChainCandidatesUpdatedAt`；`adapters/store` 在同一个 `inTxOrSelf` 事务内完成校验、删除缺失路径、临时负槽位、upsert 与可选 `UPDATE chains SET candidates_updated_at=?`（`RowsAffected==0` → `ErrNotFound`）。打戳失败使整笔事务回滚：旧候选（ID/slot/健康）与旧时间保留，重试成功后未变路径保留原 ID。node 调用方传注入时钟时间（创建/更新、手动、目录刷新、慢刷新），auto 与 auto→fixed 清空传 nil；非 nil 零时间被拒绝，不再隐式取存储时钟。
- 返回值 `changed` 只描述已提交的活跃 `path_key` 集合是否改变：失败返回 `false`+错误；成功但集合未变仍写时间，且手动刷新仍清 `nodeFlights`、只有 `changed` 才 `catalog.Refresh`；目录刷新有失败仍不记录指纹、下次可重试；策略发布不在 SQLite 事务内调用。
- 慢刷新以最后成功刷新时间判断到期（`max(10×探测间隔, 600s)`，默认 50min）。固定时钟下 T2 三轮相隔约 5 分钟累计替换为 1、1、1（只第一轮真正替换），探测继续；达到下一慢周期再替换一次；慢刷新失败不推进时间，下一轮仍到期可立即重试。`stats.chainsRefreshed` 仍只在 `changed` 时计数。
- `policyRevision` 结论：`Chain.CandidatesUpdatedAt` 仍参与 `PolicySnapshot` 的规范化哈希，所以单纯推进时间会改变策略 revision（`/snapshot` 的 revision/ETag 随之变化，这与快照正文包含该时间一致，契约本身未改）。`EngineHash` 只看 builder/singbox/dns/outbounds，不读 revision/时间；`EngineService` 在 hash 相同且 ready 时短路，故不触发 `Apply`/`engine.rebuilt`，独立 `Reconcile` 同样不重建。测试见 `app` 的 `TestNodeChainRefreshTimestampDoesNotRebuildEngine` 与 `runtime` 的 `TestBuildSpecIgnoresNodeChainRefreshTimestamp`。

### 2026-12-25 修订：节点自动访问优化（node access，已随 `v2026.12.26` 上线）

本节取代 v1「普通节点透明选路不在范围」的旧条款，实施依据为 `~/.codex/plans/proxy-pool-90fdec0/node-access-plan.md` 与 `node-access-design.md`。已随 `v2026.12.26`（commit `73a6795`）**提交、打 tag 并上线**；验收结果与对照表以任务交付记录为准，本节不预写未跑通的结论。

- **产品行为**：普通端口只选落地节点；程序按落地自动维护 managed node 链（`managed=1`、`mode=node`、`filter={}`、`min_hops=1`、`max_hops=2`、`candidate_limit=4`；库内名 `__node_access__:<L>`，API/UI 显示 `node-access:<L>`），按需、有界地生成候选、探测并用现有算法（P95/EWMA/失败惩罚/驻留 120s/冷却 60s/容差滞回）选择。用户无需建链、选链或配置中转；`specify` 账号绑定和节点选择器保留，同端口不同账号绑定不同落地时各自优化、绝不互换落地。
- **自动管理**：`app.NodeAccessService`（`internal/app/node_access.go`，装配为 `a.NodeAccess`）提供 `Reconcile`/`View`；需求来源为 `specify` 启用账号的 node target 与普通端口实际用过的落地（runtime `LandingDemand`，最多 128 个、TTL 15min）；受管链上限 512（`NodeChainOutboundBudget/(candidate_limit×max_hops)`，commit `3053311`），与显式 node 链共享 outbound 预算 `NodeChainOutboundBudget=4096`（统一按 `candidate_limit×max_hops` 预留），新增有效显式引用与 `Reconcile` 在同一串行预算门禁下检查、超限不提交、重复引用只计一次；删除失败时按实际成功释放的容量重算是否可创建（不超预算，故障消失后下一轮收敛）；超限按 pinned → 直连异常或偏慢 → 最近使用截断并给出 `reason_code=cap_exceeded`/`budget_exhausted`；`Managed` 统计按 Reconcile 后实际存在的受管链数返回；库内名 `__node_access__:<L>` 在旧库已有同名用户链时稳定避让 `#2/#3...`（用户旧保留名记录可禁用/改名，不覆盖/删除/擅改用户链）；同落地唯一（部分唯一索引 + 应用层兜底）；显式链独立，不被借用、覆盖或二次优化（用户显式链即使显示名与 `node-access:<L>` 相同也保留）；`Reconcile` 由 scheduler job `node_access.reconcile`（10s，节流/单飞）驱动，候选与刷新时间同事务，有变化只调用一次 `catalog.Refresh`。
- **运行时**：`resolveNodeAccess`/`evalNodeAccess` 复用 `domain.SelectNodeAccessCandidate`（显式链 `SelectNodeChainCandidate` 语义不变）、`n:<chainID>` 选择状态与同一有效引擎代的「tag 存在 + path 身份匹配」校验（`outboundView`/`candidateReady`/`fixedChainReady`，`EngineSpec.CandidatePaths`）；候选探测走 `DialChainCandidate`（校验 PathKey）而不是裸 `DialTag`；无 managed 路径时仅在同一落地可路由时回退 `n:<L>` 直连；落地禁用/缺失或 health down 且无近期成功端到端路径时报错，不换落地。`random`/`sticky` 冷启动无候选时先拒绝连接并按过滤规则登记有界探索需求（每次最多 1 个、多候轮转、禁用/过滤掉的不登记），新成功样本出现后才放行。`RouteDecision`/`DialRoute` 增 `Managed`/`Hops`，连接记录与节点详情使用同一来源路径；显式链内部每跳不再展开。
- **健康与探测分离**：节点 health 仍由节点探测（直连）与被动拨号维护；路径探测只写 `chain_candidate_health`。managed 链探测中落地只要求存在且未禁用，直达候选真实直连探测，中转候选走各自 tag；直连失败只记 direct 候选健康，不阻断中转探索。落地 T3 不影响 managed 链的候选探测（按 T2 调度；显式链 T3 仍跳过），新建 managed 链首轮不受槽位/到期限制。落地直连 down 时，独立有效端到端样本可恢复该落地可达性（`reachable` 覆盖，仅用于健康门禁，不绕过其它过滤轴）。可达性检查（`ReachabilityService`）改走该落地当前有效路径（`DialNodeAccess` 或等价），不写回 health/path health。
- **API/视图**：`Chain.managed` 只读；`GET /chains` 默认只返回显式链（`include_managed=true` 才含 managed）；managed 链 PATCH/DELETE 返回 409；新增 `GET /nodes/{key}/access`（`NodeAccessView`）返回当前选择、直连基线、路径延迟、可比收益、候选与原因码；`DialRoute` 增 `managed`/`hops`。字段与语义见 `docs/api.md` 与 `backend/api/openapi.yaml`。
- **前端**：节点详情新增「自动路径优化」区块（`NodeAccessSection`），普通节点无需建链即可见；当前路径来自服务端选路状态，不自行重算最佳路径，也不用所有候选最小值冒充当前路径延迟；空态不再要求创建链路。
- **测试与文档落点**：runtime/domain/app/store/httpapi 单测、`backend/tests/e2e/node_access_e2e_test.go` 真实转发 E2E（验证实际经过的中转/落地、连接记录与 access 视图）、前端 vitest/Playwright；文档同步 `docs/architecture.md`、`docs/data.md`、`docs/engine.md`、`docs/api.md`、`README.md`、`.dsh/skills/proxy-pool-ops/SKILL.md` 与本文件。门禁按 `node-access-plan.md` 第 5 节执行。

### 2026-12-25 复审修复（7 项）

依据 `~/.codex/plans/proxy-pool-90fdec0/node-access-review/README.md` 与复审测试（`replay.sh`）：

1. **槽位复用/待重建路径身份**：`EngineSpec.CandidatePaths` + `outboundView`；路由、可达性、`DialChainCandidate`、`NodeAccessRuntimeView.CandidateReady`、`DialNodeAccess` 共用校验；待重建期间只用已验证路径，无路回退同落地直连或明确不可用；已有连接保持旧代路径。
2. **过期样本**：`domain.CandidateSampleFresh`/`CandidateSampleLatency`/`CandidateSampleExpired` 为唯一“近期成功样本”规则（有效期按实际分层调度推导（第二次复核定稿为 `NodeChainCandidateSampleTTL`））；落地恢复、候选评分、驻留/转换原因、探测聚合、详情/收益共用；失败后旧 EWMA、显式 stale、过期样本均不能证明 down 落地或产生收益；历史 EWMA 保留统计/评分。
3. **冷启动探索**：runtime `recordExplorationDemand` 在普通 entry 空候选时按 `Filter.MatchesIgnoringHealth` 找“仅因直探 down 被排除”的节点，有界登记 `LandingDemand`；app `Reconcile` 照常受 cap/预算/去重约束，T2 探测成功后 `reachable` 使后续连接经中转成功；不放开全体 down 节点、不做全节点两两测速。
4. **前端刷新**：`nodeAccessQueryOptions` 增加 `refetchInterval: 15_000`（抽屉/组件卸载自动停止）；`realtime.ts` 的 `refreshNodeAccessView` 在 `chain.node_switched`/`node.health_changed`/`probe.sweep_finished`/`stream.gap` 时先 `cancelQueries` 再 `invalidateQueries`，初始 GET 在事件到达时被取消并重取。
5. **收益口径**：`View` 只对两侧都满足 `CandidateSampleLatency` 的近期成功样本计算 `gain_ms/gain_percent`；失败/degraded、显式 stale、过期样本 → 双 null，`reason_code`/`detail` 给出 direct_unavailable / direct_unmeasured 及“过期/不可比”原因；`direct`/候选列表同时按有效期标 `stale`。
6. **共享预算**：`node_chain_budget.go` 定义 `nodeChainBudgetGate`（App 内共享互斥）与 `checkReferenceBudget`；chain create/update、entry create/update、account create/update、`Reconcile` 都纳入同一预算判断；引用按集合去重（重复引用只计一次），写入/门禁在提交前完成，超限返回 409 且不提交；预算常量保持/恢复 4096（见 §1 表格 #8 与第二次复核）。
7. **受管命名/统计**：`nodeAccessInternalName`（保留前缀 `__node_access__:`，用户创建/改名该前缀被拒绝）作为库内唯一名；`ChainDisplayName`/API 输出显示 `node-access:<L>`；用户显式链同名可共存且 Reconcile 不覆盖/删除；`Reconcile` 结束时按实际存在的 managed 行重算 `result.Managed`，创建失败不误计。

回归测试落点：`runtime/node_access_regression_test.go`（槽位身份、待重建拨号/探测、过期恢复、冷启动需求）、`domain/node_access_test.go`（共享样本有效期与评分）、`app/node_access_regression_test.go`（收益/详情、受管命名与统计、引用预算写入与去重）、`store/node_access_restart_test.go`（重启后过期路径不可用/新鲜样本恢复）、`tests/e2e/node_access_regression_test.go`（真实 sing-box 待重建换路、冷启动自动探测与真实转发）、前端 `NodeAccessSection.test.tsx`（事件先到取消重取、15s 轮询配置）。复审脚本 `replay.sh` 应全绿。

### 2026-12-25 第二次复核修复（6 项）

依据 `~/.codex/plans/proxy-pool-90fdec0/node-access-recheck/README.md` 与 `replay.sh`：

1. **样本有效期对齐实际分层调度**：新增 `domain.NodeChainSchedulingTier` / `NodeChainCandidateSampleTTL`，有效期 = 3 × 实际调度层探测周期（T1 180s、T2 900s、managed T3 按 T2 900s、显式 T3 2700s），不再由全局 `probe_interval_s`/auto 间隔决定。探测写入/选路/聚合、runtime 选路与预测视图、节点详情、链/快照读视图共用同一规则；停机/重启超过该有效期仍拒绝旧成功样本恢复 down 落地。连续调度下 T1/T2/managed T3 在短/默认 settings 周期中保持新鲜。
2. **禁用节点立即生效**：`ReachabilityService.Check` 启动与执行前检查节点存在且启用，禁用返回 `target_unavailable`、不建操作/不发请求；HTTP 处理器在创建 Operation 前本地拒绝禁用节点（503）；runtime `DialNodeAccess` 每次拨号先按当前策略验证落地未禁用/存在，即使旧引擎代仍带 `n:` 标签也不出站。旧检测结果保留可读。
3. **预算恢复 4096 与统一预留**：`NodeChainOutboundBudget` 恢复 4096；`domain.NodeChainOutboundCost` 对 node 链统一按 `candidate_limit × max_hops` 预留（`hops` 为只读选中视图，短 hops/历史记录不少计）；链写入、首次引用、更新、Reconcile 与预算检查全部共用。旧验收 `TestReviewBudget` 修正为边界内成功（含 managed 后 63 条 64 成本链，实际预留 4040/4096）、首笔新增超限写入 409 → 不提交、库中引用数不变、受管链不被挤掉、重复引用只计一次；项目测试同时用真实 `BuildSpec` 断言 64 条短 hops 链实际产生 4096 个 `ac:` outbound、第 65 条被拒。
4. **详情预测下一条连接**：把 managed 选择计算提取为 runtime 只读函数 `computeNodeAccessSelection(policy, health, tags, chain, now, currentSelection)`（含当前引擎代、样本时间、驻留 `since`、冷却 `lastSwitch`、容差、调度层 TTL），`evalNodeAccess` 与 `NodeAccessRuntimeView` 共用；`NodeAccessRuntimeView` 返回 `Evaluated=true` 的预测 `CurrentPathKey`，详情在 `Evaluated` 时直接采信该预测（旧/假引擎无该能力时保留无状态回退），不再用缓存旧路径覆盖实际下一条连接；读视图不写选择状态、不发事件、不登记需求。
5. **删除失败不占用未释放预算**：`Reconcile` 删除阶段后按存储中实际剩余 managed 行重算已用 cap/预算，计划创建仅在真实剩余容量足够时才执行；删除失败时不超额创建，返回错误并保留旧链，故障消失后下一轮成功删除旧落地链、创建新落地链并在预算内收敛。
6. **旧库保留名避让**：`validateUserChainRename` 仅对改名进行保留前缀检查，旧库已有的 `__node_access__:*` 用户链可禁用/改名（改名进入保留命名空间仍拒绝）；`nodeAccessInternalNameFor` 在库内名被占用时按 `#2/#3...` 稳定避让，Reconcile 创建时使用避让名，既有用户链不覆盖/删除/修改；`ChainDisplayName` 仍显示 `node-access:<L>`。

回归测试落点：`domain/node_chain_schedule_test.go`（调度层 TTL/成本）、`runtime/node_access_regression_test.go`（T1/T2/managed T3 TTL、禁用窗口 DialNodeAccess、只读预测含驻留与过期中转）、`app/node_access_regression_test.go`（连续 T1/T2/managed T3 探测与停调度过期、View 分层 TTL、旧保留名用户链、预算）；`app/reachability_test.go` 与 `httpapi/server_reachability_test.go`（禁用本地拒绝/旧结果保留）；`store/node_access_recheck_test.go`（真实 BuildSpec 4096 预留、删除失败预算与下一轮收敛）。`node-access-recheck/replay.sh` 与修正后的 `node-access-review/replay.sh` 均应全绿。

### 2026-12-26 第三次复核修复（4 项）

依据 `~/.codex/plans/proxy-pool-90fdec0/node-access-third-review/README.md` 与 `replay.sh`：

1. **中途禁用不再覆盖已通过检测**：探测执行层保留本地策略不可用错误（`app.CodeTargetUnavailable`）：`ProbeReachabilityTarget` 在 dialer/dial 返回该码时返回错误而非 per-target fail；`ProbeService.ProbeNodeTargets` 遇本地策略中断立即取消其余目标并终止批次，`ReachabilityService` 返回 `target_unavailable`、保留旧结果与时间戳且不发布 `node.reachability_checked`。真实目标的 HTTP/网络错误仍按原分类处理；不依赖写库前节点是否已重新启用。
2. **未引用显式链不再挤占探测名额**：`ProbeNodeChainsForTier` 先收集全部到期链，有到期链才加载完整快照，按引用集合过滤掉未引用显式链后再应用 `nodeChainMaxDuePerTick=32` 上限；真实需求超限时按 `Health.CheckedAt` 最久未测优先（缺失最早、同值按 ID 稳定）。（第四轮补充：应用上限前还按本轮快照过滤缺失/禁用落地及显式链落地 health 不可用的链，managed 链落地直连 down 仍保留；锁内复查不删。）空轮保持轻量读取，不增加样本寿命。
3. **显式 node 链配置与候选同事务**：新增 `Store.UpdateChainWithCandidates`（真实 SQLite 同一事务内更新链行并替换候选/刷新时间，失败整体回滚）；`ChainService.Update` 对 node 链在预算锁内读配置/健康并调用该原子方法，事务完成后才释放预算。失败时配置、revision、候选、`candidates_updated_at` 与预算预留均保持原值；重试成功后释放的容量才允许 Reconcile 接纳新的 managed 链。
4. **旧库已超额时允许净减容**：预算校验统一比较「已提交旧总量 → 写入后新总量」（`nodeChainBudgetChangeError`）：旧总量已超过 4096 时只允许不增容的改动（禁用/缩容链、移走昂贵引用、重复引用等不增加预算的写入），增加仍 409 拒绝；一旦回到限额内恢复常规绝对校验。链更新与 entry/account 引用写入共用同一新旧总量规则（`referenceChainSets` 一次遍历同时得到当前全集与排除被更新行后的集合）。

保留 4096 上限与前三轮行为验收。回归测试落点：`adapters/probe/target_test.go`（本地策略拒绝错误类型）、`app/reachability_test.go`（批次中断保留旧结果/无完成事件）、`app/node_access_regression_test.go`（未引用链不占名额、超限最久未测优先、旧库净减容与增加拒绝）、`adapters/store/node_access_recheck_test.go`（缩容失败原子回滚与重试接纳 managed）；`node-access-third-review/replay.sh` 应 exit 0。

### 2026-12-26 第四次复核修复（4 项）

依据 `~/.codex/plans/proxy-pool-90fdec0/node-access-fourth-review/README.md` 与 `replay.sh`：

1. **目录刷新不再把已缩容候选写回**：新增 `Store.ReplaceNodeChainCandidates(ctx, chainID, expectRevision, candidates, refreshedAt)`，在同一事务内校验生成候选所用链 revision 后再替换候选/刷新时间；`replaceNodeChainCandidatesWithSnapshot` 携带调用方链 revision 写入，过期 catalog/慢刷新快照得到 precondition 冲突而不覆盖已提交的缩容结果。`CatalogService.refreshNodeChainCandidatesForCatalog` 把冲突视为失败刷新、不推进 `nodeCatalogFP`（下次刷新重读重算收敛）；`RefreshCandidates`/慢刷新/`ensureManagedCandidates` 同样不把冲突记为成功。不改变链锁/预算锁顺序。
2. **本地策略中断批次时拨号同步停止**：`probe.Prober.ProbeReachabilityTarget` 的 `http.Transport.DialContext` 不再使用 net/http 以 `context.WithoutCancel` 派生的拨号上下文，改为直接绑定本次探测的 `pctx`；批次取消（如兄弟目标本地 `target_unavailable`）或总超时时，在途拨号随 `pctx` 结束，全局探测并发槽位及时释放。真实目标网络/HTTP 错误仍按 per-item 分类，本地策略拒绝仍整批中止并保留旧结果。
3. **不可探测落地不占调度名额**：提取共享 `nodeChainLandingProbeable`（缺失/禁用落地不可探测；显式链要求落地 health 可用；managed 链允许落地直连 down 以继续中转探测），`ProbeNodeChainsForTier` 在应用 32 条上限前按本轮快照过滤未引用链和不可探测落地链，锁内仍按最新配置/health 复查；保留每 tick 32 条上限、最久未测优先、空轮轻量读取及现有样本有效期，落地跳过统计/摘要日志保留。
4. **显式 node 链创建原子**：`CreateChainWithCandidates` 纳入 `app.Store` 必需接口（删除可选 `NodeAccessChainCreator` 兼容分支），显式 node 链创建与 managed 链创建统一走同一事务（配置 + 初始候选 + `candidates_updated_at`，预算锁覆盖事务）；候选写入失败整笔回滚，不留空链、不占预算，同名重试成功。更新仍用 `UpdateChainWithCandidates`。

回归测试落点：`adapters/store/node_chain_fourth_regression_test.go`（revision 冲突、catalog 过期刷新不覆盖/不记指纹、创建失败回滚同名重试）、`adapters/probe/target_test.go`（探测拨号随 pctx 结束）、`app/node_access_regression_test.go`（禁用落地不占槽位）；`node-access-fourth-review/replay.sh` 应 exit 0，前三轮 replay 与全套门禁保持通过。

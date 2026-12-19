# 节点链路压测优化建议评审

评审对象：`docs/plans/node-chain-loadtest.md` 的「优化建议（P0/P1/P2）」
评审基准：`docs/plans/node-chain-optimization.md` 硬约束 + 当前工作树实现
结论：**CHANGES_REQUIRED**。方向正确，但 P0-1 的事实依据不成立且违反设计约束；P0-4 与已定设计冲突；P0-2/P0-3 可先做但需按下面收紧；P1-6/P1-7/P1-8 需重写或推迟。

## 一、与代码/数据的事实核对

1. **492 degraded 归因不成立**。`probeNodeChainLocked` 只在 `!nodeHealth.Usable(landing)` 时跳过（`backend/internal/app/node_chain_probe.go:197`），而 `Usable` 仅排除 `down`（`domain/health.go:26`）。同报告写明 sweep 后健康分布 healthy=158/degraded=31/down=103：103 个 down 落地已被跳过，degraded 落地只有 31 个，31×4=124 个候选，不是 134×4≈536。更矛盾的是「292/292 成功」且 1168 个候选全有 healthy/degraded 状态——若 103 条 down 落地被跳过，最多只有 189×4=756 个候选有样本。报告把不同时间点的快照混在一起了。需重新用「按落地健康分组的候选探测计数」验证，否则不能得出「492 主要来自失败落地」和「省 40%」。

2. **重复读取/推送属实，且比描述更严重**。每条链都 `ListNodeConfigs`（`node_chain_probe.go:178`）+ `GetHealthIndex`（:193）；链尾 `PublishPolicy` + `PushPathHealth`（:337-340），两者分别触发 `BuildPolicy`/`pushAutoChainRuntimeStateWithEval`，后者会遍历全部 chain 取候选健康并评估全部 node 链（`catalog.go:348-383`）。292 条链 ≈ 292 次全量重建 + 2×292×292 次评估，O(N²)。此外每条链还查 `GetChainCandidateHealth` 2 次、候选逐条事务写。

3. **并发确实叠加**。sweep 自建 `probe_concurrency` 并发（`probes.go:378`）；T1/T2 各 16（`node_chain_probe.go:83-85`）；auto 链按 `probe_concurrency` 起并发且未 clamp 到 16（`probe_auto_chain.go:131-137`）；手动 probe 也可同时跑。T3 job 当前是 no-op，不贡献并发。总和可超过 `probe_concurrency`。

4. **T2 超过 300s 缺乏数据支持**。292 条链全量 16 并发 161s，T2 只有 166 条（T1=23/T3=103），理论约 90s；gocron 用 `LimitModeReschedule`（`scheduler.go:323`）同 tier 不会叠跑。除非与 sweep/T1 争抢或慢刷新，否则没有「接近/超过 300s」证据。应先加阶段耗时日志再定 600s。

5. **sweep 54s 的拆分收益未证明**。292/16×3s=54.75s 已是超时上限；失败探测占大头，且 `Sweep` 后逐节点 `applyOutcome` 里又 `GetHealthIndex`（`probes.go:257`）并串行写库/评估 tier，是另一个 O(N²)。profile 在 Probe 内另起 timeout（`adapters/probe/probe.go:143-151`），geo 是批量调用；在未分段计时前，不能断言「拆 profile/geo 能明显缩短」。

## 二、逐条评估

**P0-1 跳过非 healthy 落地：必须改。** 设计硬约束 #11 只规定「落地 down 跳过」，且明确「degraded 仍可用」是节点路由语义；`stale` 也只加罚不改变可用性。按建议在 `state!=healthy || FailStreak>0 || stale` 时跳过，会让仍被路由使用的落地链不再更新路径健康，候选转 stale、恢复时无实测数据，也可能在节点恢复后因候选陈旧误选/误发 `chain.node_switched`。应改为：跳过「不可路由」候选——任一跳节点 down/disabled/缺失（`autoChainHopsUsable`，`domain/auto_chain.go:186-215`）的路径本就不可能被选中，探测是纯浪费；degraded 落地/中转仍照常探测。加上对候选 `down` 状态按 `CooldownUntil` 退避、到期做恢复检查即可。

**P0-2 消除重复读取/推送：可做，但要改方案。** 移除链尾 `PublishPolicy` 本身安全：候选集合未变，GET /chains 的 hops/候选来自 store 的 `populateAutoChainHops`（`app/chains.go:106-150`），不读 runtime policy；但必须保留路径健康推送和选择评估，否则 runtime 选路与事件不更新。建议不要「每轮一次全量 PushPathHealth」简单合并（会把 T2 166 条链的事件/选路延迟到整轮结束），而是给 runtime/engine 增加按链增量更新 `SetChainPathHealth(chainID, ...)` + 单链 `EvaluateNodeChainSelection`，或在分块/时间片后推送；每轮只加载一次 settings/configs/health/routes/tier 快照，传给各链。候选健康批量写入必须在同一事务内补上设计 #12 要求的守卫：链存在、`mode=node`、`landing_node_key` 未变、路径 active（当前 `store/chain_candidates.go:253-313` 只校验 active）。同时，探测/刷新与 `ChainService.Update` 目前没有共享 per-chain 锁（`chains.go:263-331` 无 `lockNodeChain`），这是做批处理和并行前的前置修复。

**P0-3 全局信号量：可做，但要补清规则。** 信号量只能在真正调用 `Prober.Probe` 的叶子处获取，绝不能在持有槽位时再等链锁/另一个槽（尤其 P0-4 并行候选时，否则 16 个 worker 各持 1 槽等 4 槽会死锁）。需定义优先级类别与防饿死：节点 sweep（健康唯一权威、影响 T3 恢复）与 T1/手动优先，T2/auto 次之；不能只写「T1 优先」。容量按 `probe_concurrency` 计「一次 Probe」，不是 HTTP 请求数；auto 链也要接入并 clamp。context 取消时要正确释放。

**P0-4 同链候选并行：本轮不做。** 与设计决议 #8「同一链/同一落地候选串行」直接冲突；且当前「同一落地串行」跨链都未真正实现（只有 per-chain 锁，tier job 可并行探测同一落地的多条链）。并行探测同一落地会互相争抢带宽/连接，使候选延迟失真、超时率上升，可能把健康路径打成 degraded；单链 p95≈3s 只在全局池空闲时成立，总吞吐仍由全局并发决定。若要做，须先改设计文档，并明确样本按索引收集、全部样本结束后再统一写库/评估，避免竞态与事件错乱；建议放到 P0-2/P0-3 压测之后再评估，或仅允许同链 2 路并发并做对照。

**P1-5 选择性探测：可推迟。** 当前 stale 阈值固定 `3×nodeChainProbeInterval`（`node_chain_probe.go:291`），选择性跳过会让未测候选更快 stale，从而改变选路和事件；必须保证当前路径每轮必测、down 候选 cooldown 到期必做恢复探测。先做 P0-2/P0-3 后再设计轮转。

**P1-6 到期时间/T2 600s：暂缓。** 见事实核对 4；若将来调整，stale 阈值、慢刷新周期、T3 恢复都要按 tier 周期联动，否则恢复/检测时延恶化。先加耗时观测与抖动即可。

**P1-7 tier 感知 K：需重写。** 不能按 tier 改用户配置的 `candidate_limit`（2..16，设计 #8）：候选集合变化会触发引擎重建、预算/UI 与实际不符；应改为「按 tier 决定本轮探测哪几条候选/探测预算」，不改变候选集合与 K。

**P1-8 节点 sweep 按 tier 拆分：需重写并后置。** T3 恢复目前依赖 300s sweep（T3 job 是 no-op）；若把 T3 改成 900s 轻量任务，恢复时延最多恶化到 900s。T3 恢复探测不能只做 TCP 连通（无法证明代理可用，违背「节点健康唯一权威」），仍需经 outbound 的短超时端到端探测；profile/geo 拆分还会延迟纯度与 tier 更新。应先修 sweep 内 `applyOutcome` 的 O(N²) 读取与串行写库，加分段计时，再决定 T3 用 300s 轻量（不带 profile/geo）还是更长周期。

**P1-9 自适应超时：暂缓或加护栏。** 首次/无样本候选必须用配置超时；节点 sweep 不应用；收缩不得低于配置值的一定比例且应基于足够样本，否则会把慢而健康的节点误判为失败，与「单次 timeout 不误杀」相冲突。

**P1-10 评分增强：与 v1 非目标冲突。** 设计明确 v1 不做 jitter/负载进分、探索位；需先改设计。tier 作为中转先验可另议，但不得改变候选集合（避免重建）。

**P2**：11 shadow 引擎是 v1 非目标，留到 500+ 节点或 K 增大后；12 前缀缓存收益低（生成 p95 0.18s）；13 可观测性应提前到首批，作为其余优化的验收前提。

## 三、推荐首批实现清单

1. `app/node_chain_probe.go`：每轮加载一次 settings/configs/health/routes/tier；`probeNodeChainLocked` 接收快照；删除链尾 `PublishPolicy`；候选健康按链批量事务写；跳过任一跳 down/disabled/缺失的候选（不跳 degraded 落地）；保持 down 落地整轮跳过与 suspect 轮丢弃语义。
2. `app/catalog.go` + `runtime/node_chain.go`：新增按链增量路径健康推送/单链选择评估（或分块推送），保证写库提交后再评估、`chain.node_switched` 不延迟到整轮且无事件风暴。
3. `app/probes.go`：全局探测信号量（叶子获取、优先级/防饿死、context 释放）；sweep/auto/手动/T1/T2 全部接入；修 sweep `applyOutcome` 逐节点全量读健康。
4. `store/chain_candidates.go`：`SetChainCandidateHealthBatch`（单事务 + 链/模式/落地/active 守卫）；`app/chains.go` 与探测共享 per-chain 串行。
5. `scheduler`：先加每轮 tier job 的链数/探测数/耗时/跳过原因日志与压测脚本，不改周期。

验收测试：`node_chain_probe_test` 新增「degraded 落地仍探测」「down 落地跳过」「down 中转候选跳过」「每轮只读一次 configs/health」「每轮/每链推送与评估次数」「批量写守卫」「信号量并发上限、优先级与无死锁」；`go test -race`；`TestNodeChainVerticalSlice`、`TestNodeTierScheduling`、`TestProbeNodeChainsForTierFiltersReferencesAndTiers` 全回归；补 T3 恢复时延回归测试。风险重点：批量/延迟推送导致选路与事件滞后；全局信号量优先级造成 T2/手动饿死；per-chain 锁与 `Update` 竞态；stale 阈值与探测周期联动；同一落地多链并行探测的测量偏差。

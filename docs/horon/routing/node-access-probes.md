---
paths:
  - backend/internal/app/node_access_probe.go
  - backend/internal/app/node_access_probe_select.go
  - backend/internal/app/probe_sweep_direct.go
  - backend/internal/app/node_access_candidates.go
  - backend/internal/app/node_access_flight.go
  - backend/internal/adapters/probe/dialers.go
  - backend/internal/app/catalog.go
---

## 概要

- 巡检直连复用（`nodeSweepSampleForDirectCandidate`，`app/probe_sweep_direct.go:23-44`）：折中代价是让 sweep 结果参与路径健康，必须严格同口径。成功样本要求 `outcome.LatencyTargetIndex==1`、候选侧只有 1 个目标且 `outcome.LatencyURL` 等于该目标（路径探测 `chainCandidateProbeOptions` 只取全局心跳列表首项、跳过画像，未配置首项时为空，`app/probes.go:209-217`）；失败样本要求 `opts.TimeoutMS`（`<=0` 按 8000ms 兜底）≥ `settings.ProbeTimeoutMS`（`<=0` 按 8000ms）且非 `isNodeChainProbeInfraFailure`。`errs[i] != nil` 在 `recordSweepDirectCandidateSamples` 过滤，`result.Suspect` 整轮在 `Sweep` 调用点提前返回不写（调用点 `app/probes.go:512,937`）。
- 写入按落地键（`app/probe_sweep_direct.go:51-185`）：`ListNodeAccessLandings`（`:87`）与 `ListAllNodeAccessPaths`（`:106`）每次调用各只读一次；`pending` 按 `landing` 字典序排序（`:127`），筛出该落地 active 单跳直连路径 `[L]`（`:116-123`）；逐落地 `lockNodeAccessLanding`（`:152`）锁内重读 `GetNodeAccessPathHealth`（`:153`），与路径自测共用 `applyNodeAccessCandidateSample`（同一套 `applyNodeAccessPathProbe` 与 `NodeAccessCandidateCooldown` 退避，`app/node_access_candidates.go:187-204`）并标 `Source="sweep"`（路径自测在写库前循环里传 `"active"`，`app/node_access_probe.go:885`），经 `SetNodeAccessPathHealthBatch` 写（key 为路径 `Tag`）；`ErrNotFound`/`ErrConflict` 静默跳过，其它写错误只写进程 debug。写完后有变化调 `catalog.PushNodeAccessPathHealthBatch(written)`（`:180-183`），落地 `tag` 为 `n:<L>`（直连路径）故 health index 直接以该 tag 为键。
- `PushNodeAccessPathHealthBatch`（`app/catalog.go:882-935`）：去重 `landing` 后按字符串排序，**一次** `ListAllNodeAccessPaths` 收集这些落地 active 路径健康到 `PathHealthIndex`（键为 tag），**一次** `UpdatePathHealth`（不支持增量回退一次全量 `pushNodeAccessPathStateWithEval`），逐落地 `EvaluateNodeAccessSelection`（有真实切换才发 `node.access_path_switched`）并为每个落地发 `node.access_measured`（data 仅 `node_key`、`measured_at`），末尾 `notifyFailover`/`notifyFailoverRetest`/`wakeNodeAccess` 各一次；入参空或 `engine==nil` 直接返回。单落地路径探测后用 `PushNodeAccessPathHealth(landing)`（`app/catalog.go:843-875`），逻辑同理但只读该落地健康。
- 分层直连让位（`app/node_access_probe.go:746-763`）：只在 `mode==nodeChainProbeTier` 下，对 `len(Hops)==1 && Hops[0]==landing` 且 `!nodeAccessPathExploration`（存在健康记录、`CheckedAt != nil` 且 `now-CheckedAt < staleAfter`，`:90-98`）的路径跳过；不看 `Source`（active 自测够新同样复用）；不区分 fresh 来源地计入 `candidatesReusedSweep`（`:758`），并从传给 `selectNodeChainProbeSet` 的 `selectUsable` 集合移除（`:760`），所以不计 cooldown/budget 跳过、不占 2 个名额。手动探测（`ProbeNodeAccessLanding`/`MeasureNow`）走 `nodeChainProbeManual` 不移除直连（`:468-477`）。原 `usable` 不改动，后面聚合落地健康仍用完整 `usable`（含被跳过的直连）。
- 0 次探测与聚合分支（`app/node_access_probe.go:770-790,901-921` 及协调器回调 `:576-593`）：
  - `len(usable)==0`（没有任何可用路径）：`:770-774` 只把 `round.advanced` 置 true，不走 cooldown 分支；之后 `selection.probes` 为空跳过循环，因 `len(selection.probes)==0` 不触发 `:833` 的全跳过早退，最终用 `newHealth` 聚合落地健康写 `SetNodeAccessLandingHealth`（`:912-915`）并推 `PushNodeAccessPathHealth`（`:919`）。`len(usable)>0` 但直连被移除后 `selectUsable` 变空时，`len(selectUsable)>0` 为 false 同样进 `else`（`:784-788` 置 `round.advanced=true`）走上述聚合落库；协调器回调里 `cache := usable && round.samples > 0`（`round.samples` 为本次真实样本数），所以 0 样本轮 `advanced` 最终为 false、不推进 single-flight 调度起点（`:578-579`）。
  - 若 `len(selectUsable)>0 && len(selection.probes)==0 && selection.skippedCooldown==len(selectUsable)`（剩余可选路径全在 cooldown，`:775`）：`zeroProbeCooldown=true`、`round.advanced=false`、**不写路径健康也不写落地健康**直接返回 `aggregate`（`:779-783`）；协调器把 `nextDue` 设为 `now + min(max(earliestCooldown-now,0), tierInterval)`（`:581-591`）。
- 候选探测门槛与锁（`app/node_access_probe.go`）：
  - 落地可探测 `nodeChainLandingProbeable` 只看落地 config 存在且未禁用、不看直连节点健康（`:207-216`）；`nodeAccessPathHopsUsable` 要求各跳存在未禁用，中转跳另需 `health.Usable`（unknown/无记录为 true，仅 down 不可用），末跳落地不查健康（`:641-658`）。
  - 锁已合并为包级单锁 `lockNodeAccessLanding(landing)`（`app/node_access_locks.go:11-29`）：`executeNodeAccessFlight` 拿锁后重读 `GetNodeAccessLanding`（`ErrNotFound` 时 `nodeFlights.forget(landing)` 并经 `mapStoreErr` 返回 `not_found`，而锁内复核落地被禁用才走 `landingUnavailableError` 返回 `target_unavailable`，见 `app/util.go:61-76` 与 `app/node_access_probe.go:924-930`）与 configByKey/health 复核，再在锁内调 `probeNodeAccessLandingLocked`（`:572-633`）；`probeNodeAccessLandingLocked` 本身不查 `Enabled`（落地行无 `enabled`）、不重生成路径。
  - 每轮预算 `nodeChainMaxProbeCandidates=2`（`app/node_access_probe_select.go:12`）：槽 1 当前选中 tag（`catalog.currentNodeAccessPath` → `CurrentNodeAccessPath(landing)`，无实现回退 `SelectNodeAccessCandidate`，要求 usable 且非 down，degraded/cooldown 中仍测，`app/node_access_probe.go:735-740`、`node_access_probe_select.go:78-87,161-164`），槽 2 探索未测/最老样本或最佳挑战者；探索/挑战者同分按「直连优先 → `Tag` 字典序」（`node_access_probe_select.go:100-131`）。
- 候选探测直接走 `DialTag`（`RuntimeDialers` 对 `ProbeTargetNodeAccessPath` 用 `target.Tag` 调 `Tags.DialTag`，`probe/dialers.go:84-98`；`ProbeTarget` 只有 `NodeKey`（落地）与 `Tag` 标识路径，无 `ChainID`/`PathKey`，`app/ports.go:618-630`），tag 不在当前代报 `outbound not available`（或 prober 错误 `perr`）由循环 `continue` 跳过样本、不计路径失败（`app/node_access_probe.go:809-824`）；若 `len(selection.probes)>0` 而 `len(samples)==0`（全部因基础设施原因未测成），`:833-843` 置 `round.advanced=false` 并直接返回聚合值（不写路径健康、不标 stale），协调器因 `samples==0` 不缓存结果不推进调度。正常轮先标 stale/汇总样本再经一次 `SetNodeAccessPathHealthBatch` 写 `healthMap`（`:864-910`），最后 `aggregateNodeAccessHealth` 写 `SetNodeAccessLandingHealth` 并 `PushNodeAccessPathHealth`（`:912-921`）。
- 日志与外部调度名（核对时易错）：
  - 复用日志 message 是 `node access path probe reused`（`attrs` 含 string 类型 `landing_node_key`、`source=window|inflight`、`age`/`in_flight_for` duration，`app/node_access_probe.go:521-547`）。
  - tier 轮 summary message 仍是 `node chain tier probe round finished`（没有实际工作或全是空轮时只写 debug；有 `work` 或有 due 时 warn/info 发总线，`:296-304`），键已改落地口径：`landings/due_landings/probed_landings/skipped_inflight_landings/skipped_not_due_landings/skipped_unprobeable_landings/skipped_no_path_landings/refreshed_landings`，以及路径计数键 `probed_candidates/skipped_candidates/skipped_cooldown_candidates/skipped_budget_candidates/reused_sweep_candidates/duration_ms`（`app/node_access_probe.go:279-296`）。`workCount==0` 只写进程 debug logger，否则 `info` 写总线日志（`:297-304`）。
  - scheduler 绑定接口/方法 `TierNodeChainProber`/`BindNodeChainTierProber`/`ProbeNodeChainsForTier` 与 job 名 `node_chain_tier1|2|3` 未变；scheduler 两条自身日志是 `node-access tier probe failed`（slog Warn 加 bus warn，后者 message 无 `scheduler: ` 前缀）与 `scheduler: node-access tier probe finished`（仅进程 debug，`scheduler/scheduler.go:760-768`）。
  - `node.access_measured` 事件 payload 只剩 `node_key` + `measured_at`（无 `chain_id`/`managed`/`measured`）；`node.access_path_switched` 在真切换时另发。

## 踩坑

- `applyNodeAccessCandidateSample` 用超时/指数退避公式，sweep 复用与候选自测都会写 `cooldown_until`；但 cooldown 中跳过不写样本时保留原 `Stale`（`app/node_access_probe.go:870-874`），而其余未进 cooldown 的路径（含预算跳过者）经 `markNodeCandidateStale` 更新 `Stale`（`:876`）。
- `nodeFlights` 的 `byLanding` 键是 `landing domain.NodeKey`（`app/node_access_flight.go:75`）；落地行删除后若不清理，`ErrNotFound` 分支都会补 `forget`。
- 路径软删后残留的旧 `tag` 健康行不会进 `collectPathHealth`/`GetNodeAccessPathHealth`（只收 active 路径），所以 runtime 不会因软删路径残留健康而误选。

## 关键变更

- 步骤 3d：健康读写改为按 `(landing_node_key, tag)` 与 `PathHealthIndex`（键为 tag），落地聚合健康写 `SetNodeAccessLandingHealth`/`target_health('landing')`；删除 `ChainID`/`PathKey` 探测参数与链锁层级；复用/轮次日志字段改 landing/tag 口径；保留巡检复用条件、2 个名额、直连让位、cooldown/infraOnly 不推进调度的既有策略。

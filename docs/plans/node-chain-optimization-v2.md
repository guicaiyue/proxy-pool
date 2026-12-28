# 节点链路优化 v2：探测去重、到期调度与选择性探测

> 已被 [entry-mode-removal.md](entry-mode-removal.md) 取代（用户链路部分）：显式 `node` 链与 `/chains*` 接口已删除，只保留系统维护的 managed node 链；本文为历史记录。

日期：2026-12-19  
状态：已实现并复测（经 monorepo 两 skill 评估、架构开发方案、需求复审与 lead 确认）  
相关文档：
- `docs/plans/node-chain-optimization.md`（v1 设计）
- `docs/plans/node-chain-loadtest.md`（292/289 节点压测与复测）
- `docs/plans/drafts/node-chain-opt-review.md`（v1 优化建议评审）

## 1. 背景与问题

v1 已实现 node 链（固定落地、只优化前缀）、T1/T2/T3 分层、全局探测 limiter、轮次快照、候选健康批量写和增量单链推送。289 节点复测暴露的剩余问题：

1. **同链重复探测/排队**：手动 probe 与 T1/T2 定时任务同时运行时，同一链会在两边排队。手动全量 probe + tier 任务重叠时，289 条链墙钟从 158s 变为 **262s**，单链 p95 从 12.1s 变为 **41.9s**。per-chain 锁只保证串行，不合并请求。
2. **tier 任务整批同时探测**：T1/T2 每次把该 tier 全部链一起丢进 worker，没有 per-chain 到期时间/抖动；T2 186 条链会在同一时刻集中探测。
3. **每轮全测 K 个候选**：289 条链、K=4 时每轮 1156 次候选探测；其中大量候选是 degraded/down 或非当前路径，重复失败探测消耗网络与时间。
4. **缺少 per-chain 观测**：只有轮次汇总日志，没有“上次探测时间/下次到期/跳过原因”，难以调参。

## 2. 目标与非目标

### 目标

- 同一链同一时刻只执行一次真实探测；并发调用复用 in-flight 结果，最近结果可在短窗口内复用。
- tier 调度按 per-chain 到期时间 + 抖动触发，避免整批突发；不改变 T1 60s / T2 300s / T3 900s 的语义周期。
- 每轮只探测“可能改变选择”的候选（当前路径/最佳挑战者/未测探索位），失败候选按冷却退避；不改变候选集合、不按 tier 改用户 `candidate_limit`。
- 保留 v1 硬约束：落地固定、不换出口、不回落 auto；节点健康唯一权威；路径探测不回写节点；degraded 节点仍可用、仍探测；单次 timeout 不删除候选；候选集合不变时不重建 Engine。
- 增加可验收的观测与测试，确保事件不延迟、不风暴。

### 非目标（本轮不做）

- 同链候选并行探测（与“同链/同落地候选串行”设计冲突）。
- T2 默认周期改 600s（无 T2 超 300s 证据；先做到期观测）。
- 按 tier 修改候选集合/`candidate_limit`（会改变 EngineHash/预算/UI）。
- 节点健康 sweep 按 tier 拆分、自适应超时、jitter/负载进分、探索位改分、shadow/ephemeral 引擎。
- 任何 OpenAPI 破坏性变更；如无必要不改 `backend/api/openapi.yaml`。

## 3. 设计

### 3.1 同链 single-flight 与短窗复用

位置：`app` 层 `ProbeService`（探测用例层），不改变 runtime/domain 语义。

- 新增 per-chain probe 状态（内存）：
  - `inFlight`：当前正在执行的探测（含完成 channel、结果、错误、开始时间）。
  - `lastResult`：最近一次成功/失败结果、完成时间。
  - 状态 key 为 chain ID；状态更新在锁内完成。
- 手动 `POST /chains/{id}/probe`（`ProbeNodeChain`）：
  1. 若该链已有 in-flight：等待其完成（尊重 `ctx` 取消），复用同一结果，不重复拨号。
  2. 否则若最近结果在复用窗口内（建议 **5s**，常量 `nodeChainProbeReuseWindow`）：直接返回最近结果；`reused` 只写结构化日志，**不新增 Operation result 字段**，避免 app→httpapi 契约与生成物扩散。
  3. 否则创建 in-flight 并执行真实探测；完成后写 lastResult、关闭 channel、清理 in-flight。
- tier 任务（`ProbeNodeChainsForTier`/新的 due 入口）：
  - 若链 in-flight：跳过本轮（或等待，但推荐跳过并记录 `skipped_inflight`），不排队。
  - 若未到期（见 3.2）：跳过并记录 `skipped_not_due`。
  - 不读取 5s 复用窗口以外的旧结果，避免 tier 轮次“看起来探测了”但数据过旧。
- 锁顺序：`state mutex` 只用于查/建 in-flight，不持有它等待探测；`per-chain lock` 在真正探测时持有；`probeLimiter` 仅在 `Prober.Probe` 叶子获取。任何路径不得“持有槽等待锁/另一个槽”。
- 结果一致性：探测完成后的候选健康批量写入、增量路径推送和单链选择评估仍由原执行者完成；等待者只读同一结果，不重复写库/发事件。
- 手动探测仍通过现有 `ProbeChain`/`ProbeNodeChain` 返回 `(domain.Health, error)`；不改变 `httpapi/handlers_chains.go` 的 Operation result 构造（若后续确实需要 `reused` 字段，再单独评估 handler 契约）。
- 失败/取消：探测失败也作为该 in-flight 的结果交给等待者；执行者清理状态。`ctx` 取消的等待者立即返回 `ctx.Err()`，不影响执行者和其他等待者。

### 3.2 per-chain 到期时间 + 抖动

- 到期时间：
  - `last_probe_at` 取该链最近一次真实探测完成时间（优先内存 lastResult，重启后可从 `chain_health.checked_at` / 候选 `checked_at` 取最大值）。
  - `interval` 按落地节点 tier：T1=60s、T2=300s、T3=900s（T3 候选优化仍跳过）。
  - `jitter = hash(chainID) % max(1, interval/10)`（0..10% interval，确定性、跨重启一致，避免同一时刻抖动重排）。
  - `next_due = last_probe_at + interval + jitter`。
  - 从未探测过的链：没有 `last_probe_at` 时视为立即到期（`domain.Chain` 无 `created_at` 字段，可用 `CandidatesUpdatedAt` 作为辅助观测，但不作为必需条件），但受本轮 batch/并发限制。
- 调度方式：
  - 保持 tier 语义周期不变；但要让抖动真正生效，调度 tick 必须明显小于 interval。建议最小改动：
    - tier 语义周期（T1=60s、T2=300s、T3=900s）下沉到 **domain 纯函数/常量**作为单一权威；scheduler 只定义 job tick 并引用该周期，app 不导入 scheduler adapter。
    - T1 job 保持 60s tick；
    - T2 job tick 从 300s 改为 **60s**，实际每链仍按 300s + jitter 到期；无到期链时任务开销仅为链列表/健康查询，不加载完整探测快照。
    - T3 job 保持 900s no-op（节点恢复依赖节点 sweep，不改）。
  - `ProbeNodeChainsForTier` 在选出 tier 匹配的链后，再按 `now >= next_due` 过滤；跳过未到期链并计入日志。
  - 每轮仍使用现有 per-tier worker pool + 全局 limiter；不同 tier 之间由 limiter 优先级协调。
  - 空轮/无到期链时应先做轻量过滤（链列表 + tier/到期判断），不要先 `loadNodeChainProbeSnapshot` 再发现没活；如果实现需要完整快照才能判断到期，需在日志/文档中如实记录读取次数，不能声称“只做一次 store 读”。
- 首次启动/升级：所有链可能同时到期；第一轮仍可能集中探测，但之后按 jitter 分散。可接受；如需进一步平滑，可在首轮按 chainID 哈希排序后分批（不改变最终覆盖）。

### 3.3 选择性探测与失败退避

候选集合不变（仍由 v1 生成、slot/path_key 稳定、预算不变），只改变“本轮测哪些候选”。

- 每轮每链探测预算 `maxProbeCandidates`（建议默认 **2**，且不超过 K；K=1 时测 1 条）：
  1. **当前选中候选**：优先探测。优先通过可选只读接口从 runtime 获取当前选择（如 `NodeChainSelectedPath(chainID)`，不改变 OpenAPI/持久化）；无该接口实现时回退到现有候选健康评分最高的 healthy 候选。实现前由架构方案确认该接口是否纳入本轮；若纳入，需列出 runtime 文件与测试。
  2. **最佳挑战者**：按现有候选评分/先验排序的下一个健康候选。
  3. **未测/探索位**：若当前+挑战者已覆盖，剩余预算轮转测一个未测或最久未测候选；保证不会长期饿死任何候选。
  4. 其余候选本轮跳过。
- 失败退避：
  - `down` 候选：跳过直到 `cooldown_until` 到期；到期后作为恢复候选进入轮转。
  - `degraded` 且 `consecutive_failures > 0` 的候选：按 `cooldown = min(interval * 2^(min(failures,3)), 30m, staleAfter/2)` 退避（复用现有 `cooldown_until` 字段）；到期后参与轮转。
  - 当前选中候选即使 degraded 也必须测（避免选中路径失联无法切换）；若当前不可用则测最佳挑战者。
- 安全约束：
  - 每轮至少测 1 个候选（除非无合法候选或 landing 不可用）。
  - 跳过的候选不写失败样本、不删除；其健康保留。需要明确 stale 与 cooldown 的关系：默认 `staleAfter=3×probe_interval`（T2 15m）小于原 30m cooldown 上限，若被跳过的候选因未探测变 stale，会影响评分/选路。对策：cooldown 上限取 `min(30m, staleAfter/2)`，并补测试验证退避不会让当前/健康候选被误判 stale；若保留 stale 标记，选路必须按既有规则处理，不得因退避导致无可用候选。
  - 候选跳过不影响 `chain.node_switched` 评估：评估仍读取已提交的候选健康；只有真实切换才发事件。
  - 探测顺序与选择不改变固定落地、不改变候选集合，因此不触发 Engine 重建。

### 3.4 观测与验收

- tier 轮次日志扩展字段：tier、总链数、到期数、真实探测链数、`reused`/`skipped_inflight`/`skipped_not_due`/`skipped_landing`/`skipped_candidates`、候选探测数/跳过数、耗时。
- 可选：diagnostics 或 `GET /chains/{id}` 不新增字段；先用日志与测试验收，避免 API/生成物扩散。
- 验收标准：
  1. 并发 N 个手动 probe 同链：只调用 1 次真实 prober，所有等待者得到同一结果；5s 内再次 probe 返回 `reused=true` 且不再拨号。
  2. 手动 probe 与 tier 任务重叠：同链不重复探测，p95 不再因排队恶化到 40s 级；无死锁/无泄漏。
  3. T1/T2 链按 `interval+jitter` 到期；T2 job 在 60s tick 下无到期链时快速返回；tier 语义周期不变。
  4. 选择性探测后候选探测数下降（目标 ≥30%），选中路径与全测方案在 tolerance 内一致（用真实/本地 e2e 验证）。
  5. degraded 落地仍探测；down 落地整轮跳过；down/degraded 候选退避后能恢复。
  6. `chain.node_switched` 不延迟/不重复；候选集合不变时 EngineHash 不变。
  7. `make check`、`make e2e`、`go test -race`、`archtest` 全通过；复测 289 节点记录。

## 4. 风险与对策

- **复用结果导致手动按钮“没生效”**：Operation result 返回 `reused=true`；复用窗口仅 5s；超过窗口或 in-flight 完成后正常新探测。
- **single-flight 与 per-chain 锁/limiter 死锁**：明确锁顺序；等待者不持锁/不占槽；加并发测试与超时测试。
- **jitter 后某些链长期不被测**：确定性 jitter 上限 10% interval；到期判断用完成时间；日志统计 due/probed 差值。
- **选择性探测漏掉更优候选**：保留探索位轮转 + 当前/挑战者必测；用 e2e 对照全测方案；失败退避到期恢复。
- **重启后 last_probe_at 丢失**：从已持久化的 chain/candidate health `checked_at` 回退；首次到期可接受。
- **T2 tick 改 60s 增加空转**：只做一次 store 读 + tier/到期过滤；无到期链直接返回；可测空轮耗时。

## 5. 实施边界

- 主要涉及：`backend/internal/app/{node_chain_probe.go,probes.go}`、`backend/internal/domain`（tier 周期单一权威，纯函数/常量）、`backend/internal/adapters/scheduler/scheduler.go`、相关 `_test.go`、必要时 `docs/`；若纳入 runtime 当前选中只读接口，则另含 `backend/internal/runtime/node_chain.go`/`manager.go` 及 `app` 可选接口定义。
- 不涉及：frontend、OpenAPI/生成物、store schema（除非需要持久化 due 状态；优先复用现有 `checked_at`）、`probe_auto_chain.go`（本轮不改 auto 链探测）、cmd 装配、旧残留目录。
- 需要同步更新测试：`scheduler_test.go` 中 T2 tick/周期断言、`backend/tests/e2e/node_chain_e2e_test.go` 中相关周期断言（如有）。

## 6. Lead 确认（2026-12-19，开发前）

已阅读 monorepo 评审与需求复审（均 `CHANGES_REQUIRED`），确认以下修订后开发；实现以本节为准：

1. **T1/T2 tick 与分桶**：语义周期保持 T1=60s、T2=300s、T3=900s；job tick 改为 **T1/T2=10s、T3=900s**。不再用“完成时间 + 10% jitter”：改为按 chainID 确定性分桶到 `interval/tick` 个槽位，槽位匹配且 `now >= lastProbeStart + interval` 才到期。首次无状态时按槽位在 0..interval 内分散；每 tick 最多处理 32 条到期链（防御性上限）。T1/T2 空轮只做链列表/tier/到期过滤，不读 refs/settings/configs/health；空轮日志用 debug 或仅当 due>0 时 info。
2. **槽位规则**：槽 1 为当前选中候选（runtime 可选只读接口，回退 `SelectNodeChainCandidate`；当前候选非 down 时即使 degraded 也测）；槽 2 排除槽 1：优先未测或 `now-checkedAt >= staleAfter` 的最老候选（探索位），否则最佳挑战者。预算默认 2，K<2 时取 K。返回 cooldown-skipped pathKey 集合，供执行层保留其 `Stale`；预算跳过候选仍按现有规则标 stale。
3. **cooldown/stale**：cooldown 上限 `min(30m, staleAfter/2)`；cooldown 跳过不写样本、不重新标 stale；全部候选 cooldown 时本轮 0 探测（不更新 lastProbeStart），`nextDue` 推进到最早 cooldown 到期与 interval 的较小值，避免每 tick 空转；日志 `probed_chains` 只统计实际探测链。接受 down 冷却被夹到 7.5m 的风险并测试。
4. **single-flight/复用**：同链 in-flight 合并；手动 probe 在 5s 内复用最近结果（`reused` 只写日志，不改 Operation result）；tier 遇 in-flight 跳过。验收口径改为“并发及 5s 内只拨一次；重叠不重复排队、不因锁争用恶化 p95”，不承诺 tier 完成 >5s 后的手动重拨也被合并。
5. **竞态**：leader 拿到 per-chain 锁后必须重读链（存在/启用/mode/landing）与落地可用性；若已变化，手动返回相应错误、tier 跳过，不得用旧 snapshot 写链健康/推送。候选批量写已有守卫。
6. **失效**：`CatalogService.Refresh` 在 `engine==nil` 提前返回之前使 coordinator 失效（用 generation 防止慢刷新自失效）；节点健康变化在单次更新/整轮 sweep 结束后批量失效，不每节点 `forgetAll`；`forget` nil-safe。
7. **suspect**：接受预算 2 下单链 suspect 不可达（K≤4 原本也达不到 5 样本），更新现有测试与文档说明；不新增跨链 suspect。
8. **runtime 只读接口**：纳入 `NodeChainSelectionReader.CurrentNodeChainPath(chainID)` + `runtime.Manager` 实现，保持无状态变更；无实现时回退评分最佳候选。
9. **验收门槛**：`make check`、`make e2e`、`make check-api`/`make check-skill` 无意外 diff；新增测试覆盖 T1 实际间隔、槽位分桶/单 tick 上限、槽 2 去重、挑战者不饿死、cooldown 集合保留 stale、空轮不读 refs/snapshot、确定性并发重叠、runtime reader、0 探测轮；289 节点复测记录候选数、单 tick 到期数、空轮耗时、墙钟/p95、EngineHash/事件/落地不变量。
- 不执行 git commit/push。

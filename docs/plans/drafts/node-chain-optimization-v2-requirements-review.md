# 节点链路优化 v2 开发方案需求复审

日期：2026-12-19  
评审对象：`docs/plans/drafts/node-chain-optimization-v2-dev-plan.md`（647 行）  
评审基准：`node-chain-optimization-v2.md`、monorepo 评审、v1 优化评审、压测记录、`AGENTS.md`/archtest 与当前 `rewrite/go` 代码。  
结论：**CHANGES_REQUIRED**（方向正确、覆盖面基本齐全，但存在会破坏“语义周期不变”和核心验收口径的实现级问题，不能直接开工）。

## 一、总体判断

方案对实测三个问题的拆解是对的：single-flight 解决同链并发排队，domain 单一权威 + due/jitter 解决整批触发，预算 2 + 退避解决每轮全测 K 个候选。锁顺序、等待者不写库、leader 统一写库/评估/事件、候选集合与 EngineHash 不变、日志不改 Operation result、不碰 OpenAPI/frontend/store schema 等约束也与原需求和 monorepo 评审一致。

但以下问题必须在开发前改清，否则会出现“测试过、线上周期变一半”或验收无法稳定复现。

## 二、必须修改点（P0）

### P0-1 T1 tick=60s 会把 T1 实际周期变成约 120s

方案把 `NodeChainTierT1Tick` 定为 60s，与 `NodeChainTierT1Interval` 相同，同时 due 取“探测完成时间 + interval + jitter”。T1 任务在 tick 时刻启动，探测完成时间必然晚于该 tick（哪怕 jitter=0），due 落在下一个 tick 之后；由于 tick 网格与 interval 同周期，链只能在再下一个 tick 被选中，实际周期约 120s。这直接违反“T1 60s 语义周期不变”。

修改：tick 必须显著小于 interval（例如 T1 tick 10–15s；T2 60s 也要说明其 0–60s 量化会把 300s 变成 300–360s），或把 due 锚定到轮次/tick 起点而不是完成时间；并新增“按 tick 网格模拟，断言实际探测间隔”的测试，而不只测 due 边界。`NodeChainProbeDue` 的注释（line 250 把 nil/zero 规则挂在返回 time.Time 的 `NodeChainNextProbeDue` 上）一并修正。

### P0-2 10% jitter + 60s tick 不能解决 T2 186 链整批突发

T2 jitter 仅 0–30s，而 tick 60s；一轮探测的 186 条链完成时间本就集中，due 落在 1–2 个 tick 内，仍会一次拉起上百条链。这没有真正解决“tier 任务整批同时探测”。建议改为按 chainID 确定性分桶/相位（把 300s 周期拆成 N 个 tick 槽，每链固定槽位）或显著扩大 jitter 覆盖多个 tick，并把验收指标改成“单 tick 到期链数上限/突发比例”，而不是只看“有 jitter”。

### P0-3 选择性探测的纯函数契约缺三处

1. **槽 2 必须排除槽 1 候选**：当前方案“未测/老化优先”在首次全未测或当前候选本身 CheckedAt 很旧时，会把槽 1 的 pathKey 再选一次，导致只探测 1 个候选，e2e 的“2 个候选有样本”直接失败。
2. **需要返回 cooldown-skipped 的 pathKey 集合**：2.3.4 要求“cooldown 跳过保留原 Stale、预算跳过标 stale”，但 `nodeChainProbeSelection` 只有计数，没有路径集合，执行层无法区分；应把集合（或保留 Stale 的候选集合）纳入返回值并测试。
3. **最佳挑战者会饿死**：`staleAfter/2` 默认 450s，T2 周期 300s、K≥3 时非当前候选在轮转中总是已超过 450s，槽 2 永远走探索位，最佳挑战者基本永远不被测。建议探索阈值改为“未测或达到 `staleAfter`（而非一半）”，或按轮次确定性交替挑战者/探索位，并加“有界轮数内挑战者被探测”的测试。

另外确认：down 候选 cooldown 被夹到 `min(30m, staleAfter/2)` 会把现有最长 1h 的 down 冷却缩短到 7.5m，恢复探测频率上升；若有意为之需在风险/测试中写明。

### P0-4 “手动与 tier 重叠不重复拨号”验收口径过强

single-flight 只合并“同链 in-flight”和“5s 内 last”；手动全量扫描到达某链时，若 tier 已在该链完成超过 5s，仍会重新拨号。因此 4.6 与新增 e2e 的“重叠只真实拨号一次/同链不重复拨号”不成立，除非测试用阻塞 prober 构造严格同时刻。应改为“同链并发及 5s 内只拨一次；重叠时不重复排队、不因 per-chain 锁争用恶化 p95”，并把 e2e 并发用例写成确定性屏障（blocking prober/chan），不要依赖 sleep。压测复测也要区分“手动单独”和“与 tier 重叠”两种口径。

### P0-5 快照与 per-chain 锁之间的竞态未处理

leader 在进入 `executeNodeChainFlight` 前加载 snapshot（手动）或使用轮次开始时的 snapshot（tier），之后才等待 `lockNodeChain`；等待期间 `ChainService.Update` 可禁用链/替换候选，`NodeService.Update` 可禁用落地节点。leader 拿锁后仍用旧 `snap.health/configByKey/chain` 探测并 `SetChainHealth`/推送，批次写守卫只保护候选健康，不保护链健康/选择评估；`forget` 只失效缓存，不取消 in-flight。至少应在拿到 per-chain 锁后重读链/落地可用性（或明确接受该瞬态并加测试），否则“落地禁用后 5s 内不返回旧成功结果”只覆盖了复用窗口，没覆盖在途探测。

## 三、P1 问题

- **失效范围实现细节**：`CatalogService.Refresh` 目前 `engine==nil` 会提前返回，`forgetAll` 必须放在该返回之前；tier 慢刷新在 leader 内调用 `Refresh` 会 `forgetAll` 把自己的 in-flight 置 `discardLast`，导致自身结果不缓存（可接受但需说明或跳过自身）；`applyOutcomeWithIndex` 在 sweep 中每个节点都 `forgetAll` 是 O(N²) 且反复清缓存，建议 sweep 批量应用后失效一次或只失效相关链。
- **空轮并非真轻量**：`nodeChainReferences` 会做 `ListEntries` + 每个 entry 一次 `ListAccounts`，每 60s 两个 tier 各跑一次；建议先按 tier+due 过滤再加载 refs，或在验收中如实断言 `ListAccounts` 次数与耗时。
- **0 探测轮统计与语义**：全部 cooldown 时 `usable>0` 仍会累计 `chainsProbed`（当前代码按 usable 计数），需定义 `probed_chains` 为“实际探测过的链”；0 探测轮仍会缓存 last 并推进下一到期，T2 下 cooldown 450s 可能推迟到 ~600s 才恢复，需明确是否接受。
- **stale 与事件**：预算跳过候选仍标 stale，可能改变挑战者评分；补一条“当前健康时预算跳过候选 stale 不触发 `chain.node_switched`”的回归测试。
- **测试矩阵缺口**：T1 tick 实际间隔、槽 2 去重、挑战者不被饿死、cooldown 集合保留 Stale、空轮 `ListAccounts`、down 冷却夹取/恢复、e2e 确定性重叠、`app.New` 之外的测试构造需 nil-safe coordinator。
- **文档一致性**：v2 风险段仍写“Operation result 返回 reused=true”，与 dev-plan“只写日志”矛盾，应同步说明。

## 四、5 个拍板项结论

a. **修改**：接受“探索位优先、否则最佳挑战者”的方向，但必须排除槽 1 候选、返回 cooldown 跳过集合，并调整探索阈值/交替规则避免最佳挑战者饿死。
b. **接受（附条件）**：预算 2 下 K≤4 原本就达不到 suspect 的 5 样本，K≥5 的 node 链失去单链 suspect 是已知限制；保留单次 timeout 不删候选、失败仍进入 degraded/down，并在测试/文档中明确，不新增跨链 suspect。
c. **接受（附条件）**：将“每轮至少 1 个”解释为“存在可探测候选时”；当前候选非 down 时绕过 degraded cooldown，全部候选 cooldown 时 0 探测且不标 stale、不误发事件；0 探测轮的日志与 last/到期推进规则需写清并测试。
d. **接受**：`app.NodeChainSelectionReader` + `runtime.Manager.CurrentNodeChainPath` 只读、无状态变更，回退 `SelectNodeChainCandidate` 合理；保留路径存在/可用/非 down 校验和 runtime 单测。
e. **修改**：`forgetAll` 范围本身合理，但按 P1 落实位置（engine nil 之前）、避免慢刷新自失效、避免 sweep 每节点全量失效，并保证 `forget` 对 nil/不存在链安全。

## 五、推荐首批实施顺序与验收门槛

1. **先改 domain 调度**：修正 tick/interval/jitter/due（含 T1 实际周期测试），这是其余测试的时间基准。
2. **coordinator + 锁/失效**：完成锁顺序、ctx、leader 取消重试、forget/forgetAll、in-flight 中更新/节点健康变化的竞态测试（含 `-race`）。
3. **选择性探测纯函数与 cooldown/stale**：先写纯函数测试（去重、探索/挑战者、cooldown 集合、Stale 保留、预算统计），再接 `probeNodeChainLocked`。
4. **runtime reader + 回退**：补有/无接口、无选择、路径失效测试。
5. **scheduler/e2e/文档**：更新 tick/周期断言，新增 due+选择性+事件 e2e（确定性并发），再同步 docs。
6. **289 节点复测**：按修正后的“重叠”口径记录候选探测数、单 tick 到期链数、空轮耗时、墙钟/p95，并确认 `EngineHash`、`chain.node_switched` 与落地不变量。

验收门槛：`make check`（含 gofmt/vet/lint/archtest/`go test -race -short`）、`make e2e`、`make check-api`/`make check-skill` 无意外 diff；新增用例覆盖上述 P0/P1；未改 OpenAPI/frontend/store schema/旧残留目录，不执行 commit/push。

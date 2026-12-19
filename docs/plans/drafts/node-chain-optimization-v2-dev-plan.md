# 节点链路优化 v2 开发方案

日期：2026-12-19
状态：可执行开发方案（基于 `docs/plans/node-chain-optimization-v2.md` 与 monorepo 评审修订）
范围：`backend/internal/{domain,app,runtime,adapters/scheduler}` + 测试 + `docs/{architecture,api,data}.md`

本方案不修改 `backend/api/openapi.yaml` 及生成物、不修改 `frontend/`、不改 store schema/迁移、不改 `cmd/poold` 装配、不改 `probe_auto_chain.go`、不执行 git commit/push。

## 0. 对 monorepo 评审必须修改点的落实

| 评审项 | 本方案决定 |
| --- | --- |
| P0-1 `reused` 契约 | `reused` **只写结构化日志**，不进入 Operation `result`，`backend/internal/adapters/httpapi/handlers_chains.go` 不变；`ProbeService.ProbeChain` 仍返回 `(domain.Health, error)`。 |
| P0-1 当前选中候选 | **新增 runtime 可选只读接口** `app.NodeChainSelectionReader`（`runtime.Manager` 实现）；engine 未实现时回退到 `domain.SelectNodeChainCandidate` 的最佳可选中候选。精确接口见 3.3。 |
| P0-2 tier 周期单一权威 | tier 语义周期（60/300/900s）、job tick（T1/T2=60s、T3=900s）、jitter、due 判断全部下沉到 `domain`；scheduler 只保留 tick 注册并引用 domain（导出别名兼容现有测试/调用方）。 |
| P0-3 事实与范围 | 不使用 `created_at`；无 `last_probe_at` 时立即到期；T2 tick 60s 的空轮走轻量路径（只读链列表/tier/引用，不读 settings/configs/health 索引）；`probe_auto_chain.go` 不在改动范围。 |
| P1-1 stale/cooldown | 失败退避上限取 `min(30m, staleAfter/2)`；因 cooldown 被跳过的候选**不重新标记 stale**，且 cooldown 到期后会在 staleAfter 前恢复探测；因预算被跳过的候选仍按现有规则标 stale。 |
| 空轮成本 | 空轮不调用 `GetSettings`/`ListNodeConfigs`/`GetHealthIndex`，不构造完整 snapshot；只有存在 due 链时才补齐 snapshot。 |
| 单飞生命周期 | in-flight/last 状态按 chain ID 管理；链更新/删除、节点目录/健康变化时显式失效；tier 遇到 in-flight 跳过不等待。 |

## 1. 结论、范围与非目标

### 1.1 本轮做

1. **同链 single-flight + 5s 结果复用**（手动 probe 与 tier 任务重叠不重复拨号；等待者复用同一结果；tier 遇到 in-flight 跳过）。
2. **per-chain 到期时间 + 确定性 jitter**：domain 提供单一权威的 tier 周期/tick/jitter/due API；T2 job tick 从 300s 改为 60s，语义周期仍为 300s；空轮轻量返回。
3. **选择性探测**：每链每轮最多探测 2 个候选（当前选中 + 第二预算位：未测/老化探索位或最佳挑战者）；失败候选按 cooldown 退避；候选集合、slot、EngineHash、落地不变量不变。
4. **观测**：手动复用日志；tier 轮次汇总日志增加 due/inflight/not-due/cooldown/budget 计数；文档同步。
5. 更新与新增 unit/race/e2e/archtest 测试，并复测 289 节点口径。

### 1.2 本轮不做（明确非目标）

- 不改 node 链语义：固定落地、不换出口、不回落 auto；节点健康仍是唯一权威；路径探测不回写节点；degraded 节点仍可用、仍探测；down 落地整轮跳过；单次 timeout 不删除候选；候选集合不变不重建 Engine；`chain.node_switched` 只在真实切换时发。
- 不做同链候选并行探测。
- 不改 T1/T2/T3 语义周期（仍是 60s/300s/900s），T3 job 仍为 900s no-op。
- 不按 tier 改用户 `candidate_limit` 或候选集合，不新增 settings 字段。
- 不改节点健康 sweep、auto 链探测、自适应超时、评分公式（只复用现有评分函数）。
- 不改 `backend/api/openapi.yaml`/`api/gen`/前端生成物；不改 `httpapi/handlers_chains.go`；不改 store schema；不改 `probe_auto_chain.go`。
- 不改 Makefile/CI 配置；不引入 Nx/Turbo/Bazel；不新增压测脚本（复测沿用 `docs/plans/node-chain-loadtest.md` 的手工流程）。
- 不更新 `.dsh/skills/proxy-pool-ops/SKILL.md`（`pp chains probe` 契约不变；`reused` 仅日志）。

## 2. 精确设计

### 2.1 同链 single-flight 与短窗复用

#### 2.1.1 状态位置与数据结构

新增 `backend/internal/app/node_chain_flight.go`（只依赖 stdlib + domain）：

```go
const nodeChainProbeReuseWindow = 5 * time.Second

type nodeChainProbeMode int

const (
    nodeChainProbeManual nodeChainProbeMode = iota
    nodeChainProbeTier
)

type nodeChainFlightResult struct {
    health      domain.Health
    err         error
    completedAt time.Time
    landing     domain.NodeKey
}

type nodeChainFlightCall struct {
    done   chan struct{}
    health domain.Health
    err    error
}

type nodeChainFlightState struct {
    inFlight    *nodeChainFlightCall
    last        *nodeChainFlightResult
    discardLast bool // 链/节点状态已变化，完成时不要写回 last
}

type nodeChainProbeCoordinator struct {
    mu      sync.Mutex
    byChain map[int64]*nodeChainFlightState
}

func newNodeChainProbeCoordinator() *nodeChainProbeCoordinator
func (c *nodeChainProbeCoordinator) start(chainID int64, mode nodeChainProbeMode, now time.Time, interval time.Duration) nodeChainFlightStart
func (c *nodeChainProbeCoordinator) complete(chainID int64, call *nodeChainFlightCall, health domain.Health, err error, now time.Time, cache bool)
func (c *nodeChainProbeCoordinator) forget(chainID int64)
func (c *nodeChainProbeCoordinator) forgetAll()
func (c *nodeChainProbeCoordinator) lastCompletedAt(chainID int64) (time.Time, bool)
func (c *nodeChainProbeCoordinator) inFlight(chainID int64) bool
```

`nodeChainFlightStart`：

```go
type nodeChainFlightStart struct {
    leader bool
    call   *nodeChainFlightCall // leader 新建；wait 为已有 in-flight
    reuse  *nodeChainFlightResult
    skip   string // "" | "inflight" | "not_due"（仅 tier）
}
```

- 状态挂载：`app.New` 创建一个 coordinator，注入 `ProbeService.nodeFlights`、`ChainService.nodeFlights`、`CatalogService.nodeFlights`（`ProbeService` 字段加在 `probes.go`，另两个加在各自 struct）。`app.New` 是唯一构造点，`cmd/poold` 不变。
- `ProbeService` 现有字段保持；新增 `nodeFlights *nodeChainProbeCoordinator`。测试里 `New` 也会创建，因此不会 nil；helper 对 nil 防御。

#### 2.1.2 `start` 语义

- 手动（`nodeChainProbeManual`）：
  1. 若 `state.inFlight != nil`：返回 `leader=false, call=state.inFlight`（等待，不加载快照、不拨号）。
  2. 否则若 `state.last != nil && now.Sub(state.last.completedAt) < nodeChainProbeReuseWindow`：返回 `reuse=state.last`。
  3. 否则创建 `call{done: make(chan struct{})}`，`state.inFlight = call`，返回 `leader=true`。
- tier（`nodeChainProbeTier`）：
  1. 若 `state.inFlight != nil`：返回 `skip="inflight"`（跳过，不排队、不等待）。
  2. 若 `state.last != nil && !domain.NodeChainProbeDue(&state.last.completedAt, chainID, interval, now)`：返回 `skip="not_due"`（防止 due 过滤后手动 probe 刚完成）。
  3. 否则创建 leader call。
- 不在持锁期间等待、加载快照或拨号；`start` 内只做 map 读写。

#### 2.1.3 完成、清理与失效

- `complete`：在锁内确认 `state.inFlight == call` 后置 `state.inFlight=nil`；当 `cache && !state.discardLast` 时写 `state.last={health,err,completedAt:now,landing}`；若 `state.discardLast` 则删除该 chain 的 state。随后写 `call.health/call.err` 并 `close(call.done)`（先写字段后 close，保证 happens-before）。
- `cache=false` 的情况：ctx 被取消/结果错误为 `context.Canceled`/`context.DeadlineExceeded`（不缓存取消结果）。
- `forget(chainID)`：有 in-flight 时只清 `last` 并置 `discardLast=true`（不取消探测、不打断等待者）；无 in-flight 时删除 map 项。
- `forgetAll()`：对所有 state 清 `last`；有 in-flight 的置 `discardLast=true`，否则删除。
- 调用点：
  - `ChainService.Update`（成功且 mode/landing/候选可能变化后）、`ChainService.RefreshCandidates`（node 分支成功替换后）、`ChainService.Delete`（删除成功后）调用 `s.nodeFlights.forget(id)`。
  - `CatalogService.Refresh` 开头调用 `s.nodeFlights.forgetAll()`（覆盖 `NodeService.Update/Bulk`、来源应用、链更新等目录/策略变化）。
  - `ProbeService.applyOutcomeWithIndex` 在 `UpdateNodeHealth` 成功后调用 `s.nodeFlights.forgetAll()`（节点健康变化使缓存结果失效，避免落地被禁用/健康改变后 5s 内仍返回旧成功结果）。
  - 这些失效只影响 `last` 复用与后续缓存，不取消正在执行的探测；in-flight 结果仍返回给等待者并照常写库/评估。
- 链删除后的 map 清理由 `forget` + `discardLast` 保证；`ProbeNodeChain` 的 `GetChain` 返回 `ErrNotFound` 时也调用 `forget(chainID)`。

#### 2.1.4 入口流程与锁顺序

`ProbeNodeChain`/`ProbeChain(node)` → `s.probeNodeChainShared(ctx, chain, nodeChainProbeManual, nil, probePriorityHigh, nil)`。

`probeNodeChainShared` 流程：

```
attempt := 0
for {
    st := s.nodeFlights.start(chain.ID, mode, s.clock.Now(), tierInterval)
    switch:
    case st.skip == "inflight":
        stats.skippedInflight.Add(1); return 零值, errNodeChainProbeSkipped
    case st.skip == "not_due":
        stats.skippedNotDue.Add(1); return 零值, errNodeChainProbeSkipped
    case st.reuse != nil:
        logReused(chain.ID, "window", now.Sub(st.reuse.completedAt), st.reuse.health)
        return st.reuse.health, st.reuse.err
    case !st.leader:
        // 等待：不持任何锁/不占 limiter 槽
        select {
        case <-ctx.Done():
            return domain.Health{}, ctx.Err()
        case <-st.call.done:
            if ctx.Err() == nil && isContextErr(st.call.err) && attempt == 0 {
                attempt++; continue // leader 被取消，等待者重试一次
            }
            logReused(chain.ID, "inflight", wait, st.call.health)
            return st.call.health, st.call.err
        }
    case st.leader:
        // 手动 leader：加载完整 snapshot；tier leader 使用轮次已加载的 snapshot
        // 失败也要 complete（把错误交给等待者）
        snap := preloaded; if snap == nil { snap, err = s.loadNodeChainProbeSnapshot(ctx); ... }
        return s.executeNodeChainFlight(ctx, chain, st.call, snap, mode, priority, stats)
    }
}
```

`executeNodeChainFlight`：

```go
func (s *ProbeService) executeNodeChainFlight(ctx context.Context, chain domain.Chain, call *nodeChainFlightCall, snap *nodeChainProbeSnapshot, mode nodeChainProbeMode, priority probePriority, stats *nodeChainProbeRoundStats) (domain.Health, error) {
    var (health domain.Health; err error)
    defer func() {
        cache := !isContextErr(err) && ctx.Err() == nil
        s.nodeFlights.complete(chain.ID, call, health, err, s.clock.Now(), cache)
    }()
    unlock := lockNodeChain(chain.ID)
    defer unlock()
    if mode == nodeChainProbeTier && nodeChainCandidatesExpired(chain, s.clock.Now(), nodeChainSlowRefreshInterval(snap.settings)) {
        // 现有慢刷新逻辑；changed 时 catalog.Refresh
    }
    return s.probeNodeChainLocked(ctx, chain, snap, priority, stats)
}
```

锁顺序（全局固定）：

1. `nodeFlights.mu`：只做状态查询/创建/完成/失效，**绝不**在持有它时加载 store、获取 per-chain 锁、获取 limiter 或等待 channel。
2. `lockNodeChain(chainID)`：仅 leader 在执行真实探测时持有（慢刷新 + 候选读取 + 探测写库 + 评估）。等待者不获取 per-chain 锁。
3. `probeLimiter`：只在 `probeLimited` 叶子、围绕单次 `Prober.Probe` 获取/释放，且此时只持有本链 per-chain 锁。
4. `ChainService.Update/RefreshCandidates` 只持有 per-chain 锁；不获取 limiter、不等待 flight。`CatalogService.Refresh` 只短暂获取 `nodeFlights.mu`。不存在“持槽等锁/持锁等槽”的环。
5. 同一链的真实探测由 per-chain 锁 + flight leader 双重保证串行；不同链互不阻塞。

#### 2.1.5 ctx 取消语义

- 等待者 ctx 取消：立即返回 `ctx.Err()`，不影响 leader 和其他等待者；不关闭/清理 flight。
- leader ctx 取消：探测随 ctx 结束，flight 以该错误完成并唤醒等待者；等待者若自身 ctx 仍有效且收到 context 类错误，重试一次 `start`（可成为新 leader），避免被别人的取消“毒化”。不缓存 context 取消结果。
- `probeLimited` 在 limiter 排队时同样尊重 ctx 并释放。

#### 2.1.6 tier 与 in-flight 的关系

- tier 永远跳过 in-flight（不等待、不排队）：`skipped_inflight_chains`。
- tier 在 due 过滤后、worker 真正开始时还会经 `start` 再检查一次（防止过滤与执行之间手动 probe 插入）；若手动刚完成且未到期则计 `skipped_not_due`。
- tier 不读取 5s 复用窗口，只按 due 判断（`last.completedAt` + interval + jitter）。

#### 2.1.7 `reused` 日志

- 复用/合并时调用 `logNodeChainProbe(ctx, "info", "node chain probe reused", attrs)`，字段：
  - `chain_id`（int64）
  - `reused`: `true`
  - `source`: `"window"` 或 `"inflight"`
  - `age_ms`（window：`now - last.completedAt` 毫秒；inflight：等待毫秒）
  - `window_ms`: `5000`（仅 window）
  - `health_state`: 复用结果状态（空则 `unknown`）
- 不写 Operation result；`handlers_chains.go` 零改动。e2e 断言 Operation result 中不存在 `reused` 键。

### 2.2 per-chain 到期时间 + 抖动

#### 2.2.1 domain 单一权威 API

新增 `backend/internal/domain/node_chain_schedule.go`：

```go
const (
    NodeChainTierT1Interval = 60 * time.Second
    NodeChainTierT2Interval = 300 * time.Second
    NodeChainTierT3Interval = 900 * time.Second

    // job tick：必须显著小于 interval 才能让 jitter 生效
    NodeChainTierT1Tick = 60 * time.Second
    NodeChainTierT2Tick = 60 * time.Second // 语义周期仍 300s
    NodeChainTierT3Tick = 900 * time.Second
)

// NodeChainTierInterval 返回 tier 的探测语义周期；无效/未知 tier 回落 T2。
func NodeChainTierInterval(tier NodeTier) time.Duration

// NodeChainTierTick 返回 tier job 的调度 tick；无效/未知 tier 回落 T2 tick。
func NodeChainTierTick(tier NodeTier) time.Duration

// NodeChainProbeJitter 返回确定性 jitter：0 <= jitter < interval/10。
// 实现：FNV-1a 64 hash("nodechain-probe-jitter:" + decimal(chainID)) % uint64(interval/10)；
// interval/10 <= 0 时返回 0。跨重启一致。
func NodeChainProbeJitter(chainID int64, interval time.Duration) time.Duration

func NodeChainNextProbeDue(lastProbeAt time.Time, chainID int64, interval time.Duration) time.Time
// lastProbeAt == nil || IsZero() => true（从未探测视为立即到期）
func NodeChainProbeDue(lastProbeAt *time.Time, chainID int64, interval time.Duration, now time.Time) bool

// NodeChainCandidateCooldown = min(interval * 2^min(consecutiveFailures,3),
//                                   30m, staleAfter/2)；failures<=0 或 staleAfter<=0 时按无上限处理。
func NodeChainCandidateCooldown(interval time.Duration, consecutiveFailures int, staleAfter time.Duration) time.Duration
```

另在 `domain/node_chain.go` 导出（供 app 排序复用现有评分，不复制公式）：

```go
func NodeChainCandidateScore(h ChainCandidateHealth, ok bool) (score float64, measured bool)
// 直接返回 autoChainScore(h, ok)
```

`staleAfter` 仍沿用现有 `3 * nodeChainProbeInterval(settings)`（settings 的 `auto_chain_probe_interval_s` 或 `probe_interval_s`，默认 15m）；`nodeChainProbeInterval`/`nodeChainSlowRefreshInterval` 不改，只用于 stale/slow refresh。**tier 语义周期（60/300/900s）与 settings probe interval 是两个概念**，分别命名，避免混用。

#### 2.2.2 last_probe_at 来源

优先级：

1. 内存：coordinator `last.completedAt`（每次真实探测/落地跳过 flight 完成时由 `s.clock.Now()` 写入，包括返回 `target_unavailable` 的完成；不缓存 ctx 取消）。
2. 持久化回退（重启后）：`ListChains` 返回的 `chain.Health.CheckedAt`（每轮 `SetChainHealth` 更新为选中候选的 `CheckedAt`；正常轮次即本轮探测时间）。
3. 两者都无 → 立即到期。

不做候选级 `checked_at` 最大值扫描：那需要每链额外一次 `GetChainCandidateHealth`（N 次读），与空轮轻量目标冲突；`chain.Health.CheckedAt` 是已持久化的单一链级时间，足以覆盖重启回退。落地不可用轮次没有真实候选探测，重启后首次会立即到期（可接受）。

#### 2.2.3 tick 与 due 过滤

- scheduler `Start` 注册 tier job 时使用 `domain.NodeChainTierTick(tier)`：
  - T1 tick 60s，T2 tick 60s，T3 tick 900s。
  - 语义周期仍为 `domain.NodeChainTierInterval(tier)`（60/300/900s），只由 app 到期计算使用。
- scheduler 文件改动：
  - 保留导出常量/函数 `DefaultNodeChainTier1Interval/2/3` 与 `DefaultNodeChainTierInterval(tier)`，改为 `domain.NodeChainTier*` 的别名（现有测试与 e2e 编译不变）。
  - 新增 `DefaultNodeChainTierTick(tier domain.NodeTier) time.Duration { return domain.NodeChainTierTick(tier) }`。
  - `Start` 中 `ensureNodeChainTierJobLocked(tier, DefaultNodeChainTierTick(tier))`；`EnsureNodeChainTierProbe(tier, interval)` 语义仍是“以该 interval 作为 job tick 注册/替换”，不改为语义周期。
  - 包注释更新：T1/T2 tick 60s，T2 每链实际按 300s + jitter 到期；T3 900s no-op。
- app `ProbeNodeChainsForTier` 的 due 过滤：
  1. `tier.Valid()` 且非 T3（T3 仍直接 return nil，不读 store）。
  2. 轻量加载 `nodeChainProbeLight`（见 2.2.4）。
  3. 过滤：`Mode==node && Enabled && refs[ID]`、landing tier 匹配、非 T3。
  4. 对每条：先查 `s.nodeFlights.inFlight(id)` → `skipped_inflight`；否则取 `last`（内存 `lastCompletedAt` 优先，否则 `chain.Health.CheckedAt`）→ `domain.NodeChainProbeDue(last, id, domain.NodeChainTierInterval(tier), now)`；未到期 → `skipped_not_due`；到期 → 加入 due。
  5. 若 due 为空：直接输出汇总日志并返回（不加载完整 snapshot）。
  6. 否则用 `loadNodeChainProbeSnapshotFrom(ctx, light)` 补齐 settings/configs/health，再跑 worker pool。

#### 2.2.4 空轮轻量路径与 snapshot 拆分

- 新增：

```go
type nodeChainProbeLight struct {
    chains []domain.Chain              // ListChains（含 Health.CheckedAt）
    tiers  map[domain.NodeKey]domain.NodeTier // ListNodeQualityStates
    refs   map[int64]bool              // nodeChainReferences
}

func (s *ProbeService) loadNodeChainProbeLight(ctx context.Context) (*nodeChainProbeLight, error)
func (s *ProbeService) loadNodeChainProbeSnapshotFrom(ctx context.Context, light *nodeChainProbeLight) (*nodeChainProbeSnapshot, error)
func (s *ProbeService) loadNodeChainProbeSnapshot(ctx context.Context) (*nodeChainProbeSnapshot, error) // light + from，供手动 probe
```

- `loadNodeChainProbeSnapshotFrom` 只补读 `GetSettings`、`ListNodeConfigs`、`GetHealthIndex`，复用 light 的 `chains/tiers/refs` 并构造 `configByKey/routes`。这样有 due 链的轮次仍保持每轮 `ListChains/ListNodeQualityStates/ListEntries/ListAccounts/GetSettings/ListNodeConfigs/GetHealthIndex` 各 1 次（`ListAccounts` 每 entry 1 次），空轮只做 `ListChains/ListNodeQualityStates/nodeChainReferences`。
- 如实记录成本：`ListChains` 内部会按链查询 chain health（store 现有实现 N 次小查询）；空轮不调用 `GetSettings/ListNodeConfigs/GetHealthIndex`。验收用 counting store 断言。
- 有 due 链时并发/优先级/limiter 逻辑不变：`applyProbeConcurrency(snap.settings)`、T1 高优先级/T2 低优先级、worker 数 clamp 到 16 和 len(due)。

#### 2.2.5 首次启动/升级

所有链无 last_probe_at → 第一轮全部到期；之后按 `interval + jitter` 分散。jitter 上限 10% interval（T1 6s、T2 30s），不改变语义周期。

### 2.3 选择性探测与失败退避

#### 2.3.1 候选来源与当前选中候选

- 候选集合仍由现有 `buildNodeChainCandidates`/`replaceNodeChainCandidates*` 生成，slot/path_key 稳定；本轮只决定“探测哪些候选”，不增删候选、不改 `candidate_limit`、不触发 Engine 重建。
- 当前选中候选来源（按优先级）：
  1. runtime 可选只读接口（新增）：

```go
// backend/internal/app/node_chain_selection.go
// NodeChainSelectionReader is an optional EngineRuntime capability: read the
// runtime's current node-chain selection without mutating state or emitting
// events. Runtimes that do not implement it fall back to score-based selection.
type NodeChainSelectionReader interface {
    CurrentNodeChainPath(chainID int64) (pathKey string, ok bool)
}

// CatalogService helper:
func (c *CatalogService) currentNodeChainPath(chainID int64) (string, bool) {
    if c == nil || c.engine == nil { return "", false }
    if r, ok := c.engine.(NodeChainSelectionReader); ok { return r.CurrentNodeChainPath(chainID) }
    return "", false
}
```

```go
// backend/internal/runtime/node_chain.go
var _ app.NodeChainSelectionReader = (*Manager)(nil)

func (m *Manager) CurrentNodeChainPath(chainID int64) (string, bool) {
    key := nodeChainSelectionKey(chainID)
    m.nodeSelMu.Lock()
    defer m.nodeSelMu.Unlock()
    st := m.nodeSel[key]
    if st == nil || !st.available || st.pathKey == "" { return "", false }
    return st.pathKey, true
}
```

  2. 回退（engine 未实现接口或返回 `!ok`）：调用 `domain.SelectNodeChainCandidate(usable, oldHealth, snap.routes, snap.health, landing, domain.NodeChainSelection{}, now, 0)` 取当前最佳可选中候选的 `PathKey`。
- 有效性校验：reader 返回的 `pathKey` 必须存在于本链 active 且 `nodeChainCandidateHopsUsable` 的候选中，且其健康状态不是 `down`；否则视为“当前不可用”，回退到评分最佳候选（即最佳挑战者进入第一预算位）。`degraded` 当前候选有效且必须探测。
- 新增 runtime 测试文件/位置：在 `backend/internal/runtime/node_chain_test.go` 增加 reader 用例（有选择/无选择/无节点链）。

#### 2.3.2 每轮预算与槽位（关键决定）

常量：`const nodeChainMaxProbeCandidates = 2`（app 层，`node_chain_probe_select.go`）。

预算 `budget = min(nodeChainMaxProbeCandidates, len(usable))`；`K=1` 时自然为 1。**v2 的三类优先级（当前/挑战者/探索）在预算 2 下只有两个槽位**，为避免“当前+挑战者永远占满、其余候选饿死”，第二个槽位按确定性规则在挑战者与探索位之间选择：

1. **槽 1**：当前选中候选（若有效且非 down；degraded 也必须测，并绕过其 degraded cooldown）；若当前不可用，选评分最佳的可探测候选（最佳挑战者）。
2. **槽 2**（若预算有剩余且存在可探测候选）：
   - 先看“未测/老化”候选：`CheckedAt == nil` 或 `now - CheckedAt >= staleAfter/2`。存在则选其中 `CheckedAt` 最早者（`nil` 优先；并列按 `Slot` 升序，再按 `PathKey` 字典序）——这是探索位，天然轮转、无额外内存状态、重启后按持久化 `checked_at` 继续公平。
   - 否则选评分最佳挑战者（`domain.NodeChainCandidateScore`，低分优先；measured 优先；并列按 `Slot`/`PathKey`）。
3. 其余候选本轮跳过（`skipped_budget_candidates`）。

排序/过滤细节：

- 仅 `usable`（active、`ValidateNodeChainCandidate` 通过、所有 hop 存在且 enabled 且非 down）参与；hop 不可用的候选仍按现有逻辑计入 `skipped_candidates` 且不探测。
- 有效 cooldown 中的候选（见 2.3.3）不进入可探测集合（当前候选的 degraded 例外，但当前候选若状态为 `down` 不例外）；计入 `skipped_cooldown_candidates`。
- 若可探测集合为空（全部在 cooldown 或 hop 不可用），本轮探测 0 个候选；这保留“down 候选跳过直到 cooldown 到期”的语义（不强行探测）。只要存在可探测候选，槽 1 至少测 1 个。
- 探测集合确定后，按现有循环逐候选调用 `probeLimited`，保持候选串行。

纯函数签名（`backend/internal/app/node_chain_probe_select.go`）：

```go
type nodeChainProbeSelection struct {
    probes           []domain.ChainCandidate
    currentPathKey   string
    skippedCooldown  int
    skippedBudget    int
}

func selectNodeChainProbeSet(
    usable []domain.ChainCandidate,
    health domain.PathHealthIndex,
    currentPathKey string,
    now time.Time,
    tierInterval time.Duration,
    staleAfter time.Duration,
    budget int,
) nodeChainProbeSelection
```

#### 2.3.3 cooldown / stale 规则

- 有效 cooldown 判定 `nodeChainCandidateInCooldown(h, now, tierInterval, staleAfter)`：
  - 若 `h.CooldownUntil != nil`：`now.Before(*h.CooldownUntil)`。
  - 兼容升级前数据：`CooldownUntil == nil` 且 `ConsecutiveFailures > 0` 且 `CheckedAt != nil`：按 `*CheckedAt + domain.NodeChainCandidateCooldown(tierInterval, h.ConsecutiveFailures, staleAfter)` 计算。
  - 否则不在 cooldown。
- 写库时（仅 node 链探测，不改 auto 链的 `applyChainCandidateProbe` 语义）：
  - 失败样本 `applyChainCandidateProbe` 后，对失败候选设置：
    `until := sm.at.Add(domain.NodeChainCandidateCooldown(tierInterval, next.ConsecutiveFailures, staleAfter))`；
    若 `next.CooldownUntil == nil || until.Before(*next.CooldownUntil)` 则 `next.CooldownUntil = &until`。
  - 这给 `degraded`（有失败次数）写 `cooldown_until`，并把 `down` 的策略 cooldown 夹到同一上限；成功样本仍由 `applyChainCandidateProbe` 清空 `CooldownUntil`。
  - 上限 `min(30m, staleAfter/2)`（默认 7.5m）保证退避窗口小于 `staleAfter`：T2 300s+jitter 最多跳过 1 轮后恢复探测，T1 60s 最多约 7-8 轮，恢复时 `checked_at` 年龄仍 < `staleAfter`，不会因退避变成 stale。
- stale 标记：
  - 保持 `staleAfter = 3 * nodeChainProbeInterval(settings)` 不变。
  - 探测到的候选由样本应用清 stale。
  - **因 cooldown 被跳过的候选：保持原 `Stale` 值，不调用 `markNodeCandidateStale`**（避免退避期间被加 stale 罚分而触发选路切换）。
  - 因预算/其他原因被跳过的候选：仍按现有 `markNodeCandidateStale` 规则标记（数据确实变旧）；stale 只加罚，不改变可用性，选路仍按既有规则处理，不会导致无可用候选。
  - 当前选中候选每轮都探测（非 down 时），其 `checked_at` 始终刷新，不因 stale 触发误切换。
- 安全约束：
  - 每轮至少探测 1 个可探测候选（除非无可探测候选或 landing 不可用）。
  - 跳过的候选不写失败样本、不删除、不改 hops；健康保留。
  - `chain.node_switched` 评估仍读取已提交候选健康（含 stale/cooldown 后的状态），只在真实切换时发事件。

#### 2.3.4 探测执行、健康写入与事件评估

`probeNodeChainLocked` 内部顺序（保持现有落地检查/空候选/usable 过滤）：

1. 落地检查（缺失/禁用/down → `target_unavailable`，整轮跳过，不写候选）——不变。
2. 读候选、旧健康；过滤 active/valid；hop 不可用跳过（计入 `skipped_candidates`）——不变。
3. 计算 `currentPathKey`（2.3.1），调用 `selectNodeChainProbeSet` 得到探测集合与跳过计数。
4. 只对探测集合调用 `probeLimited`（串行），收集 samples；infra 失败/Prober error 仍跳过样本不记失败。
5. suspect 轮判断保留现有代码（见风险：预算 2 下样本 <5，单链 suspect 实际不可达）。
6. 新健康计算：
   - 对每个旧健康：cooldown-skipped 候选保留原 `Stale`；其余（含预算跳过）按 `markNodeCandidateStale` 标 stale。
   - 对 samples 调用 `applyChainCandidateProbe` 并应用 2.3.3 的失败 cooldown。
   - 仅写入发生变化/被探测的 path（保持现有 `healthMap` 过滤逻辑）。
7. `SetChainCandidateHealthBatch` 单事务写入（守卫不变：链存在、mode=node、landing 未变、path active）。
8. `aggregateNodeChainHealth`（仍用全量候选 + 新健康 + routes + nodeHealth）→ `SetChainHealth`。
9. `catalog.PushNodeChainPathHealth(chain.ID)` → 增量 path-health 合并 + 单链 `EvaluateNodeChainSelection` → 只在真实切换时发 `chain.node_switched`（每条链探测完立即评估，不延迟到轮末）。

失败/成功后的健康写入：

- 成功：样本计入 success/EWMA/p95/recent_samples，state=healthy，CooldownUntil=nil，Stale=false。
- 失败（非 infra）：样本计入 failure/consecutive，达到 `DownAfter` → down（保留 cooldown 上限夹取）；否则 degraded + 写入退避 cooldown；不删除候选、不改 hops。
- 未探测：不写样本；仅可能的 stale 标记；健康保留。
- 路径探测不回写节点健康（不变）。

#### 2.3.5 事件与 EngineHash

- 候选集合、slot、path_key、outbound tag 均不变；仅候选健康变化通过 `UpdatePathHealth` 推送，不调用 `SetPolicy`/`Apply`，EngineHash 不变。
- `chain.node_switched` 仍只在 runtime 报告真实 transition 时发布；选择性探测不改变评估函数与滞回逻辑。

### 2.4 观测与文档

- 日志字段（结构化 `PublishLog`）：
  - 手动复用/合并：`"node chain probe reused"`，`chain_id`, `reused=true`, `source=window|inflight`, `age_ms`, `window_ms`(window), `health_state`。
  - tier 轮次汇总（消息名不变 `"node chain tier probe round finished"`）：`tier`, `chains`(tier 匹配链数), `due_chains`, `probed_chains`, `skipped_inflight_chains`, `skipped_not_due_chains`, `skipped_landing_chains`, `skipped_candidate_chains`, `probed_candidates`, `skipped_candidates`(hop 不可用，保持原义), `skipped_cooldown_candidates`, `skipped_budget_candidates`, `refreshed_chains`, `duration_ms`。
  - 链探测失败日志保持不变。
- 不新增 diagnostics/API 字段；`GET /chains/{id}` 不新增字段。
- 文档同步：
  - `docs/architecture.md` node 链段落：tier 语义周期 + 每链 jitter 到期、T1/T2 tick 60s、T3 900s no-op、single-flight/5s 复用（仅日志）、选择性预算与 cooldown/stale 规则。
  - `docs/api.md` `POST /chains/{id}/probe` 与 node 链说明：说明手动 probe 短窗复用只记日志、Operation result 无新增字段；调度描述改为“按 tier 周期 + jitter 到期”。
  - `docs/data.md` 2.3 node 链段落：更新 scheduler tick 与到期/选择性探测描述。
  - `.dsh/skills/proxy-pool-ops/SKILL.md` 不改（`pp` 契约无变化）。

## 3. 实施步骤顺序

依赖关系：Step 1 是 2/3/4/5 的前置；Step 2（coordinator）与 Step 1 可并行；Step 3（runtime reader）可与 Step 2 并行；Step 4/5 在 Step 1/2/3 后改 `node_chain_probe.go`；Step 6 测试/文档/复测。

| 步骤 | 内容 | 涉及文件 | 验收 |
| --- | --- | --- | --- |
| 1 | domain 单一权威：tier interval/tick、jitter、due、candidate cooldown、score 导出 | 新增 `backend/internal/domain/node_chain_schedule.go`；改 `backend/internal/domain/node_chain.go`；新增 `backend/internal/domain/node_chain_schedule_test.go` | `go test -race ./internal/domain`；jitter 确定性/有界、due 边界、cooldown 上限、tick 常量 |
| 2 | scheduler 改用 domain tick + 别名；新增 tick 断言 | `backend/internal/adapters/scheduler/scheduler.go`、`scheduler_test.go` | `TestDefaultNodeChainTierIntervals`（语义不变）、新增 `TestDefaultNodeChainTierTicks`、`TestStartRegistersNodeChainTierJobs` 增加 `tierInterval[T2]==60s` |
| 3 | coordinator（新文件）+ app 装配 + 失效点；可并行 Step 1/2 | 新增 `backend/internal/app/node_chain_flight.go`；改 `app.go`、`probes.go`、`chains.go`、`catalog.go`；新增 `node_chain_flight_test.go` | 并发同链只拨一次、等待者取消、5s 复用、forget/forgetAll、race |
| 4 | runtime 只读接口 + app 可选接口 + 回退 | `app/node_chain_selection.go`、`runtime/node_chain.go`、`runtime/node_chain_test.go`、`app/node_chain_probe_select_test.go` | reader 有/无实现均正确；无实现时回退评分最佳 |
| 5 | 到期调度 + 空轮轻量 + 选择性探测整合进 ProbeService | `app/node_chain_probe.go`、新增 `app/node_chain_probe_select.go`；更新 `node_chain_probe_test.go`、`node_chain_probe_opt_test.go` | due/jitter、空轮不读 snapshot、预算 2、cooldown/stale、degraded/down、日志字段 |
| 6 | e2e 断言更新 + 新增 e2e 用例 + 文档 + 全量检查/复测 | `backend/tests/e2e/node_chain_e2e_test.go`、`docs/architecture.md`、`docs/api.md`、`docs/data.md` | `make check`、`make e2e`、`make check-api`（预期无 diff）、`make check-skill`、`go test -race -count=1 -short ./...`、`go run ./tools/archtest` |

可并行拆分：Step 1、Step 3、Step 4 的文件互不重叠；Step 5 是唯一同时改 `node_chain_probe.go` 的步骤，需要等 1/3/4 的接口落地。Step 5 内部可先合入 due/轻量路径再合入选择性探测（两个独立验收）。

### 3.1 与现有测试/e2e 的冲突点（必须同步修改）

| 测试 | 冲突 | 修改方式 |
| --- | --- | --- |
| `app/node_chain_probe_test.go` `TestProbeNodeChainUpdatesCandidateHealthAndSamples` | K=4、5 轮全候选（20 次调用）；固定时钟下第 2 轮起会命中 5s 复用 | 改为 K=2 保持“每候选每轮 1 样本”语义（2×5=10 次），每轮推进 clock >5s；另加选择性预算测试 |
| `TestProbeNodeChainFailureKeepsCandidateAndRecordsSample` | 连续 3 次手动 probe 同固定时钟 → 复用 | 每轮 `clock.now += 6s` |
| `TestProbeNodeChainSuspectRoundDiscardsWholeRound` | 预算 2 下样本 <5，suspect 不可达；期望 5 次调用 | 改为断言预算 2 次调用、失败样本被记录（不再整轮丢弃）；suspect 纯规则由 domain 测试覆盖；风险见第 4 节 |
| `TestProbeNodeChainInfraErrorsSkipSamples` | 第二次手动 probe 固定时钟复用 | 推进 clock >5s |
| `TestProbeNodeChainsForTierFiltersReferencesAndTiers` | 同一固定时钟多次 tier 调用，第 2 次起 not due | 用可变 clock，在每次期望探测前推进 `interval+jitter`（T2 用 >330s，T1 >66s）；断言未到期轮不拨号 |
| `TestProbeNodeChainsForTierSlowRefresh` / `SlowRefreshUsesSnapshot` | K=8 有 4 候选，选择性后探测 2 个 | 断言探测调用 2（不是 4），候选仍 4，慢刷新与快照读次数不变 |
| `TestProbeNodeChainsForTierLoadsSnapshotOnceAndBatchesHealth` | 3 链×4 候选，选择性后 6 次调用、batch size 2 | 更新调用数 6、batch size 2；读取次数断言保持 1（验证轻量+补读不重复） |
| `TestProbeNodeChainDegradedLandingStillProbed` | 4 候选期望 4 次；tier 调用同一时钟 not due | 手动轮断言 2 次且 degraded 落地被探测；tier 轮先推进 clock 超过 T2 周期再断言 2 次 |
| `TestProbeNodeChainSkipsDownDisabledOrMissingTransitHops` | 第二次手动 probe 固定时钟复用，拿不到 down 聚合健康 | 第二次前推进 clock >5s |
| `TestProbeNodeChainBatchGuardDiscardAndError` | 多次手动 probe 固定时钟复用 | 每次前推进 clock >5s |
| `TestProbeNodeChainsForTierLogsRoundSummary` | 期望 `probed_candidates=4`；down landing 轮同一时钟 not due | 更新为 `probed_candidates=2`、`skipped_budget_candidates=2`；down landing 前推进 clock；保留字段类型断言 |
| `app/node_chain_locks_test.go` | 现有断言仍成立（leader 持 per-chain 锁；Update 阻塞/等待） | 不改断言；补充 Update 后 forget 的用例 |
| `app/probe_limiter_test.go` `TestProbeServiceGlobalLimiterAcrossEntryPoints` | 同链 tier+手动并发改为 single-flight，调用数变化 | 只保留容量/峰值/无错断言（已如此），确认并发不超 cap；可补断言“总拨号数 ≤ 无单飞时” |
| `e2e TestNodeChainVerticalSlice` | 期望 3 候选全部被探测（sample_count>0、E 连接 +3、A/B 均被拨）；禁用落地后 5s 内 probe 可能命中复用 | 更新为选择性语义：3 候选中恰好 2 个有样本且 healthy，1 个 unknown/无样本；E 连接 +2；只断言被探测候选前缀的中转被拨、E2 不拨；Operation result 无 `reused` 键；禁用落地触发 `forgetAll` 后仍返回 `target_unavailable` 且样本数不变 |
| `e2e TestNodeTierScheduling` | 同一 manual clock 下重复 tier/scheduler 调用会 not due；T2 tick 断言需更新 | 在 scheduler tier1 触发前 `clock.Advance(70s)`；在最终 T2 调用前 `clock.Advance(400s)`；增加 tick 断言（T2 tick 60s / 语义 300s）；保留 tier 转移断言 |
| `e2e` 新增用例 | 无 | 新增 `TestNodeChainTierDueSelectiveAndEvents`（见测试矩阵） |

## 4. 测试矩阵

### 4.1 unit（domain）

- `TestNodeChainTierIntervalsAndTicks`：`NodeChainTierInterval` T1/T2/T3/无效 = 60s/300s/900s/300s；`NodeChainTierTick` = 60s/60s/900s/60s（无效回落 T2）。
- `TestNodeChainProbeJitterDeterministicAndBounded`：同一 `(chainID, interval)` 重复调用结果相同；`0 <= jitter < interval/10`（300s→<30s，60s→<6s）；不同 chainID 至少产生多个不同值；interval<=0 → 0。
- `TestNodeChainProbeDue`：nil/零时间立即 due；`now < last+interval+jitter` false；等于/超过 true；跨重启（重新调用函数）结果一致；不同链 jitter 不同。
- `TestNodeChainCandidateCooldown`：failures 1/2/3 指数增长；T1/T2 下均不超过 `min(30m, staleAfter/2)`；failures<=0 → 0；staleAfter<=0 时只用 30m 上限。
- `TestNodeChainCandidateScoreExport`：导出函数与 `SelectNodeChainCandidate` 排序一致（低分优先、unmeasured 排后）。

### 4.2 unit（app：flight / due / selective）

- `TestProbeNodeChainConcurrentCallersProbeOnce`：8 个 goroutine 同时 `ProbeNodeChain` 同链；blocking prober；`Prober.Probe` 调用次数 == 预算（K=2 时为 2，不是 8×2）；所有调用返回同一 health；无 error。
- `TestProbeNodeChainReusesRecentResultWithinWindow`：t0 探测；t0+4.999s 再探测 → 无新拨号、结果相同、日志 `"node chain probe reused"` 含 `reused=true`/`chain_id`/`age_ms`/`source=window`；t0+5s 再探测 → 新拨号。
- `TestProbeNodeChainWaiterCancellationDoesNotAffectLeader`：leader 阻塞；waiter ctx cancel 立即返回 `context.Canceled`；release 后另一个 waiter 得到结果；真实拨号仅 1 次。
- `TestProbeNodeChainLeaderCancellationRetriesForLiveWaiter`：leader ctx cancel 使 flight 失败；仍存活 waiter 重试成为新 leader 并成功；取消结果不进入复用缓存。
- `TestProbeNodeChainFlightInvalidatedByChainAndNodeChanges`：探测后 `ChainService.Update`/`RefreshCandidates`、`NodeService.Update`（禁用落地）、`applyOutcomeWithIndex` 节点健康变化后立即手动探测会重新拨号（不复用）；in-flight 中失效不取消、等待者仍拿结果、完成后不写 last。
- `TestProbeNodeChainTierSkipsInFlightChain`：手动 flight 阻塞时调用 `ProbeNodeChainsForTier`；tier 快速返回、不等待、不拨号；汇总日志 `skipped_inflight_chains=1`；手动完成后正常。
- `TestProbeNodeChainTierSkipsNotDue`：t0 探测；t0+interval+jitter-1s tier 调用 → 0 拨号、`due_chains=0`、`skipped_not_due_chains=1`；到 due 时间后 → 正常探测。
- `TestProbeNodeChainsForTierEmptyRoundSkipsSnapshotLoad`：counting store，链未到期：`ListChains==1`、`ListNodeQualityStates==1`、`ListEntries==1`、`ListAccounts==1`、`GetSettings==0`、`ListNodeConfigs==0`、`GetHealthIndex==0`；汇总日志 `due_chains=0` 且含 `duration_ms`。
- `TestProbeNodeChainsForTierLoadsSnapshotOnceOnlyWhenDue`：到期链轮次：`GetSettings/ListNodeConfigs/GetHealthIndex/ListChains/ListNodeQualityStates/ListEntries` 各 1，`ListAccounts` 每 entry 1；batch 写 1/链。
- `TestProbeNodeChainsForTierJitterSpreadsChains`：同 tier 两链，last 时间使一链到期一链未到期 → 只探测到期链。
- `TestProbeNodeChainSelectiveBudget`：K=8 多候选；一轮 `Prober.Probe` 调用数 == 2；单候选链 == 1；候选集合、slot、path_key 不变。
- `TestProbeNodeChainSelectiveCurrentAlwaysProbedEvenDegraded`：runtime reader 返回当前 pathKey；该候选 degraded + ConsecutiveFailures>0 + CooldownUntil 未到 → 仍被探测，样本成功，state→healthy，cooldown 清空。
- `TestProbeNodeChainSelectiveFallbackWithoutReader`：fake engine 未实现 reader → 回退到评分最佳候选作为槽 1；reader 返回 down/不存在 pathKey → 回退最佳挑战者。
- `TestProbeNodeChainSelectiveExplorationRotates`：多候选，当前+挑战者外存在未测/老化候选；槽 2 先选未测/最旧；连续多轮推进 clock 后每个候选都被探测（无饿死）；并列按 slot 稳定。
- `TestProbeNodeChainCooldownSkipsDownAndDegraded`：down 候选 CooldownUntil 未来 → 跳过、不写失败样本；degraded+consecutive>0 cooldown 未到 → 跳过、健康与 Stale 不变；推进到 cooldown 到期后 → 作为恢复候选被探测；成功清空 cooldown。
- `TestProbeNodeChainCooldownCapKeepsCandidateFresh`：失败后 cooldown ≤ staleAfter/2；在到期轮探测时旧 checked_at 年龄 < staleAfter，不因退避被标 stale；全部候选都在 cooldown 时本轮 0 探测且链健康不误判 down。
- `TestProbeNodeChainSkippedCandidatesKeepHealth`：预算/cooldown 跳过候选不写样本、不删除；probed 候选才有样本；无候选集合变化。
- `TestProbeNodeChainTierEvaluatesImmediately`：concurrency=1、两条链；fake engine 记录 batch 写与 `EvaluateNodeChainSelection` 顺序，断言每条链写库后立即评估，不延迟到轮末；`SetPolicy`/`Apply` 调用 0。
- `TestProbeNodeChainEventOnlyOnRealSwitch`：selectingFakeEngine 无 transition → 不发 `chain.node_switched`；有 transition → 恰好 1 条且 payload 含 landing/old/new hops。
- `TestProbeNodeChainDegradedLandingStillProbed` / `TestProbeNodeChainDownLandingSkipsWholeRound`（更新）：degraded 落地仍探测（预算 2）；down 落地整轮跳过、不写候选、返回 `target_unavailable`。
- `TestProbeNodeChainTierRoundSummaryFields`（更新）：断言 `tier/chains/due_chains/probed_chains/skipped_inflight_chains/skipped_not_due_chains/skipped_landing_chains/skipped_candidate_chains/probed_candidates/skipped_candidates/skipped_cooldown_candidates/skipped_budget_candidates/refreshed_chains/duration_ms` 类型与数值。

### 4.3 race

- `go test -race -count=1 ./internal/app ./internal/runtime ./internal/adapters/scheduler ./internal/domain`（`make check-go` 已含 `go test -race -count=1 -short ./...`）。
- 重点并发用例：`TestProbeNodeChainConcurrentCallersProbeOnce`、`TestProbeNodeChainWaiterCancellationDoesNotAffectLeader`、`TestProbeNodeChainManualAndTierOverlap`（手动与 tier 同时触发同链只真实拨号一次）、`TestProbeNodeChainTierSkipsInFlightChain`、`TestNodeChainLockSerializesProbeAndUpdate`（现有）。

### 4.4 e2e

- `TestNodeChainVerticalSlice`（更新，见 3.1）：选择性 2 候选有样本、1 候选未测；Operation result 无 `reused` 字段；E2 不拨号；`EngineHash` 不变；路径探测不回写节点健康；`chain.node_switched` 初始事件；禁用落地后 probe 仍 `target_unavailable` 且候选样本数不变。
- `TestNodeTierScheduling`（更新）：tier 过滤、T1/T2/T3 tick/语义周期断言、clock 推进后 scheduler 触发、tier 转移与事件序列不变。
- 新增 `TestNodeChainTierDueSelectiveAndEvents`（manualClock + countingProber）：
  - 建两条同 tier 链（不同 chainID），首次 tier 轮各探测 2 候选；
  - 未到期时再次调用 → 0 新拨号；
  - 推进超过 `interval+jitter` → 再次探测；
  - 断言候选探测总数 < 全测（K=4 时 2/链，下降 ≥30% 口径）；
  - degraded 落地链仍被探测；down 落地链整轮跳过；
  - 候选健康更新后 `EngineHash` 不变、`chain.node_switched` 不重复/不延迟；
  - 手动 probe 与 tier 重叠只真实拨号一次（可结合 countingProber 计数）。

### 4.5 archtest / 全量门禁

- `cd backend && go run ./tools/archtest`：domain 仅 stdlib；app 仅 stdlib+domain（不导入 scheduler adapter）；runtime 只导入 app/domain；scheduler 只导入 app/domain。
- `make check`（gofmt/vet/golangci-lint/archtest/go test -race -short + 前端 check 无改动预期通过）。
- `make e2e`（`CGO_ENABLED=1 go test -tags e2e -race -count=1 -timeout 120s ./tests/e2e`）。
- `make check-api`：未改 OpenAPI/gen，预期无 diff；`make check-skill`：未改 skill，预期通过。

### 4.6 压测复测（289 节点口径）

- 按 `docs/plans/node-chain-loadtest.md` 流程复测：
  1. 首轮 sweep 后手动全量 probe（K=4）候选探测数从 `289×4≈1156` 降到 `≤289×2=578`（考虑 down hop 后更低），下降 ≥30%。
  2. 手动全量 probe 与 T1/T2 任务重叠时同链不重复拨号；记录墙钟与单链 p95（对比 262s/41.9s 基线，目标不再因排队恶化）。
  3. 记录 tier 日志 `due_chains/probed_chains/skipped_inflight_chains/skipped_not_due_chains/skipped_budget_candidates` 与轮次耗时；空轮（60s tick 无到期）耗时。
- 结果后续写入 `docs/plans/node-chain-loadtest.md`（本轮开发方案只列验收步骤，不预先写数值）。

## 5. 风险、回滚与未决问题

### 5.1 风险与对策

1. **5s 复用返回旧结果**：链/节点状态变化通过 `forget/forgetAll` 失效（`CatalogService.Refresh`、节点健康写入、ChainService 更新/刷新/删除）；窗口仅 5s；ctx 取消结果不缓存。e2e 禁用落地用例验证失效。
2. **单飞死锁/泄漏**：锁顺序固定（flight.mu → 无锁等待；leader 再 per-chain lock → 叶子 limiter）；等待者不占槽；`complete` 用 defer 保证任何返回路径关闭 channel；race + 并发用例覆盖。
3. **tier 遇到手动 in-flight 跳过导致本轮漏测**：下一 tick（60s）重新到期判断，当前/候选健康由手动探测更新；日志 `skipped_inflight_chains` 可观测。
4. **选择性探测漏掉更优候选**：当前候选每轮必测；第二槽位优先补测未测/老化候选，其余按评分挑战者；失败退避到期恢复；e2e 对照全测方案；日志统计 probed/skipped。
5. **cooldown 导致 stale/误切换**：cooldown 上限 `min(30m, staleAfter/2)`；cooldown 跳过不标 stale；stale 只加罚不改可用性；测试覆盖退避不使候选变 stale、不导致无可用候选。
6. **suspect 轮不可达**：预算 2 使单链样本 <5，`ProbeRoundSuspect` 不再触发（K≤4 时原本也不会触发，因 4<5；仅 K≥5 的链行为变化）。失败仍逐候选记录并进入 degraded/down，单次 timeout 不删候选。作为已知限制记录；如后续需要跨链/轮级 suspect，再单独设计。
7. **T2 tick 60s 空转**：空轮只做轻量读并立即返回；counting store 测试断言不读 settings/configs/health；汇总日志含 `due_chains=0` 与耗时。
8. **jitter 后链长期未测**：jitter 上限 10% interval；到期用完成时间；日志统计 due/probed 差值；未测/老化候选由探索位轮转。
9. **大 K 下预算跳过导致候选 stale**：K=16、T2 时非当前候选轮转周期可能超过 staleAfter；stale 只影响挑战者评分，当前始终刷新，不会误切换；记录风险，后续可按观测调预算/阈值。
10. **重启丢失内存 last**：回退到持久化 `chain.Health.CheckedAt`；落地不可用轮次重启后首次立即到期（可接受）。
11. **`CatalogService.Refresh` 调用 `forgetAll` 可能使慢刷新轮次的 in-flight 结果不缓存**：只影响复用缓存，不影响探测结果写库/事件；可接受。

### 5.2 回滚

- 所有改动集中在 `domain` 新增函数、app flight/select/probe、scheduler tick 别名、runtime 只读方法和测试/文档；无 schema/OpenAPI/前端变更。
- 回滚按步骤：scheduler tick 可单独回退为 `DefaultNodeChainTierInterval`（T2 300s tick）；选择性探测可通过把 `nodeChainMaxProbeCandidates` 调大或恢复旧循环回退；single-flight 可移除 coordinator 调用回退为直接 `lockNodeChain`。不涉及数据迁移，回滚安全。

### 5.3 需要 lead 拍板/确认的选择

1. **预算 2 下第二槽位的规则**：本方案采用“未测/超过 `staleAfter/2` 未测的探索位优先，否则最佳挑战者”，而不是“当前+挑战者永远占满”。否则 K>2 时其余候选永远饿死。确认此规则。
2. **suspect 轮可达性**：确认接受“预算 2 后 node 链单链 suspect（≥5 样本）不可达”，不新增跨链 suspect（后续另议）。
3. **全部候选在 cooldown 时本轮 0 探测**：本方案选择严格遵守 cooldown，不强行探测；确认与“每轮至少测 1 个”按“存在可探测候选时”解释一致。
4. **runtime 只读接口**：确认纳入本轮（`app.NodeChainSelectionReader` + `runtime.Manager.CurrentNodeChainPath`，回退保留）；若不加，则改为纯评分近似并把验收改为“近似当前候选必测”。
5. **复用失效范围**：确认在 `CatalogService.Refresh` 与节点健康写入时 `forgetAll`（比 v2 最小方案多一层失效，用于避免落地禁用后 5s 内返回旧成功结果）。

## 6. 预期改动文件清单

### 修改（后端）

- `backend/internal/domain/node_chain.go`（导出 `NodeChainCandidateScore`）
- `backend/internal/app/app.go`（创建并注入 `nodeChainProbeCoordinator`）
- `backend/internal/app/probes.go`（`ProbeService.nodeFlights` 字段）
- `backend/internal/app/node_chain_probe.go`（single-flight 入口、due 轻量路径、snapshot 拆分、选择性探测、cooldown/stale、日志）
- `backend/internal/app/node_chain_selection.go`（`NodeChainSelectionReader` + `CatalogService.currentNodeChainPath`）
- `backend/internal/app/catalog.go`（`nodeFlights` 字段 + `Refresh` 失效）
- `backend/internal/app/chains.go`（`nodeFlights` 字段 + Update/RefreshCandidates/Delete 失效）
- `backend/internal/runtime/node_chain.go`（实现 `CurrentNodeChainPath`）
- `backend/internal/adapters/scheduler/scheduler.go`（tick 改用 domain、导出别名、包注释）

### 新增（后端）

- `backend/internal/domain/node_chain_schedule.go`
- `backend/internal/app/node_chain_flight.go`
- `backend/internal/app/node_chain_probe_select.go`

### 测试

- 新增：`backend/internal/domain/node_chain_schedule_test.go`
- 新增：`backend/internal/app/node_chain_flight_test.go`
- 新增：`backend/internal/app/node_chain_probe_select_test.go`
- 修改：`backend/internal/app/node_chain_probe_test.go`
- 修改：`backend/internal/app/node_chain_probe_opt_test.go`
- 修改：`backend/internal/app/node_chain_locks_test.go`（补充失效/并发断言）
- 修改：`backend/internal/adapters/scheduler/scheduler_test.go`
- 修改：`backend/internal/runtime/node_chain_test.go`
- 修改：`backend/tests/e2e/node_chain_e2e_test.go`

### 文档

- `docs/architecture.md`
- `docs/api.md`
- `docs/data.md`

### 明确不改

- `backend/api/openapi.yaml`、`backend/api/gen/**`、`frontend/**`
- `backend/internal/adapters/httpapi/handlers_chains.go`
- `backend/internal/adapters/store/**`、migrations
- `backend/internal/app/probe_auto_chain.go`
- `backend/cmd/poold/**`
- `Makefile`、`.github/workflows/**`、`.dsh/skills/**`
- 旧残留目录（`bin/`、`configs/`、`runtime/`、`tests/`、`tools/`、`dev-screens/`）

不执行 git commit/push。

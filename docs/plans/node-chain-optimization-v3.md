# 节点链路优化 v3：节点 sweep 降耗与观测收敛

> 已被 [entry-mode-removal.md](entry-mode-removal.md) 取代（用户链路部分）：显式 `node` 链与 `/chains*` 接口已删除，只保留系统维护的 managed node 链；本文为历史记录。

日期：2026-12-19  
状态：Phase A + Phase B 已实现（Phase B 带完整超时兜底）  
前置：`docs/plans/node-chain-optimization-v2.md`、`docs/plans/node-chain-loadtest.md`

## 1. 背景

v2 后 289 节点复测：

- 289 条 node 链手动探测墙钟从 158.5s 降到 **91.4s**，单链 p95 从 12.10s 降到 **6.79s**；
- 但同一轮节点健康 sweep 用时 **77.3s**（`probe_timeout_ms=3000`），已成为总耗时（259s）中最大单项；生产默认 `probe_timeout_ms=8000` 时只会更慢；
- 当前 `ProbeService.Sweep` 对所有节点使用同一套 `probeOptions`：每次都带 `ProbeIPURL` 做延迟 + 出口 IP/profile 探测，成功后 `enrichOutcomes` 再做 geo 查询；down/T3 节点也用完整超时和 profile 路径；
- 节点 tier 调度每 10s 每个 tier 都打 info 日志（即使空轮），日志偏吵，且缺少 sweep 分段耗时，无法判断时间花在探测、geo 还是写库/评估。

## 2. 目标与非目标

### 目标

- 在不改变节点健康语义、tier 语义、节点健康唯一权威的前提下，降低节点 sweep 的稳态耗时，尤其是 down/T3 恢复探测和重复 profile 探测。
- 增加 sweep 分段观测：探测、geo/profile、写库/tier 评估、总耗时；profile 拉取/跳过计数。
- 降低空轮 tier 日志噪声，保留错误/有实际工作的日志。
- 不改变 OpenAPI、前端、store schema、候选集合/EngineHash、`chain.node_switched`/`node.tier_changed` 语义。

### 非目标（本轮不做）

- 不改 T1/T2/T3 语义周期（60/300/900s）、不改 tier 阈值/质量公式。
- 不把节点健康探测换成纯 TCP 探测；不用纯 TCP 成功代替代理可用性。
- 不按 tier 修改 `candidate_limit`/候选集合，不改 v2 的选择性探测/cooldown/stale 规则。
- 不改 `probe_concurrency` 全局 limiter 容量/优先级（除非评审要求；本轮先测量，不贸然提高并发）。
- 不改 `probe_interval_s` 默认 300s；不把 T3 恢复周期改 900s。
- 不做 shadow 引擎、候选前缀共享、jitter/负载进分。
- 不改 `backend/api/openapi.yaml`、生成物、frontend、旧残留目录；不 commit/push。

## 3. 设计

### 3.0 独立评审修订（2026-12-19）

评审结论 `CHANGES_REQUIRED`，已修订：

- **短超时暂缓**：原 3.1 对 down/T3 使用 2s 短超时可能永久饿死 2–8s 的慢节点（T3 恢复只认 healthy）。本轮不启用短超时；后续如需启用，必须有周期性完整超时兜底并补慢节点恢复测试。
- **profile 跳过条件收紧**：不能只用 `ProbeGeoTTLS`（它是 geo 缓存 TTL，默认 6h，不是 profile 刷新周期）。改用独立上限 `nodeSweepProfileMaxAge`（建议 1h，且不超过配置的 `ProbeGeoTTLS`；TTL<=0 时总是刷新），并要求 profile 完整（ExitIP、NetworkType 非 unknown、至少一个 geo 标识）、`UpdatedAt` 非零且不在未来；否则完整探测。
- **配置变更**：节点身份/出口配置变化通常会产生新 node key，新 key 无 profile 会自然完整探测；仅 DNS 等不改变 key 的配置变更由 1h 上限兜底，作为已知限制记录。
- **分段观测覆盖所有返回路径**：统一 defer 输出，包含 settings/listAllNodes/cleanup、probe、geo、apply、health 推送、auto 链、publish 等阶段；失败/suspect/零目标也记录，带 error/suspect/applied 和配置快照。
- **验收口径**：同一 sweep 代码路径两次已有 54.3s vs 77.3s（约 40% 波动），不能拿 77.3s 当基线定 ≤50s。必须同窗口 ≥3 次前后对照，并分别记录 3000ms/8000ms 基线；首次 sweep（无 profile）与稳态 sweep（profile 新鲜）分开统计。
- **日志降噪**：`Hub.PublishLog` 会写 logs 表并 SSE 推送，所有级别都会；空轮不能只降级。改为空轮/无实际工作不发布日志，scheduler tier 成功不发布 bus 日志（仅 debug logger），错误/有实际工作才发布。

### 3.0.1 Phase B：down/T3 恢复探测（评审后补充）

在 Phase A 之后启用，满足评审 P0-1 的“完整超时兜底”要求：

- 判定：节点 `Health.State == down` 或质量状态 tier == T3（`ListNodeQualityStates` 每轮批量读取一次）。
- 探测选项：`IPURL=""`（不取 profile/geo）；超时 `min(settings.ProbeTimeoutMS, 2000ms)`（若配置小于 2s 则用配置值）。
- 兜底：
  - 每个 down/T3 节点维护恢复探测计数（内存，非持久化；节点恢复/非恢复时清理），每 `nodeSweepRecoveryFullEvery=4` 次恢复探测使用完整 `settings.ProbeTimeoutMS`；
  - 若节点历史 `Health.LatencyMS` 大于短超时，则立即使用完整超时（避免已知慢节点被短超时永久挡住）。
- 仍使用真实代理延迟探测（`ProbeLatencyURL`），保持节点健康唯一权威；探测成功按现有状态机恢复并评估 tier。
- 日志增加 `recovery_probes/recovery_short_timeout/recovery_full_timeout/profile_skipped_recovery`。
- 测试：短超时失败但第 4 次完整超时恢复；历史慢节点首次即完整超时；profile 跳过与恢复计数；health/tier/事件回归。

### 3.1 按节点状态的 sweep 探测配置

在 `ProbeService.Sweep` 构造 per-node 探测选项，而不是所有节点共用 `probeOptions(settings)`：

1. **普通节点（healthy/degraded/unknown）**：
   - 读取节点已有 `Profile`（`listAllNodes` 已包含 profile/health）；定义“profile 新鲜且完整”：
     - `Profile != nil`、`ExitIP != ""`、`NetworkType != "" && NetworkType != unknown`、至少一个 geo 标识（`Country != "" || ASN != 0 || Latitude != nil`）；
     - `UpdatedAt` 非零、不在未来；
     - `age = now - UpdatedAt` 小于 `nodeSweepProfileMaxAge`：`ProbeGeoTTLS <= 0` 时视为过期（总是刷新）；否则 `maxAge = min(ProbeGeoTTLS, 1h)`。
   - 满足条件则本次 sweep **跳过 profile 请求**：`IPURL=""`；只测延迟，保留既有 profile，不触发 `node.profile_updated`；否则保持完整 `probeOptions(settings)`（延迟 + IP/profile + geo）。
   - `enrichOutcomes` 只处理带 `ExitProfile` 的成功结果，跳过 profile 的节点不会产生 geo 查询；`applyOutcomeWithIndex` 只在 `outcome.ExitProfile != nil` 时 `PutNodeProfile`，既有 profile 保留。
2. **down/T3**：Phase B 已启用短超时 + 周期完整超时兜底，详见 3.0.1。
3. **首次 sweep**：所有节点 profile 为空，仍会做完整 profile 探测；本优化主要降低后续稳态 sweep。验收需分别记录“首次”和“第二次及以后”。

### 3.2 sweep 分段观测

- 在 `Sweep` 内用 defer 统一记录阶段时间（使用 `s.clock.Now()`，不直接 `time.Now()` 以符合 archtest），覆盖零目标、suspect、错误、apply 失败等所有返回路径：
  - `setup_ms`：settings/listAllNodes/cleanup；
  - `probe_ms`：并发探测阶段（含 per-node 选项选择）；
  - `geo_ms`：`enrichOutcomes` 阶段；
  - `apply_ms`：健康/profile 写入 + tier 评估；
  - `health_ms`：GetHealthIndex/健康推送/catalog；
  - `auto_ms`：`probeAutoChainsOnSweep`；
  - `total_ms`：整个 sweep；
  - 计数：`total/succeeded/failed`、`profile_fetched`（尝试次数，区分成功/失败）、`profile_skipped`（按 fresh/incomplete/expired 分原因）、`suspect`、`applied`、`error`；配置快照：`probe_timeout_ms`、`probe_concurrency`、`profile_max_age_ms`。
- 通过专用 `logProbe` / `s.logNodeChainProbe` 发布结构化日志（沿用 bus PublishLog；不改变 Operation result/API）。有实际 sweep 才发布；错误路径带 error。
- 不新增 `SweepResult` 字段（避免 Operation result/前端契约变化）；仅日志观测。

### 3.3 tier 日志降噪

- `ProbeNodeChainsForTier` 已有轮次日志：空轮/无实际探测不发布 bus 日志（仅 debug logger）；有 due/probed 才发布 info；保留。
- scheduler 的 tier job 成功日志（`scheduler: node-chain tier probe finished`）**不再发布 bus 日志**（避免每 10s 写 logs 表/SSE），只写 debug logger；失败/告警保持 warn/info。
- 不改变调度 tick/周期/错误日志；如现有测试断言 info 日志，需同步更新并确认 UI 日志页不依赖该 info。

### 3.4 测试与验收

- 单测（app）：
  - profile 新鲜且完整（TTL/1h 内、ExitIP/NetworkType/geo 完整、UpdatedAt 合法）节点跳过 `IPURL`、不调用 geo、不覆盖既有 profile；profile 缺失/不完整/过期/未来 UpdatedAt/TTL<=0 仍完整探测。
  - 跳过 profile 的节点仍会更新 health/延迟/健康状态；profile 不完整（geo 失败、NetworkType=unknown）下一轮会补拉。
  - `enrichOutcomes`/`PutNodeProfile`/`node.profile_updated` 调用次数符合预期；health/tier/事件语义回归。
  - sweep 分段日志覆盖所有返回路径（零目标/suspect/错误/apply 失败），字段存在且计数正确；profile_skipped 原因计数正确。
  - tier 空轮不发布 bus 日志；有 due 发布 info；scheduler 成功不发布 bus 日志；错误/告警保留。
  - 短超时相关测试留到 Phase B；本轮确保 down/T3 仍按配置超时探测。
- 回归：`make check`（含 archtest、race、前端 107 tests）、`make e2e`、`make check-api`/`make check-skill` 无意外 diff。
- 压测（289 节点，`probe_timeout_ms=3000` 和默认 8000 各至少一次）：
  - 记录首次 sweep、第二次/稳态 sweep 的总耗时与分段耗时；同一窗口 ≥3 次前后对照，分别记录 3000ms/8000ms 基线；
  - 记录 profile_fetched/profile_skipped 原因计数；
  - 不设拍脑袋固定目标；以分段数据确认 geo/profile 阶段占比下降，稳态 sweep 不劣于基线且 profile 拉取次数明显减少；
  - 确认 `EngineHash`、节点 health/tier、`node.tier_changed`、`chain.node_switched`、落地不变量无回归。

## 4. 风险与对策

- **profile 新鲜度判断错误导致出口 IP 长期不更新**：独立上限 `min(ProbeGeoTTLS, 1h)` + profile 完整性检查 + UpdatedAt 非未来；TTL<=0 时总是刷新；测试覆盖边界；过期/不完整下一轮补拉；配置变更由 node key 变化或 1h 上限兜底（记录限制）。
- **短超时误判慢节点**：Phase B 已加每 4 次完整超时 + 历史慢延迟立即完整超时，并有慢节点恢复测试。
- **跳过 profile 导致 purity/geo 评分不更新**：profile 在 TTL 内视为有效；TTL 到期后刷新；节点 tier 质量评估仍使用当前 health/profile；测试确认不会因跳过 profile 误降/误升 tier。
- **`enrichOutcomes` 依赖 ExitProfile**：跳过 profile 的节点 `ExitProfile=nil`，现有代码已跳过；确认不会写入空 profile。
- **日志降级影响 UI/诊断**：仅降 scheduler 成功空轮日志；错误/告警保留；检查测试和前端日志页不依赖。
- **首次 sweep 仍慢**：明确不承诺首轮收益；若首轮也需优化，另评估 profile 异步/分频刷新（本轮不做）。

## 5. 实施边界

- 主要文件：`backend/internal/app/{probes.go,probes_test.go}`、`backend/internal/adapters/scheduler/scheduler.go`（成功日志不发布）、相关 `scheduler_test.go`、`backend/internal/app/probes_opt_test.go`/新增 sweep 测试、`docs/architecture.md`/`docs/data.md`（sweep 行为与观测）、`docs/plans/node-chain-loadtest.md`（v3 复测）；可新增可复现压测脚本（不写入订阅/凭据）。
- 可能读取但不需要改：`domain`（Node/Profile/Tier 已有字段）、store（`ListNodeQualityStates` 已有）、`catalog`。
- 不涉及：frontend、OpenAPI/生成物、store schema、runtime、v2 调度/选择性探测核心逻辑、旧残留目录。
- 不执行 git commit/push。

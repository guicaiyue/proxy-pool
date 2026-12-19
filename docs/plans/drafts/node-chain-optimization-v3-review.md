# v3 方案独立评审：性能/测量有效性、SRE 可观测性、数据正确性与回归风险

评审对象：`docs/plans/node-chain-optimization-v3.md`  
结论：**CHANGES_REQUIRED**

## 1. 方案事实核查

已核实（代码证据）：

- `listAllNodes` 通过 `Store.ListNodes` 分页读取，`assembleNodes(..., true)` 会填充 `Node.Health` 与 `Node.Profile`（`backend/internal/adapters/store/nodes.go:167-212,292`，`catalog.go:552`）；方案“已包含 profile/health”成立。
- `ListNodeQualityStates` 已是 `Store` 接口方法（`app/ports.go:128`，`store/node_quality.go:55`），可用于 T3 批量判定；但需处理无质量状态记录、禁用节点和状态滞后。
- `Sweep` 当前确实对所有节点共用一份 `probeOptions(settings)`（`probes.go:425,432`），成功探测默认带 `ProbeIPURL`。但“成功后 enrichOutcomes 再做 geo 查询”不完全准确：`enrichOutcomes` 在旧 profile 同 IP、已有 geo 且 TTL 内会直接复用（`probes.go:121-126`），只有 geo 缺失或 IP 变化才批量查询。省下的主要是**出口 IP 请求**，不是每次 geo。
- `enrichOutcomes` 对 `ExitProfile == nil` 直接跳过（`probes.go:108,142`）；`applyOutcomeWithIndex` 仅 `ExitProfile != nil` 时 `PutNodeProfile`（`probes.go:315-341`）。跳过 profile 不会写库、不会覆盖旧 profile，方案成立。
- `NodeProfile.UpdatedAt` 在写 profile 时置为探测时间 `at`（`probes.go:329`），`DefaultProbeGeoTTLS=21600`（6h，`domain/settings.go:15`），校验上限 30 天（`domain/settings.go:143-144`）。
- scheduler tier 成功日志在每次 tick 以 info 发布（`scheduler.go:724-725`）；T1/T2 tick 为 10s（`domain/node_chain_schedule.go`），空轮噪声确实存在；app 轮次日志空轮已是 debug（`node_chain_probe.go:226-244`）。
- 方案称“首次 sweep 所有 profile 为空”：仅冷启动/空库成立；升级已有库会保留旧 profile，可能首轮就跳过。

## 2. 必须修改点（按优先级）

### P0-1 短超时会永久饿死慢节点，必须给出恢复兜底

对 down/T3 节点**每次**都取 `min(ProbeTimeoutMS, 2000)`，而 T3 恢复只认 `healthy`（`node_tier.go:165-175`）。若节点正常延迟介于 2s 与配置超时（默认 8s）之间，一旦进入 down/T3，后续所有恢复探测都必然超时，永远无法恢复。这不是“误判一次”，而是永久排除。必须至少满足其一：周期性使用完整超时探测；或超时下限按节点历史成功延迟/配置超时比例设定；或仅对连续失败达到一定次数后的节点缩短并定期全超时复核。并补“慢节点从 down/T3 恢复”的回归测试。

### P0-2 profile 新鲜度判定不完整，会把“无 geo 的 profile”锁死 6h

`enrichOutcomes` 在 geo 控制面失败或 `NetworkType` 为空时仍可能写出只有 `ExitIP`、`NetworkType=unknown` 的 profile（`probes.go:131-157,315-340`）。方案只检查 `ExitIP != ""`、`UpdatedAt` 非零和 TTL，会把这类的 profile 视为新鲜并跳过刷新，导致 purity/geo 长期错误。判定必须同时要求 geo/评分完整（如 `NetworkType` 非空且非 unknown、`Country/GeoSource`、`Purity.RulesVersion` 等），并与 `enrichOutcomes` 的复用谓词统一（后者用 `<= ttl`，方案用 `<`，边界也不一致）。另需处理 `UpdatedAt` 在未来（时钟回拨）时不得判为新鲜，以及空 `ExitIP` 结果不得覆盖旧 profile。

### P0-3 复用 `ProbeGeoTTLS` 作为 profile 刷新周期风险过高

该设置是 geo 缓存 TTL，不是“出口 IP/purity 刷新周期”；默认 6h、上限 30 天。按此跳过，节点出口 IP 变更、purity/hosting 变化最长 30 天不被发现；而 purity 占 tier 质量分 50%（`node_tier.go:134,137,253`），tier 迁移会被延迟。必须加独立上限（例如内部常量不超过 `probe_interval × N` 或 30m），或在文档中明确并限制最大跳过时长；同时处理 `ProbeIPURL`/`ProbeGeoURL`/TTL 配置变更后的刷新（否则改配置后仍按旧 profile 判定）。若不能接受出口 IP 6h 不校验，应退一步：保留出口 IP 探测，仅跳过 geo 批量查询（现有逻辑已做 IP+TTL 复用）。

### P0-4 验收指标目前不可验证

`node-chain-loadtest.md` 显示同一 sweep 代码路径两次 54.3s 与 77.3s（第 82、118 行），波动约 40%；以 77.3s 为基线、目标 ≤50s 落在噪声内，无法证明收益。且未给 8000ms 基线。必须：先落地分段计时，按同一网络窗口、同配置做至少 3 次前后对照（3000ms 与 8000ms 各一组），报告中位数/p95 与 `probe_ms/geo_ms/apply_ms`、`profile_skipped/fetched`，并明确“稳态”定义（profile 已预热且未过期）。另外 `total_ms` 不能从 `started := s.clock.Now()` 开始算——该时间点在 `GetSettings/listAllNodes/cleanup` 之后（`probes.go:358-402`），应覆盖整个 Sweep；阶段边界需补齐 `GetHealthIndex`、`forgetAll`、`catalog.PushHealth`、`probeAutoChainsOnSweep`（建议单列 `auto_ms`），并说明 `probe_ms` 含 limiter 排队时间。

### P0-5 分段日志必须覆盖所有返回路径，并区分“尝试/成功”

Sweep 有零目标、suspect 不应用、GetHealthIndex 失败、apply 中途失败等提前返回（`probes.go:403-413,454-464,476-483`）；只在正常结束打日志会漏掉最需要观测的慢/失败轮。应用 defer 或统一收尾输出，至少带 `suspect/applied/error` 与已完成的阶段耗时。计数语义要定清：`profile_fetched` 是尝试还是成功（建议拆 `profile_fetch_attempted/succeeded/failed`），`profile_skipped` 按原因（fresh/geo-missing/expired），`recovery_short_timeout` 是命中短超时的节点数而非失败数。日志还应带 `probe_timeout_ms`、`probe_concurrency`、`profile_ttl_s`，否则压测结果不可比。

### P1-1 日志降级并不真正降噪/降存储

`Hub.PublishLog` 对所有级别都同步写 `logs` 表并 SSE 推送（`app/events.go:104-118`），`AppendLog` 无级别过滤（`store/ops.go:321-352`）；前端日志页默认 `level='all'`（`LogsPage.tsx:236`），且 `PruneLogsBefore` 目前只有测试调用、无生产清理。把 scheduler 成功日志从 info 改 debug 只改变级别字段，行数不变、默认页面仍显示，达不到“降噪”目标。应改为空轮不发布（或仅在有 due/实际工作时发布；app 轮次日志已具备 info/debug 区分），并明确日志保留策略；同时确认测试/UI 不依赖该 info。

### P1-2 短超时会改变 suspect 判定与整轮语义

`result.Suspect` 基于全部节点失败比例（`probes.go:444-464`），短超时可能把慢成功变成失败；一旦越过 `probe_round_suspect_ratio`（默认 0.8），整轮 `Applied=false`，连健康节点也不更新。需要评估并测试短超时对 suspect 比例的边际影响；建议恢复探测失败是否应计入 suspect 单独说明，至少不能无测试地上线。

### P1-3 跳过 profile 的副作用需明示并补测试

- `node.profile_updated` 不再触发；前端实时页依赖该事件刷新节点状态（`frontend/apps/console/src/features/nodes/realtime.ts:104`），事件页也不会出现，需确认无功能/诊断依赖，并更新相关测试断言。
- 跳过期间 `UpdatedAt` 不变，UI 的 profile 时间会显示较旧；这是真实状态，不是 bug，但要在文档说明。
- T3 判定若质量状态缺失/滞后（如 suspect 轮不写状态），需明确以 `Health.State == down` 或 `Tier == T3` 的优先级，并测试两者不一致的情况。

## 3. 建议补充项

1. **测试矩阵**：补充 geo 缺失 profile 不跳过、TTL=0/负/正好边界、未来 `UpdatedAt`、`ProbeIPURL/ProbeGeoTTLS` 变更、慢节点恢复、suspect 交互、取消/提前返回日志、`profile_updated`/`tier_changed` 事件次数、空 profile 不覆盖旧值、per-node 选项无数据竞争。
2. **SRE/观测**：当前只靠日志可接受（不改 Operation/OpenAPI），但建议在日志中记录阶段计数与配置快照；若已有 diagnostics 能力可优先复用。`probe_ms` 与 limiter 等待分离，geo 阶段拆“profile 读库/geo 网络”更利于定位。压测脚本应固化（或至少把命令、配置、种子数据、统计口径写入 `node-chain-loadtest.md`），否则 289 节点结果不可复现。
3. **执行顺序**：先落观测与严格谓词的 profile 跳过；短超时待恢复兜底测试通过后再上；scheduler 日志改为“无工作不发布”而非仅降级。所有改动保持 app 不导入 scheduler、用 `s.clock.Now()`（archtest 要求），不改 OpenAPI/frontend/store schema/EngineHash/事件语义。

## 4. 推荐首批实施清单与验收门槛

首批：

1. Sweep 全路径分段日志（total 从入口计时；probe/geo/apply/auto；计数与配置快照；错误/取消也输出）。
2. 严格 profile 新鲜度谓词（geo/purity 完整、TTL 上限、未来时间、配置变更刷新），并统一复用逻辑；补对应单测。
3. 短超时仅在具备恢复兜底策略后启用（否则本轮先不做）；补慢节点恢复测试。
4. scheduler 空轮成功日志不发布（或等价机制），并补日志级别/条数断言；确认前端默认 all 下不再产生该噪声。
5. 固化压测脚本与统计口径，补 3000/8000ms 基线与稳态复测。

验收门槛：

- `make check`（含 archtest/race）、`make e2e`、`make check-api`、`make check-skill` 无意外 diff；新增测试全过。
- 3000ms 与 8000ms 各至少 3 轮前后对照：报告 total/p50/p95 与 `probe_ms/geo_ms/apply_ms/auto_ms`、profile 计数；稳态总耗时相对同网络基线下降且无 suspect 异常升高。
- 慢节点（延迟介于短超时与配置超时之间）在有限轮次内可从 down/T3 恢复；profile 过期后必刷新；跳过 profile 不产生 `node.profile_updated`、不覆盖旧 profile；EngineHash、节点 health/tier、`node.tier_changed`、`chain.node_switched`、落地不变量无回归。

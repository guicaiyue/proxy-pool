# 节点链路优化 292 节点压测记录（2026-12-19）

> 2026-12-29 注：本文压测用的 292 条显式 `mode=node` 链与 `entry.mode=chain` 引用已在 commit `046fc6d`（端口去模式化）中删除，现在只保留系统按落地维护的 managed node 链；下列数字仅作历史记录。

范围：本地 `poold`（2026-12-19 压测时的工作树构建，`go build -tags with_quic,with_utls,with_wireguard`），两个真实订阅合计 **292 个唯一节点**（L站 288 + infiniPort 12，经订阅解析/去重后 292）。测试数据目录独立，未使用生产数据；订阅 URL 与 token 不写入本文件。

## 配置

- `probe_timeout_ms=3000`，`probe_concurrency=16`，`probe_interval_s=300`，`auto_chain_probe_interval_s=0`。
- 节点链：292 条，`mode=node`，每节点固定落地，`min_hops=1`、`max_hops=2`、`candidate_limit=4`，空 filter。
- 每条 node 链通过一个 `enabled=false` 的 `entry.mode=chain` 引用，触发候选 outbound 构建；不启动监听端口。
- 预算常量：`NodeChainOutboundBudget=4096`（2026-12-25 第二次复核恢复有依据上限，撤回上轮为旧验收临时翻倍的 8192；所有 node 链统一按 `candidate_limit×max_hops` 预留，见 `node-chain-optimization.md` §1 #8 与第二次复核；原 512 按 292 节点无法容纳，已按本轮结果放宽到 4096）。

## 结果

| 阶段 | 结果 |
| --- | --- |
| 两个订阅导入/刷新 | 约 1.0s（首次），292 个唯一节点 |
| 节点 sweep（292 节点） | **54.0s**；158 成功 / 134 失败；suspect=false；健康分布 healthy=158 / degraded=31 / down=103 |
| 292 条 node 链创建 | p50 **0.122s**、p95 **0.180s**、max 0.259s；0 错误 |
| 292 条引用 entry 创建 | p50 **0.171s**、p95 **0.237s**；0 错误 |
| 引擎构建/就绪 | 等待约 **2.5s**；**2336 outbounds**；generation 5；state=ready |
| 292 条链并发探测（16 并发） | 总墙钟 **161.3s**；单链操作 p50 **8.31s**、p95 **12.34s**、max 12.38s；292/292 成功 |
| 候选健康 | 1168 个候选：healthy **676**、degraded **492** |
| 落地不变量抽检 | 200 个候选，0 违规（末跳恒为 landing、前缀不含 landing） |
| 总墙钟 | **306s**（含 sweep、创建、引擎、探测） |

## 分层验证

连续 4 轮节点 sweep（每轮约 52–55s）后，节点 tier 分布：

| 轮次 | T1 | T2 | T3 |
| --- | ---: | ---: | ---: |
| 第 1 轮后 | 0 | 292 | 0 |
| 第 2 轮后 | 22 | 162 | 108 |
| 第 3 轮后 | 22 | 165 | 105 |
| 第 4 轮后 | 23 | 166 | 103 |

- T1 节点每 60s 触发候选探测，T2 每 300s，T3 跳过候选优化；调度日志确认 `node_chain_tier1/2/3` 任务注册并按 tier 执行。
- T2 在 292 节点规模下一轮候选探测接近/超过 300s 周期（292 条链手动 16 并发探测 161s；T2 还包含更多重试/超时），存在持续占用探测资源的风险。

## 结论与后续

1. **候选生成/创建不是瓶颈**：292 条链创建 p95 < 0.2s；**真实探测是瓶颈**，单链最坏约 12s（3s 超时 × 4 候选），大规模必须靠 tier 降低频率/跳过 T3。
2. **512 预算不足以覆盖 292 节点**：按 K=4/h=2 实际 2336 outbounds；已放宽到 4096（2026-12-25 第二次复核恢复该值，撤回临时 8192），最终预算需结合引擎构建/内存与探测周期继续标定。
3. **T2 周期需调**：建议默认 T2 周期从 300s 放宽（如 600s）或按节点数/候选数动态限流；T1 60s、T3 900s 可保留。
4. **未完成**：节点健康 sweep 本身未按 tier 拆分（仍统一 `probe_interval_s`）；T3 恢复依赖该 sweep，T3 900s job 目前轻量 no-op；真实后端页面闭环未在本轮跑。

## 优化建议（经独立评审修订，2026-12-19）

独立评审见 `docs/plans/drafts/node-chain-opt-review.md`（结论 `CHANGES_REQUIRED`，已按评审修订）。原建议中有三处需要纠正：

- **“492 degraded 主要来自 134 个失败落地”不成立**：节点 sweep 一次失败后是 `degraded`（`Usable`），`down` 才被跳过；报告里的 103 个 down 是后续多轮 sweep 后的状态，和首次 sweep 的 134 failed 不是同一快照。不能据此声称“跳过 degraded 落地省 40%”。
- **不得按 `state!=healthy || FailStreak>0 || stale` 跳过 degraded/stale 落地**：degraded 仍被路由使用，设计只允许 landing down 跳过。
- **同链候选并行（原 P0-4）本轮不做**：与“同链/同落地候选串行”设计冲突，可能因互相争抢导致测量失真；需先改设计。

### 本轮已实现（修订后首批）

1. **probe 轮次快照**：`ProbeNodeChainsForTier` 每轮只加载一次 settings/configs/health/routes/chains/refs/tier；手动 `ProbeNodeChain` 也加载一次；慢刷新复用同一快照。
2. **移除链尾 `PublishPolicy`**：探测不再每条链重建策略；候选健康用 `SetChainCandidateHealthBatch` 单事务写入（校验链存在、`mode=node`、landing 未变、path_key active），随后只做 `PushNodeChainPathHealth` 增量 path-health 合并 + 单链选择评估/事件。
3. **候选跳过规则修正**：只跳过任一跳节点 down/disabled/缺失的候选；degraded 落地与中转照常探测；landing down/disabled/缺失仍整轮跳过（`target_unavailable` 语义不变）。
4. **全局探测 limiter**：`ProbeService` 全局 probe limiter（容量取 `probe_concurrency`），所有入口接入（sweep、auto/node 链、手动 probe、entry），叶子 acquire/release；高/低优先级队列，低优先级防饿死，context 取消释放；auto 链并发 clamp 到 16。
5. **Sweep 去 O(N²)**：`Sweep` 每轮读取一次健康索引并在内存维护，不再逐节点 `GetHealthIndex`。
6. **共享 per-chain 锁**：`ChainService.Update`/`RefreshCandidates` 与探测共用同一把 per-chain 锁（不同链互不阻塞）。
7. **观测**：`ProbeNodeChainsForTier` 每轮结构化日志记录 tier、链数、probed/skipped、候选数、慢刷新数、耗时。

### 后续待做（修订后）

- **选择性/自适应探测**：优先测当前路径 + 最佳挑战者 + 未测/探索位；down/degraded 候选按 cooldown 退避；不按 tier 改用户 `candidate_limit`（避免候选集合变化触发重建/预算/UI 不一致），只决定本轮探测哪些候选/探测预算。
- **到期时间 + 抖动调度**：加每链 `last_probed_at/next_probe_at` 与观测后再调 T2 周期（原建议 600s 暂缓，需联动 stale 阈值/慢刷新/恢复时延）。
- **节点健康 sweep 按 tier 拆分**：先修 sweep 内重复读取/串行写库并分段计时；T3 恢复不能用纯 TCP 成功代替代理可用性，建议保留 300s 短超时探测且不带 profile/geo，而非直接改 900s。
- **自适应超时**：需护栏（首次/无样本候选与节点 sweep 用配置超时，收缩有下限和样本要求）。
- **评分/候选增强**：jitter/负载进分、探索位属于 v1 非目标，需先改设计。
- **P2 架构**：shadow/ephemeral 探测引擎留待 500+ 节点或 K 增大后评估；候选前缀共享优先级低；压测脚本后续固化为 benchmark。

## P0 修订后复测（2026-12-19 17:10–17:22）

按修订后的首批实现（轮次快照、去掉链尾 `PublishPolicy`、批量候选健康写入 + 增量单链推送、候选跳不可用跳、全局 probe limiter、Sweep 健康索引复用、per-chain 锁共享、tier 日志）重新构建并复测；订阅时间点不同，本轮解析出 **289 个唯一节点**。

### 首轮 sweep 后直接压测（与上轮同口径）

| 指标 | 上轮（292 节点） | 本轮（289 节点） |
| --- | ---: | ---: |
| 节点 sweep | 54.0s（158 成功 / 134 失败） | 54.3s（182 成功 / 107 失败） |
| 链创建 p50 / p95 | 0.122s / 0.180s | 0.107s / 0.180s |
| 引擎 outbounds / 就绪 | 2336 / 2.5s | 2312 / 2.5s |
| 289 链手动探测墙钟 | 161.3s（292 链） | **158.5s** |
| 单链 p50 / p95 | 8.31s / 12.34s | 8.14s / 12.10s |
| 候选 healthy / degraded | 676 / 492 | 658 / 498 |

- **结论**：首轮 sweep 后所有节点都还是 `degraded`（非 down），因此“跳不可用跳”规则不会减少这一轮的探测；墙钟仍由网络探测主导，与上轮基本持平（约 158s）。快照/批量/去 `PublishPolicy` 降低的是 CPU/DB 开销，不在该网络墙钟上直接体现。

### 追加两轮 sweep 后的复测（验证 down 跳过与争用）

连续再做 2 轮节点 sweep（第 2 轮 99s / 失败 111，第 3 轮 65s / 失败 119）后：

- tier 分布：T1=22 / T2=186 / T3=81；节点健康：healthy=170 / degraded=38 / down=81。
- 手动探测全部 289 条链：**206 成功 / 83 失败（均 `target_unavailable`，落地 down 整轮跳过）**；候选共 824 个（healthy 608 / degraded 155 / down 61），明显少于首轮的 1156 个。
- 但这轮墙钟 **262.4s**、单链 p95 **41.9s**，比首轮差：手动全量探测与 T1/T2 调度任务、per-chain 锁、全局 limiter 发生争用；80 条 down 落地快速失败，其余链排队等锁/等全局探测槽。说明：
  1. down 跳过规则确实生效，候选探测总量下降；
  2. **不要用“手动全量 probe”与 tier 定时任务同时跑来做容量判断**；生产应只依赖 tier 调度，或先暂停/合并重复探测；
  3. 下一步需要 per-chain 去重/合并（同一链已在排队或刚探测则复用结果），以及到期时间 + 抖动调度，避免同链两边排队。


## v2 实现说明（2026-12-19，未重新压测）

v2 实现（single-flight/5s 手动复用、T1/T2 10s tick + chainID 确定性槽位到期、每轮每链预算 2 的选择性探测与 cooldown 退避）已合入 `rewrite/go`（随 `v2026.12.26` 上线），预期口径变化：

- 候选探测数：每链每到期轮 ≤2（K=4 时约 50% 下降，目标 ≥30%）；down/cooldown 候选进一步跳过。
- 同链重叠：手动 probe 与 tier 任务并发时只执行一次真实探测（tier 遇 in-flight 跳过；手动 5s 内复用最近结果，复用仅写日志），不再同链两边排队；验收口径为“并发及 5s 内只拨一次；重叠不重复排队、不因锁争用恶化 p95”。
- 调度：T1/T2 job tick 10s，语义周期仍 60s/300s；按槽位分桶 + lastProbeStart+interval 到期；有到期链才读完整快照，先过滤未引用显式链与本轮不可探测落地（2026-12-26 第四轮补：缺失/禁用落地，显式链落地 health 不可用；managed 链落地直连 down 仍保留）再应用单 tick 最多 32 条上限，超限按最久未测优先（第三次复核：未引用显式链不占名额）；空轮只读链列表与 tier（不读 refs/settings/configs/health）。
- 复测尚未在本轮执行（需重新导入真实订阅/节点并运行本地 poold）；复测时应记录候选数、单 tick 到期数、空轮耗时、墙钟 p50/p95、EngineHash/事件/落地不变量。

## v2 复测结果（2026-12-19 20:38–20:42）

同一套配置（`probe_timeout_ms=3000`、`probe_concurrency=16`、289 条 node 链、K=4、max_hops=2、每链禁用 chain entry 引用）在 v2 实现上复测：

| 指标 | v1 首轮（289 节点） | v2 首轮（289 节点） |
| --- | ---: | ---: |
| 节点 sweep | 54.3s（182 成功 / 107 失败） | 77.3s（128 成功 / 161 失败，网络波动） |
| 链创建 p50 / p95 | 0.107s / 0.180s | 0.111s / 0.165s |
| 引擎 outbounds / 就绪 | 2312 / 2.5s | 2312 / 2.5s |
| 289 链手动探测墙钟 | 158.5s | **91.4s** |
| 单链 p50 / p95 | 8.14s / 12.10s | **5.28s / 6.79s** |
| 候选总数 / 有样本候选 | 1156 / 约 1156 | 1156 / **600**（约 52%） |
| 候选状态 | 658 healthy / 498 degraded | 300 healthy / 300 degraded / 556 unknown（未测保留） |
| 引擎 hash 前后 | — | **不变**（`hash_unchanged=true`） |
| 总墙钟 | 302.7s | 259.0s（含 sweep 77s） |

- 选择性预算 2 生效：每链每轮最多 2 个候选有样本，其余候选保留 `unknown` 不写 0、不删除；候选集合/槽位/outbounds 不变，EngineHash 不变。
- 手动探测与 10s tick 的 tier 任务并发时，single-flight 合并同链探测；墙钟从 158.5s 降到 91.4s，p95 从 12.1s 降到 6.8s。
- 节点 sweep 本轮受上游网络波动变慢（77s），与 v2 探测改动无关；v2 未改变节点 sweep 的并发/超时语义。
- 尚未在本轮复测中验证：多轮 tier 转移后的单 tick 到期分布、空轮耗时、`chain.node_switched` 事件序列；这些由单测/e2e 覆盖，后续可在长稳运行中观察。

## v3 Phase A 实现说明（2026-12-19，尚未压测）

v3 Phase A 已实现，但**尚未在本文件记录新的压测结果**；以下只描述行为与复测口径，不写未验证的性能数字。

- **profile 跳过**：`ProbeService.Sweep` 对 profile 新鲜且完整的节点使用 `IPURL=""`，只测延迟，保留既有 profile，不写 profile、不发 `node.profile_updated`；profile 缺失/不完整/过期/未来 `updated_at`/`probe_geo_ttl_s<=0` 时仍走完整探测。新鲜上限 `min(probe_geo_ttl_s, 1h)`。down/T3 本轮不做短超时，仍按配置超时探测。
- **分段观测**：每次 sweep 发布 `node probe sweep finished` 日志，覆盖零目标/suspect/错误/apply 失败等所有返回路径；字段含 `setup_ms/probe_ms/geo_ms/apply_ms/health_ms/auto_ms/total_ms`、`total/succeeded/failed/suspect/applied`、`profile_fetched/profile_fetched_succeeded/profile_fetched_failed`、`profile_skipped_fresh/incomplete/expired/invalid_time` 与配置快照 `probe_timeout_ms/probe_concurrency/profile_max_age_ms`。不改变 Operation result/API。
- **日志降噪**：`ProbeNodeChainsForTier` 空轮/无实际工作只写 debug logger，不发布日志总线；有 due/probed 才 info。scheduler tier job 成功不再发布总线日志，错误/告警保留。
- **复测口径**：需在同一网络窗口、同一配置下，分别对 `probe_timeout_ms=3000` 与默认 `8000` 各做 ≥3 次前后对照；区分首次 sweep（无 profile）与稳态 sweep（profile 新鲜）；记录 total/p50/p95 与各分段耗时、`profile_fetched`/`profile_skipped_*` 原因计数，并确认 `EngineHash`、节点 health/tier、`node.tier_changed`、`chain.node_switched` 与落地不变量无回归。本轮未设定固定耗时目标。

## v3 Phase A 复测（2026-12-19 23:08–23:10）

仅测节点 sweep（294 个唯一节点，`probe_timeout_ms=3000`、`probe_concurrency=16`、`probe_geo_ttl_s` 默认 21600s）：

| 指标 | 首次 sweep | 第二次 sweep（稳态） |
| --- | ---: | ---: |
| 总耗时 | 63.7s | 53.4s |
| `probe_ms` | 61.8s | 52.3s |
| `geo_ms` | 1.5s | 0.8s |
| `apply_ms` | 85ms | 70ms |
| `profile_fetched` | 294（成功 134 / 失败 160） | 160（成功 34 / 失败 126） |
| `profile_skipped` | 0（全部 incomplete） | 134（全部 fresh） |
| 节点结果 | 172 成功 / 122 失败 | 166 成功 / 128 失败 |

- profile 跳过生效：第二次 134 个完整且新鲜 profile 跳过出口 IP/geo 请求；总耗时下降约 16%，`geo_ms` 下降约 47%。
- 剩余耗时仍主要在 `probe_ms`（52.3s）：128 个失败节点的 profile 不完整，仍按完整探测走 3s 超时；当前 down/T3 短超时未启用（按评审暂缓）。后续 Phase B 需带完整超时兜底后再做。
- 该轮没有创建 node 链，因此只验证 sweep 分段/profile 跳过；未重新测链探测/EngineHash/事件（v2 已覆盖）。

## v3 Phase B 复测（2026-12-19 23:34–23:38）

同一批 294 个唯一节点、`probe_timeout_ms=3000`、`probe_concurrency=16`，连续 4 轮 sweep：

| 轮次 | 总耗时 | probe_ms | 成功/失败 | health | tier | 说明 |
| --- | ---: | ---: | --- | --- | --- | --- |
| 1 | 61.8s | 61.2s | 160 / 134 | healthy 160 / degraded 134 | T2 294 | 首次，全部 profile incomplete |
| 2 | 51.6s | 50.7s | 164 / 130 | healthy 164 / degraded 130 | T2 294 | profile 跳过 127 |
| 3 | 49.1s | 48.2s | 165 / 129 | healthy 165 / degraded 45 / down 84 | T2 210 / T3 84 | 第 3 次失败进入 down/T3 |
| 4 | **38.6s** | **38.0s** | 170 / 124 | healthy 170 / degraded 39 / down 85 | T1 22 / T2 187 / T3 85 | recovery 84（短超时 84，完整 0），profile 跳过 270 |

- Phase B 生效：第 4 轮 84 个 down/T3 节点使用 2s 快速恢复探测（`IPURL=""`），总耗时从第 3 轮 49.1s 降到 38.6s（约 -21%）。
- 每 4 次恢复探测的完整超时兜底在本轮 4 轮中尚未触发（第 1 次恢复），由单元测试 `TestSweepRecoveryShortTimeoutFallsBackToFull` 覆盖；历史慢延迟立即完整超时也有测试。
- 本轮仍未测默认 8000ms 基线；`probe_timeout_ms=8000` 时失败探测更贵，Phase B 的收益应更明显，建议上线前在目标网络补一次基线。

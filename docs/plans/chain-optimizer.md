# 智能链路选路（Chain Optimizer）设计与现状

> 已被 [entry-mode-removal.md](entry-mode-removal.md) 取代：fixed/auto 链与 `/chains*` 接口已删除，链路只剩系统维护的 managed node 链；本文为历史记录。

状态：实现方案（2026-12-19）。范围：`~/Projects/proxy-pool`，分支 `rewrite/go`。接口以 `backend/api/openapi.yaml` 为准；本文记录当前实现的候选生成、探测、评分与选路语义。

## 0. 背景与目标

现有 `chains` 支持显式固定路径（`mode=fixed`，1..4 跳）。自动链路（`mode=auto`）允许系统按过滤条件和跳数上限自动组合候选路径，并用端到端探测结果选择当前最优路径。

约束：

- **固定链行为保持不变**：`fixed` 仍按显式 `hops` 和 `c:<chainID>:<i>` tag 构建，整链探测。
- **自动链 opt-in**：只有显式创建 `mode=auto` 的链才启用自动候选与选路，默认不改变任何已有链。
- **普通端口自动优化（2026-12-25）**：普通 `random`/`sticky`/`specify` 端口按落地节点自动使用 managed node 链，不要求建链；它不改 `auto` 链的语义与选择隔离。设计/现状见 `docs/plans/node-chain-optimization.md`。
- **估算只排序，实测才定案**：节点/跳数先验只决定候选生成顺序，选路只看端到端候选探测统计。
- **单次 timeout 不等于删除**：一次探测失败只更新该候选的统计；候选仍保留、仍可探测恢复，连续失败达到阈值才标 `down` 并被选路跳过。
- 不引入 LLM 参与选路；不做规则分流、Shadow 引擎或自动修改固定链。

注意：自动链不固定最后一跳；当选中候选变化时，落地节点/出口 IP 可能变化。需要固定出口 IP 时使用固定链。

## 1. 数据模型

`chains` 新增字段：

| 字段 | 默认 | 说明 |
| --- | --- | --- |
| `mode` | `fixed` | `fixed` 或 `auto` |
| `filter` | `{}` | 复用 `Filter`：countries / protocols / source_ids / tags |
| `min_hops` | `1` | 自动链最少跳数，1..4 |
| `max_hops` | `2` | 自动链最多跳数，1..4 |
| `candidate_limit` | `8` | 自动链候选上限，2..32 |
| `probe_url` | `""` | 可选单链探测 URL；空时用全局 `probe_latency_url` |

自动链的 `hops` 响应字段为当前选中的候选路径，未选出时可为空；固定链仍要求 1..4 个不重复非禁用节点。

新增表（迁移 `0003_auto_chain.sql`，列由 `ensureColumns` 幂等补齐）：

- `chain_candidates`：`id`、`chain_id`、`slot`（engine 槽位）、`hops` JSON、`path_key`、`active`、时间戳；唯一约束 `(chain_id,path_key)` 与 `(chain_id,slot)`。
- `chain_candidate_health`：`(chain_id,path_key)` 主键；`state`、`latency_ms`、`ewma_ms`、`p95_ms`、`jitter_ms`、`success_count`、`failure_count`、`consecutive_failures`、`sample_count`、`last_error`、`checked_at`、`stale`、`source`、`cooldown_until`、`recent_samples`（最近 20 次探测的 `{at, latency_ms, ok}` JSON）、`updated_at`。

同一 `path_key` 保留候选 ID 和健康统计；候选重排或重新出现时不丢失历史，链删除时级联清理。`settings.auto_chain_tolerance_ms`（默认 50，0..5000）控制选路滞回。

## 2. 候选生成

实现见 `backend/internal/app/auto_chain.go`：

1. 从节点目录挑出配置有效且匹配自动链 `filter` 的节点；按节点健康延迟先验排序，未知/down 用大先验，最多取 16 个节点进入候选池。
2. 以 `min_hops..max_hops` 做 beam search：路径节点不重复，扩展时每多一跳加 50ms 先验惩罚；beam 宽度为 `max(2*candidate_limit, 8)`；每层按先验稳定排序。
3. 所有层级路径合并后按先验取前 `candidate_limit` 条，slot 为 0..K-1，`path_key` 为 hop 顺序的 SHA-256；候选在自动链创建/更新以及节点探测 sweep 的自动链阶段刷新并持久化（候选集合变化才刷新 policy/engine）。
4. 先验只是排序依据，**不是实测延迟结论**；候选的真实延迟以端到端探测统计为准。

## 3. 端到端探测与候选健康

- 自动链的 `POST /api/v1/chains/{id}/probe` 探测当前所有 active 候选路径；固定链仍探测整条链。`auto_chain_probe_interval_s` 为 0（默认）时由节点探测 sweep 刷新并探测启用的自动链候选；>0 时由独立调度 job `auto_chain.probe` 按该周期执行，sweep 跳过自动链阶段，避免双重探测。
- 候选通过独立 engine tag `ac:<chainID>:<slot>:<hop>`（终端 tag 为最后一跳）拨号，探测完整链路的 HTTP(S) TTFB；`probe_url` 为空时回退全局 `probe_latency_url`。
- 探测结果写入 `chain_candidate_health`，通过 `PathHealthSetter` 推送到 runtime；**健康/延迟变化不改变 `EngineHash`、不触发 engine 重建**。只有候选集合或链/节点配置变化才触发重建。每次探测（成功/失败）追加一条样本并保留最近 20 条；成功样本用 alpha=0.3 更新 EWMA，`p95_ms` 为最近成功样本的 nearest-rank 真实分位数（成功样本 <5 时为 0，评分回退 EWMA）；链级 health 是该轮选中候选的汇总。
- 探测前后选中的候选路径发生变化时发布持久化事件 `chain.auto_switched`（含 chain_id、old_hops/new_hops、old_state/new_state、path_key/slot），事件发布失败不影响探测。手动探测与定时探测共用同一判定。
- 单次 timeout/超时仅累加失败计数和错误文本；不会从 `chain_candidates` 删除候选，也不会静默改写链 `hops`。单次超时保留在候选中显示；连续失败达到 `probe_down_after`（默认 3）标 `down`，选路跳过，后续探测成功可恢复。
- `GET /api/v1/chains/{id}/candidates` 返回候选、slot、hops、path_key 与滚动健康统计。

## 4. 评分与选路

选路函数为 `domain.PickAutoChainCandidate`：

1. 过滤：候选 `active`、hops 非空且每个 hop 的节点未禁用/存在/健康可用、且对应 candidate tag 已构建；候选健康 `state=down` 跳过。
2. 评分：
   - 最近成功样本 ≥5 时用真实 `p95_ms`（nearest-rank），否则用 `ewma_ms`（无样本回退 `latency_ms`；无 recent_samples 的旧数据保留原判断）；
   - 加失败率 × 1000ms、连续失败 × 250ms、stale × 500ms 惩罚；
   - 未测候选加 1e9 惩罚。
3. 滞回：按 selection key 保存当前候选；若当前候选仍可用且 `bestScore + tolerance >= currentScore` 保持当前候选，否则切换到最佳候选。无可用候选返回 `chain_unavailable`。
4. Selection key：普通 `chain` 入口按 `(entryID, autoChainID)`；`specify` 账号按 `(entryID, username, autoChainID)`，不同入口/账号互不共享当前路径。
5. 选择状态只保存在 runtime 内存，重启后重新选当前最优；返回的 `RouteDecision` 带终端 tag、候选 slot 与 path_key，便于诊断。

## 5. 引擎与路由

- `BuildSpec` 为被引用的自动链构建所有 active 候选的 outbounds；候选 tag 为 `ac:<chainID>:<slot>:<hop>`，`hop>0` 使用 `detour` 指向前一跳。
- 候选 outbounds 参与 `EngineHash`；候选集合/配置变化改变 hash 并触发 engine 重建，延迟统计更新不会。
- 固定链仍走 `resolveChain` 与 `c:<chainID>:<i>`；自动链走 `resolveAutoChain`；探测固定链/候选使用对应 tag/目标。
- 自动链候选探测由 `ProbeService`（候选目标）与 runtime 的 tag 拨号能力配合完成；固定链的探测语义不变。

## 6. API、CLI 与页面

- OpenAPI：`Chain` 新增 `mode/filter/min_hops/max_hops/candidate_limit/probe_url`；新增 `GET /api/v1/chains/{id}/candidates`（`health` 含可选 `recent_samples`）；`POST /api/v1/chains/{id}/probe` 对自动链探测全部候选；`Settings` 新增 `auto_chain_tolerance_ms` 与 `auto_chain_probe_interval_s`（0..86400，默认 0）。
- `proxy-pool-ops` CLI：`pp chains list/get/add/probe/candidates` 及 `pp-chain-*` 快捷命令；`pp chains add --mode fixed|auto`，固定链用 `--hops`，自动链用 `--filter-*`/`--min-hops`/`--max-hops`/`--candidate-limit`/`--probe-url`，支持 `--dry-run`。细节见 `.dsh/skills/proxy-pool-ops/SKILL.md`。
- 面板：`/chains` 链路列表、筛选/搜索、表单（fixed/auto）、详情抽屉与候选健康表（含最近样本趋势 sparkline）、手工探测；节点/端口/账号联动展示链路模式与健康；事件页识别 `chain.auto_switched`。

## 7. 验证要点

- 先验排序与实测冲突时，选路选择实测更优的候选。
- 当前候选在 tolerance 内不切换；超过 tolerance 或当前候选不可用才切换。
- 单次 timeout 不删除候选；连续失败标 down，成功探测可恢复。
- 候选健康更新不改变 `EngineHash`、不重建 engine；候选集合变化才重建。
- 固定链 API、tag、探测与选路行为回归通过；旧数据库可迁移；自动链是 opt-in。
- 候选池大小、跳数、候选数和探测并发有上限，避免逐个节点或 `N^4` 式全量探测。

## 8. 后续演进

已完成（2026-12-19）：

- 独立的自动链定时刷新/探测任务：`auto_chain_probe_interval_s` + scheduler job `auto_chain.probe`（0 时仍复用节点 probe sweep）；
- p95 样本窗口增强：`recent_samples`（最近 20 条）与 nearest-rank 真实 p95；
- 更细的候选趋势与决策事件展示：候选抽屉 sparkline 趋势 + `chain.auto_switched` 持久化事件。

待后续：

- 按目标 URL/地区的探测 profile（目前支持单链 `probe_url`，暂无地区 profile）；
- 负载感知评分、探索位与变化检测；
- ~~自动链固定落地节点选项~~ 已由 `mode=node` 显式链与 2026-12-25 的 managed node 链覆盖（普通端口自动按落地优化）；`auto` 链本身仍不固定末跳/出口 IP。

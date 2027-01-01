---
paths:
  - backend/internal/runtime/spec.go
  - backend/internal/runtime/manager.go
  - backend/internal/runtime/node_access.go
  - backend/internal/runtime/node_access_selection.go
  - backend/internal/app/catalog.go
  - backend/internal/app/node_access_selection.go
  - backend/internal/app/node_access.go
  - backend/internal/domain/engine.go
  - backend/internal/domain/operation.go
---

## 概要

- 路径健康按 `checked_at` 防止乱序覆盖：`runtime/manager.go:SetPathHealth`、`UpdatePathHealth` 对同一 tag 的带时间样本保留较新者，全量发布仍删除缺席的 tag。比选提交后并发保活可能先发布，不能把过期延迟重新用于端口准入。回归见 `TestDelayedComparisonPublicationCannotUndoKeepalive`。
- 两个快照分离（`docs/architecture.md`「快照分离」节）：`PolicySnapshot` 装 entries/accounts/`node_access_landings`（`buildPolicyRound` 用 `ListNodeAccessLandings`+`ListAllNodeAccessPaths` 组装，落地与 active `Paths` 附带构建时 store 读到的 `Health` 快照）/zones 与节点路由属性（`Nodes` 为 `NodeRoute`，不含节点直连健康，`domain/policy.go:14-22`、`app/catalog.go:198-237`）；`revision` 由规范化哈希（去 `GeneratedAt`/`Revision`）得出（`catalog.go:246-256`）。`EngineSpec` 装启用节点 outbound + 正式策略中已发布路径的 hop outbound（`app/node_access_budget.go` 限制中继出站，未发布的排名仍保留在库中） 与生效 DNS（`runtime/spec.go:101-143`）。
- 只有 `domain.EngineHash` 变化才 `Apply`/`RequestReconcile`（`app/engine.go`）：hash 对 builder/sing-box 版本、DNS 与规范化出站求值，`CanonicalizeEngineSpec` 先按 `Tag` 排序出站（`domain/engine.go:89,101-115`），因此**与 map 键序和出站顺序无关**；候选 tag 是路径内容 tag，路径集合/规格不变时出站集合与 hash 不变（不要写成「升级重排顺序必然引起一次 EngineHash 变化」）。
- 三类运行期状态单独推送、不改 `EngineHash`：节点健康 `SetHealth`、质量 `SetQuality`、路径健康 `SetPathHealth`（按内容 tag 全量）或 `UpdatePathHealth`（增量合并）。`app/catalog.go:pushNodeAccessPathStateWithEval` 在无落地时也推空 map。路径顺序 `scan_rank` 和比选时间 `paths_updated_at` 只由比选提交写入策略快照发布，不从健康样本反推，keep 保测和手动复测只更新路径健康样本与落地 `Health.CheckedAt`；生产 `PolicySnapshot.NodeAccessSampleTTL=0`（`app/catalog.go:230`），样本不按年龄自动过期（`CandidateSampleFresh`/`candidateSampleLatencyMS` 在 `ttl<=0` 时跳过年龄判断），只有显式 `Stale` 或 `degraded`/`down` 拒绝。
- 增量推送与事件：
  - `PushNodeAccessPathHealth(landing)`（`app/catalog.go:843-875`）：读该落地 active 路径健康 `GetNodeAccessPathHealth`，一次 `UpdatePathHealth`（或回退全量状态推送），只评估该落地 `EvaluateNodeAccessSelection`（有真实切换才发 `node.access_path_switched`），落地行仍存在时发 **`node.access_measured`**（data 仅 `node_key`、`measured_at`，常量 `domain.EventNodeAccessMeasured = "node.access_measured"`，`domain/operation.go:73-77`），再异步 `notifyFailover`/`notifyFailoverRetest`/`nodeAccess.Wake`（不触发 engine reconcile）。注意真实事件名是 `node.access_measured`（`node` 后必须用点号；旧文档曾把第一个点号误写成下划线）。
  - `PushNodeAccessPathHealthBatch(landings)`（`catalog.go:882-935`）：去重排序后一次 `ListAllNodeAccessPaths`、一次 `UpdatePathHealth`、逐落地评估并发 `node.access_measured`（每落地一条，data 仅 `node_key`/`measured_at`），整批 failover/retest/wake 各一次。
- API schema 与视图：
  - `/snapshot` 的 `node_access_landings` 仅含 `landing_node_key/hops/paths_updated_at/revision/health`。`populateNodeAccessLandingView` 读取一次 `RoutingView.Effective`，按实际选中 tag 取 `hops`；引擎未就绪、没有可用路径或 tag 不匹配时为空，不拿库内第一名代替当前路径（`app/catalog.go:296-317`）。`counts.node_access_landings` 由 `/snapshot`、`/status`、`/diagnostics` 共用。
  - `NodeAccessView`：`managed` 表示落地配置行存在，`node_key` 指落地，`paths_updated_at` 是最近一次成功中继比选提交时间（周期 keep 保测与手动复测均不推进它）。路径与候选用 `tag` 标识（`n:<L>`、`p:<R>/<L>`、双中转 `p:<R1>/<X>/<L>`），`hops` 上限 3，`scan_rank` 为比选实测顺序（0 为未比选直连），`primary_retained` 表示保留当前路径。候选健康 `NodeAccessPathHealth` 含 `recent_samples`，View `staleAfter=0` 不按年龄标 `stale`（`backend/api/openapi.yaml`）。
  - `DialRoute`（`openapi.yaml:3873`，按符号 `DialRoute:` 定位）：`required: [node_key, tag, country]`，`tag` 为实际拨号内容 tag；`managed`、`hops` 可选（HTTP 映射仅 `r.Managed=true` 与 `len(Hops)>0` 时输出，`httpapi/handlers_connections.go:71-88`），无 `chain_id`/`path_key`。
- 事件：
  - `chain.node_switched` → `node.access_path_switched`（`domain.EventNodeAccessPathSwitched`，`domain/operation.go:73`），payload 由 `nodeAccessSwitchedEventData` 生成（`app/node_access_selection.go:99-113`）：`landing_node_key`、`old_tag`/`new_tag`（内容 tag）、`old_hops`/`new_hops`、`old_prefix`/`new_prefix`（`hops[:len-1]` 或 `[]`，`app/node_access_selection.go:117-122`）、`old_state`/`new_state`、`reason`（`initial`、`scan_rank`、`latency_limit`、`current_unavailable`、`recovered`）；**无** `chain_id`/`managed`/`*_path_key`/`slot`。runtime 选择状态在 `m.nodeSel` 按 `landing` 存 `tag`（`runtime/manager.go:52`、`runtime/node_access_selection.go:30-39`）；落地从策略移除时 `SetPolicy` 里的 `pruneNodeAccessSelections` 静默清理、不发切换事件（`runtime/manager.go:135-140`、`runtime/node_access_selection.go:48-66`）。DB 历史 `chain.node_switched` 事件行不改写。
  - `node.access_measured` payload 只剩 `node_key` + `measured_at`（无 `chain_id`/`managed`）。
- `managed` 语义各自区分（勿混）：`domain.EffectivePathObservation.Managed` = 当前有效路径是否走受管优化路径（`domain/pool.go:128`）；`RouteDecision`/`DialRoute.Managed` = 本次连接决策用了落地受管路径（直连受管 `[L]` 为 true，纯直连回退为 false）；`NodeAccessView.Managed` = 该落地是否存在 `node_access_landings` 行。

## 踩坑

- `/snapshot` 的 `NodeAccessLanding.health` 是 `target_health('landing')` 的落地聚合健康（选中最优路径汇总），不是节点直连健康（后者在 `/node-status` 的节点 `health`）；`hops` 也是预测视图，DB `hops` 列不随切换更新。
- `PathHealthIndex` 与 `CandidateReady` 的 map key 都是内容 `tag`（`n:<L>`/`p:<R>/<L>`/`p:<R1>/<X>/<L>`），不是节点 key（直连时虽然 tag 形如 `n:<L>` 长得像节点出站 tag，但在 `PathHealthIndex` 语境它就是路径 key）；传错 key 会让运行时就绪/路径健康读不到对应项。

## 关键变更

- 步骤 3d（S2 契约 + S3 内部）：`chains`→`node_access_landings`、删 `Chain` schema、`chain_id`/`path_key`/`slot`/`candidates_updated_at` 退出接口与事件；切换事件改 `node.access_path_switched` 带 tag 字段；`managed` 从恒真标记变成「是否有配置行/是否走受管路径」的有实义布尔；设置对外键改 `node_access_*`（DB 旧 `auto_chain_*` 在第五步后不再读取回退且启动收敛时清除、PATCH 拒收）。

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

- 两个快照分离（`docs/architecture.md`「快照分离」节）：`PolicySnapshot` 装 entries/accounts/`node_access_landings`（`buildPolicyRound` 用 `ListNodeAccessLandings`+`ListAllNodeAccessPaths` 组装，落地与 active `Paths` 附带构建时 store 读到的 `Health` 快照）/zones 与节点路由属性（`Nodes` 为 `NodeRoute`，不含节点直连健康，`domain/policy.go:14-22`、`app/catalog.go:198-237`）；`revision` 由规范化哈希（去 `GeneratedAt`/`Revision`）得出（`catalog.go:246-256`）。`EngineSpec` 装启用节点 outbound + 全部落地 active 路径的 hop outbound 与生效 DNS（`runtime/spec.go:101-143`）。
- 只有 `domain.EngineHash` 变化才 `Apply`/`RequestReconcile`（`app/engine.go`）：hash 对 builder/sing-box 版本、DNS 与规范化出站求值，`CanonicalizeEngineSpec` 先按 `Tag` 排序出站（`domain/engine.go:89,101-115`），因此**与 map 键序和出站顺序无关**；候选 tag 是路径内容 tag，路径集合/规格不变时出站集合与 hash 不变（不要写成「升级重排顺序必然引起一次 EngineHash 变化」）。
- 三类运行期状态单独推送、不改 `EngineHash`、不重建引擎（`runtime/manager.go:363-414`）：节点健康 `SetHealth`、质量 `SetQuality`、路径健康与容差——全量 `SetPathHealth`（键为内容 tag 的 `domain.PathHealthIndex`）、容差 `SetNodeAccessTolerance`（可选接口 `app.NodeAccessToleranceSetter`）、全局 `SetCandidateSampleTTL`（app 仍推 `3 × nodeChainProbeInterval` 作 legacy 全局 TTL，落地选路/详情用按落地 tier 的 `NodeAccessCandidateSampleTTL`）以及增量 `UpdatePathHealth`（按键合并、不覆盖其他落地）。app 侧全量推送在 `pushNodeAccessPathStateWithEval`（`app/catalog.go:959-994`，无落地时跳过批量读但推空 map 清空旧健康；`Refresh` 先推状态、reconcile 后再评估切换，`catalog.go:414-424`）。
- 增量推送与事件：
  - `PushNodeAccessPathHealth(landing)`（`app/catalog.go:843-875`）：读该落地 active 路径健康 `GetNodeAccessPathHealth`，一次 `UpdatePathHealth`（或回退全量状态推送），只评估该落地 `EvaluateNodeAccessSelection`（有真实切换才发 `node.access_path_switched`），落地行仍存在时发 **`node.access_measured`**（data 仅 `node_key`、`measured_at`，常量 `domain.EventNodeAccessMeasured = "node.access_measured"`，`domain/operation.go:73-77`），再异步 `notifyFailover`/`notifyFailoverRetest`/`nodeAccess.Wake`（不触发 engine reconcile）。注意真实事件名是 `node.access_measured`（`node` 后必须用点号；旧文档曾把第一个点号误写成下划线）。
  - `PushNodeAccessPathHealthBatch(landings)`（`catalog.go:882-935`）：去重排序后一次 `ListAllNodeAccessPaths`、一次 `UpdatePathHealth`、逐落地评估并发 `node.access_measured`（每落地一条，data 仅 `node_key`/`measured_at`），整批 failover/retest/wake 各一次。
- API schema 与视图：
  - `/snapshot` 数组字段 `node_access_landings`（`backend/api/openapi.yaml:3660-3663`），schema `NodeAccessLanding`（`backend/api/openapi.yaml:2776-2798`）required `[landing_node_key, hops, revision, health]`，属性仅 `landing_node_key/hops/paths_updated_at/revision/health` 5 个，**无** `id/name/enabled/mode/managed`；`Chain` schema 已删。`hops` 是 `populateNodeAccessLandingView` 用无状态选择填的只读预测（`app/catalog.go:301-326`）。`counts.node_access_landings` 在 `/snapshot`、`/status`、`/diagnostics` 三处共用（`CatalogCounts` `app/catalog.go:18-24`，`httpapi/handlers_meta.go:175-180,207-224`）。
  - `NodeAccessView`（`openapi.yaml:2799-2948`）：无 `chain_id`/`chain_enabled`/`candidates_updated_at`，有 `paths_updated_at`；`managed` 可选布尔，语义为该落地是否存在自动路径配置行（`app/node_access.go:713-716`）；`node_key` 即落地节点；`reason_code` 枚举 18 项（含 `direct_within_limit/queued/backoff/no_source`）。路径与候选对象（`NodeAccessPath` `openapi.yaml:2949-2994`、`NodeAccessCandidate` `:2995-3015`）用 `tag` 作内容 tag（`n:<L>`/`p:<R>/<L>`），无 `slot`/`path_key`；候选 `health` 是 `NodeAccessPathHealth`（`openapi.yaml:3028-3089`，含 `recent_samples`）。
  - `DialRoute`（`openapi.yaml:3829-3851`）：`required: [node_key, tag, country]`，`tag` 为实际拨号内容 tag；`managed`、`hops` 可选（HTTP 映射仅 `r.Managed=true` 与 `len(Hops)>0` 时输出，`httpapi/handlers_connections.go:71-88`），无 `chain_id`/`path_key`。
- 事件：
  - `chain.node_switched` → `node.access_path_switched`（`domain.EventNodeAccessPathSwitched`，`domain/operation.go:73`），payload 由 `nodeAccessSwitchedEventData` 生成（`app/node_access_selection.go:99-113`）：`landing_node_key`、`old_tag`/`new_tag`（内容 tag）、`old_hops`/`new_hops`、`old_prefix`/`new_prefix`（`hops[:len-1]` 或 `[]`，`app/node_access_selection.go:117-122`）、`old_state`/`new_state`、`reason`（常量名仍 `NodeChainReasonInitial/Faster/CurrentUnavailable/Recovered`）、`tolerance_ms`；**无** `chain_id`/`managed`/`*_path_key`/`slot`。runtime 选择状态在 `m.nodeSel` 按 `landing` 存 `tag`（`runtime/manager.go:52`、`runtime/node_access_selection.go:30-39`）；落地从策略移除时 `SetPolicy` 里的 `pruneNodeAccessSelections` 静默清理、不发切换事件（`runtime/manager.go:135-140`、`runtime/node_access_selection.go:48-66`）。DB 历史 `chain.node_switched` 事件行不改写。
  - `node.access_measured` payload 只剩 `node_key` + `measured_at`（无 `chain_id`/`managed`）。
- `managed` 语义各自区分（勿混）：`domain.EffectivePathObservation.Managed` = 当前有效路径是否走受管优化路径（`domain/pool.go:128`）；`RouteDecision`/`DialRoute.Managed` = 本次连接决策用了落地受管路径（直连受管 `[L]` 为 true，纯直连回退为 false）；`NodeAccessView.Managed` = 该落地是否存在 `node_access_landings` 行。

## 踩坑

- `/snapshot` 的 `NodeAccessLanding.health` 是 `target_health('landing')` 的落地聚合健康（选中最优路径汇总），不是节点直连健康（后者在 `/node-status` 的节点 `health`）；`hops` 也是预测视图，DB `hops` 列不随切换更新。
- `PathHealthIndex` 与 `CandidateReady` 的 map key 都是内容 `tag`（`n:<L>`/`p:<R>/<L>`），不是节点 key（直连时虽然 tag 形如 `n:<L>` 长得像节点出站 tag，但在 `PathHealthIndex` 语境它就是路径 key）；传错 key 会让运行时就绪/路径健康读不到对应项。

## 关键变更

- 步骤 3d（S2 契约 + S3 内部）：`chains`→`node_access_landings`、删 `Chain` schema、`chain_id`/`path_key`/`slot`/`candidates_updated_at` 退出接口与事件；切换事件改 `node.access_path_switched` 带 tag 字段；`managed` 从恒真标记变成「是否有配置行/是否走受管路径」的有实义布尔；设置对外键改 `node_access_*`（DB 旧 `auto_chain_*` 在第五步后不再读取回退且启动收敛时清除、PATCH 拒收）。

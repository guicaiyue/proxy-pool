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

- 两个快照分离（`docs/architecture.md`「快照分离」节）：`PolicySnapshot` 装 entries/accounts/`node_access_landings`（`buildPolicyRound` 用 `ListNodeAccessLandings`+`ListAllNodeAccessPaths` 组装，落地行**不带**聚合健康，active `Paths` 自带 `latency_ms/checked_at`）/zones 与节点路由属性（`Nodes` 为 `NodeRoute`，不含节点直连健康，`domain/policy.go:14-22`）；`revision` 由规范化哈希（去 `GeneratedAt`/`Revision`）得出。`EngineSpec` 装启用节点 outbound + 正式策略中已发布路径的 hop outbound（`app/node_access_budget.go` 限制中继出站，未发布的候选路径仍保留在库中）与生效 DNS（`runtime/spec.go`）。
- 只有 `domain.EngineHash` 变化才 `Apply`/`RequestReconcile`（`app/engine.go`）：hash 对 builder/sing-box 版本、DNS 与规范化出站求值，`CanonicalizeEngineSpec` 先按 `Tag` 排序出站（`domain/engine.go`），因此**与 map 键序和出站顺序无关**；候选 tag 是路径内容 tag，路径集合/规格不变时出站集合与 hash 不变。
- 运行期状态单独推送、不改 `EngineHash`：节点健康 `SetHealth`、质量 `SetQuality`。**没有路径健康推送通道**——`SetPathHealth`/`UpdatePathHealth`/`PathHealthIndex`/`PushNodeAccessPathHealth*` 已随路径健康表整表删除；路径延迟只随 `SetPolicy` 发布（每落地 1 条 active 路径的 `latency_ms/checked_at`）。`paths_updated_at` 只由换链/比选提交写入，不存持久化名次；样本不按时间过期，也没有显式 `Stale`。
- 选路评估与事件：`EvaluateNodeAccessSelection`（`app/node_access_selection.go`）在策略/健康发布后按需触发，只有真实切换才发 `node.access_path_switched`，随后异步 `notifyFailover`/`notifyFailoverRetest`/`nodeAccess.Wake`（不触发 engine reconcile）。`node.access_measured` 事件已退役（`domain.EventNodeAccessMeasured` 常量仍在但无发布点）。
- API schema 与视图：
  - `/snapshot` 的 `node_access_landings` 仅含 `landing_node_key/hops/paths_updated_at/revision`（**不带聚合健康**）。`populateNodeAccessLandingView` 读取一次 `RoutingView.Effective`，按实际选中 tag 取 `hops`；引擎未就绪、没有可用路径或 tag 不匹配时为空，不拿库内其它路径代替当前路径。`counts.node_access_landings` 由 `/snapshot`、`/status`、`/diagnostics` 共用。
  - `NodeAccessView`：`managed` 表示落地配置行存在，`node_key` 指落地，`paths_updated_at` 是最近一次换链/比选提交时间（keep 轮与手动复测均不推进它）。路径与候选用 `tag` 标识（`n:<L>`、`p:<R>/<L>`、双中转 `p:<R1>/<X>/<L>`），`hops` 上限 3，`candidates[]` 恒 ≤1 条且无排名字段；`gain_ms/gain_percent` 恒 `null`，`stale` 是恒 `false` 的兼容字段；`primary_retained` 表示保留当前路径。
  - `DialRoute`（`openapi.yaml` 按 `DialRoute:` 定位）：`required: [node_key, tag, country]`，`tag` 为实际拨号内容 tag；`managed`、`hops` 可选（HTTP 映射仅 `r.Managed=true` 与 `len(Hops)>0` 时输出），无 `chain_id`/`path_key`。
- 事件：
  - `chain.node_switched` → `node.access_path_switched`（`domain.EventNodeAccessPathSwitched`），payload 由 `nodeAccessSwitchedEventData` 生成（`app/node_access_selection.go`）：`landing_node_key`、`old_tag`/`new_tag`（内容 tag）、`old_hops`/`new_hops`、`old_prefix`/`new_prefix`（`hops[:len-1]` 或 `[]`）、`old_state`/`new_state`、`reason`（`initial`、`latency_order`、`latency_limit`、`current_unavailable`、`recovered`）；**无** `chain_id`/`managed`/`*_path_key`/`slot`。runtime 选择状态在 `m.nodeSel` 按 `landing` 存；落地从策略移除时 `SetPolicy` 里的 `pruneNodeAccessSelections` 静默清理、不发切换事件。DB 历史 `chain.node_switched` 事件行不改写。
  - `node.health_changed` payload 为派生的 `state` 与 `latency_ms`/`fail_streak`/`disabled_until`（`app/probes.go` 的 `applyOutcome`）；`node.access_measured` 已退役，不再有该事件。
- `managed` 语义各自区分（勿混）：`domain.EffectivePathObservation.Managed` = 当前有效路径是否走受管优化路径；`RouteDecision`/`DialRoute.Managed` = 本次连接决策用了落地受管路径（直连受管 `[L]` 为 true，纯直连回退为 false）；`NodeAccessView.Managed` = 该落地是否存在 `node_access_landings` 行。

## 踩坑

- `/snapshot` 的 `NodeAccessLanding` 不再带 `health` 字段：要节点健康去 `/node-status` 或 `GET /nodes/{key}`，要路径延迟看 `NodeAccessView.current.latency_ms`。`hops` 是预测视图，DB `hops` 列不随切换更新。
- `CandidateReady` 的 map key 仍是内容 `tag`（`n:<L>`/`p:<R>/<L>`/`p:<R1>/<X>/<L>`），不是节点 key；传错 key 会让运行时就绪校验读不到对应路径。

## 关键变更

- 步骤 3d（S2 契约 + S3 内部）：`chains`→`node_access_landings`、删 `Chain` schema、`chain_id`/`path_key`/`slot`/`candidates_updated_at` 退出接口与事件；切换事件改 `node.access_path_switched` 带 tag 字段；`managed` 从恒真标记变成「是否有配置行/是否走受管路径」的有实义布尔；设置对外键改 `node_access_*`（DB 旧 `auto_chain_*` 在第五步后不再读取回退且启动收敛时清除、PATCH 拒收）。

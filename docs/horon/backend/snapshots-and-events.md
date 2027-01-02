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

- 快照分离与 `EngineHash` 见 `docs/architecture.md`「快照分离」/`docs/engine.md` 1.1/1.2：`PolicySnapshot` 不带聚合健康，`EngineSpec` 只含启用节点与已发布路径出站+DNS。健康/质量走 `SetHealth`/`SetQuality`，**不进 `EngineHash`**；路径健康推送通道（`SetPathHealth`/`PushNodeAccessPathHealth*`）已删，路径延迟只随 `SetPolicy` 发布。
- 事件：`node.access_path_switched` 由 `nodeAccessSwitchedEventData` 生成（字段见 `docs/api.md:189`，`old_prefix`/`new_prefix` 取 `hops[:len-1]`），无 `chain_id`/`managed`/`path_key`/`slot`；落地移出策略由 `pruneNodeAccessSelections` 静默清理、不发事件；DB 历史 `chain.node_switched` 行不改写。`node.health_changed` 由 `app/probes.go` 的 `applyOutcome` 产出派生 `state` 与 `fail_streak`/`disabled_until`。
- `/snapshot`/`NodeAccessView` 字段见 `docs/api.md:65-80`；`populateNodeAccessLandingView` 按 `RoutingView.Effective` 实际选中 tag 取 `hops`，引擎未就绪时留空，不拿库内其它路径代填。
- `managed` 三义：`EffectivePathObservation.Managed` 是否受管；`DialRoute.Managed` 本次决策是否走受管路径（直连受管 `[L]` true、纯直连回退 false）；`NodeAccessView.Managed` 落地是否有 `node_access_landings` 行。

## 踩坑

- `/snapshot` 的 `NodeAccessLanding` 不带 `health`；`hops` 是预测视图，DB `hops` 列不随切换更新。
- `CandidateReady` 的 map key 是内容 `tag`（非节点 key），传错就读不到对应路径。

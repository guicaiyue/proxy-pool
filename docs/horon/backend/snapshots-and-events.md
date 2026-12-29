---
paths:
  - backend/internal/runtime/spec.go
  - backend/internal/runtime/manager.go
  - backend/internal/app/catalog.go
  - backend/internal/app/events.go
  - backend/internal/domain/engine.go
---

## 概要

- 两个快照分离（`docs/architecture.md:55-72`）：`PolicySnapshot` 装 entries/accounts/chains/zones 与节点路由属性，revision 由内容规范化哈希得出、健康不参与；`EngineSpec` 装启用节点 outbound、managed 链候选 hop outbound 与生效 DNS。
- 只有 `domain.EngineHash` 变化才 `EngineRuntime.Apply`（`docs/architecture.md:80-81`）；hash 对 builder/sing-box 版本与规范化 outbound 求值，与 map 键序、outbound 顺序无关。
- 三类运行期状态单独推送、都不改 `EngineHash`、不重建引擎：健康 `SetHealth`、质量 `SetQuality`、路径健康与容差 `SetPathHealth`/`SetAutoChainTolerance`（`docs/engine.md:98-113`）。
- 选路与候选视图共用 `RoutingView()`（节点路由、健康、质量、活动代节点出站，2026-12-26 起还有生效路径与服务索引）；运行时读不到才回查存储并标 `view_source=store`（`docs/engine.md:102-110`）。
- 事件：`app.Hub` 实现 EventBus，Store 分配 seq 后广播；单端点 SSE + `Last-Event-ID` 回放，超窗先发 `stream.gap`（`docs/architecture.md:219-221`）。

## 踩坑

- 改映射/健康/质量时别顺手改 `EngineHash`：那会整代重建、所有连接搬家。
- 质量表读取失败只记限频告警，不能连坐跳过路径健康、容差与链选路评估（`docs/architecture.md:77-79`）。
- 出口画像变化只重发策略不改 hash：单节点探测后及时发，批量 sweep 每轮至多一次，失败记 pending 留待下一轮（`docs/engine.md:246`）。
- 待重建期间槽位身份可能错配：候选 `ac:` tag 必须同时校验「tag 存在 + path 身份匹配」（`EngineSpec.CandidatePaths`，`docs/architecture.md:67-72`）。

## 关键变更

- 2026-12-26 给 `RoutingView()` 加 `Effective`/`Services` 与 `ObservationGeneration`（读取前后代次变化最多重试 4 次），把「候选视图与选路看到同一份落地观测」变成不变量（`docs/engine.md:103-110`）。

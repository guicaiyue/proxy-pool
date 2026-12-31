---
paths:
  - backend/internal/app/node_access.go
  - backend/internal/app/node_access_discovery.go
  - backend/internal/app/node_access_scheduler.go
  - backend/internal/app/node_access_budget.go
  - backend/internal/app/node_access_locks.go
  - backend/internal/domain/node_access_landing.go
  - backend/internal/domain/node_access_schedule.go
---

## 概要

- 自动访问只有系统按落地维护的一种形态：一行 `node_access_landings` 代表一个纳管落地，PK `landing_node_key`、行存在即纳管，没有 `id/name/enabled/mode/managed` 字段；路径存 `node_access_paths`，PK `(landing_node_key, tag)`，`tag` 为内容 tag（直连 `n:<L>`、中转 `p:<R>/<L>`），没有 `slot`/`path_key`/`chain_id`（`domain/node_access_landing.go:18-32`、`domain/node_access_path.go:10-23`）。无 `/chains*` 接口；`/snapshot` 下发轻量 `node_access_landings` 与 `counts.node_access_landings`。
- 旧 `Chain.Managed`（链受管标记）已删；`domain.EffectivePathObservation.Managed`（当前有效路径是否走受管优化，`domain/pool.go:120-135`）、`RouteDecision`/`DialRoute.Managed`（本次连接是否走落地受管路径，`domain/connection.go:25-35`）与 `NodeAccessView.managed`（该落地是否存在 `node_access_landings` 配置行，仅此时 true，`app/node_access.go:708-716`）是三个不同概念，都保留各自语义。
- 落地没有跳数/候选数/filter/探测目标配置：路径固定为直连 `[L]` + `rankNodeChainRelays` 跳过自身后前 3 个 `[relay, L]`，`domain.NodeAccessCandidateLimit=4`、`NodeAccessMaxHops=2`（`domain/node_access_landing.go:9-16`、`app/node_access_relays.go:46-74`）。
- 建落地范围是全部启用、有现存来源（`SourceIDs` 非空）且配置结构有效的落地，不以需求为前提（`nodeAccessExplorable`，`app/node_access_discovery.go:51-56`）。需求三档：启用账号 node target、runtime `LandingDemand`（≤128、TTL 15min，`NodeAccessDemandTTL` `app/node_access.go:23-26`）、冷启动无候选有界探索登记，只在落地数超上限时决定保留优先级。
- `Reconcile` 由 job `node_access.reconcile` 定期唤醒（10s，`app/node_access.go:28-30`），`MaybeReconcile` 10s 节流（`app/node_access.go:237-251`），`reconcileMu` + `nodeAccessBudgetGate` 互斥串行化（`app/node_access_discovery.go:748-751`），按纯规划差集执行：创建走 `CreateNodeAccessLandingWithPaths` 单事务写落地行、初始 active 路径与 `paths_updated_at`；刷新走 `ReplaceNodeAccessPaths`（校验 `expectRevision` 但**不自增** revision，差集软删 `active=0`，成功写 `paths_updated_at`）；删除走 `DeleteNodeAccessLanding`（复核保护/在途证据，`app/node_access_discovery.go:840-898`）。
- 上限 `NodeAccessMaxLandings = NodeAccessOutboundBudget/(domain.NodeAccessCandidateLimit×(domain.NodeAccessMaxHops-1))` = 4096/4 = 1024（`app/node_access.go:15-21`）。`domain.NodeAccessOutboundCost()` 恒为 4（`domain/node_access_landing.go:61-65`），因为第 0 跳复用 `n:<L>`，每落地最多 3 个 `p:` 专属中转出站、按最坏 4 个预留，与当前选中 `hops` 视图长短无关；`NodeAccessOutboundBudget=4096` 与 `nodeAccessBudgetGate` 在 `app/node_access_budget.go:13,19-29`。落地行数不超 1024 时全部各自有行、不轮转；超限时按优先级截断（同分 tie-break 按落地 key 字典序，`alloc.Delete` 按落地字典序，`app/node_access_scheduler.go:1087-1106,1136`），`result.Managed` 按 Reconcile 后实际落地行数计（`app/node_access_discovery.go:1052`）。锁统一为包级共享 per-landing 锁 `lockNodeAccessLanding(landing)`（`app/node_access_locks.go:11-29`），删除落地持它一次并在锁内重读。
- 调度周期 T1 60s/T2 300s/T3 900s（tick 10s/10s/900s，`domain/node_access_schedule.go:10-34`）。`NodeAccessSchedulingTier` 使落地 T3 与非法 tier 一律按 T2（`domain/node_access_schedule.go:61-69`）。到期 `NodeAccessProbeDue`（`:157-171`）：槽位是落地 key 的 FNV-1a 分桶（哈希输入 `"node-access-probe-slot:" + landing`，槽数 `interval/tick`，`domain/node_access_schedule.go:90-117`）；已测进入 `lastProbeStart` 后新周期且 ≥ `interval/2` 即到期；新建首轮（落地聚合 `Health.CheckedAt == nil`）在 app 层 `forceDue` 直接到期（`app/node_access_probe.go:271-275,508-509`）。
- 样本有效期 `NodeAccessCandidateSampleTTL` = 3×调度周期（T1 180s、T2 与落地 T3 均 900s，`domain/node_access_schedule.go:73-75`）；过期、显式 stale、失败后旧 EWMA 都不算证据。路径移除是软删 `active=0` 保留 `node_access_path_health`，重加同 tag 复活（`store/node_access_paths.go:214-232`）。

## 踩坑

- 上限曾固定 64（221 条被 `cap_exceeded` 截断），后按出站预算推导为 1024；现在按落地行而非链对象计数，`result.Managed` 是回读实际行数而非本轮创建尝试数。
- 用「tick 命中槽位」判到期会白等一个周期且漏拍不补；现看周期边界与 `interval/2`（`domain/node_access_schedule.go:157-171`）。
- 复用缓存失效分两种：`forget(landing)`（删除落地/`ErrNotFound`）会连 `lastStart` 调度锚点一起删；`forgetAll`（catalog Refresh、节点探测后）只清复用结果、保留 1h 内空闲落地 `lastStart`（`app/node_access_flight.go:209-253`）。写「失效必保留锚点」是错的。
- `revision` 只校验不 bump：同一落地路径替换后 `revision` 字符串不变，乐观并发靠单事务内 `checkRevision`（`store/node_access_paths.go:150-154`）。
- 删除前复核：未知路由/质量不可用/证据对不齐时取消本次删除；直连路径失败只记 direct 路径健康、不阻断中转探测；冷启动无候选首次连接仍拒绝（`app/node_access_discovery.go:840-898`）。

## 关键变更

- 历史：`3053311` 放开上限到 512 并修正到期判定；`0009` 删手动链。
- 步骤 3d（2026-12-31，`8019830`，已上线 `v2026.12.31`）：「每落地一条链」改为 `node_access_landings`（落地行）+ `node_access_paths`（内容 tag 路径）模型，落地行存在即纳管；删除 `domain.Chain`/`ChainCandidate` 与 `__node_access__` 库内名；`Revision` 不 bump；锁合并为 `lockNodeAccessLanding`（按 landing）；FNV 槽位哈希输入改 landing；驱逐/分配 tie-break 改 landing 字典序；路径移除改软删 `active=0` 保留健康。原因：落地与路径解耦，消除链 id/slot/path_key 间接层，同时让被移除路径的健康历史可复用。

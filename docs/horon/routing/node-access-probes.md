---
paths:
  - backend/internal/app/node_access_probe.go
  - backend/internal/app/node_access_probe_select.go
  - backend/internal/app/probe_sweep_direct.go
  - backend/internal/app/node_access_candidates.go
  - backend/internal/app/node_access_flight.go
  - backend/internal/app/node_access_selection.go
  - backend/internal/adapters/probe/dialers.go
  - backend/internal/adapters/scheduler/scheduler.go
  - backend/internal/app/catalog.go
---

## 概要

- **样本不过期、无路径级 `stale`**：路径延迟只有 `latency_ms/checked_at`；`NodeAccessSampleTTL` 与路径健康表已删，`stale` 恒 `false`。
- `RunRelayScans` 每轮先测当前路径并 `SetNodeAccessPathSample` 刷延迟；`registerStartupJobs` 只注册 `sources.scan`/`node_access.reconcile`/`failover.reconcile`，无 tier 任务与周期 `probe.sweep`。
- 手动测量 `MeasureNow` → `probeNodeAccessLandingShared(..., nodeAccessProbeManual, ...)`：只测当前 active 路径，不改集合/`paths_updated_at`、不抢名额；`nodeAccessKeepaliveLimit` 供 View 算端口限值。
- 失败语义在节点级 `target_health`（`commitLandingPathProbe`）：直连连续 2 次失败累加落地 `fail_streak` 置 `disabled_until`；中转链用 `pathFailCounter` 按 `(landing,tag)` 计且**不累加落地 `fail_streak`**。
- 手动 `ProbeNode`/`Sweep` 把可比直连心跳样本复用刷新当前直连路径（`probe_sweep_direct.go:recordSweepDirectCandidateSamples`，须 `LatencyTargetIndex==1`）。

## 用户路径与验收

- 「复测当前路径」只拨当前路径、不改 `paths_updated_at`（`node_chain_e2e_test.go:TestNodeAccessPublishedPathsAndManualMeasure`）。

## 踩坑

- 直连失败禁用**落地节点**（第 2 次起 `disabled_until`），该落地所有路径随之不可选；别用中转样本救。
- 换链后新路径 `latency_ms` 取所选节点延迟、`checked_at` 为空，下轮 keep 才补测。
- 巡检复用写库时锁内重读，跳过 `checked_at` 早于已有值的迟到结果。

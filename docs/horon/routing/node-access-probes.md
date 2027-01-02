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

- **样本不按时间自动过期，也没有路径级 `stale`**：路径延迟只有 `node_access_paths.latency_ms/checked_at`（每落地 1 条 active）；`PolicySnapshot.NodeAccessSampleTTL`、`CandidateSampleFresh`/`CandidateSampleLatency`/`candidateSampleLatencyMS`、路径健康表与 `recent_samples` 已随表删除。`NodeAccessView.stale` 是恒 `false` 的兼容字段。
- 周期测量由 `RunRelayScans`（`relay_scan.go`）完成：每轮先测各落地当前路径并用 `SetNodeAccessPathSample` 刷新 `latency_ms/checked_at`；需要比选时只写最快 1 条。`scheduler.go:registerStartupJobs` 只注册 `sources.scan`、`node_access.reconcile`、`failover.reconcile`，**不再注册** `node_access_tier1`/`node_access_tier2` 或周期 `probe.sweep`。
- 手动测量：`POST /nodes/{key}/access/measure` → `app/node_access.go MeasureNow` → `ProbeNodeAccessLanding` → `probeNodeAccessLandingShared(..., nodeAccessProbeManual, ...)`，只探测该落地当前 active 路径，不改路径集合、不改 `paths_updated_at`、不抢比选名额。`nodeAccessKeepaliveLimit` 仍供 View 计算端口限值；未挂调度的内部 tier 分支只服务旧内部单测。
- 路径探测通过 `RuntimeDialers.DialTag` 直拨内容 tag（`n:<L>`、`p:<R>/<L>`、`p:<R1>/<X>/<L>`）：第 0 跳复用 `n:<h0>`。正式引擎未就绪、探测器缺失、上下文取消属基础设施失败，不记为路径失败。`app/node_access_flight.go` 合并同落地并发的手动测量请求，等待者不持落地锁。
- 失败语义全部落在节点级 `target_health`（`domain.ApplyProbe`/`commitLandingPathProbe`）：直连 `[L]` 连续 2 次失败累加落地 `fail_streak` 并置 `disabled_until`；中转链失败用进程内 `pathFailCounter` 按 `(landing,tag)` 计连续失败，**不累加落地 `fail_streak`**，第 2 次禁用链首中继并触发不测量的换链。探测事件 `node.health_changed` 带派生的 `state` 与 `fail_streak`/`disabled_until`，路径切换发 `node.access_path_switched`；`node.access_measured` 与路径健康推送（`PushNodeAccessPathHealth*`/`UpdatePathHealth`）已退役。
- 节点直连健康更新来源：周期/首轮 keep 中当前路径恰为直连时由 `commitKeepMeasurement` 写节点健康；手动 `ProbeNode`/`Sweep` 照常写节点健康并把可比直连心跳样本复用刷新到当前直连路径（`probe_sweep_direct.go:recordSweepDirectCandidateSamples`，成功须命中全局首个心跳目标且 `LatencyTargetIndex==1`，可疑整轮/不足超时的失败不写），复用只写 `latency_ms/checked_at`。

## 用户路径与验收

- 用户打开节点详情「自动路径优化」点击「复测当前路径」或调 `POST .../access/measure`：只拨该落地当前路径，`current`/`candidates` 不变、`paths_updated_at` 不变，未参与测量的其他落地完全不被拨号。验证：`backend/tests/e2e/node_chain_e2e_test.go:TestNodeAccessPublishedPathsAndManualMeasure`、`node_sweep_direct_reuse_test.go`、`backend/internal/app/node_chain_probe_opt_test.go`、`node_access_relay_switch_test.go`。

## 踩坑

- 直连失败会把**落地节点**禁用（第 2 次起 `disabled_until`），此后该落地所有路径（含中转链）都不可选；不要用中转样本去「救」被禁落地。
- 中转链失败只禁链首中继并且只换链一次、不重测；新路径 `latency_ms` 是所选中继的节点延迟、`checked_at` 为空（未测），下轮 keep 才补实测。
- 巡检复用写库时锁内重读，跳过 `checked_at` 早于已有值的迟到结果；已无路径健康表，没有 `source` 字段可写。

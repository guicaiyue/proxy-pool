---
paths:
  - backend/internal/app/node_access_probe.go
  - backend/internal/app/node_access_probe_select.go
  - backend/internal/app/probe_sweep_direct.go
  - backend/internal/app/node_access_candidates.go
  - backend/internal/app/node_access_flight.go
  - backend/internal/adapters/probe/dialers.go
  - backend/internal/adapters/scheduler/scheduler.go
  - backend/internal/app/catalog.go
---

## 概要

- **样本不按时间自动过期**：生产 `PolicySnapshot.NodeAccessSampleTTL = 0`（`app/catalog.go:230`），`domain` 中 `maxAge <= 0`（含 `candidateSampleLatencyMS`、`CandidateSampleFresh`/`CandidateSampleLatency` 等 `ttl<=0` 分支）表示不按年龄判过期。节点详情 View（`app/node_access.go` `staleAfter=0`）与手动测量/周期保测聚合（`app/node_access_probe.go:553` 默认分支）也传 `staleAfter=0`，只有显式写入 `Health.Stale=true` 或状态 `degraded`/`down` 才会标 `stale` 或拒绝；下一次实测直接覆盖更新样本。`NodeAccessScanSampleTTL`/`NodeAccessSampleTTLForScanInterval` 已删除。
- 周期测量不在本文件函数，而由 `RunRelayScans`（`relay_scan.go`）完成：每个周期先测上次当前最优路径（直连或已选中转链），写回路径健康与落地聚合健康；详情不依赖周期重排名。`scheduler.go:221 registerStartupJobs` 只注册 `sources.scan`、`node_access.reconcile`、`failover.reconcile`，**不再注册** `node_access_tier1`、`node_access_tier2` 或周期 `probe.sweep`。
- 手动测量：`POST /nodes/{key}/access/measure` → `app/node_access.go:223 MeasureNow` → `app/node_access_probe.go:290 ProbeNodeAccessLanding` → `probeNodeAccessLandingShared(..., nodeAccessProbeManual, ...)`。它只探测已落库且 active 的可探测路径（直连 `[L]` 与各跳节点可用的中转链），不改 `scan_rank`、不改 `paths_updated_at`、不新增/替换中继候选集合，不抢比选名额。
- `app/node_access_probe_select.go` 保留 `nodeAccessKeepaliveLimit`（供 View 计算端口限值参考）与内部 `nodeAccessKeepalive` 辅助函数。内部未挂调度的 `nodeAccessProbeTier` 分支（`node_access_probe.go:555`）保留 tier TTL 仅用于旧内部单测；周期业务不调用它。`domain.NodeAccessCandidateSampleTTL(tier)`（`domain/node_access_schedule.go:48`）现只被 `probe_sweep_direct.go:102` 用作样本退避参数——`applyNodeAccessCandidateSample` 从不把 `Stale` 写为 true，手动 `Sweep`/`ProbeNode` 复用直连心跳样本（`source="sweep"`）也不会让旧备用中转被误标 `Stale` 写库。
- 路径探测通过 `RuntimeDialers` 的 `DialTag` 直拨内容 tag（`n:<L>`、`p:<R>/<L>` 或 `p:<R1>/<X>/<L>`）：第 0 跳节点出站复用 `n:<h0>`，落地直连 down 不阻断中转链探测。正式引擎未就绪、探测器缺失、上下文取消属基础设施失败，不记为路径失败样本。`app/node_access_flight.go` 合并同落地并发的手动测量请求，等待者不持落地锁。
- `app/catalog.go:PushNodeAccessPathHealth` 与批量版 `PushNodeAccessPathHealthBatch` 按内容 tag 调 `UpdatePathHealth` 推送并触发 `EvaluateNodeAccessSelection`，发 `node.access_measured`（data 仅 `node_key`/`measured_at`），仅真实路径转换发 `node.access_path_switched`。路径健康更新不重建引擎、不改 `EngineHash`。
- 节点直连健康 `node_health` 更新来源：周期/首轮保测中当前路径恰为直连时由 `commitKeepMeasurement` 用 `scanNodeProbePolicy`（一次直连失败即 down）`UpdateNodeHealth`；手动 `ProbeNode`/`Sweep` 照常写节点健康并把可比直连心跳样本复用到 `[L]`（`probe_sweep_direct.go:recordSweepDirectCandidateSamples`，成功须命中全局首个心跳目标且 `LatencyTargetIndex==1`，可疑整轮/不足超时的失败不写）。手动测量路径只写路径健康与落地聚合健康，不写 `node_health` 直连基线。

## 用户路径与验收

- 用户打开节点详情「自动路径优化」点击「复测已发布路径」（或调 `POST .../access/measure`）：即使距上次测量已 10 分钟（超过旧 180s/300s 分层 TTL），所有被测候选与 `current` 仍为 `stale=false`、状态 `optimized`/`direct`，且未参与手动测量的其他落地完全不被拨号。验证：`backend/tests/e2e/node_chain_e2e_test.go:TestNodeAccessPublishedPathsAndManualMeasure`、`node_sweep_direct_reuse_test.go`、`backend/internal/app/node_chain_probe_opt_test.go`。

## 踩坑

- **手动探测误标备用中转 stale（已修）**：旧代码手动测量与保活共用短 tier TTL，导致把 10 分钟前健康备用中转样本以 `stale=true` 写库、甚至把落地误判 down；手动与周期路径必须保持 `staleAfter=0`，TTL 仅限 `nodeAccessProbeTier` 内部测试分支。
- 巡检复用只在写库时锁内重读最新样本，跳过 `checked_at` 早于已有样本的迟到结果；软删（`active=0`）路径的历史健康保留在 `node_access_path_health` 但不参与选路。
- 显式 `Stale=true` 的样本即使后来年龄未变也不会被 `ttl<=0` 豁免——用户看到的 `stale` 只来自显式标记。

---
paths:
  - backend/internal/app/node_access.go
  - backend/internal/app/node_access_discovery.go
  - backend/internal/app/node_access_budget.go
  - backend/internal/app/node_access_locks.go
  - backend/internal/domain/node_access_landing.go
  - backend/internal/domain/node_access_schedule.go
---

## 概要

- `app/node_access_discovery.go:14 Reconcile` 将全部启用、有现存来源且配置有效的节点纳管：每个落地一行 `node_access_landings`（PK `landing_node_key`），`node_access_paths` 以 `(landing_node_key, tag)` 标识路径。直连 `[L]` tag 为 `n:<L>`，一跳中转 `[R,L]` 为 `p:<R>/<L>`，双中继 `[R1,X,L]` 为 `p:<R1>/<X>/<L>`；`NodeAccessMaxHops=3`、`NodeAccessCandidateLimit=4`（`domain/node_access_landing.go:15`）。无 `/chains*` 接口。
- `Reconcile` 用 `bestMaterializedPath`（`node_access_discovery.go:154`，经 `domain.SelectNodeAccessCandidate(..., staleAfter=0)`）取各落地当前最优路径、健康 `bh` 与前缀 `prefix`：`bh` 和 `prefix` 驱动进程内 `relayPool.update`（池准入与池成员前缀），随后 `s.scans.schedule` 按 `relay_scan_interval_s`（默认 14400s）排周期任务。空池时先排 `job.seed` 纯当前路径保测让池成形；池内成员只保测当前路径（`exempt` 语义），离开后由 `q.poolSet` 对比清 `cycled` 补一轮非 seed 检测（`app/relay_scheduler.go:111 schedule`）。
- 调度防自旋靠内存 `q.cycled`：非 seed 批次成功完成即置 true（`finish`），下一轮周期按落地健康聚合 `Health.CheckedAt`（`lastCycle`）锚定 `relayScanDue`（`now-last >= relay_scan_interval_s`）；`PathsUpdatedAt` 只在比选提交时推进。空池且距上次 `CheckedAt` 不足 1 分钟的落地不重复 seed，失败批次退避 1 分钟。`RunRelayScans` 每批后调用一次 `Reconcile` 反馈池变化，不持网络探测锁（`relay_scheduler.go:238 RunRelayScans`）。`node_access.reconcile` 每 10s 触发 `MaybeReconcile`（`internal/adapters/scheduler/scheduler.go:239-241`），已无 `node_access_tier1/tier2` 或周期 `probe.sweep` 任务。
- 正式中继发布预算（`app/node_access.go:17 NodeAccessMaxLandings`、`app/node_access_budget.go`）：每落地按 `NodeAccessCandidateLimit × (NodeAccessMaxHops-1) = 4×2 = 8` 预留，4096 预算默认正式发布上限 **512 个落地**（`NodeAccessOutboundBudget=4096`）。直接路径复用 `n:` 不占专属出站，超额落地保留完整比选与库存、只发布直连并显示 `cap_exceeded`/`capacity`；优先保留启用账号绑定、近期需求、主路径 `ScanRank=1`、落地 key。比选与库存不受 512 上限限制。
- `pruneRelayPaths`（`app/relay_scheduler.go`）只按节点配置存在且未禁用（`validNodes`）剔除含失效跳的路径，**不再因中转离开中继池删路径**、不推进 `paths_updated_at`。`reconcileMu` 串行化落地增删与比选提交，网络测量不持锁；同落地写入用 `lockNodeAccessLanding`。

## 用户路径与验收

- 面板入口「节点详情 → 自动路径优化」或 `GET /api/v1/nodes/{key}/access`（前置：节点启用且有来源）：用户查看当前路径/直连延迟/候选与 `paths_updated_at`，点击「复测已发布路径」或 `POST /nodes/{key}/access/measure`（202 Operation）→ 只复测已发布路径、不改 `scan_rank`/`paths_updated_at`/引擎 hash，`health.stale` 不因样本年龄变 true。测试：`frontend/apps/console/src/features/nodes/__tests__/NodeAccessSection.test.tsx`、`backend/tests/e2e/node_chain_e2e_test.go` 的 `TestNodeAccessPublishedPathsAndManualMeasure`、`node_sweep_direct_reuse_test.go`。
- 面板「中继规则」弹窗或 `GET/PATCH /api/v1/settings`：可改 4 个 `relay_*` 参数（默认池 10、准入 `<400ms`、触发 `>=700ms`、周期 `14400s`）。验收：`frontend/apps/console/src/features/relays/RelaysPage.test.tsx`、`backend/tests/e2e/relay_scan_test.go`（超阈值比选、4h 快路径只测当前路径、恶化超阈值再比选）、`node_access_discovery_coverage_test.go`（300 落地中 4 池成员豁免、296 超阈值落地优化、预算发布上限 64 生效）。

## 踩坑

- `NodeAccessView.managed` 只表示落地行存在；`cap_exceeded` 落地在中继样本健康时也只允许直连（`app/node_access.go:494`）。`c.limited` 只在策略发布（`publishCurrentPolicy`/`engine.reconcile`）时更新。
- 落地 `revision` 在路径替换时不自增；`CommitRelayScan` 校验创建时间、revision 和上次 `PathsUpdatedAt` CAS。手动测过的直连若曾低于 400ms 使落地进入过池，须按池淘汰规则（两个不同时间戳劣化样本）离池后才参与非池比选。

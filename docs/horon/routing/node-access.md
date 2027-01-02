---
paths:
  - backend/internal/app/node_access.go
  - backend/internal/app/node_access_discovery.go
  - backend/internal/app/node_access_budget.go
  - backend/internal/app/node_access_locks.go
  - backend/internal/app/node_access_relay_switch.go
  - backend/internal/app/recovery.go
  - backend/internal/domain/node_access_landing.go
  - backend/internal/domain/node_access_schedule.go
  - backend/internal/domain/health.go
---

## 概要

- `app/node_access_discovery.go:14 Reconcile` 将全部启用、有现存来源且配置有效的节点纳管：每个落地一行 `node_access_landings`（PK `landing_node_key`），**只保留 1 条 active 路径**存 `node_access_paths`（PK `(landing_node_key, tag)`，部分唯一索引 `idx_node_access_paths_one_active` 保证）；直连 `[L]` tag `n:<L>`、一跳中转 `[R,L]` `p:<R>/<L>`、双中继 `[R1,X,L]` `p:<R1>/<X>/<L>`（`NodeAccessMaxHops=3`）。没有候选集合、`NodeAccessCandidateLimit` 与路径健康表；路径延迟存 `node_access_paths.latency_ms/checked_at`。无 `/chains*` 接口。
- `Reconcile` 用 `currentPathForLanding`（`domain.SelectNodeAccessCandidate`，端口限值传 0）取各落地当前路径与 `Hops` 前缀，喂 `relayPool.update`（池 = 按 `target_health.latency_ms` 升序取前 `relay_pool_size` 个可用节点，默认 10/上限 16，同延迟按 key；未测延迟不入池），随后 `s.scans.schedule` 按 `relay_scan_interval_s`（默认 14400s）排周期任务：空池先排 `job.seed` 让池成形（同一落地 1 分钟内不重复 seed），非 seed 到期按当前路径 `checked_at` 锚定；失败批次退避 1 分钟；每批后调一次 `Reconcile` 反馈池变化。
- 正式中继发布预算（`app/node_access.go` `NodeAccessMaxLandings`、`app/node_access_budget.go`）：`NodeAccessOutboundBudget=4096`，每落地 1 条路径最多占 `NodeAccessMaxHops-1=2` 个专用出站槽，默认上限 **2048 个落地**。直接路径复用 `n:` 不占专用出站；超额落地只发布直连并显示 `cap_exceeded`/`capacity`，优先保留启用账号绑定、近期需求与落地 key；比选与库存不受上限限制。
- 异常转移（`app/node_access_probe.go`、`app/node_access_relay_switch.go`、`app/recovery.go`）：直连连续 2 次失败置落地 `disabled_until`（账号侧走 `failover`，未开启的端口报 `target_unavailable`）；中转链连续 2 次失败（`pathFailCounter` 按 `(landing,tag)`）禁用链首中继 `Hops[0]` 并 `reselectRelayPath` 不测量地换链（最快可用中继，排除当前链 transit hops，无可用中继退直连；新路径 `latency_ms` 取该节点 `target_health.latency_ms`、`checked_at=NULL`），落地自身 `fail_streak` 不累加。被禁节点由 `NodeRecovery` 每节点一个 goroutine 按 `disabled_until` 直连探测阶梯恢复（`node_probe_ladder_s` 默认 `[5,20,60,600,3600]` 秒），启动时按 DB 重建。
- `pruneRelayPaths`（`app/relay_scheduler.go`）只按节点配置存在且未禁用（`validNodes`）把含失效 hop 的路径换回直连 `[L]`，不推进 `paths_updated_at`。`reconcileMu` 串行化落地增删与比选提交，网络测量不持锁；同落地写入用 `lockNodeAccessLanding`。

## 用户路径与验收

- 面板入口「节点详情 → 自动路径优化」或 `GET /api/v1/nodes/{key}/access`（前置：节点启用且有来源）：查看当前路径、路径延迟、唯一候选与原因码；「复测当前路径」或 `POST /nodes/{key}/access/measure`（202 Operation）只复测该路径、不发起新的比选、不改 `paths_updated_at`/引擎 hash。测试：`frontend/apps/console/src/features/nodes/__tests__/NodeAccessSection.test.tsx`、`backend/tests/e2e/node_chain_e2e_test.go:TestNodeAccessPublishedPathsAndManualMeasure`、`backend/internal/app/node_access_relay_switch_test.go`、`node_access_discovery_coverage_test.go`。
- 面板「中继规则」弹窗或 `GET/PATCH /api/v1/settings`：可改 `relay_pool_size`/`relay_max_latency_ms`（保留但不再准入）/`relay_landing_min_latency_ms`/`relay_scan_interval_s`/`node_probe_ladder_s`。验收：`backend/internal/app/relay_scan_test.go`（超阈值前 3 池链、keep 轮不改路径集合）、`backend/tests/e2e/relay_scan_test.go`、`node_access_discovery_coverage_test.go`（预算发布上限）。

## 踩坑

- `NodeAccessView.managed` 只表示落地行存在；`cap_exceeded` 落地即使库里有中转路径也只发布直连（`c.limited` 只在策略发布时更新）。
- 落地 `revision` 在路径替换时不自增；`CommitRelayScan` 校验创建时间、revision 和上次 `PathsUpdatedAt` CAS。
- 中转链失败只禁链首中继，绝不累加落地 `fail_streak`；落地被禁后即使某条中转链仍测通也不能放行该落地（端口候选与选路都按 `Health.UsableAt` 排除），只能等阶梯恢复或 `failover` 换绑。

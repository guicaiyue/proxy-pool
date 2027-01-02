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

- 纳管/选路语义见 `docs/architecture.md`「节点自动访问」，这里只补未写的符号。`Reconcile`（`app/node_access_discovery.go:14`）用 `currentPathForLanding` 取当前路径喂 `relayPool.update`：池 = 有延迟的可用节点按 `target_health.latency_ms` 升序取前 `relay_pool_size`。
- 调度：空池先排 `job.seed`（同落地 1 分钟内不重复），非 seed 到期按当前路径 `checked_at` 锚定，失败批次退避 1 分钟。
- 预算：`NodeAccessMaxLandings = 4096/(NodeAccessMaxHops-1) = 2048`（`app/node_access_budget.go`）；超额只发直连并显示 `cap_exceeded`/`capacity`，优先保留启用账号绑定/近期需求/落地 key。
- 转移：`pathFailCounter` 按 `(landing,tag)` 计中转链连续失败，第 2 次禁链首 `Hops[0]` 后 `reselectRelayPath` 不测量换链且不累加落地 `fail_streak`；`pruneRelayPaths` 只把含失效 hop 的路径换回直连、不推进 `paths_updated_at`。

## 用户路径与验收

- `GET /nodes/{key}/access` 看当前路径/延迟/候选/原因码；`POST .../access/measure`（202）只复测该路径，不改 `paths_updated_at`/引擎 hash。验证：`backend/tests/e2e/node_chain_e2e_test.go:TestNodeAccessPublishedPathsAndManualMeasure`、`NodeAccessSection.test.tsx`（`features/nodes/__tests__`）。

## 踩坑

- `cap_exceeded` 落地即使库里有中转路径也只发直连（`c.limited` 仅策略发布时更新）。
- 落地被 `disabled_until` 禁用后，中转链即使仍测通也不能放行（端口候选与选路都按节点 `Health` 排除），只能等阶梯恢复或 `failover` 换绑。

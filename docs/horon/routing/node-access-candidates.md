---
paths:
  - backend/internal/app/node_access_relays.go
  - backend/internal/app/relay_pool.go
  - backend/internal/app/relay_scheduler.go
  - backend/internal/app/relay_scan.go
  - backend/internal/app/relay_overview.go
  - backend/internal/adapters/store/relay_scan.go
  - backend/cmd/poold/relay_probe.go
  - backend/internal/domain/node_access_path.go
  - backend/internal/runtime/relay_usage.go
  - backend/internal/runtime/spec.go
  - backend/internal/runtime/path_identity.go
  - backend/internal/runtime/policy_index.go
  - backend/internal/app/node_access_probe.go
  - backend/internal/app/node_access_relay_switch.go
  - backend/internal/app/catalog.go
---

## 概要

- 稳定中继池（`app/relay_pool.go`）：`Reconcile` 每轮把全部节点配置与健康喂给 `relayPool.update`，成员 = 有现存来源、配置有效、启用且 `Health.UsableAt`、`target_health.latency_ms` 非空，按延迟升序取前 `relay_pool_size` 个（默认 10、上限 16，同延迟按 key）。**没有**留任（incumbent）、`bad`/`tightened`、两坏样本淘汰，也没有 400ms 准入门槛（`relay_max_latency_ms` 仅保留字段）；延迟/禁用变化下一轮直接改变成员。
- 池成员前缀就是它当前路径的 `Hops`（直连 `[Q]` 或经 R1 优化 `[R1,Q]`）。给落地 `L` 生成的候选中继链由 `relayChainCandidates` 拼 `prefix + [L]`：直连成员给 `[Q,L]`，已优化成员给 `[R1,Q,L]`；拼后超 3 跳退化为 `[Q,L]`。
- 周期批次 `runRelayBatch` 两阶段：
  1. 所有到期落地先测当前路径（Phase 1）。测通且未达 `relay_landing_min_latency_ms`（默认 700，含等于）、未超匹配端口最严 `max_latency_ms` 时走 `commitKeepMeasurement`：只 `SetNodeAccessPathSample` 刷新 `latency_ms/checked_at`（当前为直连时同步刷新节点健康；直连失败按「连续 2 次置 `disabled_until`」规则），不改路径集合与 `paths_updated_at`。
  2. 当前路径失败、`>= relay_landing_min_latency_ms` 或 `> limitMS` 时进入 `optJobs`（**池成员同样参与**）：测直连 + 池内前 3 个非自身中继链（`relayScanRelaysForLanding`）。`winners()` 只返回端到端最快的那 1 条，`commitRelayMeasurement` 写回并推进 `paths_updated_at`；不写名次，全部失败则保留旧路径。
- `commitRelayMeasurement` 持 `reconcileMu` 校验池快照/前缀、配置 fingerprint、`settings.Revision`、所用中转节点 `healthNow.Usable` 与 `CommitRelayScan` CAS 后落库，随后刷新节点健康并在有变化时 `catalog.Refresh`。基础设施失败（`ProbeOutcome.At.IsZero()`）不写假健康、记 `firstErr` 触发批次 1 分钟退避；全轮 suspect 且该行零成功时不覆盖已有路径。
- 运行时与标签：`ValidateNodeAccessPath` 允许 1..3 跳并要求 `len(hops)>1` 时 `relay=hops[0]`、tag 与 `PathTerminalTag` 一致。`nodeAccessEligibleCandidates` 有 `case 3` tag 校验（少它 3 跳链会被静默过滤）。`candidateOutbounds` 为每跳 `i>=1` 生成 `p:` 出站并 `detour` 到前一跳。业务拨号用量统计 `Hops[:len-1]` 的全部中转节点（双中转两个都计）；`relay_overview.go` 用节点 `target_health` 展示池成员延迟/`state`，并把生效路径 `p:` 全部中转 hop 计入 `LandingCount`。
- `app/relay_overview.go` 只读实际池成员；`runtime/relay_usage.go` 的成功业务拨号按中继跨引擎代统计、不含探测，重启清零。探测使用 `cmd/poold/relay_probe.go` 的临时 outbound-only 引擎（复用 `BuildSpec`），不动正式引擎代。

## 用户路径与验收

- `GET /api/v1/relays` 与面板「中继」页查看池成员与承接落地；`PATCH /api/v1/settings` 调 `relay_pool_size`/`relay_landing_min_latency_ms`/`relay_scan_interval_s` 后下一轮周期生效（`relay_max_latency_ms` 保留但不再准入）。验证：`backend/internal/app/relay_scan_test.go`（超阈值前 3 池链、双中继前缀链、keep 轮不改集合、池成员参与）、`backend/tests/e2e/relay_scan_test.go` 与 `node_access_e2e_test.go`。

## 踩坑

- 探测候选只含直连 + 前 3 非自身池链；`winners()` 只写最快 1 条，不会保留多条中转。
- 落地只有 1 条 active 路径：任何「写候选集合」的旧调用都必须改成「换链只写 1 条」，部分唯一索引会拒绝第二条 active。
- 中转离池不再触发 `pruneRelayPaths` 删除其链或推进 `paths_updated_at`；含已禁用/删除节点 hop 的路径才会被换回直连。

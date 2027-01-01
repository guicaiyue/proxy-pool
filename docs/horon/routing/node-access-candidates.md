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
  - backend/internal/app/catalog.go
---

## 概要

- 稳定中继池（`app/relay_pool.go`）由 `Reconcile` 喂入 `bestHealth`（各落地当前最优路径健康 `bh`，非只看直连）：准入要求 `relayPoolQualifies`（`healthy` 且 `0 <= LatencyMS < relay_max_latency_ms`，默认严格 `<400ms`，不含等于，`relay_pool.go:150`）且 `relayPoolFresh`（`!Stale` 且 `CheckedAt` 非空、不晚于 now；**不做年龄 cutoff 检查**，样本不过期）。默认容量 10、上限 16，有空位按延迟、key 补位；合格成员不因排名波动换出，`tightened`（调低准入线）立即剔除，否则需连续两份不同 `CheckedAt` 的劣化样本才淘汰；禁用/移除/`Stale` 即时剔除。因此直连 900ms 经中继优化到 150ms 的节点也能进池。
- 池成员前缀 `prefix`（`relayPoolSlot.prefix`）就是它当前最优路径的 `Hops`（直连 `[Q]` 或经 R1 优化 `[R1,Q]`）。给其他落地 `L` 生成的候选中继链由 `relayChainCandidates`（`relay_scan.go:38`）拼成 `prefix + [L]`：直连成员给 `[Q, L]`，已优化成员给 `[R1, Q, L]`；拼后超 3 跳退化为 `[Q, L]`。
- 周期批次 `runRelayBatch`（`relay_scan.go:358`）两阶段：
  1. 所有已排落地（含池成员）先测当前最优路径 `job.current`（直连测 `[L]`、中转最优测该中转链），临时引擎共享全局探测并发。若未超阈值、不超匹配端口最严 `max_latency_ms` 且测通，且非池成员阈值规则未触发（池成员总是只保测），走 `commitKeepMeasurement`（`relay_scan.go:272`）：只更新该路径样本、落地聚合健康（`CheckedAt=now` 作为下轮调度锚点、`Stale=false`），不动 `scan_rank` 与 `paths_updated_at`；当前为直连时同时 `UpdateNodeHealth`（一次直连失败即 down）。
  2. 仅当**不在中继池**且池非空，当前路径失败（`!curOK`）、实测延迟 `>= relay_landing_min_latency_ms`（默认 700，含等于）或 `> limitMS` 时进入 `optJobs`：本轮测直连 `[L]`（若 Phase 1 已测直连则直接复用 `results[0]` 不重拨）+ 池内**前 3 个非自身**中继链（`relayScanRelaysForLanding`，`relay_scan.go:19`）。合并 Phase 1 当前中转链实测后由 `winners()`（`relay_scan.go:159`）按延迟排序（同速直连优先、失败直连排末）选最多 3 条成功中转链 + 直连落库，推进 `scan_rank`（1..N 连续）与 `paths_updated_at`。不会把原本更快的当前中转链换成更慢的池中继。
- `commitRelayMeasurement`（`relay_scan.go:194`）持 `reconcileMu` 校验池快照/前缀、配置 fingerprint、`settings.Revision`、所用中转节点 `healthNow.Usable` 与 `CommitRelayScan` CAS 后落库，随后 `catalog.Refresh` 与 `PushNodeAccessPathHealthBatch`。基础设施失败（`ProbeOutcome.At.IsZero()`）不写假健康、不当轮优化，记入 `firstErr` 触发批次 1 分钟退避；全轮 suspect 且该行零成功时不覆盖已有路径。
- 运行时与标签：`ValidateNodeAccessPath`（`domain/node_access_path.go:110`）允许 1..3 跳并要求 `len(hops)>1` 时 `relay=hops[0]`、tag 与 `PathTerminalTag` 一致。`runtime/node_access_selection.go:nodeAccessEligibleCandidates` 有 `case 3` tag 校验（少它 3 跳链会被静默过滤）。`candidateOutbounds` 为每跳 `i>=1` 生成 `p:` 出站并 `detour` 到前一跳（`p:<R1>/<X>` detour `n:<R1>`，`p:<R1>/<X>/<L>` detour `p:<R1>/<X>`），故 3 跳链无需特殊改 runtime dial。业务拨号用量统计 `decision.Hops[:len(Hops)-1]` 的所有中转节点（`runtime/manager.go`），双中转两个节点都计 `dialSucceeded`/`connectionClosed`；`relay_overview.go` 优先用落地最优路径健康展示池成员延迟/状态，并把 `p:` 全部中转 hop 计入对应节点 `LandingCount`。
- `app/relay_overview.go` 只读实际池成员；`runtime/relay_usage.go` 的成功业务拨号按中继跨引擎代统计、不含探测，重启清零。探测使用 `cmd/poold/relay_probe.go` 的临时 outbound-only 引擎（复用 `BuildSpec`），不动正式引擎代。

## 用户路径与验收

- `GET /api/v1/relays` 与面板「中继」页查看池成员与承接落地；`PATCH /api/v1/settings` 调 `relay_pool_size`/`relay_max_latency_ms`/`relay_landing_min_latency_ms`/`relay_scan_interval_s` 后下一轮周期生效。验证：`backend/internal/app/relay_scan_test.go`（池成员豁免、超阈值前 3 池链、双中继前缀链、不过期）、`backend/tests/e2e/relay_scan_test.go` 与 `node_access_e2e_test.go`（`TestNodeAccessAutoOptimizationE2E` 真实转发经 `A→L`）。

## 踩坑

- 临时探测候选只含直连 + 前 3 非自身池链，不能直接把池内全部中转写库；`scan_rank=0` 只属于未比选直连，不参与中转选路。
- 手动测量窗口前的直连样本若使节点进入池，离池需要两个不同 `CheckedAt` 劣化样本（`relay_pool.go:82-87`）；e2e 模拟池与落地身份时要让池样本与后续扫描 factory 一致。
- 中转离池不再触发 `pruneRelayPaths` 删除其链或推进 `paths_updated_at`；含已禁用/删除节点 hop 的路径才会被裁。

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

- 池/批次语义见 `docs/architecture.md:125-136`/`docs/data.md:179`。`relayPool.update` 成员 = 有来源/配置有效/`Health.UsableAt`/有延迟的节点按 `latency_ms` 升序取前 `relay_pool_size`。`relayChainCandidates` 拼「成员当前路径前缀+`[L]`」，超 3 跳退化成 `[Q,L]`。
- `commitKeepMeasurement` 只刷 `latency_ms/checked_at`；`commitRelayMeasurement` 持 `reconcileMu` 校验池快照/前缀、配置 fingerprint、`settings.Revision`、`healthNow.Usable` 与 `CommitRelayScan` CAS；`At.IsZero()` 不写假健康并记 `firstErr` 退避 1 分钟；`winners()` 只取最快 1 条。
- `relay_usage.go` 按中继跨引擎代累计成功业务拨号（不含探测、重启清零）；`relay_overview.go` 的 `LandingCount` 计入生效路径全部中转 hop。

## 用户路径与验收

- `GET /api/v1/relays` + `PATCH /settings` 改 `relay_*` 下一轮生效；验证 `backend/internal/app/relay_scan_test.go`、`backend/tests/e2e/relay_scan_test.go`。

## 踩坑

- 部分唯一索引拒绝第二条 active：旧「写候选集合」须改为「换链只写 1 条」。
- 中转离池不触发 `pruneRelayPaths`，只有含已禁用/删除节点 hop 的路径才换回直连。

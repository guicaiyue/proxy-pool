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

- `cmd/poold/main.go` 通过 `RunRelayScans(ctx, factory)` 启动唯一的扫描 worker。`app.New` 始终构建调度器，`Store` 必须支持原子创建与提交。`Reconcile` 复用节点直连健康快照更新进程内 `relayPool`（`app/relay_pool.go`），不另设排行榜任务。默认容量 10、上限 16、准入要求直连延迟严格低于 400ms，健康样本须在三次巡检周期内；有空位才按延迟、key 补位。合格成员不会因排名变化被挤掉，连续两份不同时间的劣化样本淘汰；禁用、移除、down、过期即时剔除。服务重启重新建池。
- `CreateRelayLanding` 单事务创建直连路径与 `paths_updated_at=NULL`。来源应用有新增时 `wakeAfterSourceApply` 绕过普通 10s 等待，新落地优先进入异步比选，空池保留待测状态。`relayScanDue` 从上次成功比选按落地计时，默认 14400s；看直连是否 ≥700ms、超过匹配端口最严限值或不可用，不看已优化的延迟。所有有效落地独立排队；正式出站预算不限制比选，超额时只向正式引擎发布直连。
- `app/relay_scan.go` 临时引擎按批生成 `[L]` 及全部非自身 `[R,L]`，共享普通探测并发。`winners` 按端到端延迟、tag 选最多 3 条成功中继，再把直连插入实测顺序（同速直连优先，失败直连排末）。`scan_rank` 是 1..4 的优先序，0 仅用于未比选直连。不能从数据库返回顺序推断主备。`store/relay_scan.go:CommitRelayScan` 校验落地创建时间、revision 和上次比选时间，单事务提交路径、顺序、样本、落地健康和比选时间。基础设施错误、事务失败不推进扫描时间。
- `domain.SelectNodeAccessCandidateLookup` 与 `runtime.computeNodeAccessSelection`：新一轮按实测顺序选已就绪的有效路径，日常保持当前健康路径；失效或超出匹配端口最严延迟且有达标备选时才转移。`app/relay_scheduler.go:pruneRelayPaths` 只剔除退池中继，不重排或打戳。新比选即使 tag 未变也要发布策略以更新顺序和时间，但出站规格不变不重建引擎。端口只认正式引擎当前可拨路径和有效样本（`runtime/effective.go`），不能用临时成绩放行。
- `app/relay_overview.go` 只读实际成员及运行时选中的落地。`runtime/relay_usage.go` 的成功业务拨号次数、活跃数按中继跨引擎代统计，不含探测，重启清零。

## 踩坑

- `ListNodeConfigs` 包含账号保护下的无来源节点；`relayPoolConfigEligible` 复用 `nodeAccessExplorable` 排除它们。用健康快照读取后的时钟判断新鲜度，否则并发巡检刚写入的样本可能被误拒（`app/relay_scan_test.go:TestRelaySnapshotTimeFollowsHealthRead`）。
- 模拟连续巡检下的四小时比选时，先在事务中更新整池的巡检时间，再推进手动时钟。否则异步发现可能在逐条写入期间正确剔除过期成员，测到的实际是停巡四小时后的冷启动（`backend/tests/e2e/relay_scan_test.go:294-312`）。

- 直连 tag 是 `n:<L>`，中继是 `p:<R>/<L>`。临时探测集合不受正式四路径限制；落库仍必须保留直连，不能直接把全池写入策略。详见 `backend/tests/e2e/relay_scan_test.go`。

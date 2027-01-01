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

- `app/node_access_probe.go` 只维护已发布路径的健康。分层任务和手动测量都不生成候选、不改 `scan_rank`、不推进 `paths_updated_at`。只有 `app/relay_scan.go` 的全池比选决定主备，详见 node-access-candidates。
- `app/node_access_probe_select.go:nodeAccessKeepalive` 优先检查当前路径，再按比选顺序验证备用，复用足够新的证据。和运行时共用 `domain.NodeAccessLatencyLimit`。遇到故障或主备都超出匹配端口限值，继续验证后续路径，不设置挑战者或轮转探索位。手动测量覆盖可探测的正式路径；`app/node_access_flight.go` 合并同落地的手动请求，遇到正在保活时先等待，不能复用保活的部分结果。
- 直连巡检复用（`app/probe_sweep_direct.go`）：只认与路径探测相同的首个心跳目标；失败样本要求超时预算足够且不是基础设施故障。可疑整轮不写。写入时按落地加锁，重读路径健康后调用 `applyNodeAccessCandidateSample`，与路径自测共享失败退避。`sweep`、`active`、`relay_scan` 只是样本来源，不改变选路规则。
- 路径自测用 `RuntimeDialers` 的 `DialTag` 直接拨内容 tag，落地本身直连 down 不阻断中继探测。正式引擎未就绪、探测器不可用、上下文取消不能记作路径失败。只复用已有样本不能冒充新增实测或触发测量事件。
- `scheduler.go:registerStartupJobs` 只注册 `node_access_tier1`、`node_access_tier2` 两个保活任务，每 10s 调用 `ProbeNodeAccessForTier` 检查到期项。T1 周期 60s，其余 300s；T3 仍是独立质量等级，但由 T2 保活。样本有效期为实际周期的 3 倍，独立于全池比选周期。
- `ListNodeAccessPaths` 已随路径读出健康，锁内保活只另存本轮有变化的样本。`app/catalog.go:PushNodeAccessPathHealth` 和批量版按 tag 推送健康，评估切换，发 `node.access_measured`；只有真实转换才发 `node.access_path_switched`。`MeasureNow` 直接使用 `ProbeNodeAccessLanding` 的 `Sampled` 和 `Reused`，共享了请求不等于获得了有效样本。

## 踩坑

- 巡检复用从活动路径筛出直连，不再另列落地；锁内复核 `checked_at`，跳过比已有样本更早的结果（`TestLateSweepPreservesNewerScanSample`）。
- 探测完成后的 `checked_at` 可能晚于本轮开始时间，判断新样本时必须使用测量后的时钟。`app/node_access_locks.go` 按落地串行化写入，`nodeFlights.forget(landing)` 在删除后同时清掉旧调度锚点。
- 按 tag 读取时仅收 active 路径；软删路径保留的历史样本不得参与路由。EWMA 和 P95 仅供观察，不作为切换评分或有效延迟。

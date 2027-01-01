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

- `app/node_access_discovery.go:Reconcile` 将全部启用、有现存来源且配置有效的节点纳管。每个落地一行 `node_access_landings`，主键 `landing_node_key`；`node_access_paths` 以 `(landing_node_key, tag)` 标识路径，直连 `n:<L>`，中继 `p:<R>/<L>`。没有手动链或 `/chains*` 接口。
- `MaybeReconcile` 平时 10s 节流，新增节点和规则变化主动唤醒。`CreateRelayLanding` 原子写入落地和直连，`paths_updated_at=NULL` 表示首次比选待执行。无需估算端口覆盖率、竞争落地名额或等待业务触发。`relay_scheduler.go` 优先调度新节点，`relay_scan.go` 用临时引擎分批测量、提交 `scan_rank`，详见 node-access-candidates。
- 比选网络请求不持协调锁。`reconcileMu` 串行化落地增删、离池裁剪、扫描结果提交；同落地写操作与日常保活共用 `lockNodeAccessLanding`。删除前锁内复核节点资格，读取异常不删。空池、退池、账号解绑或没有流量都不删除仍有效的落地。中继离池仅裁剪相关路径，不推进比选时间。发布失败在下一轮重试。
- `app/node_access_budget.go` 只限制正式策略的中继出站，默认预留 4096/4=1024 个有中继的落地。直接复用 `n:<L>` 不占额，超额落地仍有完整实测记录，但只发布直连。依次优先启用账号绑定、近期使用、中继比选第一、落地 key；不按保活延迟重排。`runtime/node_access.go:LandingDemand` 至多记录 128 个落地、TTL 15min；无候选拒绝的请求不登记需求。
- `domain/node_access_schedule.go`：T1 60s，T2 300s，T3 落地按 T2 维护；有效期为实际周期的 3 倍。按落地 key 分桶，已测落地进入新周期且距上次开始至少半周期即可补测，未测不等槽位。手动测量只验证正式策略中可探测的路径，不抢名额、不改排名。

## 踩坑

- 只发布直连时不能消耗整轮排名。恢复名额后，即使比选时间未变也要在中继就绪后应用仍有效的排名，见 `runtime/node_access.go:evalNodeAccess` 和 `TestRuntimeNodeAccessStrictestMatchingPortAndNextScan`。
- `NodeAccessView.managed` 只说明落地行存在，不保证实测中继已发布。`cap_exceeded` / `capacity` 表示中继受限；`runtime/effective.go` 与真实路由只认正式策略下已就绪且有有效实测证据的路径。不得用未发布的中继成绩满足端口延迟上限。
- 落地 `revision` 在路径替换时不递增；`store/relay_scan.go:CommitRelayScan` 还校验创建时间和上次比选时间，拒绝已重建落地或过期批次。
- `app/node_access_flight.go`：`forget(landing)` 删除落地的调度锚点，`forgetAll` 仅清理复用结果并保留近期锚点。保活的部分结果不能当手动测量的完整结果。

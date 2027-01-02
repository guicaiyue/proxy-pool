---
paths:
  - backend/internal/runtime/manager.go
  - backend/internal/domain/route.go
  - backend/internal/app/failover.go
  - backend/internal/app/entries.go
  - backend/internal/domain/entry_filter_test.go
---

## 概要

- 三条选路分支（`docs/architecture.md`「路由决策」）：匿名/无账号 → 按端口 `strategy` 在过滤池里选（`rotate`/`random`/`least_conn`）；有账号未指定节点 → `(entryID, username)` HRW（`domain.StickyPick`，无状态、只迁移原本选该节点的用户）；有账号且指定节点 → 直接用该节点，不可用即 `target_unavailable`，不回退节点池。选定落地后经 `resolveNodeAccess` 换成 managed 路径或直连（`routing/node-access`）。
- 自动换绑（`failover`）是端口级默认关的开关，只作用于**指定了节点的账号**（`docs/architecture.md:99-113`）；准入 `<= max_latency_ms`，已绑定账号只在延迟 `>= 2 × L` 或硬条件失败时换绑。必需服务门槛 `filter.required_services` 合法值即 `domain.BuiltinServiceKeys`（`domain/pool.go`：`openai/anthropic/gemini/grok/workbuddy`），每项要求同名可达性目标有新鲜 `pass`；面板只列除 `grok` 外四项。
- 提交前校验端口 revision、账号 revision/target 与观测代次，单事务写 `accounts.target_*` 并追加 `account_failover_switches`（绑定事实只在这里）。拨号门 `AccountGate`：`wait`/`deny` 时新连接拒绝、最多重新决策一次，已转发流量不重放（`docs/engine.md:169-175`）。

## 踩坑

- 证据缺失不能当 0 ms 或强制迁移，要进 `waiting_data` 并触发复测；`RetestOnce` 与 `Reconcile` 同轮（10s）触发且合并去重（`docs/architecture.md:104-113`）。
- 服务证据来自 `node_reachability`：出口 IP/国家须与节点一致且样本在 600s 内，否则不进 runtime 服务索引（`docs/data.md:83`）。
- 开启最低重复率时按规范化出口 IP 统计本端口其它账号占用（同 IP 多 node_key 合计）；无候选时不清空账号、不跨端口借。
- 关闭 `failover` 后指定节点账号严格固定：不读 gate、不通知、目标不可用就报错。
- 端口无账号时凭据被忽略、按 strategy 选；有账号端口的未知/停用用户由 entry 拒绝。

## 关键变更

- `73a6795`：端口落地池、账号自动换绑与节点自动访问落地。`046fc6d`：端口去模式化，账号目标只剩「可选指定节点」（`docs/data.md:30`）。

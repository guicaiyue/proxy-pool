---
paths:
  - backend/internal/runtime/manager.go
  - backend/internal/domain/route.go
  - backend/internal/app/failover.go
  - backend/internal/app/entries.go
  - backend/internal/domain/entry_filter_test.go
---

## 概要

- 三条选路分支（`docs/architecture.md:249-270`）：匿名或无账号 → 按端口 `strategy` 在过滤后的池里选（`rotate` 计数取模 / `random` / `least_conn` 最少活跃连接、平局随机）；有账号未指定节点 → 对候选做 `(entryID, username)` 的 HRW（`domain.StickyPick`，无状态、只迁移原本选该节点的用户）；有账号且指定节点 → 直接用该节点，不可用即 `target_unavailable`，**不回退**节点池。
- 选定落地后统一经 `resolveNodeAccess` 换成 managed 路径或直连（见 `routing/node-access`）；优化只换中转前缀，不改哈希映射的落地。
- 自动换绑（`failover`）是端口级开关、默认关，只作用于**指定了节点的账号**（`docs/architecture.md:99-113`、`docs/data.md:79-84`）；准入 `<= max_latency_ms`，已绑定账号只在延迟 `>= 2 × L` 或硬条件失败时换绑。
- 必需服务门槛 `filter.required_services` 的合法值就是 `domain.BuiltinServiceKeys`（`backend/internal/domain/pool.go`：`openai/anthropic/gemini/grok/workbuddy`），每项都要求同名的可达性目标有新鲜 `pass`；面板表单列出除 `grok` 外的四项。
- 提交前校验端口 revision、账号 revision/target 与观测代次，单事务写 `accounts.target_*` 并追加 `account_failover_switches`；线上的绑定事实仍只在 `accounts.target_*`。
- 拨号门 `AccountGate`：`wait`（提交中的换绑）/`deny`（无可用替补）时新连接拒绝并最多重新决策一次，已转发流量不重放（`docs/engine.md:169-175`）。

## 踩坑

- 证据缺失（延迟/服务未知）不能当 0 ms 或强制迁移，要进 `waiting_data` 并触发复测；`RetestOnce` 与 `Reconcile` 同轮（10s）触发且合并去重（`docs/architecture.md:104-113`）。
- 服务证据来自 `node_reachability`，要求记录出口 IP/国家与节点当前一致且样本在 600s 内，否则不进 runtime 服务索引（`docs/data.md:83`）。
- 开启最低重复率时按规范化出口 IP 统计本端口其它账号占用（同 IP 多 node_key 合计）；无候选时不清空账号、不跨端口借节点。
- 关闭 `failover` 后指定节点的账号严格固定：不读 gate、不通知、目标不可用就报错。
- 端口没有任何账号时客户端带的凭据被忽略，仍按 strategy 选；有账号端口的未知/停用用户由 entry 层直接拒绝。

## 关键变更

- `73a6795`：定制端口落地池、账号自动换绑与节点自动访问一起落地。
- `046fc6d`：端口去模式化，账号目标只剩「可选指定节点」，链路目标列废置（`docs/data.md:30`）。

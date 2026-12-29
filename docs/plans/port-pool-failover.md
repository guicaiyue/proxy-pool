# 定制端口落地池与账号自动换绑（2026-12-26 实施）

> 2026-12-29 注：端口去模式化（commit `046fc6d`，见 [entry-mode-removal.md](entry-mode-removal.md)）删除了端口模式与手动链路，本文中「`specify` 端口」一类表述已不适用：任意端口（含系统端口）都可开启 `failover`，自动换绑只作用于指定了节点的账号。

方案原文：`~/.codex/plans/proxy-pool-90fdec0/port-pool-failover/README.md`。
本次实现已随 `v2026.12.26`（commit `73a6795`）**提交、打 tag 推送并部署到 NAS**；发布与验收记录见 `AGENTS.md`。

## 已实现

### 契约与存储

- `backend/api/openapi.yaml`：
  - `EntryFilter.required_services`（`openai|anthropic|gemini|grok`，所选项全部 pass）；
  - `Entry.failover`：`rank_by`（`latency|country|quality`）、`minimize_reuse`、可选保序 `country_order`；
  - `EntryCandidates` 增加 `candidate_count`、`known_exit_count`、`unknown_exit_count`、
    `items` 的生效路径/出口/质量/占用/服务证据字段与 `failover_preview`；
  - `Account.failover` 证据视图（状态、原因、待复测、缺失证据、生效/准入/触发延迟、
    出口 IP/国家、占用、服务证据、上次换绑）；`AccountCreate/Patch.auto_assign`。
- `0007_port_pool_failover.sql`：`entries.failover` JSON 列与
  `account_failover_switches` 追加式换绑历史表（当前绑定仍以 `accounts.target_*` 为唯一事实）。
- store：`marshalEntryFailover`、`ApplyAccountFailoverSwitches`（单事务校验端口版本/账号
  revision/旧目标并写入历史）、`LatestAccountFailoverSwitches`、
  `ListAccountFailoverSwitches`、`ListNodeReachability`。

### 领域规则

- `domain/pool.go`：不可变落地观测（路由、健康、质量、服务、生效路径）、准入/保留/切换判定、
  出口 IP 分组（同 IP 多 node_key 合计）、最低重复率占用、三种排序与稳定平局、
  `unknown` 出口排在已知出口之后、`ServiceIndex.Passes` 的 fresh/pass 语义。
- 延迟规则：准入 `<= L`；已绑定 `>= 2L` 触发换绑；`L` 缺失时不因延迟换绑；
  未知/过期延迟只请求复测；硬条件（服务、国家、质量、禁用/不可用）失败才换绑，
  证据缺失进入 `waiting_data` 并等待复测，不批量迁移。
- `domain/entry_failover_test.go`、`domain/pool_test.go` 覆盖 300/301/599/600、
  无延迟门槛、直连失败但中转可用、过期、不可用、国家顺序、未知 IP 与占用分散。

### 应用层

- `app/failover.go`：`FailoverService` 提供 `RefreshServices`（从 `node_reachability`
  构建发布给 runtime 的服务索引，要求出口 IP/国家匹配且样本未过期）、`Reconcile`/
  `MaybeReconcile`/`MaybeReconcileAsync`、`NotifyAccountUnavailable`、
  `AutoPickTarget`、`RetestOnce`/`MaybeRetest`、账号视图装饰与候选池预览。
- 换绑前校验端口 revision、账号 revision/target、观测代次与快照摘要；冲突时重读重算；
  单事务提交后发布策略、写 `account.failover_switched` 事件并更新 dial gate；
  发布失败保留 gate 等待下一轮重试。
- 分配期间 gate：可切换账号等待提交（`wait`），无可用替补的不可用账号拒绝新连接（`deny`），
  仅对尚未转发业务数据的新连接生效；runtime 在拨号前查询 gate，一次失败通知分配流程后
  最多重新决策一次。
- `app/entry_candidates.go`：接口返回落地池候选与换绑预览（端口去模式化后不再区分端口模式，系统端口同样支持 `failover`）。
- `app/node_access.go`：换绑提交后异步唤醒 managed 节点链重算，使受保护目标与探测需求跟随
  新绑定；`app/catalog.go` 只在发布策略含 failover 管理的端口时异步唤醒分配流程。
- `app/failover_test.go`（约 720 行内存 fake）覆盖换绑/事件/gate/等待/无替补/冲突重试/
  自动挑选/12 账号分散/固定模式/禁用清理/候选预览。

### Runtime

- `runtime/effective.go`：`EffectivePathObservation` 统一计算生效路径（managed 路径优先，
  否则直连），延迟只在健康样本未过期时作为门槛输入。
- `runtime/manager.go`：实现服务索引、账号 gate、观测代次与不可用通知器接口；
  `RoutingView` 发布 `Effective`/`Services`/`Generation` 并做代次重试；
  匿名或未指定节点的连接使用统一候选选择，指定节点的账号在自动换绑开启时读取 gate 并按需
  通知一次；未开启 `failover` 的端口与所有指定节点账号保持固定绑定。
- `runtime/failover_test.go` 覆盖生效路径、服务过滤、gate 拒绝/等待、通知单次重试与代次变化。

### 前端

- 端口表单：显示筛选（含 `required_services` 多选）与自动换绑字段组
  （排序、最低重复率、`country_order` 校验）；任意端口（含系统端口）都可设置；关闭时按需
  PATCH `failover:null`，切换端口时清理。
- 候选抽屉：合格落地池、已知/未知独立出口计数、生效延迟、出口 IP、质量、占用、服务证据、
  健康与来源缺失，以及 `failover_preview` 的逐账号预计结果。
- 账号抽屉：自动换绑证据、上次换绑原因/依据/时间、待复测与缺失证据；支持“自动挑选”
  （`auto_assign:true`）与占用提示。
- 新增 `ServiceEvidence.tsx` 与 ports 单测；`pnpm check`、`pnpm e2e` 通过。

## 验收结果（2026-12-26 本机实测）

- `make check`：通过（gofmt、vet、golangci-lint、archtest、Go `-race -short` 单测、
  前端 `pnpm check`、`check-api`）。
- `make e2e`：通过；`-race` 全量 e2e 连跑 2 次通过（含新增
  `backend/tests/e2e/failover_e2e_test.go` 4 个场景：服务门禁+过期+恢复、12 账号
  4/4/4+严格排序+跨端口隔离+单候选+未知 IP、三种排序+国家顺序、重启不回切）。
- `make check-build-config`、`make check-skill`、`make build`：通过。
- `make gen-api` 与 `cd frontend && pnpm gen`：生成物稳定无额外 diff。
- `go test -race -count=3 ./internal/domain ./internal/app ./internal/runtime
  ./internal/adapters/store ./internal/adapters/httpapi ./internal/adapters/probe
  ./internal/adapters/scheduler`：通过。
- `cd frontend && pnpm check`：28 个测试文件 / 228 个测试通过；
  `pnpm e2e`：26 passed / 2 skipped（真实后端两项按设计跳过）。
- 临时真实后端 Playwright：启动 `bin/poold` 于临时数据目录，
  `E2E_BASE_URL` + `E2E_ADMIN_TOKEN` + `E2E_FULL=1` 运行
  `real-backend.spec.ts` 与 `real-pages.spec.ts`，2 passed；随后停止进程并清理临时目录。
- `git diff --check`：通过。

## 已知边界

- 自动换绑只作用于**指定了节点**的账号；未指定节点的账号按「端口 ID + 用户名」哈希选节点，
  不需要换绑。任意端口（含系统端口）都可开启 `failover`，关闭时指定节点的账号严格固定。
- 候选预览在关闭自动换绑时仍返回 `enabled:false` 的 `failover_preview` 对象（前端兼容
  `null` 与 `enabled:false`）。
- failover e2e 主动断开 `NodeAccess` 钩子以隔离分配器断言；节点自动访问本身由
  `node-access-*` 测试覆盖。真实运行中换绑后 managed 路径可能需要下一轮服务/延迟复测，
  期间账号显示 `waiting_data` 而不是猜测换绑。
- 线上已为 `v2026.12.26`（commit `73a6795`）；本次改动已提交、打 tag 推送并部署，升级前备份与回滚步骤见 `AGENTS.md`。

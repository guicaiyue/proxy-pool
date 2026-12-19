# 节点链路优化 v2 方案的 monorepo 评估

评估对象：`docs/plans/node-chain-optimization-v2.md`
评估基准：`monorepo-management`、`monorepo-env`、`AGENTS.md`、`README.md`、`Makefile`、`frontend/package.json`、当前 `rewrite/go` 工作树与 archtest。
结论：**CHANGES_REQUIRED**（方向可行，但影响面与 tier 周期的单一权威未落清，且有 3 处事实/边界需要修正）。

## 一、逐项检查

### 1. monorepo 边界与工具链约定：基本符合，有保留

- **通过**：方案只改 Go 后端（`backend/internal/app`、`backend/internal/adapters/scheduler`、测试、必要 docs），不引入 Nx/Turbo/Bazel；Makefile 仍是任务入口（`AGENTS.md:7-11`、`Makefile:32-77`）。
- **通过**：明确不新增 OpenAPI 破坏性变更（v2:35,120）。`Operation.result` 在契约中是 `type: object, additionalProperties: true`（`backend/api/openapi.yaml:3157-3160`），因此 `reused=true` 作为自由 JSON 字段不需要改 schema，也不触发 `api/gen` 与前端 `schema.d.ts` 生成物 diff；`make check-api`（`Makefile:44-45`）与 `pnpm gen:check`（`frontend/package.json:14-21`）预期不变。前端 `apps/console` / `packages/*` 无改动，`pnpm check`/`pnpm e2e` 无需新增用例。
- **保留**：Go 分层由 archtest 强制，`app` 只能依赖 stdlib + `domain`（`backend/tools/archtest/rules.go:158-164`）。方案 3.2 把 T1/T2/T3 周期写在 app 侧到期计算里，而周期常量目前在 scheduler adapter（`backend/internal/adapters/scheduler/scheduler.go:39-59`），两者形成两个权威（见必须修改 P0-2）。

### 2. 跨包/跨应用影响面：不完整

方案第 5 节（v2:119-120）只列 app、scheduler、tests、docs，但按方案自身描述至少还缺三处：

1. **httpapi 缺失**：`POST /chains/{id}/probe` 的 Operation `result` 在 `backend/internal/adapters/httpapi/handlers_chains.go:130-147` 构造，`ProbeService.ProbeChain` 返回 `(domain.Health, error)`（`backend/internal/app/probes.go:507`）。要让 Operation 标记 `reused=true`，必须改 app→httpapi 的返回契约（或新增带复用标记的方法），并更新调用方与 e2e；方案没有列出 `handlers_chains.go`。
2. **runtime 缺失（若坚持“当前选中候选必测”）**：runtime 只暴露评估接口 `NodeChainSelectionEvaluator`（`backend/internal/app/node_chain_selection.go:27-32`、`backend/internal/runtime/node_chain.go:13`），没有读取当前选中 path 的只读接口。方案 3.3 允许用“候选评分最高的 healthy 候选近似”，但这不能保证测到真实选中路径（选路还受容差、路由、runtime 状态影响）。若要新增只读接口，必须同步改 `runtime/node_chain.go` 与 app 接口，方案未列。
3. **domain/store 缺失**：方案 3.2 用 `created_at` 作为未探测链的到期时间（v2:66），但 `domain.Chain` 没有 `CreatedAt` 字段（`backend/internal/domain/chain.go:32-54`），只有 SQLite 表有 `created_at`（`backend/internal/adapters/store/migrations/0001_init.sql:106`）。补字段会牵动 domain 与 store 的 SELECT/scan，与“不涉及 domain 语义、store schema”的声明（v2:120）不一致。
4. 范围里列了 `probe_auto_chain.go`，但选择性探测只针对 node 链，auto 链不参与，列入理由不清；`node_chain_selection.go?` 带问号，也说明影响面尚未确定。

### 3. 任务/验收/CI 对齐：基本对齐

- `make check` 已包含 `check-go`（gofmt/vet/golangci-lint/archtest/`go test -race -short`）与 `check-web`（`pnpm gen:check/lint/lint:deps/typecheck/test`）（`Makefile:35-48`）；`make e2e` 在 `Makefile:50-51`；CI 还固定跑 `make check-api` 与 `make check-skill`（`.github/workflows/ci.yml:41-44,62-65`）。
- 方案验收第 7 条（v2:106）重复列了 `go test -race`、`archtest`（已在 `make check` 内），但不算错；应补充一句“未改 OpenAPI 与 skill，`make check-api`/`make check-skill` 预期无差异”，并说明不需要新增 Makefile 目标。
- 不改前端时 `pnpm check`/`pnpm e2e` 不在本方案验收范围可接受；注意 CI 无 paths 过滤，check-web 仍会全量跑（`ci.yml:69-88`），但不会产生额外改动。

### 4. monorepo-env 归属与项目层 skill 治理：合规

- 项目层 skill 唯一母本在 `.dsh/skills/proxy-pool-ops/SKILL.md`（触发条件见 :1-5，`chains probe` 见 :304-320）。本方案不改 `pp` CLI/API 命令，`pp chains probe` 原样输出 Operation JSON，因此**不需要**改该 skill，也不需要为 `make check-skill` 新增测试；若 `reused` 对外可见，建议只更新 `docs/api.md:83-85`，必要时在 SKILL.md 加一行结果字段说明，不写动态数值。
- 方案未触碰公共 pipeline skill、autoloop 规则或跨 Bot 机制，归属正确；长期文档中 `docs/architecture.md:75` 与 `docs/api.md:85` 写死了“60s/300s/900s 触发”，属于需要同步的行为描述，方案“必要时 docs/”过于笼统（见 P1-2）。

### 5. 一般技术风险（非 monorepo 约束）

- **stale 与 cooldown 冲突**：`staleAfter = 3 * nodeChainProbeInterval(settings)`（`backend/internal/app/node_chain_probe.go:478-485`），默认 15m；方案允许 cooldown 上限 30m（v2:87）。被退避跳过的候选会变 stale，而 stale 参与评分惩罚（`docs/plans/chain-optimizer.md:66`），可能改变选路或触发 `chain.node_switched`。需明确“因 cooldown 跳过不标 stale”或限制 cooldown，并加回归测试。
- **空轮开销事实错误**：v2:115 称 T2 60s tick“只做一次 store 读”，实际 `loadNodeChainProbeSnapshot` 每次读取 settings、configs、health、chains、refs、quality states 共 6 次（`node_chain_probe.go:71-113`）。应先按 tier/到期过滤再决定是否加载全量快照，或如实写成本并加空轮耗时验收。
- **单飞生命周期与锁**：in-flight map 需在链删除时清理；现有 `probeNodeChain` 先加载快照再取 per-chain 锁（`node_chain_probe.go:298-306`），而 `ChainService.Update` 共享同一把锁（`chains.go:266`）。单飞等待与 `lockNodeChain` 的先后、快照是否过期要写进设计并加竞态测试。gocron 使用 `LimitModeReschedule`（`scheduler.go:323`），60s tick 仍可能因上一轮未结束而跳过。
- T3 保持 no-op 与现状一致（`node_chain_probe.go:132-134`）。

## 二、必须修改点（按优先级）

1. **P0-1 补全影响面并二选一**：实施边界加入 `backend/internal/adapters/httpapi/handlers_chains.go` 及调用方/e2e；若保留 `reused=true`，写明如何从 `ProbeService` 传到 Operation result。对“当前选中候选”明确选择：新增 runtime 只读接口（并列入 `runtime/node_chain.go`）或接受评分近似并把验收从“当前选中必测”改为“近似当前候选必测”。
2. **P0-2 tier 周期单一权威 + tick 拆分**：不能在 app 硬编码 60/300/900 而 scheduler 另存一套（archtest 禁止 app 导入 adapter，`rules.go:158-164`；`scheduler.go:39-59`）。建议把 tier 探测周期下沉到 `domain`（app 与 scheduler 都可引用），scheduler 单独定义 job tick（T2=60s）与语义周期；同步更新 `scheduler_test.go:464-475`、`tests/e2e/node_chain_e2e_test.go:1315-1322` 及 `TierNodeChainProber` 接口（`scheduler.go:71-76`）。
3. **P0-3 修正事实与范围**：未探测链直接用“无 `last_probe_at` 即立即到期”或 `CandidatesUpdatedAt`，不要为 `created_at` 扩散到 domain/store；把“只做一次 store 读”改为先 due 过滤或如实记录成本并补空轮耗时验收；删除或说明 `probe_auto_chain.go` 的改动理由。
4. **P1-1 stale/cooldown 规则落地**：在 3.3 明确跳过候选的 stale 处理，保证不因退避误触发选路切换/事件，并加测试。

## 三、建议补充 / 可后置项

- 单飞 map 清理与日志字段对齐现有 tier 轮次日志（`node_chain_probe.go:215-228`）；`skipped_inflight`/`skipped_not_due` 计数与验收一致。
- 若后续新增压测/benchmark 脚本，放到 `backend/tests` 或 `scripts/` 并挂 Makefile 目标；本轮不新增可接受。
- `reused` 若对外文档化，只改 `docs/api.md:83-85`，不改 OpenAPI schema、不动生成物。

## 四、对后续架构开发方案的输入约束

- 保持 Makefile 唯一入口、OpenAPI 唯一源（`AGENTS.md:15`、`README.md:83`）、archtest 分层；不得引入 Nx/Turbo/Bazel 或未声明的生成物 diff。
- tier 周期、抖动、cooldown、stale 参数必须各有单一权威定义；scheduler 只负责 tick，app 通过 domain 或接口参数读取周期。
- API 可见字段只能落在 `Operation.result` 自由 JSON 内并同步 `docs/api.md`；不得为此扩 OpenAPI schema 或触发前端生成物变化。
- 单飞/锁/limiter 的锁顺序、map 生命周期、ctx 取消必须写成测试；选择性探测不得改变候选集合、`EngineHash` 与事件语义。
- 项目层 skill 仅在 `pp` 操作契约变化时更新，不写动态压测/调参状态；公共机制与 pipeline skill 不动。

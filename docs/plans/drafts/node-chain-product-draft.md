# 节点链路优化（固定落地）产品/交互/数据模型/API 方案草稿

状态：方案草稿（2026-12-19），基于 `rewrite/go` 当前工作树，仅方案、不改业务代码。

代码事实基线：

- `Chain.Mode` 仅 `fixed|auto`（`backend/internal/domain/chain.go:13-18`）。`fixed` 为显式 1..4 跳；`auto` 由 `app/auto_chain.go` 做 beam search 生成候选（节点池≤16、候选 2..32），`runtime/manager.go:926` 选路，候选变化**可能改变最后一跳/出口 IP**（`docs/plans/chain-optimizer.md` §0、§8）。该文档 §8 已把“自动链固定落地节点选项”列为待后续。
- 候选/健康按 `(chain_id,path_key)` 存于 `chain_candidates`/`chain_candidate_health`（`0003_auto_chain.sql`，`docs/data.md` §1.2）；探测走 tag `ac:<chainID>:<slot>:<hop>`，且 `app/probe_auto_chain.go:128-130` 清空 `IPURL`，只测 TTFB，不测出口画像。
- 仅 `entry.mode=chain`（`entry.chain_id`）与 `specify` 账号 `target.kind=chain` 引用链（`entries.go`、`accounts.go`、`runtime/manager.go:860-900`）。`runtime/spec.go:95-112` 仅预构建被引用链的 outbound，但 `auto` 链即使未被引用也构建以支持探测。
- `catalog.go:87,193`、`probe_auto_chain.go`、`runtime/manager.go:915-976`、`runtime/spec.go:111-160` 的候选/选路/构建分支均只判断 `Mode==auto`——node 模式需覆盖这些点，不是只加枚举值。
- 源刷新引用保护只查 specify 节点目标与 `chains.hops`（`adapters/store/sources.go:772-805`）。
- `auto_chain_tolerance_ms`（默认 50）与 `auto_chain_probe_interval_s`（默认 0=复用节点 sweep）目前只服务 `auto`（`docs/api.md`）。

## 1. 概念与命名

| 术语 | 内部/API | 页面文案 | 出口 |
| --- | --- | --- | --- |
| 固定链（现状） | `mode=fixed` + 显式 `hops` | 固定路径 | 最后一跳固定 |
| 整路径自动（现状） | `mode=auto` | **整路径自动（末跳可变/最快出口）** | 可能变化 |
| 节点链路优化（新增） | `mode=node` + `landing_node` + 候选前缀 | **节点链路优化（落地固定）** | 恒为 `landing_node` |

“节点链路优化”是**锚定节点的链资源**，不是新出口：`landing_node` 是唯一落地/出口节点，候选只是不同中转前缀与同一落地的组合（`N`、`A→N`、`B→C→N`）。硬约束：1..4 跳（含落地）、不重复、最后一跳恒为 `landing_node`；`filter`（countries/protocols/source_ids/tags）只筛中转，不筛/不换落地；中转前缀可随实测切换，落地/出口不因自动优化改变；落地节点超时/慢属节点质量问题，由节点层健康/冷却/展示处理，不允许因此换出口；无可选中转时明确失败，不静默回退其它节点。

关系：Node 仍是核心出口身份；节点链路优化是附着其上的传输策略；Port 通过现有 `entry.mode=chain` 使用它，`specify` 账号仍通过 target chain 使用；`fixed`/`auto` 保持不变。用户认可的整路径最快继续由 `mode=auto` 承担，以后要“专门放最快代理的端口”直接用 `entry.mode=chain` 指向 auto 链（现有能力已支持），只需 UI 分组与标识，不新增 entry 模式。

## 2. 用户流程与页面体验

- **入口**：保留 `/chains`，分 Tab“固定路径 / 整路径自动（末跳可变）/ 节点链路优化（落地固定）”，支持 `?mode=node` 深链；摘要分别计数。节点页提供直达入口，避免必须从链页发起。
- **节点页**：详情抽屉新增“链路优化”区块，列出 `landing_node`=该节点的 node 链：状态、当前前缀、候选数、实测延迟/成功率、上次探测时间；空态提供“创建链路优化”；同一节点多条链时提示“出口相同、候选独立”。节点 `disabled`/健康 `down` 时提示“节点不可用，优化不会切换到其它出口”。出口 IP 只取节点画像并标注更新时间；**不把候选探测描述为“已验证出口 IP”**（候选探测不测 IP）。
- **链路表单**：选 `mode=node` 后显示落地节点（必需、可搜索、展示健康；禁用节点不可选）、中转过滤（标注“仅作用于中转”）、`min_hops`/`max_hops`（**总跳数含落地，1=直连**）、`candidate_limit`、`probe_url`。落地节点创建后不可修改（改落地等于改出口，需新建链；若允许引用前修改，被 entry/account 引用后 PATCH 返回 `conflict`）。`max_hops=1` 仅直连；`min_hops≥2` 且过滤无匹配允许保存但提示“当前无可用中转”。顶部固定说明：“估算只决定候选顺序，实测才定得失；优化只换中转，不改落地”。
- **候选展示**（扩展 `ChainCandidatesDrawer`）：头部固定显示“落地节点 N（固定）”及节点健康/画像；每行显示完整路径（前缀 → **N**），落地高亮且各行相同；沿用现有候选健康字段（当前选中、状态、EWMA/P95、成功率、样本、最近 20 次 sparkline）。无样本显示“未测”，不写 0；过期显示 `stale` 与上次探测时间；未测只能标“先验排序”，不得写“最快/最优”。
- **端口与账号**：`EntryFormDialog` 链选择按模式分组“节点链路优化（落地固定：N）/ 整路径自动（末跳可变）/ 固定路径”；端口列表链列加模式徽标。auto 链行提供“创建使用此链路的端口”快捷操作（预填 chain 模式与 `chain_id`）作为“最快代理端口”入口；node 链显示“出口固定：N”。不需要新端口模式。
- **状态**：空态（节点无链/无候选/无样本）分别给出创建、调过滤、探测动作；探测中显示 operation 进度；落地禁用/缺失/down 或所有中转不可用 → `chain_unavailable`/`target_unavailable`，提示“落地节点 X 不可用，优化不会切换出口”；过滤过窄提示放宽过滤或允许直连；412 沿用 `preconditionMessage` 重载；删除被 entry/account 引用的链返回 `conflict` 并列出引用者；删除 node 链不改变节点本身。
- **移动端与可访问性**：延续 `overflow-x-auto` + 最小宽度表；窄屏优先路径/当前/延迟/操作列；Tab 用 `role=tablist` 或链接并带 `aria-selected`；状态不只靠颜色；sparkline 保留 `aria-label`/`sr-only` 摘要（现有做法）；表单错误用 `aria-invalid`/`aria-describedby`；Drawer/Dialog 焦点与 Esc 沿用现有实现。

## 3. 数据模型 / API 选项对比

| 选项 | 做法 | 约束与风险 | 结论 |
| --- | --- | --- | --- |
| A. 扩展 Chain | `mode` 增 `node`，加 `landing_node`；复用候选表、健康表、entry/account 引用、engine tag | fixed/auto 不变；需覆盖候选/选路/构建/探测/引用保护分支 | **推荐**：复用最大、影响可控 |
| B. 节点级 route 实体 | 新表 `node_routes` 以 `node_key` 锚定，独立 API/engine tag | 最贴合“节点为核心”，一个节点策略可被多端口共享；但新增路由、引用保护、引擎/入口解析，当前 entry 无法直接指向节点优化 | 长期可选，本轮成本高 |
| C. auto 加锁或 entry 级 | auto 加 `lock_last_hop`/`landing_node`，或优化配置放 entry | 隐式、易混淆两种模式；entry 级重复配置 | 不推荐 |

**推荐 A 的契约**：

- Domain：`ChainModeNode="node"`；`Chain.LandingNode NodeKey`（node 必填，fixed/auto 为空）；`hops` 读视图对 node 表示当前选中完整路径（含落地），未选出为空。
- 校验：`ValidateChainHops` 且最后一项==landing；中转不含 landing；landing 必须存在且非 disabled；`min_hops..max_hops` 含落地且 ≤4；`candidate_limit` 仍 2..32（实际候选可只有 1 条直连）；`probe_url` 复用现有校验。
- 候选：复用 `chain_candidates`/`chain_candidate_health`，`hops` 存完整路径（末尾恒为 landing），`path_key` 仍为 hop 序列哈希；生成器最小改造现有 beam search——节点池排除 landing，中转按 filter 与健康先验排序（先验只排序），`min_hops<=1` 加入 `[landing]`，前缀长度≤`max_hops-1`，拼接 landing 后截取 `candidate_limit`；改 `landing_node` 时重建候选并清理/忽略旧 path 健康；仅候选健康变化不改变 `EngineHash`（沿用现状）。
- Runtime/引擎：复用 `ac:<chainID>:<slot>:<hop>` tag（chainID 唯一）与 `ProbeTargetChainCandidate`；新增 `resolveNodeChain`，选择前校验 terminal==landing，异常数据直接报错而非选错出口；选路复用 `PickAutoChainCandidate` 的实测评分/滞回或抽出共享前缀选择函数。需改：`catalog.go` 候选加载/视图、`runtime/spec.go` 构建（建议 enabled node 链也预构建以支持创建后探测，与 auto 一致）、`runtime/manager.go`、`probe_auto_chain.go`、`app/chains.go` 校验。
- 引用保护：`entries`/`accounts` 字段不变；`store/sources.go:772-805` 必须把 `landing_node` 也纳入硬引用（node 链 `hops` 是读视图/可为空）。
- API/OpenAPI：`Chain`/`ChainCreate`/`ChainPatch` 的 `mode` enum 增 `node`，新增 `landing_node`；`hops` 描述更新；candidates 结构可不变（行内 hops 已含落地）；可评估 `GET /chains?landing_node=` 供节点页聚合；错误码复用现有；生成物走 `make gen-api` 与 `pnpm gen`。
- 事件：保留 `chain.auto_switched`；新增 `chain.node_switched`（`chain_id`、`landing_node`、old/new prefix、path_key、slot、state），仅前缀变化时发布；同步 `events/model.ts`。
- 设置：首期建议复用 `auto_chain_tolerance_ms`（滞回）与 `auto_chain_probe_interval_s`（探测周期），API 键名不变，UI 改称“链路候选探测/切换”；若运行时认为成本需单独控制再新增 `node_chain_*`（待确认）。

## 4. 多入口 / 多账号共享同一节点优化路径

- 健康按 `(chain_id,path_key)` 共享，所有引用同一链的端口/账号共用实测数据，不重复探测。
- 选择状态沿用现有 runtime 内存 key：chain 模式 `e:<entryID>:<chainID>`，specify 账号 `s:<entryID>:<username>:<chainID>`（`runtime/manager.go:908-913`）。不同入口/账号可选不同前缀，但末跳均为 `landing_node`，**出口一致**；重启后选择状态清空重算（现状）。
- 多个 node 链锚定同一节点时出口仍一致、候选健康各自独立；节点详情可提示重复配置。fixed 链不受影响；auto 链保持整路径最快语义与独立选路，专属端口用 `entry.mode=chain` + auto 链，不把 auto 改成固定落地。
- 范围：`random`/`sticky` entry 目前不引用链，首期仅 chain 模式 entry 与 specify 目标链可用；若未来希望任意端口套用节点优化，需选项 B。

## 5. 边界情况与用户预期管理

- **落地 down/慢**：节点层健康为权威；node 链不改选别节点，返回 `chain_unavailable`/`target_unavailable` 并在 UI 归因节点。需定义“落地不可用时暂停/归因前缀探测”，避免节点故障把所有前缀标 down、拖慢恢复。
- **无中转/过滤过窄**：`min_hops=1` 时直连候选可用；否则候选为空，提示放宽过滤或允许直连，不悄悄绕过过滤换落地。
- **所有前缀慢**：仍选实测最佳前缀；节点本身慢展示为节点质量，不换出口、不静默删候选；单次 timeout 只累加统计，连续失败达阈值才 down，成功恢复（`chain-optimizer.md` §3）。
- **中转 down**：仅该候选因 hop 不可用被跳过（`autoChainHopsUsable`），其它前缀继续；候选刷新/探测后重排。
- **规模/成本**：已有候选 32、节点池 16、beam `max(2*limit,8)` 限制；大量节点各配链会线性放大探测成本，需只刷新/探测 enabled 链、复用现有间隔设置与 `probe_concurrency`，考虑按需探测。
- **探测 URL**：`probe_url` 优先、空则回退 `probe_latency_url`；只测 TTFB，不验证出口 IP；节点画像出口 IP 来自节点探测，分开标注时间。
- **切换频率**：只有实测分数超过 `auto_chain_tolerance_ms` 或当前前缀不可用才切换；避免单次抖动/先验重排；切换写 `chain.node_switched`。
- **手动 vs 自动**：手动 probe 只测 active 候选、不重新生成候选；sweep/间隔调度刷新并探测；落地节点变更仅由人工（建议不可改）发生，且受引用保护。

## 6. 分阶段实施建议与验收标准

**阶段 0（定稿，无业务代码）**：确认命名、`landing_node` 不可变策略、`chain.node_switched`、探测设置复用与否、节点质量与候选质量归因规则；与算法/运行时子代理互审。

**阶段 1（domain/store/API）**：domain 增 `node` 模式、`landing_node` 与校验；迁移 `0004_node_chain.sql` + `ensureColumns` 补列（沿用 `0003` 幂等模式）；`sources.go` 引用保护纳入 landing；OpenAPI/生成物；app 创建/更新/删除校验；单测/存储/HTTP/archtest。

**阶段 2（候选、探测、运行时）**：node 候选生成器（固定末尾、filter 只筛中转、跳数语义）；`catalog.go`、`runtime/spec.go`、`runtime/manager.go`（`resolveNodeChain` + 不变量 + 复用选择 key/滞回）、`probe_auto_chain.go`（刷新/探测/归因）、事件、可选设置；保证 fixed/auto 回归不变。

**阶段 3（前端与文档）**：`/chains` 三态表单与 Tab；节点页优化区块与创建入口；候选抽屉固定落地、未测/过期/空态；端口分组与最快端口快捷操作；events 类型；移动端/无障碍与 e2e；同步 `docs/api.md`、`docs/data.md`、`docs/architecture.md`、`README.md`、`chain-optimizer.md`。

**验收标准**：
1. node 链必须选存在的落地节点；候选末跳恒等于该节点，filter 永不作用于落地，1..4 跳不重复。
2. 任意健康/探测/节点 down/重启/多入口并发下，node 链选路都不改变落地与出口；节点 down 明确不可用，不换出口。
3. fixed/auto 的 API、tag、探测、选路、事件、UI 完全回归；auto 仍可作为整路径最快并通过 chain 模式专属端口使用。
4. 源刷新不因 landing 未在 `hops` 中而删除落地节点；禁用/移除时状态可见、错误可解释。
5. 候选健康更新不触发引擎重建、候选集合变化才重建；单次超时不删候选（沿用现状语义）。
6. 页面诚实：未测不显示数值/“最快”，估算只标排序；明确显示固定落地节点；清楚区分“末跳可变”与“落地固定”。
7. 多入口/多账号共享同链健康、按现有 key 隔离选择、末跳一致；前缀切换产生事件。
8. 迁移幂等、旧库可打开；OpenAPI/前端生成物无漂移；实现阶段通过单测、存储/HTTP、vitest、e2e 与 `make check`。

**需算法/运行时子代理回答的问题**：
1. node 候选生成如何最小改造现有 beam search（排除 landing、直连、总跳数含落地、节点池/候选上限/先验确定性）？
2. 落地节点健康与候选健康如何分工：节点 down 时是否暂停候选探测；候选失败是否不计入节点；如何避免“节点故障把全部前缀标 down”拖慢恢复？
3. 选路复用 `PickAutoChainCandidate` 还是抽共享函数？是否要求 node 链先测再选（未测候选是否可用）？多入口 key 是否直接沿用？
4. 引擎是否像 auto 一样为所有 enabled node 链预构建候选 outbound？复用 `ac:` tag 是否合适？landing/候选变化触发 `EngineHash` 重建的边界？
5. 探测调度与设置复用还是新增；大量 node 链的并发/成本上限；手动 probe 是否只探测 active 候选？
6. 迁移与兼容：`landing_node` 用新列还是复用结构；变更 landing 时旧候选健康清理策略；`(chain_id,slot)` 唯一约束与旧健康保留如何兼容？
7. API/事件：`Chain` 三态的 `landing_node` 必填/可空与 PATCH 拒绝条件、错误码；`chain.node_switched` 字段与 auto 事件兼容；前端类型影响。

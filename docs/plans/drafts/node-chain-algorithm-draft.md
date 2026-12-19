# 节点链路优化（固定出口前缀优化）算法 / 运行时 / 测试架构草稿

状态：方案草稿（2026-12-19），本轮不改代码。依据：`docs/plans/chain-optimizer.md`、`docs/architecture.md`、`docs/engine.md` 与 `rewrite/go` 当前代码（文内引用文件/函数）。保留现有 `mode=auto` 整路径最快优化；新增固定落地节点、只优化前缀的链路。

## 0. 结论摘要

1. `auto` 继续做“整路径最快”（以后可单独开端口）；新增“节点链路优化”（下称 prefix 链）：固定出口节点 `e`，只在前缀 `P` 上生成候选、探测和选路，候选恒为 `H = P ++ [e]`。
2. 推荐方案 A（候选 outbound 进生产 Engine，沿用现有 auto 模式），配合 `N_opt×K` 与 outbound 数上限；超过预算再演进 shadow 方案 B。
3. “以节点当前质量为准”落成硬约束：节点健康 `target_health/HealthIndex` 只由节点探测与被动拨号更新，路径探测绝不回写；节点/出口选择只看节点健康与 `Filter`，路径分数只在**同一 exit** 的候选间比较。
4. 出口不漂移：domain 校验 `hops[last] == exit_node_key`、前缀不含 exit；BuildSpec 与 runtime 双检；exit down 直接不可用，不换 exit、不退回整路径 auto。v1 只允许显式 chain 使用，random/sticky/specify 选节点不自动替换。

## 1. 形式化模型

### 1.1 定义与不变量

节点集合 `V`，固定出口 `e ∈ V`（`exit_node_key`）。前缀 `P=(p0,…,pk-1)`，`0≤k≤3`，节点互不重复且 `e∉P`；完整路径 `H=P++[e]`，`1≤|H|≤MaxChainHops=4`（`domain/chain.go`）。候选集 `C_e`，`|C_e|≤K`。不变量：H 无重复、末跳恒为 e、不含其他出口、P 为空表示直连 exit、path_key 稳定且带命名空间。现有 `autoChainPathKey` 只哈希 hop 序列，且 `CatalogService.pushAutoChainRuntimeState` 把 `PathHealthIndex` 以 path_key 扁平合并，多链同路径会共用健康（`internal/app/auto_chain.go`、`catalog.go`）；prefix 链建议 `path_key = SHA256(chainID||exitNodeKey||hops)`，或 runtime 索引改为 `(chainID,pathKey)`。

### 1.2 候选生成

参照 `buildAutoChainCandidates`（`internal/app/auto_chain.go`）改造：

- 池：`autoChainNodeValid` 且匹配 chain `Filter`、排除 `e`；按节点健康先验（`autoChainNodePrior`，未知/down 为 `1e9`）排序，平局按 node_key，截前 16。
- 枚举：前缀长度 `0..max_hops-1`（总跳数仍 1..4），beam 宽度 `max(2K,8)`，扩展排除已用节点与 `e`，每增一跳加 50ms 先验（仅排序），各层合并取前 K；允许空前缀（直连基线）。
- 探索位：保留 1 槽给“按先验不在 top K 的轮转前缀”，按刷新序号确定性轮转，避免先验永久饿死实测更优前缀。
- 当前路径固定：刷新时若当前前缀仍合法，强制保留其槽位，不因先验变化消失。
- 槽位稳定：现有 `sameAutoChainCandidates` 比较 `(slot,path_key,hops)`，而 slot 由先验排名重排，先验一变就触发 EngineHash 变化和重建。prefix 必须按 path_key 保留既有 slot，新路径取最小空槽；刷新后仅比较 path_key 集合判断是否重建。
- 刷新时机：现有 `probeAutoChains` 每轮探测前都 `replaceAutoChainCandidates`；prefix 应解耦为只在链创建/更新、节点目录变化及慢周期（建议 ≥10×探测间隔、下限 600s）刷新，探测轮不重生成候选。
- K 沿用 `candidate_limit` 2..32，建议 prefix 默认 4–8，并按 §3 预算收敛。

### 1.3 估算与实测

节点先验只用于排序，不是选路结论。端到端探测走候选终端 tag 的 `ProbeTargetChainCandidate → DialTag`（`internal/adapters/probe/dialers.go`），测完整 H 的 HTTP(S) TTFB。直连候选 `P=[]` 就是 e 本身：若 `probe_url` 与全局节点探测 URL 相同，可复用节点健康作为其样本，少一次探测；URL 不同则必须独立探测，否则不可比。

**归因分离**：固定 e 时所有候选共享 exit，总延迟差即前缀差；exit 自身变慢时所有候选同向变化，候选间差值与滞回比较不受影响，因此选路无需“路径延迟减节点基线”的归一化（减法放大噪声），该差值只用于诊断展示。节点慢/超时必须在节点健康上体现（§1.5）。

探测错误分级：`DialTag` 返回 `outbound not available`（tag 未建好/引擎重建中）、`ErrClosed`、policy 未加载属于基础设施错误，**不得记为路径失败**；只有拨号/请求超时、非 200/204 才是路径样本。现有 `probeAutoChainLocked` 把 errs 一律转失败，prefix 要拆分。

### 1.4 评分、选路与保护

复用 `ChainCandidateHealth`（EWMA α=0.3、最近 20 条样本、最近成功 ≥5 时 nearest-rank p95，否则 EWMA/latency_ms，见 `domain/auto_chain.go`、`applyChainCandidateProbe`）。评分：

```
base    = p95(成功≥5) | ewma | latency_ms
penalty = 1000*failureRate + 250*consecutive + 500*stale + wj*jitter + wl*prefixLoad
score   = base + penalty（未测 +1e9）
```

现有代码算了 `JitterMS` 但未入分；建议 wj=0.5，wl 默认 0 或很小。节点门禁先于评分：候选合法需 exit 存在/启用/outbound 已建/节点健康 `Usable`；每个前缀节点同样存在/启用/健康可用/tag 已建；候选自身非 down。节点选择与 `Filter`（`domain.SelectCandidates`）完全不读路径分；禁止跨 exit 比较路径分。

保护：**滞回**沿用 `auto_chain_tolerance_ms`（默认 50，0..5000）或新 `prefix_tolerance_ms`；**最小驻留/冷却**：当前可用时未满 `min_dwell_s` 不切，切换后 `switch_cooldown_s` 内除非当前不可用不再切——需把 runtime `autoSel` 从 `map[key]pathKey` 扩为 `{pathKey,since}`；**suspect**：一轮失败率 > `ProbeRoundSuspectRatio`（默认 0.8）且样本 ≥5 时整轮不应用（复用 `domain.ProbeRoundSuspect`）；节点 sweep 已有该保护（`ProbeService.Sweep`），自动链候选探测目前没有，prefix 至少按链判定，建议给 auto 补齐；**stale**：`checked_at` 超 `stale_after`（建议 3×探测间隔）标 stale 加罚，不写节点、不切到未测候选；**负载**：runtime `Manager.loads` 目前只对 `decision.Node`（链末跳）计数（`manager.go`），前缀节点不计数，要做前缀负载需 `RouteDecision` 暴露 hops 或按路径计负载，建议 v1 作为小权重/平局项默认关闭。

### 1.5 节点健康 vs 路径健康

节点健康：`ProbeTargetNode → DialNode` 经 `n:<key>` 测单节点，`domain.ApplyProbe/ApplyDialFailure` 写 `target_health`，是节点可用性与质量的唯一权威。路径健康：`chain_candidate_health`，只服务同一 exit 下的前缀比较，不改 EngineHash、不重建（`PathHealthSetter`）。

“以节点当前质量为准”= ①入口随机/sticky/specify/链选节点只看节点健康；②exit 可用性由节点健康门禁，节点 down 时即使最近路径探测成功也不路由；③路径探测失败不回写节点健康，节点慢/超时不被前缀选路洗白或背锅；④exit 自身变差时前缀候选不因共模延迟乱切，入口按节点质量决定是否继续用该节点。

exit down：prefix 链返回节点不可用类错误（现有码只有 `target_unavailable`/`chain_unavailable`，建议明确 code，产品定）；跳过该 exit 的前缀探测轮，不把失败记到前缀；不换 exit、不退回其他链/节点；恢复由节点探测成功触发。节点被禁用/删除则 prefix 链失效，不自动重绑。

### 1.6 切换触发与事件

触发：探测应用后分数变化超过滞回；当前前缀因节点 down/禁用/tag 缺失不可用；手动探测；候选刷新（当前固定保留，不因刷新切）。运行时在下一次 `Decide/Dial` 拉快照时生效（同现有 auto），事件在应用层计算。注意现有缺陷：`probeAutoChainLocked` 计算 old/new selection 传 `currentPathKey=""`，滞回只对 runtime 生效，事件可能与各 entry 实际切换不一致；prefix 应基于与 runtime 一致的（含 current 与驻留时间的）状态发事件。

## 2. 引擎 / 运行时架构对比

| 维度 | A：候选进生产 Engine（现状 auto） | B：候选进 shadow/ephemeral 探测引擎 |
| --- | --- | --- |
| 生产规模 | `N+ΣK*h` 个 outbound，hash 大 | 只建当前选中路径，规模小 |
| 探测 | 生产引擎 `DialTag`，与真实环境一致 | shadow 拨号，需复制节点/DNS 并保证同构 |
| 变化成本 | 候选集合变→重建；健康变不重建 | 刷新不动生产；**切换**改生产 hash→重建+drain |
| 切换热路径 | 只改选择状态，无重建 | 重建（防抖 300ms+build+旧代 drain 30s），期间可能不可用 |
| 生命周期 | 单 Engine，复用现有 drain/重试/事件 | 第二个 Box 生命周期与隔离；`include.Context` 全局锁会争用 |
| 测试 | 复用现有 e2e | 需双引擎一致性、shadow 失败隔离等测试 |

**推荐 A**：复用 `BuildSpec`、`ac:`/新 tag、候选/健康表、`DialTag` 探测、`PathHealthSetter`、选择键等，改动面小；健康更新零重建、切换无重建。前提是限定 `E×K` 并修好槽位稳定与刷新频率。若未来覆盖大量出口、outbound 超预算或构建时间明显上升，再切 B（届时生产只建选中路径，切换的构建延迟需产品接受）。

使用方式：**v1 仅显式**——新增 chain mode（产品命名，如 `node_prefix`）+ `exit_node_key`，通过现有 `entry.mode=chain` 或 `specify` 账号的 chain target 选用；random/sticky/specify 的 node target 仍走 `n:<key>`，不自动替换。理由：保持既有选节点语义、不隐藏路径变化、避免状态爆炸，出口保证更简单。后续若做透明优化，需显式开关；优化不可用时退回直连（同 exit）或报错由产品定，绝不回退到别的 exit。

与 fixed/auto 不冲突：`BuildSpec`、`resolveChainTarget`、候选生成、探测按 mode 分支；fixed 的 `c:` tag、auto 整路径候选保持原样。prefix 候选可复用 `AutoChainTag/AutoChainTerminalTag`（tag 以 chainID 隔离，一条链只有一种 mode），或用独立前缀 `nc:` 便于日志区分，由实现评审定。

## 3. 规模与预算

- 设节点数 N、优化链数 E、每链候选 K、平均跳数 h：额外 outbound≈`ΣK*h`，候选生成受池上限 16 与 beam 约束，避免按 N 做 `N^4` 枚举。`K` 硬顶 16（API 允许 32，prefix 收敛），全局 `ΣK*h ≤ 512`；超限先减探索位/降 K，仍超则拒绝新建。
- 探测并发：全局复用 `settings.ProbeConcurrency`（默认 16），再叠加 per-exit 并发 1、per-node 限流 2；总轮探测数上限 `E*K`，按 interval 切分错峰，避免同一出口一轮吃 K 个请求。间隔复用 `auto_chain_probe_interval_s` 或新增 `prefix_probe_interval_s`；sweep 的 auto 阶段与独立 job 互斥规则（`probeAutoChainsOnSweep`）同样适用于 prefix，防双探测。
- 保护节点：exit 健康 down 时跳过探测；直连候选尽量复用节点基线样本；单轮失败退避；超时用现有 `ProbeOptions`（0→8000ms）；加抖动并避开节点 sweep 时段；共享前缀节点用 per-node 令牌桶限流。
- 刷新低频（§1.2），只刷新启用且被引用的 prefix 链（未被引用但 UI 要看候选的，可只刷新不探测）；候选旧路径健康按 path_key 保留，但已删除路径的健康行目前只在链删除时级联清理（`chain_candidates.go`），建议按 `updated_at` 清理孤儿行。样本窗口固定 20（`ChainCandidateSampleWindow`）。
- 新设置命名待产品确认：`prefix_tolerance_ms`（或复用 `auto_chain_tolerance_ms`）、`prefix_probe_interval_s`、`prefix_min_dwell_s`、`prefix_switch_cooldown_s`、`prefix_explore_slots`、`prefix_stale_after_s`；默认保守（驻留 120s、冷却 60s、探索 1）。

## 4. 故障与一致性

| 场景 | 行为 |
| --- | --- |
| exit down | 节点健康门禁→不可用错误；跳过该 exit 前缀探测；不换出口；只发节点健康类事件 |
| 中转 down | 排除含它的候选；当前候选失效即切最佳合法前缀（不换 exit）；全不可用→`chain_unavailable` |
| 全前缀失败（exit 健康） | 轮级 suspect 先拦本地抖动；持续失败则链健康 down、返回错误，候选保留可恢复 |
| 探测轮 suspect | 丢弃该轮该链全部结果（不更新失败计数/不切换），记诊断日志 |
| stale | 超期标 stale 加罚；不写节点；不切未测候选；恢复探测后清零 |
| 引擎重建中 | `DialTag` 无 tag/未就绪按基础设施错误跳过样本，防抖单飞完成后再探 |
| 配置变更/删节点/删链 | 节点删除/禁用/来源更新致 node_key 变化：刷新候选，exit 缺失即链失效，不自动重绑；链删除级联清健康；按 chain revision 与 per-chain 刷新锁串行 |
| 并发 PATCH | `ChainService.Update` 与探测/刷新目前未共用 `ProbeService.autoMu`，需 per-chain 单飞/锁；写健康前确认链与候选仍存在 |
| 多 entry/account | 建议前缀选择按链（exit）共享；节点选择仍按 entry/账号。现有 `autoSel` 在 entry/chain 删除时不清理，需补清理。若产品要 per-entry 独立，沿用 `e:<entry>:<chain>`/`s:<entry>:<user>:<chain>` 并接受状态与清理成本 |

事件与审计：推荐**扩展** `chain.auto_switched`（`domain/operation.go` 已有）为路径变化统一事件，在现有 `chain_id/old_hops/new_hops/old_state/new_state/old_path_key/new_path_key/old_slot/new_slot` 上追加 `scope:"prefix"`（旧事件可补 `whole_path`）、`exit_node_key`、`old_prefix/new_prefix`、`reason`（`faster|current_unavailable|manual|recovered`）、`old_score_ms/new_score_ms`、`tolerance_ms`、`min_dwell_s`；旧字段不变以兼容前端/SSE。若产品偏好独立语义，备选新事件 `chain.prefix_switched`，需前端/文档同步。仅真实选中变化或可用性变化时发，禁止每轮探测发；事件不放密码/token。

出口漂移防线集中：domain 校验 exit 与 hops；`ReplaceChainCandidates` 校验每个候选末跳等于链 exit；`BuildSpec` 只生成末跳为 exit 的候选；`resolve*` 再校验且只返回该链 tag；node 选择不读 prefix 链；优化链不可用不产生任何其他出口回退。

## 5. 与现有 auto/fixed 共存

推荐在 `chains` 上新增 mode 值（如 `node_prefix`）与 `exit_node_key`；复用 `filter/min_hops/max_hops/candidate_limit/probe_url`、`chain_candidates`、`chain_candidate_health`、`ProbeService`、`GET /chains/{id}/candidates`、`entry.mode=chain`。`min/max_hops` 语义为含 exit 的总跳数（1..4，1=直连），或产品另设 `min/max_prefix_hops`，算法内部换算一致。迁移新增 `0004` 加列 + `ensureColumns` 幂等补齐；mode 是字符串列，无需枚举迁移；默认仍 `fixed`，旧数据零改变。

备选独立实体（如 `node_optimizers`，`node_key` 唯一）：适合“每节点至多一个优化器、random/sticky 自动绑定”，但 store/API/探测/事件/runtime 整套接线，侵入大，v1 不建议；产品确认要透明优化再评估。

语义：prefix 链 `hops` 返回当前选中的完整路径（前缀+exit），`exit_node_key` 恒不变；`fixed` 显式 hops 与 `auto` 整路径逻辑不变，回归测试须全绿。“专门端口放最快代理”：现有 `mode=auto` 链 + `entry.mode=chain` 已满足，无需改动；prefix 链就是另一个端口放固定出口的最优前缀，两者用 mode 区分，无需新 entry 模式。

## 6. 测试策略

- domain 表驱动：固定 exit 候选生成（长度 0..3、无重复、不含 exit、末跳=exit、确定性、beam/cap、探索位、当前固定、slot 稳定）；评分（p95/EWMA/失败/连续失败/jitter/load/stale、未测、节点门禁、不可跨 exit）；滞回/驻留/冷却；suspect 轮；节点 down 无候选；fake clock。对齐 `domain/auto_chain_test.go`。
- app（fake clock/prober/store）：定时与刷新解耦、刷新锁/单飞、探测错误分级、exit down 跳过、事件 payload 与仅真实切换发事件、并发修改、刷新不改健康；复用 `app/auto_chain_test.go` 的 fake 体系。
- store：迁移幂等/旧库补列、`ReplaceChainCandidates` 保健康与 slot 交换、旧路径健康清理、并发读写、级联删除；对齐 `auto_chain_store_test.go`。
- runtime + 真实 sing-box e2e：延续 `tests/e2e` 的 `fakeSOCKSServer` + 真实 `singbox` 装配，构造 A(入口)/B(中转)/E(exit) 与第二出口 E2；验证前缀 tag 实际路由、切换后出口仍为 E、节点健康更新不换出口且链不可用时不拨 E2、候选健康更新不重建/集合变化才重建、`DialTag` 探测；参考 `TestAutoChainVerticalSlice` 新增 `TestNodePrefixVerticalSlice`。
- httpapi 契约 + 前端：OpenAPI 新字段/候选 schema/事件字段/412；前端 chains 页与候选抽屉加 prefix 模式与事件渲染；`apps/console/e2e/chains.spec.ts` 补用例。
- CI 门禁：`make check` 与 `make e2e`、`go test -race`；确定性（domain/app 禁 `time.Now`，注入时钟；平局按 key；注入 rand）；性能回归（候选生成 N=200、`BuildSpec/EngineHash` 在 E×K 上限下耗时、探测限流）；旧 fixed/auto 测试全保留。
- 分阶段：① domain 不变量/评分/驻留 + store 迁移（默认关闭，零行为变化）；② app 候选、探测、刷新、事件与 fake 测试；③ runtime `BuildSpec/resolve`、OpenAPI、前端；④ e2e + 预算/限流 + 压测；⑤ 视规模决定是否做方案 B。
- 验收标准：出口绝不因前缀切换改变，exit down 不回落他节点；路径健康不写节点健康；节点选择不受前缀分影响；健康更新不改 EngineHash、切换不重建（方案 A）；轮 suspect 不误杀；prefix 链默认 opt-in，fixed/auto 回归不变；预算内可观测、无事件风暴。
- 待产品子代理确认：mode/字段/设置命名；prefix 独立实体还是 chain mode；`min/max_hops` 是总跳数还是前缀跳数；random/sticky/specify 是否自动走优化（不可用时直连/报错）；每链共享还是每 entry 状态；exit down 错误码/文案与链健康语义；是否每节点唯一优化器；探测间隔/驻留/冷却/探索位默认值。

（本草案只覆盖算法、运行时与测试架构；API/UX 细节由产品子代理定稿。）

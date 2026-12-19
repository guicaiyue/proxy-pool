# 互审：节点链路优化算法草案（算法侧 × 产品侧）

依据：`node-chain-algorithm-draft.md`（算法）与 `node-chain-product-draft.md`（产品）。

## 总评

算法在“固定出口、节点质量为准、不静默换出口”上可信：prefix 恒为 `P++[exit]`、domain/BuildSpec/runtime 三重校验、节点健康独占、exit down 跳过探测且不换出口/不回落 auto、路径健康不回写节点、出口选择不读路径分，均满足用户要求。主要问题在命名、选择共享、事件、预算与成本控制，以及若干产品状态和引用保护缺口。

## 必须解决的分歧（具体修改建议）

1. **命名/字段**：算法 `node_prefix`+`exit_node_key`，产品 `node`+`landing_node`。统一为 `mode=node`、`landing_node`（贴合用户“落地节点”；UI 称落地，文档可注出口），`hops` 均为选中完整路径；`min/max_hops` 明确为**含落地总跳数，1=直连**（产品§3）。
2. **选择状态**：算法建议按链共享，产品草案为 per-entry/account 隔离。Node 链只有一条 `probe_url`、出口固定，建议**按链（chainID）共享**当前前缀；文档明确“不同于 auto 的 entry/account 隔离”，并补 `autoSel` 删除清理。
3. **事件**：产品要新 `chain.node_switched`，算法想扩 `chain.auto_switched`+`scope`。建议**新事件**、保持 auto 事件/字段不变，避免消费者按 auto 过滤误读；payload 采用算法的 `landing_node`、`old_prefix/new_prefix`、`reason` 等；仅真实切换发，并修复现有事件与 runtime current 不一致缺陷。
4. **候选/预算**：产品写 `candidate_limit` 2..32，算法硬顶 16 且全局 `ΣK*h≤512`。v1 收紧为 **2..16**；超全局预算创建/更新明确拒绝（不可静默截断），UI 显示有效上限与预算；探索位（1 槽）必须标“探索（待实测）”，不得冒充最优。
5. **刷新/探测范围**：算法解耦刷新（≥600s）、只处理启用且被引用链；产品原假定配置后即可看候选健康。建议 v1 **只构建/探测 enabled 且被引用的 node 链**，未被引用时显示“未被引用，暂无实测”（不自动探测）；创建/更新即刷新候选，另加手动“刷新候选”；节点目录变更去抖刷新，并展示“候选刷新于…”。
6. **设置降级**：算法列 6 个新设置（tolerance/probe interval/min dwell/cooldown/explore/stale）。v1 只复用 `auto_chain_tolerance_ms`、`auto_chain_probe_interval_s`（UI 组改名）；min dwell/cooldown/stale 用固定默认（120s/60s/3×interval），探索位固定 1；jitter/load 权重默认 0、不进 v1。
7. **落地不可变与节点保护**：算法只覆盖禁用/删除后失效，遗漏 PATCH 改 `landing_node` 等于改出口。产品要求**创建后不可修改**（换落地新建链；被引用时至少 409，建议一律禁改）；`store/sources.go:772-805` 必须把 `landing_node` 纳入引用保护，否则源刷新会删落地节点。
8. **错误码/文案**：不新增 code。落地节点禁用/缺失→`target_unavailable`；无可用中转/全前缀失败→`chain_unavailable`。UI 分别显示“落地节点不可用，不会切换出口”与“无可用中转前缀，请放宽过滤或设 `min_hops=1`”。
9. **min_hops 与直连**：显式 node 链遵守 `min_hops`，不隐式回退直连；仅 `min_hops<=1` 含 `[landing]` 候选，否则无中转即 `chain_unavailable`。未来透明优化回退同出口直连须另开关（v1 不做）。
10. **诚实来源**：直连候选复用节点基线样本时，候选健康 `source` 标“节点探测”，UI 注明来源/时间；基础设施错误（tag 未就绪/重建中）显示“探测跳过”而非路径失败；`path_key` 用算法命名空间（chainID+exit）防跨链串健康，对前端视为不透明。

## 应降级/不进 v1

- 方案 B（shadow 探测引擎）留作规模超预算后的演进；v1 不做。
- 前缀负载评分、jitter 评分、精细节点令牌桶/错峰、动态探索轮转、per-entry 选择隔离：简化或默认关闭。
- 每节点唯一优化器（独立实体选项 B）、多链同 exit 合并、random/sticky/specify 透明自动优化：不进 v1（仅显式 chain 使用）。
- 多链同 exit 仅 UI 提示重复配置，不做聚合健康/共享候选。

## 遗漏/需补的产品验收

- 前端/API 契约用例：`landing_node` 不可改、禁用/非法落地创建报错、节点页聚合（建议 `GET /chains?landing_node=`）、未被引用状态、预算拒绝、探索位/复用样本标注、事件 reason 文案、`/chains` 三 Tab 与移动端/无障碍 e2e。
- 产品状态需补“探测跳过（引擎重建中）/候选刷新中/预算超限”三态，以及节点页“优化未启用”提示。

## 结论

算法可作运行时基线；第 1–10 条定稿后进入开发。核心验收保持：任何故障/并发/重启/预算拒绝下 `landing_node` 不变，节点选择只看节点健康，前缀切换不触发重建，事件只记录真实前缀变化。

# 交叉评审：产品方案（算法/运行时/测试视角）

结论：`mode=node` + `landing_node`、复用 chain entry/候选表/`ac:` tag 可行，无架构阻断；但低估刷新、重建、探测与一致性成本。

## P0

1. `landing_node` 建议改名 `landing_node_key`（现有 API 统一用 node_key）；`mode=node` 需 enum/OpenAPI/前端/文档同步。
2. “健康不重建”不等于“候选集合变化才重建”：`buildAutoChainCandidates` 按先验排序分配 slot，`sameAutoChainCandidates` 比较 slot，先验重排同集合也会改 EngineHash 并重建。须按 path_key 稳定 slot、按 path_key 集合判变更，并停止 `probeAutoChains` 每轮 `replaceAutoChainCandidates`。
3. 规模：产品未限制链数 E，仅有 32/16/beam 不够。outbound≈`ΣK*h`，需全局 `ΣK*h≤512`、每链 K≤16、per-exit 并发 1、per-node 限流；建议默认每节点至多一条启用链，重复仅告警并计入预算。
4. 事件/状态：`probeAutoChainLocked` 计算 old/new 传 `currentPathKey=""`，事件不体现滞回；按 entry 独立选择时，单链 `chain.node_switched` 无法代表各端口。应定义“链级最佳路径变化”或复用 `chain.auto_switched` 加 scope，字段含 chain_id/landing_node_key/old_prefix/new_prefix/path_key/slot/reason。
5. 落地 down：错误码不能二选一。先判节点健康再选路，返回单一确定码（或 `chain_unavailable`+detail）；暂停该链前缀探测，不写节点/候选；补 `ProbeRoundSuspect`；tag 未建/引擎重建中按基础设施错误跳过，不记路径失败。

## P1

6. 调度：`auto_chain_probe_interval_s=0` 会把所有 node 链并入 node sweep，成本随 E×K 增长；需独立间隔/探测预算、错峰与去重；直连候选在 probe_url 相同可复用节点健康基线。
7. 保护：仅 tolerance 不够，补最小驻留/切换冷却（`autoSel` 目前只存 pathKey、无时间），并清理 entry/chain 删除后的状态；未测候选可只按先验排序，直连是显式候选而非失败回退。建议抽出共享选择函数，补落地门禁、驻留和错误处理，别直接套 `PickAutoChainCandidate`。
8. 数据：`landing_node_key` 必须纳入 `sources.go` 硬引用保护（node 链 hops 可能为空/只是选中视图）；落地删除、禁用或 node_key 变化时链失效，不自动重绑；改落地需重建候选并清理旧 path 健康（现 store 保留到删链）。`path_key` 为 hop 哈希且 `PathHealthIndex` 扁平合并，会跨链串号；建议带 chainID 或 runtime 改 `(chainID,pathKey)`，同时兼容 auto 旧数据。
9. UI/文案：Tab、节点页区块、entry/port 复用、空态方向与 runtime 相符，无需新 entry 模式；“出口固定”应表述为“落地节点固定”，节点自身出口 IP 仍可能变化，画像看探测时间；落地不可用、无中转、全前缀失败要分别给空态与动作。
10. 测试/验收：补稳定 slot、轮级 suspect、基础设施错误不记失败、落地 down 不拨其他出口、并发 PATCH/候选刷新、landing key 变化、状态清理、事件口径；e2e 用 A(入口)/B(中转)/E(落地)+E2 验证切换前缀后仍走 E；保留 fixed/auto 全回归；测迁移幂等与旧健康保留。

待答问题：候选生成排除 landing、总跳数含落地、允许空 P；节点健康门禁/归因，路径不回写；选路抽共享函数；预构建需计入预算；设置至少新增探测间隔/预算；`landing_node_key` 用新列且不可变；错误码与事件一次定稿。

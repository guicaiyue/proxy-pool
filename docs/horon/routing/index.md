# 选路与节点

- 端口策略选路、账号哈希与指定节点、自动换绑 gate → routing-and-failover.md
- 落地与路径模型（每落地 1 条 active 路径）、全量纳管、周期调度、异常换链与阶梯恢复、正式中继发布上限 2048 → node-access.md
- 稳定中继池（按节点 `latency_ms` 排序）、双中继链 `[R1,X,L]`、超阈值前 3 池链比选（只写最快 1 条）与使用量 → node-access-candidates.md
- 样本不过期、当前路径周期复测、手动复测当前路径、直连巡检复用 → node-access-probes.md

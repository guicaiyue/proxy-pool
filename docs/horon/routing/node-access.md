---
paths:
  - backend/internal/app/node_access.go
  - backend/internal/app/node_chain_probe.go
  - backend/internal/app/node_chain_budget.go
  - backend/internal/domain/node_chain_schedule.go
---

## 概要

- 链路只有一种：系统按落地节点维护的 managed node 链（`mode=node`、`managed=1`、固定落地、`filter={}`、`min_hops=1`、`max_hops=2`、`candidate_limit=4`，同落地唯一）。库内名 `__node_access__:<L>`，显示 `node-access:<L>`；用户不可建不可管，没有 `/chains*` 接口（`docs/data.md:175`）。
- 需求三档：账号 node target；runtime `LandingDemand`（≤128、TTL 15min）；冷启动无候选的有界探索登记（每次决策最多 1 个）（`docs/data.md:174`）。
- `NodeAccessService.Reconcile` 由 scheduler job `node_access.reconcile` 每 10s 节流单飞驱动，创建走 `CreateChainWithCandidates` 单事务。
- 落地数上限 = `NodeChainOutboundBudget/(candidate_limit×max_hops)` = 4096/8 = 512（`node_chain_budget.go:15`）；预算按最坏规模预留，检查与提交在同一串行门禁内（`node_chain_budget.go:9-24`）。
- 调度 T1 60s/T2 300s/T3 900s，落地 T3 的 managed 链按 T2；到期规则 `NodeChainProbeDue`（`node_chain_schedule.go:175-189`）：进入 `lastProbeStart` 之后的下一周期且间隔 ≥ interval/2 即到期，不要求 tick 命中槽位。
- 样本有效期按调度层推导（T1 180s、T2 900s、managed T3 按 T2）；过期、显式 stale、失败后的旧 EWMA 都不算证据。

## 踩坑

- 上限曾固定 64，221 条落地被 `cap_exceeded` 截断；`3053311` 改成按出站预算推导（512）。
- 用「tick 命中槽位」判到期会白等一个周期且漏拍不补（`3053311`）。
- 复用缓存失效要保留调度起点 `lastProbeStart`（空闲 >1h 才丢），否则回退到持久化链健康时间会把链误判为立刻到期（`docs/architecture.md:137-140`）。
- 删除前复核：未知路由/质量不可用/证据对不齐时取消本次删除（`docs/architecture.md:152`）。
- 直连候选失败只记 direct 路径健康，不阻断中转探测；冷启动无候选时首次连接仍拒绝（`docs/architecture.md:258-260`）。

## 关键变更

- `3053311`：上限 64→512 并修正到期判定；`d9719ea`/`73a6795`：节点自动访问调度重构与自动换绑。

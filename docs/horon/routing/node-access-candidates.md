---
paths:
  - backend/internal/app/node_access_relays.go
  - backend/internal/app/node_access_paths.go
  - backend/internal/domain/node_access_path.go
  - backend/internal/runtime/spec.go
  - backend/internal/runtime/path_identity.go
  - backend/internal/runtime/policy_index.go
  - backend/internal/app/node_access_probe.go
  - backend/internal/app/catalog.go
---

## 概要

- 候选路径生成（`nodeAccessPathsFromRelays`，`app/node_access_relays.go:46-74`）：输入 `(landing, relays)` 输出路径列表，直连 `[L]` 恒第一条；中转遍历时跳过 `landing` 自身与空 key，到 `domain.NodeAccessCandidateLimit=4` 条（1 直连 + 最多 3 中转）即停。`Tag` 与 `RelayNodeKey` 只由 `Hops` 推导（直连 `relay=""`、`tag="n:<L>"`；中转 `relay=hops[0]`、`tag="p:<R>/<L>"`），`Active` 恒 true。候选数量仍受域常量与落地预算约束，没有任何运行期链/路径 filter、跳数或候选数配置。探测轮绝不重生成路径（`probeNodeAccessLandingLocked` 只读 `ListNodeAccessPaths`，`app/node_access_probe.go:660-703`）。
- 全局中转集现算、不建表：`rankNodeChainRelays(configs, health)`（`app/node_access_relays.go:14-40`）只看节点配置有效 `nodeChainNodeValid`（仅 protocol/server/port 合法，不查 `Disabled`，`app/node_access_candidates.go:20-38`）并按先验 `nodeChainNodePrior` 升序（无健康记录、`down` 或延迟缺失/负值记 `1e9`，其余取 `LatencyMS`，`:64-73`），同分按节点 key 字典序，截断到池上限 `nodeChainNodePoolSize=16`（`:15`）；`rankNodeChainRelays` 不排除落地，各落地消费时自行跳过自身。
- 三个刷新入口都在循环外只排一次 `rankNodeChainRelays` 并调 `replaceNodeAccessPathsWithSnapshot`（`app/node_access_paths.go:10-23`）复用同一 `relays`：
  1. `Reconcile`：落地创建 `CreateNodeAccessLandingWithPaths` 带初始路径；已存在落地由 `ensureManagedPaths`（`app/node_access.go:580-600`）在落地行无路径或 `now - paths_updated_at >= slow`（或 `paths_updated_at` 为 nil）时刷新，循环外只排一次 relays。
  2. 慢刷新 `refreshExpiredNodeAccessPaths`（`app/node_access_probe.go:402-456`）：遍历同调度层落地，跳过空 key、非该调度 tier（`nodeChainSchedulingTier`）、未被引用/不可探测、未过期（`nodeAccessPathsExpired`：nil 或超 `slow`）与当前 `inFlight` 的落地；循环外只排一次 relays，逐落地持 `lockNodeAccessLanding`、锁内重读 `GetNodeAccessLanding` 复核未过期后替换；有变化只调一次 `Catalog.Refresh`，慢刷新失败不影响该轮探测继续派发。
  3. catalog `Refresh` → `refreshNodeAccessPathsForCatalog`（`app/catalog.go:1040-1078`）：持 `nodeRefreshMu`（非 per-landing 锁），按节点目录指纹 `nodeCatalogFingerprint` 跳过未变化轮次（指纹不含健康），失败落地不记指纹下轮重试。
- `paths_updated_at` 只在成功刷新后推进，且推进是落库时间不是整批完成时间：每个落地各自在自己的 `ReplaceNodeAccessPaths` 事务内写入 `paths_updated_at`（A 写、B 慢后再写 C，时间随各自提交更新，`store/node_access_paths.go:166-209`）。只把路径集完全相同的行视为无变化（`changed` 按新旧 active tag 集合判定），活跃 tag 集合相同但仍刷新 `paths_updated_at`；失败返回 `false`+err、不推进时间。行被删时 `ReplaceNodeAccessPaths` 返回 `ErrNotFound`（或首查 `ErrNotFound`），不创建新落地。
- 写库语义（`replaceNodeAccessPathsTx`，`store/node_access_paths.go:166-250`）：单事务内先查落地与 `checkRevision`（不符返回 `*domain.PreconditionError`），对传入 active 路径 upsert（`ON CONFLICT DO UPDATE active=1` 等），旧 active 中本次未出现的 tag 批量软删为 `active=0`（保留 `node_access_path_health`）；路径校验要求 `ValidateNodeAccessPath`（`tag` 必须与 `PathTerminalTag(Hops)` 一致，1 跳直连或 2 跳 `[R,L]`，`domain/node_access_path.go:128-175`），`normalizeNodeAccessPaths` 强制 `Active=true` 并查重 tag（`store/node_access_paths.go:670-689`）。`revision` 校验但不自增。
- 出站 tag 与就绪：候选出站 tag 由路径内容决定（第 0 跳复用 `n:<h0>`，第 `i≥1` 跳 `p:<h0>/…/<hi>`、`detour` 指向前一跳 tag，`domain/node_access_path.go:199-225`），路径身份即 `Tag`，没有 `slot` 或 `path_key`。`BuildSpec` 遍历 `Policy.NodeAccessLandings` 的 active 且 `ValidateNodeAccessPath` 通过路径（落地按 key、路径按 tag 排序，`runtime/spec.go:106-136`），按 tag 去重、同 tag 规格冲突报 `engine_build_failed`；`CanonicalizeEngineSpec`/`EngineHash` 按 tag 排序出站（`domain/engine.go:89,101-115`），同一出站集合的排序方式变化不影响 `EngineHash`。
- 就绪只看「路径每一跳 tag 在当前引擎代存在」（`candidateReadyWithTags`，`runtime/path_identity.go:31-54`）：`BuildSpec` 先产出节点 `n:` 再产出 active 路径 `p:`（直连无 `p:` 出站），因此旧代只有节点出站时直连路径 `[L]` 已就绪。`policyIndex` 在 `SetPolicy` 时为每个落地路径预计算各跳 `PathHopTag` 缓存（按 `cand.Tag` 存，`runtime/policy_index.go:15-19,43-57`），连接热路径用 `candidateHopTags`/`candidateTerminalTag` 命中缓存，索引与快照指针不一致（构建未完成或切换间隙）时回退现算（`:61-94`）。`nodeAccessEligibleCandidates` 也只收 `Active` 且 `Tag` 与 1/2 跳格式严格匹配的路径（`runtime/node_access_selection.go:214-242`）。

## 踩坑

- 直连 `tag` 是 `n:<L>` 不是 `p:...`：任何按 tag 前缀解析中转的逻辑必须特判 `n:`（或直接读 `RelayNodeKey`/`Direct`）。
- `ValidateNodeAccessPath` 强绑 tag 与 hops：搬迁或手工构造路径时若只填 hops 不算 tag，会在 store 写入时报 `ErrInvalid`（`domain/node_access_path.go:159-175`）。
- `refreshNodeAccessPathsForCatalog` 不持 `lockNodeAccessLanding`（只持 `nodeRefreshMu`），它靠落地行存在与 DB 层 `expectRevision` 保护，不要写成「所有刷新都持同一把落地锁」（`app/catalog.go:1055-1074`）。

## 关键变更

- 步骤 3d：候选从「链 + candidates(slot/path_key)」改为「落地行 + (landing, tag) 路径」；中转池排序与 16 上限、16 池消费跳自身规则、一轮一次 relays 排序与三刷新入口保留；删除 `path_key` 哈希、`nodev1` 命名空间与槽位分配/保留逻辑；路径移除改为 `active=0` 软删并保留健康，重加同 tag 复活健康。

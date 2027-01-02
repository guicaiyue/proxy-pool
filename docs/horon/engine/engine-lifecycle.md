---
paths:
  - backend/internal/adapters/singbox
  - backend/internal/runtime/handle.go
  - backend/internal/runtime/manager.go
  - backend/internal/runtime/spec.go
  - backend/internal/domain/node_access_path.go
  - backend/internal/entry/entry.go
---

## 概要

- sing-box 只做 outbound 嵌入（`singbox/builder.go`）：不配 inbounds/cache_file/clash_api/route 规则；节点 tag `n:<node_key>`；落地路径支持 1..3 跳（`NodeAccessMaxHops=3`，`domain/node_access_landing.go:15`）：`[L]`、`[R,L]`、`[R1,X,L]`，第 0 跳复用 `n:<h0>`；一跳中转终点 tag `p:<R>/<L>` 且 `detour` 指向 `n:<R>`；双中转生成两个专属出站 `p:<R1>/<X>`（`detour` 为 `n:<R1>`）与终点 `p:<R1>/<X>/<L>`（`detour` 为 `p:<R1>/<X>`）；直连 `[L]` 无专属 `p:` 出站（`domain.PathHopTag`/`PathTerminalTag`）。`include.Context` 全局并发竞争用 `includeMu` 串行；`Box.Close` 会关掉 `ConnectionManager` 跟踪的直拨连接，旧代 drain 超时回收空闲连接后关闭（`runtime/manager.go` drain 逻辑）。
- 确定性 `BuildSpec`（`runtime/spec.go`）：先遍历 `input.Nodes`（跳过 `Disabled`、`ValidateOutbound` 失败跳过坏节点）生成节点 `n:` 出站并校验 DNS，再遍历 `input.Policy.NodeAccessLandings`（落地按 `LandingNodeKey`、路径按 `Tag` 排序），只为 `cand.Active` 且 `domain.ValidateNodeAccessPath(landing, relay, tag, hops)`（`domain/node_access_path.go:110`，允许 1..3 跳、`len(hops)>1` 时要求 `relay=hops[0]` 且内容 tag 匹配）通过的路径生成第 `i>=1` 跳专属 `p:` 出站；同 tag 跨路径去重，同 tag 规格不一致报 `engine_build_failed`。运行时选路侧 `runtime/node_access_selection.go:nodeAccessEligibleCandidates` 同样按 `case 1/2/3` 校验 tag（`case 3` 校验 `p:<h0>/<h1>/<h2>`），缺了 3 跳分支会导致引擎有出站却选不中。`CanonicalizeEngineSpec` 按 tag 排序出站，`EngineHash` 与出站顺序无关。业务用量统计对双中转链把 `Hops[0]` 与 `Hops[1]` 都记为中转使用（`runtime/manager.go`）。正向单测 `TestBuildSpecTwoRelayChainEmitted`（`internal/runtime/spec_candidate_layout_test.go`）。
- 候选就绪与引擎 tag 匹配（`runtime/path_identity.go:31-54`）：`outboundView.candidateReadyWithTags` 检查每一跳 `domain.PathHopTag`（第 0 跳 `n:`、后续 `p:`）在**当前活动引擎代**存在；预计算 hop tag 来自 `policy_index`（`runtime/policy_index.go:15-19,43-80`）。新落地路径刚写入 DB、`EngineSpec` 尚未构建完时，其 `p:` tag 在旧代不存在就不就绪；直连路径 `[L]` 因 `n:<L>` 已存在而立刻就绪。

- `ValidateOutbound`（`singbox/builder.go:232-265`）单 outbound 建临时 Box（不 Start）解析校验：剥离 `domain_resolver` 避免缺 DNS 定义提前失败；带 `Detour` 时用 stub `direct` outbound 占位（校验完即关闭），跳过自引用 `detour`。
- `Build`（`builder.go:312` 起）与 `Manager.Apply`/`RequestReconcile`（`runtime/manager.go:617,647`）：新代构建失败保留旧代并返回错误/发 `engine.build_failed`；`RequestReconcile` 300ms 防抖合并（`DefaultDebounce`，`runtime/manager.go:28`）成功后原 spec 不被后续改动污染（`cloneEngineSpec`）。
- 连接与拨号：`Apply` 返回 `app.EngineStatus`（`Hash` 为 spec hash）；新代在 `Acquire` 时原子替换旧代引用，旧代进 drain 保留到连接自然结束或空闲超时。`DialTag` 只按 tag 直拨当前活动引擎出站（绕过路由决策与 `candidateReadyWithTags`），因此候选探测必须自己先判就绪并处理 `outbound not available`（`singbox/engine.go` 的 `DialContext` 与 `runtime/manager.go:1112`）。
- 监听层独立：`entry` 包在 `entry/entry.go:176` 实现 `Sync` 按 `listen_host/port/enabled` 等 diff 重启最小集合（内容不重启 listener），监听失败退避不拖垮其它条目，`DetailOf`（`:259`）提供 `port_in_use`/`listener_failed`；listener 改密码/过滤不重建 Box。
- 探测与路径：`poold` 在 `cmd/poold/main.go:276` 启动 `a.NodeAccess.RunRelayScans(ctx, newRelayProbeFactory(singbox.NewBuilder(), logger))` 作为周期扫描 worker（每轮先测当前最优路径、超阈值非池节点再比选池前 3 链），**不再绑定 `ProbeNodeAccessForTier` 做分层保活**（`scheduler.go` 只注册 `node_access.reconcile` 发现任务）。周期扫描与中继比选独立使用 `cmd/poold/relay_probe.go` 的临时 outbound-only 引擎，复用 `BuildSpec` 和 DNS，不修改正式代，批次完成或取消即关闭；手动 `MeasureNow`（`POST /nodes/{key}/access/measure`）则在正式引擎上用已发布路径的内容 `tag` 调 `DialTag` 复测。

## 踩坑

- `p:` tag 只在当前代存在才就绪；引擎重建窗口里 `candidateReadyWithTags` 会把新中转路径判未就绪并回退直连 `n:<L>`（前提直连本身可用），不要绕过它去 `DialTag` 旧代不存在的 tag。
- `CanonicalizeEngineSpec` 会拷贝并排序 `Outbounds`（按 tag），但 `Options` map 在浅拷贝语义下不可在调用后原地改；深拷贝由 runtime 快照层负责（`cloneEngineSpec`）。
- `ValidateOutbound` 通过不代表运行期可达：它只做单出站配置解析和 stub detour 校验，不拨号、不验证服务器真实证书/服务。

## 关键变更

- 步骤 3d：`BuildSpec` 从遍历 `Policy.Chains` 改为遍历 `Policy.NodeAccessLandings`（排序后取 active 且 `ValidateNodeAccessPath` 通过的路径），删除链 `Mode`/`Enabled`/`Managed` 过滤与 `path_key`/`slot` 出站身份概念。
- 双中转链与周期模型（历史记录，后续已被简化取代）：用户明确「串两个中转节点」，`NodeAccessMaxHops` 从 2 扩到 3（`[R1,X,L]`）；当时每落地预留 8 个出站槽、正式发布上限 512。**当前模型每落地只保留 1 条 active 路径、最多预留 2 个专用出站槽，`NodeAccessMaxLandings = 4096/(3-1) = 2048`**；中转链前缀仍取池成员当前路径 hops。sing-box 出站 detour 链与 drain 机制本身无需改动，但 `ValidateNodeAccessPath` 与 runtime 候选 tag 白名单必须同步放开 `case 3`。

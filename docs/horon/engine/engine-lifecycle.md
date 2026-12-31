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

- sing-box 只做 outbound 嵌入（`singbox/builder.go`）：不配 inbounds/cache_file/clash_api/route 规则；节点 tag `n:<node_key>`；落地路径 `[L]` 或 `[R, L]` 第 0 跳复用 `n:<L>`，2 跳中转 tag 为 `p:<R>/<L>`、`detour` 指向 `n:<R>`，直连 `[L]` 无专属 `p:` 出站（`domain/node_access_path.go:199-225`）。`include.Context` 全局并发竞争用 `includeMu` 串行（`includeMu` 定义与用途见 `singbox/builder.go:86-89`）；链（detour）验证没问题；`Box.Close` 会关掉 `ConnectionManager` 跟踪的直拨连接，旧代 drain 超时回收空闲连接后关闭（`runtime/manager.go` drain 逻辑）。
- 确定性 `BuildSpec`（`runtime/spec.go:34-144`）：先遍历 `input.Nodes`（跳过 `Disabled`、`ValidateOutbound` 失败跳过坏节点）生成节点 `n:` 出站并校验 DNS，再遍历 `input.Policy.NodeAccessLandings`（无 `Mode`/`Enabled`/`Managed` 过滤，落地按 `LandingNodeKey`、路径按 `Tag` 排序，`spec.go:106-116`），只为 `cand.Active` 且 `domain.ValidateNodeAccessPath(landing, relay, tag, hops)` 通过（1 跳 `[L]` 或 2 跳 `[R,L]`，`domain/node_access_path.go:159-175`）的路径生成第 `i>=1` 跳专属 `p:` 出站；同 tag 跨路径去重，同 tag 规格不一致报 `engine_build_failed`（`spec.go:109-135`）。最后经 `domain.CanonicalizeEngineSpec` 规范化（按 tag 排序出站，`domain/engine.go:89`）并填 `BuilderVersion`/`SingBoxVersion`；`EngineHash` 按规范化出站计算、与出站顺序无关（`domain/engine.go:101-115`）。
- 候选就绪与引擎 tag 匹配（`runtime/path_identity.go:31-54`）：`outboundView.candidateReadyWithTags` 检查每一跳 `domain.PathHopTag`（第 0 跳 `n:`、后续 `p:`）在**当前活动引擎代**存在；预计算 hop tag 来自 `policy_index`（`runtime/policy_index.go:15-19,43-80`）。新落地路径刚写入 DB、`EngineSpec` 尚未构建完时，其 `p:` tag 在旧代不存在就不就绪；直连路径 `[L]` 因 `n:<L>` 已存在而立刻就绪。

- `ValidateOutbound`（`singbox/builder.go:232-265`）单 outbound 建临时 Box（不 Start）解析校验：剥离 `domain_resolver` 避免缺 DNS 定义提前失败；带 `Detour` 时用 stub `direct` outbound 占位（校验完即关闭），跳过自引用 `detour`。
- `Build`（`builder.go:312` 起）与 `Manager.Apply`/`RequestReconcile`（`runtime/manager.go:617,647`）：新代构建失败保留旧代并返回错误/发 `engine.build_failed`；`RequestReconcile` 300ms 防抖合并（`DefaultDebounce`，`runtime/manager.go:28`）成功后原 spec 不被后续改动污染（`cloneEngineSpec`）。
- 连接与拨号：`Apply` 返回 `app.EngineStatus`（`Hash` 为 spec hash）；新代在 `Acquire` 时原子替换旧代引用，旧代进 drain 保留到连接自然结束或空闲超时。`DialTag` 只按 tag 直拨当前活动引擎出站（绕过路由决策与 `candidateReady`），因此候选探测必须自己先判就绪并处理 `outbound not available`（`singbox/engine.go` 的 `DialContext` 与 `runtime/manager.go:1112`）。
- 监听层独立：`entry` 包在 `entry/entry.go:176` 实现 `Sync` 按 `listen_host/port/enabled` 等 diff 重启最小集合（内容不重启 listener），监听失败退避不拖垮其它条目，`DetailOf`（`:259`）提供 `port_in_use`/`listener_failed`；listener 改密码/过滤不重建 Box。
- 探测与路径：`ProbeNodeChainsForTier`（job `node_chain_tier1|2|3`）只做分层到期落地探测与慢刷新（`app/node_access_probe.go:243-399`），路径集合不在探测轮生成；手动 `ProbeNodeAccessLanding`（`:460-477`）走 `ProbeTargetNodeAccessPath` 用内容 `tag` 调 `DialTag`（`probe/dialers.go:84-98`）。

## 踩坑

- `p:` tag 只在当前代存在才就绪；引擎重建窗口里 `candidateReady` 会把新中转路径判未就绪并回退直连 `n:<L>`（前提直连本身可用），不要绕过它去 `DialTag` 旧代不存在的 tag。
- `CanonicalizeEngineSpec` 会拷贝并排序 `Outbounds`（按 tag），但 `Options` map 在浅拷贝语义下不可在调用后原地改；深拷贝由 runtime 快照层负责（`cloneEngineSpec`）。
- `ValidateOutbound` 通过不代表运行期可达：它只做单出站配置解析和 stub detour 校验，不拨号、不验证服务器真实证书/服务。

## 关键变更

- 步骤 3d：`BuildSpec` 从遍历 `Policy.Chains` 改为遍历 `Policy.NodeAccessLandings`（排序后取 active 且 `ValidateNodeAccessPath` 通过的路径），路径候选可用性判断改用 `ValidateNodeAccessPath`（仅 1/2 跳且内容 tag 匹配）；删除链 `Mode`/`Enabled`/`Managed` 过滤与 `path_key`/`slot` 出站身份概念。sing-box 出站 tag 规则（`n:`/`p:`）与 drain 机制未变。

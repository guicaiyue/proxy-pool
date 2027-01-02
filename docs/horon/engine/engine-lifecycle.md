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

- 出站 tag/detour、`includeMu` 串行、drain 分代、`BuildSpec` 确定性与 `candidateReadyWithTags`/`nodeAccessEligibleCandidates` 的 `case 1..3` 校验见 `docs/engine.md` 1.2/1.3/1.4/2 节；本叶子只留那几节没写到的装配入口与踩坑。
- 重建触发：`Apply`/`RequestReconcile`（`runtime/manager.go:617,647`），防抖常量 `DefaultDebounce`（`:28`）；`BuildSpec` 只按 `LandingNodeKey`/`Tag` 排序后遍历 `Policy.NodeAccessLandings` 中 `Active` 且 `ValidateNodeAccessPath`（`domain/node_access_path.go:110`）通过者，同 tag 规格冲突报 `engine_build_failed`。
- 探测/复测入口：`RunRelayScans`（`cmd/poold/main.go:276`）是周期 worker，分层保活已无（`scheduler.go` 只注册 `node_access.reconcile`）；扫描比选用 `cmd/poold/relay_probe.go` 的临时 outbound-only 引擎（复用 `BuildSpec`+DNS，不动正式代）；手动 `MeasureNow` 在正式引擎上按已发布路径 tag 调 `DialTag`——`DialTag` 绕过选路与就绪校验，调用方须先自判就绪。
- listener 归 `entry`：`Sync`（`entry/entry.go:176`）只重启 diff 到的最小集合，改密码/过滤不重建 Box；`DetailOf`（`:259`）给 `port_in_use`/`listener_failed`。

## 踩坑

- `CanonicalizeEngineSpec` 只浅拷贝并按 tag 排 `Outbounds`；`Options` 不能原地改，深拷贝归 `cloneEngineSpec`。
- `ValidateOutbound`（`singbox/builder.go:232-265`）只做单出站解析校验（剥 `domain_resolver`、stub `detour`），不拨号，通过≠运行期可达。
- `p:` 候选只在当前活动代存在时就绪；重建窗口里新中转路径会被判未就绪并回退直连 `n:<L>`，不要绕过它去 `DialTag` 旧代不存在的 tag。

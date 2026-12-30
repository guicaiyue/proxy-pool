---
paths:
  - backend/internal/adapters/singbox/dial_fallback.go
  - backend/internal/adapters/singbox/dial_fallback_test.go
  - backend/cmd/poold/dial_fallback_log.go
---

## 概要

- 问题：节点域名有多个地址，其中一个「TCP 能连、握手被关」。sing-box 握手失败不换地址（`docs/engine.md:84`，`dial_fallback_test.go:404` 钉住）。
- 入口 `Engine.DialContext`（`builder.go:550`）：同一 tag 最多拨 3 次（`builder.go:54`），再拨时 `orderedDNSRouter.Lookup`（`dial_fallback.go:170`）把本次拨号用过的首选地址排到末尾。runtime 五个拨号入口都经过这里。
- 接入点：`withOrderedOutbounds`（`builder.go:118`）包 outbound 注册表，`CreateOutbound`（`dial_fallback.go:214`）给每个 outbound 只覆盖 `DNSRouter` 的注册表。
- 再拨条件（`builder.go:579-580`）：类型在 `fallbackTypes`（`builder.go:78`）；本次解析过域名且还有没试过的地址（`dial_fallback.go:91`）；ctx 未结束、引擎未关闭；距首次尝试不超过 5s（`builder.go:63`）；不是本机 TCP 连接失败（`builder.go:592`）。
- 不改 `EngineSpec`/`EngineHash`/`BuilderVersion`，上线不触发重建；记录只活在一次拨号里。
- 可观测：`Builder.OnDialFallback`（`builder.go:147`）；`cmd/poold/main.go:176` 写 debug 日志，恢复成功的另写持久日志，按「域名 + 被换掉的地址」10 分钟至多一条（`dial_fallback_log.go:14`）。

## 踩坑

- 不能按错误文本判断：直连 AnyTLS 报 `failed to create session: EOF`，经中转报 `use of closed network connection`，Trojan 报裸 `EOF`（`dial_fallback_test.go:724`）。
- 只靠重拨时重新解析不够：回答顺序固定或开了 DNS 缓存时每次撞同一地址。排序在 `Lookup` 之后，缓存开关都生效（`dial_fallback_test.go:461`）。
- 注册表覆盖不能用 `service.ExtendContext` 快照：`box.New` 创建 outbound 之后还会注册服务。`dnsRouterOverlay`（`dial_fallback.go:187`）对其余键实时委托。
- 链式中转握手失败时 sing-box 自己会换落地地址并重拨中转，可能一次尝试内恢复，所以上报条件是「换过地址」（`builder.go:599`，`dial_fallback_test.go:695`）。
- `socks`/`http`/`hysteria2` 在 `DialContext` 里就请求目标，错误可能来自目标站，不参与（`dial_fallback_test.go:755`）。
- `sing-anytls v0.0.11` 有数据竞争（`docs/engine.md:85`）：落地经 AnyTLS 中转握手失败时 `-race` 会报，链式用例改用 SOCKS5 中转。
- 持久日志表没有清理（`PruneLogsBefore` 无调用方，`adapters/store/ops.go:417`），恢复日志必须限频。
- 测试需要 Linux 回环别名 `127.0.0.2`–`127.0.0.5`，绑不了时跳过（`dial_fallback_test.go:140`）。

## 关键变更

- 放在 adapter 而不是 `entry`/`runtime`：`entry` 重试会重跑选路且只覆盖数据面；`runtime` 被 archtest 禁止引用 sing。
- 边界：只对 `DialContext` 返回的失败生效。不带 TLS 的 shadowsocks/vmess/vless 没有同步握手，坏地址到首次读才暴露；地址全坏或只有一个时等同没有回退。

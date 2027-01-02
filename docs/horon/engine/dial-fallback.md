---
paths:
  - backend/internal/adapters/singbox/dial_fallback.go
  - backend/internal/adapters/singbox/dial_fallback_test.go
  - backend/cmd/poold/dial_fallback_log.go
---

## 概要

- 问题：域名多地址、其中一个「TCP 能连、握手被关」时 sing-box 不换地址（`docs/engine.md:84`，测试 `:404` 钉住）。
- 入口 `Engine.DialContext`（`:550`）：同 tag 最多拨 3 次（`:54`），再拨时 `orderedDNSRouter.Lookup`（`:170`）把本次用过的首选地址排到末尾。接入点 `withOrderedOutbounds`（`builder.go:118`）包注册表，`CreateOutbound`（`dial_fallback.go:214`）只覆盖 `DNSRouter`。
- 再拨条件：类型在 `fallbackTypes`（`:78`）；解析过域名且仍有未试地址（`dial_fallback.go:91`）；ctx 未结束、引擎未关闭；距首试 ≤5s（`builder.go:63`）；非本机 TCP 连接失败（`:592`）。
- 不改 `EngineSpec`/`EngineHash`/`BuilderVersion`，上线不触发重建，记录只活一次拨号内。可观测：`Builder.OnDialFallback`（`builder.go:147`）；`main.go:176` 写 debug，恢复成功另写持久日志并按「域名+被换地址」10 分钟限频（`:14`）。

## 踩坑

- 不能按错误文本判断：直连 AnyTLS 报 `failed to create session: EOF`，经中转报 `use of closed network connection`，Trojan 报裸 `EOF`（`:724`）。
- 只靠重拨时重新解析不够：回答顺序固定或有 DNS 缓存时每次撞同一地址；排序在 `Lookup` 之后，缓存开关都生效（`:461`）。
- 注册表覆盖不能用 `service.ExtendContext` 快照（`box.New` 后还会注册服务）：`dnsRouterOverlay`（`:187`）对其余键实时委托。
- 链式中转握手失败时 sing-box 自己会换落地地址重拨中转，可能一次尝试内恢复，所以上报条件是「换过地址」（`builder.go:599`）。
- `socks`/`http`/`hysteria2` 在 `DialContext` 里就请求目标、错误可能来自目标站，不参与（`:755`）。
- 持久日志表无清理（`PruneLogsBefore` 无调用方，`ops.go:417`），恢复日志必须限频；测试需 `127.0.0.2`–`127.0.0.5` 回环别名，绑不了则跳过（`:140`）。

## 关键变更

- 放 adapter 而非 `entry`/`runtime`（`entry` 重试会重跑选路且只覆盖数据面，`runtime` 被 archtest 禁止引用 sing）。边界：只对 `DialContext` 的失败生效；无 TLS 的 ss/vmess/vless 无同步握手，坏地址到首次读才暴露。

---
paths:
  - backend/internal/adapters/singbox
  - backend/internal/runtime/handle.go
  - backend/internal/runtime/manager.go
  - backend/internal/runtime/spec.go
---

## 概要

- sing-box 只做 outbound 嵌入（`backend/internal/adapters/singbox/builder.go`）：不配 inbounds/cache_file/clash_api/route 规则；节点 tag `n:<node_key>`，候选 tag `ac:<chainID>:<slot>:<hop>`，`hop>0` 带 `detour`（`docs/engine.md:117-127`）。
- 生命周期在 `internal/runtime`：`Apply` 同 hash no-op；`RequestReconcile` 300ms 防抖 + 单飞，失败按 1s→30s 退避（`manager.go:584-617`）；构建失败保留旧引擎并发 `engine.build_failed`（`docs/engine.md:134-136`）。
- 排空：`EngineHandle` 引用计数 + `trackedConn`（`handle.go:16-26`）；`drainTick` 只关闭连续空闲满 `drain_timeout_s` 的连接，仍在传输的可跨任意次重建存活；只剩在途拨号引用时到点 `forceClose`（`handle.go:205-255`）。
- 半关闭：`trackedConn.CloseWrite` 沿 `Upstream()` 解包底层 TCPConn（`handle.go:352-367`），entry relay 同样解包，否则客户端 EOF 后隧道挂起（`docs/engine.md:83`）。

## 踩坑

- 不能直接 `Box.Close`：sing-box 默认 dialer 会 track 直拨连接，`Close` 会一并关掉（`handle.go:18`，`docs/engine.md:82`）——所以必须 drain 后再 Close。
- `include.Context` 并发创建 Box 会 DATA RACE（写全局 `naive.ConfigureHTTP3ListenerFunc`），`singbox` 包用 `includeMu` 串行（`builder.go:52-55`，`docs/engine.md:81`）。
- 换代排空不能强制关闭活跃连接：`9525340` 把「到点强关」改成「只回收空闲连接」，修的是长流被引擎重建切断。
- 版本号读不到 build info 时回退 `v1.14.9`（`builder.go:48-74`）；它进入 `EngineHash`，升级 sing-box 会触发一次重建。

## 关键变更

- `9525340`：drain 只回收空闲连接，仍在传输的连接不随重建中断。
- `3053311`：受管链上限按出站预算放开（见 `routing/node-access`），引擎侧同时调整节点链探测到期规则。

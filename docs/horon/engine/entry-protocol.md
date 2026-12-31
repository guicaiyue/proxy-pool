---
paths:
  - backend/internal/entry
---

## 概要

- `internal/entry` 自持 mixed listener，不用 sing 的 `HandleConnectionEx`（理由见 `docs/engine.md:88-92`：需要常量时间比较、逐连接实时 Policy、显式拒绝 UDP ASSOCIATE）。
- 协议分派看首字节：`0x05` → SOCKS5，`0x04` 直接关闭，其余按 HTTP 处理（`docs/engine.md:211`；`backend/internal/entry/protocol.go:21-23`）。
- 认证：密码用 SHA-256 摘要 + `subtle.ConstantTimeCompare`（`backend/internal/entry/protocol.go:72-75`）；HTTP 仅 CONNECT，其他方法 405 + `Allow: CONNECT`（`backend/internal/entry/protocol.go:310-313`）；有账号的端口只在请求带 `Proxy-Authorization` 时校验，错了回 407（`backend/internal/entry/protocol.go:317-325`）。
- listener diff 键是 `(entryID, ListenHost, Port, Enabled)`，其它字段变化不重启监听（`backend/internal/entry/entry.go:180-187`、`docs/engine.md:207`）。
- 绑定失败记 `code=port_in_use`/`listener_failed`，按 5s→60s 退避自动恢复（`backend/internal/entry/entry.go:33-43,360-378`），不影响其它端口与引擎。

## 踩坑

- 端口去模式化后语义变了：有账号的端口**不带凭据也匿名放行**，HTTP 不再先回 407（`docs/engine.md:212-213`）；依赖 407 才发凭据的客户端会退化成匿名请求。这是 `046fc6d` 的已知升级影响。
- 改 name/filter/strategy/failover 不该动 listener；要重启的只有 host/port/enabled。
- 探测/可达性请求经当前有效路径走 `DialNodeAccess`，不要绕回直连 `DialNode`（见 `routing/node-access`）。

## 关键变更

- `046fc6d`：端口去掉 mode 与手动链路，入口协议层保留 mixed SOCKS5/HTTP CONNECT 语义，仅认证放行规则随端口模型变化。

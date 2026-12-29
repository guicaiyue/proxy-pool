---
paths:
  - backend/cmd/poold
  - backend/internal/domain
  - backend/internal/app
  - backend/tools/archtest
---

## 概要

- 分层与依赖方向见 `docs/architecture.md:9-37`：`domain` 纯逻辑（仅 stdlib）→ `app` 用例与 `ports.go` 接口 → `runtime`（快照/引擎/路由/排空）与 `entry`（listener + 协议）→ `adapters/*`；`cmd/poold` 是唯一装配点，也是唯一允许导入 `internal/adapters/**` 的包。
- 规则由 `backend/tools/archtest` 用 `go list -json` 强制（`backend/tools/archtest/rules.go:103-190`），`make check-go` 里执行 `go run ./tools/archtest`（`Makefile:43`）。
- 源码级额外断言：`domain`/`app` 不得 import `net/http`（`rules.go:144-148`）；`domain`/`app` 不得直接调用 `os.Getenv`/`time.Now`（`rules.go:212-233`，时钟走 `app.Clock` 注入）；测试文件受同一套约束（`rules_test.go:67`）。
- 接口定义在消费方：`backend/internal/app/ports.go`；适配器做编译期断言（例：`store` 的 `var _ app.Store = (*Store)(nil)`，`docs/data.md:7`）。

## 踩坑

- 新增包先判层：`adapters/*` 互不导入（`rules.go:170-190`），跨适配器复用只能上移到 `app`/`domain`。
- 想验证跨层全链路时别往仓库里加跨包测试：`docs/engine.md:226` 记录当时是在 /tmp 镜像里做，避免破坏 archtest。
- 直接写 `time.Now()`/`os.Getenv()` 会被 archtest 抓（`rules.go:231-233`），改成注入。

## 关键变更

- 分层规则最初写在 `docs/REFACTOR.md:41-48`（重构基线）；`docs/REFACTOR.md:5` 明确该文件只是历史基线，当前以 README/docs/代码为准。

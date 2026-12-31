---
paths:
  - Makefile
  - .github/workflows/ci.yml
  - scripts/ci
  - backend/deploy/Dockerfile
---

## 概要

- `make check` = `check-go` + `check-web` + `check-api`（`Makefile:40`）；`check-build-config` 与 `check-skill` 不在其中，CI 用独立 job（`.github/workflows/ci.yml:36-44`）。`check-go` 依次：gofmt 检查 → vet → golangci-lint → archtest → `go test -race -short`（`Makefile:42-43`）。
- 单一来源：Node 取 `frontend/.nvmrc`、Go 取 `backend/go.mod`、pnpm 取 `packageManager`、sing-box tags 取 `backend/deploy/singbox-tags.txt`（`Makefile:11-18`，`docs/deploy.md:105-112`）；`scripts/ci/check-build-config.sh` 只读校验这些副本一致。
- 构建链：`make build` → `pnpm build:web` → 拷 `apps/console/dist` 到 `backend/internal/web/dist` → `//go:embed all:dist`（`Makefile:69-80`、`embed.go:13`）。
- 镜像：`backend/deploy/Dockerfile` 三阶段（node → golang → distroless nonroot），context 必须是仓库根；build 阶段重声明 `ARG SINGBOX_TAGS` 并与仓库 tags 比对（`Dockerfile:43`、`:56-64`）。
- CI 单文件：jobs `check-build-config`/`check-go`/`check-web`/`image`（needs 前三个）/`e2e`（仅 schedule 与 dispatch）；普通 push 与 PR 只构建 + 冒烟，只有 `v*` tag 或 dispatch `publish=true` 才推 GHCR（tag 含完整 40 位 sha），无自动部署（`docs/deploy.md:205-222`）。

## 踩坑

- `make e2e` 是 **Go** e2e（`Makefile:66-67`）；Playwright 的叫 `pnpm e2e`，CI 里没有任何 Playwright 步骤。
- `make image` 依赖 git 的 `COMMIT`/`DATE`，缺了直接失败（`Makefile:105-110`）；`PUSH=1` 与 `LOAD=1` 互斥。
- 改 tags 只改 `backend/deploy/singbox-tags.txt`；Dockerfile 全局 ARG 不重声明会丢 tags（`docs/deploy.md:102`）。
- `make e2e` 里的 `TestNodeAccessManualMeasureReusesFreshSample` 偶发失败，报 `reused a valid sample but reported waiting_reason=dwell`（`backend/tests/e2e/node_access_manual_measure_test.go:18`）：时序敏感，机器高负载时出现，未改动的 `master` 上同样会出现；单独重跑该测试即可，不要改它。

## 关键变更

- `09237d1`：把 oapi-codegen 固定到 go.mod 的 toolchain，消除生成物随 Go 版本漂移。

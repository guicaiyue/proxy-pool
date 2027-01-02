---
paths:
  - backend/api/openapi.yaml
  - backend/api/gen
  - backend/api/oapi-codegen.yaml
  - frontend/packages/api-client
---

## 概要

- 契约唯一源 `backend/api/openapi.yaml`；生成物 `backend/api/gen/api.gen.go`（`Makefile:63-64`）与 `frontend/packages/api-client/src/schema.d.ts`。字段/枚举/错误/分页/SSE/幂等/凭据边界见 `docs/api.md`（`NodeAccessView` `:65`、SSE `:214-224`、生成 `:227-246`）；本叶子只留契约不变量。
- 不变量：`NodeAccessLanding` 无聚合健康与 `id/name/enabled/mode/managed`，`Chain`/`NodeAccessPathHealth` schema 已删；`candidates[]` 恒 ≤1、`gain_*` 恒 `null`、`stale` 恒 `false`（兼容字段）；`DialRoute` required `[node_key, tag, country]`，无 `chain_id`/`path_key`；`node.access_measured` 已退役；`SettingsPatch` 拒收旧设置键与未知键（400）。
- `cap_exceeded`/`capacity`：正式策略只发直连（上限 2048 落地 = 4096 预算 ÷ 每落地 2 个中转出站槽），手动测量不抢名额；`POST /nodes/{key}/access/measure` 只复测当前路径，不改 `paths_updated_at`/引擎 hash。

## 用户路径与验收

- `GET /nodes/{key}/access` 看当前路径与 `state`/`reason_code`；`POST .../access/measure`（`If-Match` 可选）→ 202，操作 `succeeded` 后当前路径 `latency_ms`/`checked_at` 刷新而 `paths_updated_at` 不变（`backend/tests/e2e/node_chain_e2e_test.go:TestNodeAccessPublishedPathsAndManualMeasure`）；`PATCH /settings` → 200 且 revision 递增，旧键/非法阶梯/越界 400（`backend/tests/e2e/relay_scan_test.go`）。

## 踩坑

- 内嵌 spec 压缩结果随 Go 版本变，`GOTOOLCHAIN` 固定到 `backend/go.mod`（`09237d1`）；`make check-api` 走 stdout + `cmp`（`Makefile:52-60`）。
- 改契约必须同时 `make gen-api` 与 `cd frontend && pnpm gen`，手改生成物会被检查拒绝。

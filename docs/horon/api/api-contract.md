---
paths:
  - backend/api/openapi.yaml
  - backend/api/gen
  - backend/api/oapi-codegen.yaml
  - frontend/packages/api-client
---

## 概要

- 节点访问契约现状（`backend/api/openapi.yaml:2776-2798,2799-3089,3626-3669,3829-3851`）：`/snapshot` 返回 `node_access_landings`（`NodeAccessLanding` 轻量 5 字段，无 `id/name/enabled/mode/managed`）与 `counts.node_access_landings`（`/status`、`/diagnostics` 同），`Chain` schema 已删；`NodeAccessView` 无 `chain_id`/`chain_enabled`，`candidates_updated_at` 改 `paths_updated_at`，`managed` 表示该落地是否有配置行；路径/候选对象以内容 `tag` 标识、健康类型 `NodeAccessPathHealth`；`DialRoute` required `[node_key, tag, country]`，无 `chain_id`/`path_key`。事件为 `node.access_path_switched`（带 `landing_node_key`/`old_tag`/`new_tag` 等，无 `chain_id`/`managed`/`*_path_key`/`slot`）与 `node.access_measured`（仅 `node_key`/`measured_at`）。设置键为 `node_access_tolerance_ms`/`node_access_probe_interval_s`：旧 `auto_chain_*` 不在 `SettingsPatch` 白名单内，传了会被 `handlers_settings.go:47-60` 的 `allowed` 检查与 app 双重拒绝（400 `unknown or read-only setting`）。
- 契约唯一源 `backend/api/openapi.yaml`；后端类型由 oapi-codegen 生成到 `backend/api/gen/api.gen.go`（`Makefile:63-64`），前端类型由 openapi-typescript 生成到 `frontend/packages/api-client/src/schema.d.ts`（该包的 `gen` 脚本）。
- 漂移检查：`make check-api` 只读——生成器写 stdout 再与已提交文件 `cmp`（`Makefile:52-60`）；前端 `pnpm gen:check`（`--check`）是 `pnpm check` 第一步。
- 错误是 `application/problem+json`（RFC 9457）+ 稳定 `code`；401 带 `WWW-Authenticate`，412 带当前 revision，写操作走 `If-Match` 乐观并发（`docs/REFACTOR.md:78-79`）。
- 分页 `limit=1..200`（默认 50）+ `cursor` → `{items,next_cursor}`；长操作 202 + `Location: /operations/{id}` + `Idempotency-Key`（24h）（`docs/REFACTOR.md:80-82`）。
- SSE 单端点 `/api/v1/stream?channels=`，15s ping，`Last-Event-ID` 回放，超窗先发 `stream.gap`（`docs/deploy.md:34-36`）。
- 凭据边界：Account 列表/详情无 password，只有 reveal/rotate-password 返回且 `Cache-Control: no-store` + 审计事件；source `headers` 只写，响应只回 `header_names`（`docs/architecture.md`「路由决策」节）。

## 踩坑

- oapi-codegen 内嵌的压缩 spec 随 Go toolchain 变，`GO_TOOLCHAIN` 固定到 `backend/go.mod`（`Makefile:14-18`），`09237d1` 即为此。
- `check-api` 不写回工作树、也不看 git index：未提交但内容正确的 `api.gen.go` 也能过（`Makefile:48-51`）。
- 改契约要同时 `make gen-api` 与 `cd frontend && pnpm gen`；生成物不要手改。
- 新增字段别把只写字段（password/headers/token）带进响应、事件或日志。

## 关键变更

- `09237d1`：把 oapi-codegen 固定到 go.mod 的 toolchain，避免生成物随 Go 版本漂移。

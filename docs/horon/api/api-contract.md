---
paths:
  - backend/api/openapi.yaml
  - backend/api/gen
  - backend/api/oapi-codegen.yaml
  - frontend/packages/api-client
---

## 概要

- `GET /entries/{id}/candidates`：`unmeasured_count` 统计基础条件合格但当前有效路径没有新鲜延迟的节点，不是调度队列长度。普通端口和自动换绑端口使用同一口径（`backend/internal/app/entry_candidates.go`）。

- `GET /api/v1/relays` 返回在池节点、当前选用落地、成功业务拨号数和活跃数，使用量重启清零；`GET/PATCH /settings` 增加 `relay_pool_size`、`relay_max_latency_ms`、`relay_landing_min_latency_ms`、`relay_scan_interval_s`，默认 10/400/700/14400，中继准入不含等于，落地门槛含等于（`backend/api/openapi.yaml`、`backend/internal/adapters/store/relay_settings_test.go`）。

- 节点访问契约现状（`backend/api/openapi.yaml:2776-2798,2799-3089,3626-3669,3829-3851`）：`/snapshot` 返回 `node_access_landings`（`NodeAccessLanding` 轻量 5 字段，无 `id/name/enabled/mode/managed`）与 `counts.node_access_landings`（`/status`、`/diagnostics` 同），`Chain` schema 已删；`NodeAccessView` 无 `chain_id`/`chain_enabled`，`candidates_updated_at` 改 `paths_updated_at`，`managed` 表示该落地是否有配置行；`cap_exceeded`/`capacity` 表示正式策略仅发布直连，比选不受限，手动测量不抢占名额。已删 `last_attempt_at/queued_count/untested_count`，`reason_code` 不再返回 `queued/direct_within_limit/backoff/budget_exhausted`，`waiting_reason` 不再返回 `queued/backoff/budget`；路径/候选对象以内容 `tag` 标识、健康类型 `NodeAccessPathHealth`；`DialRoute` required `[node_key, tag, country]`，无 `chain_id`/`path_key`。事件为 `node.access_path_switched`（带 `landing_node_key`/`old_tag`/`new_tag` 等，无 `chain_id`/`managed`/`*_path_key`/`slot`）与 `node.access_measured`（仅 `node_key`/`measured_at`）。路径与候选的 `scan_rank` 为实测顺序（0 为尚未比选），`primary_retained` 表示维持当前路径。`SettingsPatch` 不再接受旧容差和路径探测间隔，未知键返回 400。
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

---
paths:
  - backend/api/openapi.yaml
  - backend/api/gen
  - backend/api/oapi-codegen.yaml
  - frontend/packages/api-client
---

## 概要

- `GET /entries/{id}/candidates`：`unmeasured_count` 统计基础条件合格但当前有效路径没有新鲜延迟的节点，不是调度队列长度。普通端口和自动换绑端口使用同一口径（`backend/internal/app/entry_candidates.go`）。

- `GET /api/v1/relays` 返回在池节点（`state` 为节点 `health` 派生值、`latency_ms` 取节点 `target_health.latency_ms`，池即按它升序取前 `relay_pool_size` 个）、承接落地（按生效路径 `p:` 全部中转 hop 计入）、成功业务拨号数和活跃数（业务拨号统计 `Hops[:len-1]` 全部中转，含双中转两跳），使用量重启清零。`GET/PATCH /settings`：`relay_pool_size`（1..16，默认 10）池容量；`relay_max_latency_ms`（1..60000，默认 400）**仅保留字段，不再参与池准入**；`relay_landing_min_latency_ms`（1..60000，默认 700）周期比选触发门槛（达到/超过 `>=` 该值、超匹配端口最严 `max_latency_ms` 或测不通时用直连 + 池内前 3 非自身中继链比选）；`relay_scan_interval_s`（600..86400，默认 14400）周期检测间隔（每轮先测当前路径；池成员同样参与比选）；`node_probe_ladder_s`（1..8 档、每档 1..86400、严格递增，默认 `[5,20,60,600,3600]`，非法 400）节点异常禁用探测阶梯（`backend/api/openapi.yaml`、`backend/internal/adapters/store/relay_settings_test.go`）。

- 节点访问契约现状（按符号定位，行号仅作提示，改契约后要重新核对：`backend/api/openapi.yaml` 的 `NodeAccessLanding`/`NodeAccessView`/`NodeAccessPath`/`NodeAccessCandidate`/`SettingsPatch`/`DialRoute`）：`/snapshot` 返回 `node_access_landings`（`NodeAccessLanding` 只含 `landing_node_key`/`hops`/`paths_updated_at`/`revision`，**不带聚合健康**，无 `id/name/enabled/mode/managed`）与 `counts.node_access_landings`（`/status`、`/diagnostics` 同），`Chain` 与 `NodeAccessPathHealth` schema 已删；`NodeAccessView` 无 `chain_id`/`chain_enabled`，`managed` 表示该落地是否有配置行，`candidates[]` **恒 ≤1 条**（该落地唯一 active 路径），`gain_ms`/`gain_percent` 恒 `null`，`stale` 是恒 `false` 的兼容字段；`cap_exceeded`/`capacity` 表示正式策略仅发布直连（默认上限 2048 个落地 = 4096 预算 ÷ 每落地最多 2 个中转出站槽），手动测量不抢占名额。已删 `last_attempt_at/queued_count/untested_count`，`reason_code` 不再返回 `queued/direct_within_limit/backoff/budget_exhausted`，`waiting_reason` 不再返回 `queued/backoff/budget`；路径/候选对象以内容 `tag` 标识（`n:<L>`、`p:<R>/<L>`、双中转 `p:<R1>/<X>/<L>`），`NodeAccessLanding.hops maxItems: 3`；路径延迟只有 `latency_ms/checked_at`（无 `ewma_ms/p95_ms/state/sample_count/success_count/failure_count/source`，样本不按时间过期）；`paths_updated_at` 只在换链/比选提交时推进（keep 轮与手动复测均不改它）。`POST /nodes/{key}/access/measure` 只复测当前路径，不发起新的比选（不改 `paths_updated_at`/引擎 hash）。`DialRoute` required `[node_key, tag, country]`，无 `chain_id`/`path_key`。事件为 `node.access_path_switched`（`landing_node_key`/`old_tag`/`new_tag`/`reason`，`reason` 取 `initial`/`latency_order`/`latency_limit`/`current_unavailable`/`recovered`）与 `node.health_changed`（派生的 `state` 与 `fail_streak`/`disabled_until`）；`node.access_measured` 已退役。`primary_retained` 表示维持当前路径。`SettingsPatch` 拒收旧键 `node_access_tolerance_ms`、`node_access_probe_interval_s`、`probe_interval_s`（400），未知键返回 400。

## 用户路径与验收

- 外部用户 `GET /api/v1/nodes/{key}/access` 查看当前路径、唯一候选与 `state`/`reason_code`；`POST /api/v1/nodes/{key}/access/measure` 带 `If-Match`（可选）返回 202 + `Location`，轮询 `GET /api/v1/operations/{id}` 至 `state=succeeded` → 当前路径 `latency_ms/checked_at` 刷新且 `paths_updated_at` 不变。验证：`backend/tests/e2e/node_chain_e2e_test.go:TestNodeAccessPublishedPathsAndManualMeasure`。
- 外部用户 `PATCH /api/v1/settings`（带 `If-Match`）修改 `relay_*` 或 `node_probe_ladder_s` → 200 且 `revision` 递增；提交 `probe_interval_s`、非严格递增的 `node_probe_ladder_s` 或范围外 `relay_landing_min_latency_ms` → 400。验证：`backend/tests/e2e/relay_scan_test.go`。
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

---
paths:
  - backend/internal/adapters/source
  - backend/internal/adapters/probe
  - backend/internal/adapters/geo
  - backend/internal/app/probes.go
  - backend/internal/app/sources.go
  - backend/internal/domain/source.go
---

## 概要

- 来源 kind：`url`、`file`、`manual`（`SourceKindManual`）。抓取仅 url/file（`docs/data.md:126-144`）；条件请求、超时 20s、上限 4MiB、重定向 ≤3；失败退避 1m→30m；正文按 sha256 存 `data/blobs/sha256/...`。manual 用 `Source.Content`（≤1MiB），不经过 Fetcher，定时 `interval_seconds` 强制 0、`next_attempt_at` 为空、不走 suspect 骤降审批；Create/Update 先由 Converter 预检（失败 400 不落库），启用时保存即 `Refresh` 并返回最新 revision/state。
- 转换（`docs/data.md:146-178`）：`clash2singbox v0.2.0`，处理 `proxies`、`type: relay` 组、分享链接，以及 `wrapBareProxyYAML` 包装的裸节点列表/单节点 YAML（含 `type`/`server`）；不转 rules/DNS/providers。坏节点进 `Skipped`；helper outbound 与 WireGuard endpoint 不进目录。
- 探测（`docs/data.md:196-213`）：心跳与出口画像各是一组**有序目标**（`settings.probe_latency_urls`/`probe_ip_urls` 权威，单值只是首项镜像）；每组一份总预算，按「剩余预算 ÷ 剩余目标数」分配；心跳只认 200/204，首个成功即停；画像兼容多家 IP API 字段别名与纯文本 IP。
- 健康规则在 `internal/domain`（`domain/health.go`）：只落节点级 `target_health`（`latency_ms/checked_at/fail_streak/last_error/disabled_until/updated_at`）。连续 1 次失败只记录，**连续 2 次失败置 `disabled_until = now + ladder[fail_streak-2]`**（`node_probe_ladder_s` 默认 `[5,20,60,600,3600]` 秒，最后一档饱和）；成功清 `fail_streak`/`disabled_until`。API 的 `unknown|healthy|degraded|down` 与 `HealthCounts` 由 `Health.StateAt` 派生、不落库；一轮探测失败率 >80% 且样本 ≥5 时整轮不应用（`ProbeRoundSuspect`）。被禁节点由 `app/recovery.go` 每节点一个 goroutine 阶梯探测恢复。
- AI 入口可达性 `ReachabilityService` 是按需只读能力：经节点当前有效路径探测内置入口 `openai/anthropic/gemini/grok/workbuddy`（各目标的 URL 与期望响应见 `backend/internal/domain/reachability.go` 的 `DefaultReachabilityTargets`；同一组 key 也是 `filter.required_services` 的合法值，见 `domain.BuiltinServiceKeys`），只留最新一条，不写健康/画像/质量（`docs/architecture.md`「AI 入口可达性」）。

## 踩坑

- 转换器不能靠库的 `UnmarshalYAML` 强转：`clash.Clash` 的自定义方法是 `gopkg.in/yaml.v3` 的，本包用 `go.yaml.in/yaml/v3`；`plugin-opts` 要手工补回，`alterId: "0"`/`udp: 1` 这类写法可能进 `Skipped`（`docs/data.md:155-158`、`:159`）。
- `Converter.Convert` 与 manual `Content` 不能用 `TrimSpace` 裁首行前导空格：缩进的 `- name:` 首行一旦被顶格而续行保留缩进，YAML 映射键不对齐直接解析失败（只裁 `\r\n`）。mihomo `dialer-proxy` 对非 WireGuard 节点在 `clash2singbox v0.2.0` 不产生 `detour`（`wireguard.go` 才映射），粘贴带 dialer-proxy 的 VLESS 不会悬空。
- 空 `exit_ip` 的探测结果不能覆盖既有 profile（`docs/architecture.md:196-197`）。
- sweep 降耗：profile 新鲜且完整时只测延迟、不写 `node_profiles`；down/T3 用 `min(probe_timeout_ms, 2000ms)` 快速恢复探测，每 4 次用一次完整超时（`docs/architecture.md:184-196`）。
## 关键变更

- 心跳/画像从单值改为有序列表 + 回退：旧库升级用原单值构造单元素列表，不被新默认列表覆盖（`docs/data.md:110`）。
- `678b0ef`：高质量 T1 系统口、探测回退、候选一致性与 AI 入口可达性。

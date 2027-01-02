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

- 来源只有 `url`/`file`/`manual`（抓取/退避/blobs 见 `docs/data.md:126-144`）；manual 用 `Source.Content`（≤1MiB、不走 Fetcher、无定时、不过 suspect 审批），Create/Update 先 Converter 预检（失败 400 不落库），启用时保存即 `Refresh`。转换范围（`clash2singbox v0.2.0`、`wrapBareProxyYAML`、helper/WireGuard 不进目录）见 `docs/data.md:146-178`。
- 探测：`probe_latency_urls`/`probe_ip_urls` 是权威有序列表，每组一份总预算按「剩余 ÷ 剩余目标数」分配；心跳只认 200/204、首个成功即停；画像兼容多家 IP API 别名与纯文本 IP（`docs/data.md:196-213`）。
- 健康只落节点级 `target_health`：连续 1 次失败只记、**连续 2 次置 `disabled_until = now + ladder[fail_streak-2]`**（`node_probe_ladder_s` 默认 `[5,20,60,600,3600]`，末档饱和），成功清零；API 的 `healthy`/`degraded`/`down` 与 `HealthCounts` 由 `Health.StateAt` 派生不落库；失败率 >80% 且样本 ≥5 整轮不应用（`ProbeRoundSuspect`）。
- `ReachabilityService` 按需只读：经节点当前有效路径探 `openai/anthropic/gemini/grok/workbuddy`（`DefaultReachabilityTargets`；同组 key 也是 `filter.required_services` 合法值：`BuiltinServiceKeys`），只留最新一条，不写健康/画像/质量。

## 踩坑

- **不能 `TrimSpace` 裁首行前导空格**：缩进的 `- name:` 首行顶格而续行留缩进会让 YAML 键不对齐直接失败（只裁 `\r\n`）。
- 转换器不能靠库 `UnmarshalYAML` 强转（`clash.Clash` 绑 `gopkg.in/yaml.v3`，本包用 `go.yaml.in/yaml/v3`）；其余坑见 `docs/data.md:155-159`。
- 空 `exit_ip` 不覆盖既有 profile；sweep 降耗见 `docs/architecture.md:184-197`。

## 关键变更

- 心跳/画像单值 → 有序列表，旧库升级用原单值构造单元素列表（`docs/data.md:110`）。`678b0ef`：T1 系统口、探测回退。

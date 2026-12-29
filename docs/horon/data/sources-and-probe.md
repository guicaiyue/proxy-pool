---
paths:
  - backend/internal/adapters/source
  - backend/internal/adapters/probe
  - backend/internal/adapters/geo
  - backend/internal/app/probes.go
---

## 概要

- 抓取（`docs/data.md:117-131`）：URL/文件；条件请求、超时 20s、上限 4MiB、重定向 ≤3 且仅 http/https；失败退避 1m→30m；订阅原文按 sha256 存 `data/blobs/sha256/...`。
- 转换（`docs/data.md:132-163`）：`clash2singbox v0.2.0`，只处理 `proxies`、`type: relay` 的组与分享链接；不转 rules/DNS/providers。坏节点进 `Skipped` 不拖垮整源；`helper outbound`（如 shadow-tls）与 WireGuard endpoint 不进节点目录。
- 探测（`docs/data.md:180-199`）：心跳与出口画像各是一组**有序目标**（`settings.probe_latency_urls`/`probe_ip_urls` 权威，单值只是首项镜像）；每组一份总预算，按「剩余预算 ÷ 剩余目标数」分配；心跳只认 200/204，首个成功即停；画像兼容多家 IP API 字段别名与纯文本 IP。
- 健康状态机在 `internal/domain`：`unknown|healthy|degraded|down`，`down_after` 默认 3，冷却 30s→1h；被动拨号失败只降为 `degraded`；一轮失败率 >80% 且样本 ≥5 时整轮不应用（`docs/architecture.md:209-218`）。
- AI 入口可达性 `ReachabilityService` 是按需只读能力：经节点当前有效路径探测四个内置入口，只留最新一条，不写健康/画像/质量/路径健康（`docs/architecture.md:88-96`）。

## 踩坑

- 转换器不能靠库的 `UnmarshalYAML` 强转：`clash.Clash` 的自定义方法是 `gopkg.in/yaml.v3` 的，本包用 `go.yaml.in/yaml/v3`；`plugin-opts` 要手工补回，`alterId: "0"`/`udp: 1` 这类写法可能进 `Skipped`（`docs/data.md:144`、`:159`）。
- 空 `exit_ip` 的探测结果不能覆盖既有 profile（`docs/architecture.md:186`）。
- sweep 降耗：profile 新鲜且完整时只测延迟、不写 `node_profiles`；down/T3 用 `min(probe_timeout_ms, 2000ms)` 快速恢复探测，每 4 次用一次完整超时（`docs/architecture.md:174-193`）。
## 关键变更

- 心跳/画像从单值改为有序列表 + 回退：旧库升级用原单值构造单元素列表，不被新默认列表覆盖（`docs/data.md:101`）。
- `678b0ef`：高质量 T1 系统口、探测回退、候选一致性与 AI 入口可达性。

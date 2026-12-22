# proxy-pool

单机多出口代理池（原 mihomo-pool 彻底重构版）：Go 后端 + 最新 sing-box 官方 Go 库（outbound-only 嵌入）+ React 管理面板。

> 本仓库为 `rewrite/go` 分支的零兼容重构。旧 Python/mihomo 实现只留在 `master` 历史里；不迁移旧数据，不兼容旧 API/面板。

## 能力边界（v1）

- 订阅来源：URL / 文件拉取、条件请求、Clash YAML / 分享链接解析（`github.com/xmdhs/clash2singbox`）、diff、历史、suspect 审批。
- 节点：稳定 `node_key` 指纹、延迟/出口 IP/地理/ASN/网络类型（家宽/机房/移动/代理）/纯度、四态健康 + 冷却、单/批探测、启停、画像。
- DNS：全局 / 来源 / 节点三级 DNS 服务器配置（system/udp/tcp/tls/https），节点域名解析随 EngineHash 重建。
- 端口条目：`random`（rotate/random/least_conn）、`sticky`（按用户名 HRW，最小迁移）、`specify`、`chain`（sing-box `detour`）四模式；每端口自持 SOCKS5/HTTP CONNECT mixed 入口、账号认证、凭据 reveal/rotate。条目可按分类分组；分类只是面板标签，另有一个播种的**系统分类**（不可删除，其端口不可删除/不可移出）。系统分类下按 `system_slot` 播种七个永久端口：`low_latency`（低延迟）+ 六个地区口 `hk/sg/tw/us/jp/other`（香港/新加坡/台湾/美国/日本/其它）。每个槽位 `max_latency_ms=500`（未测速节点不计入），地区口用 `countries` 白名单，`other` 用 `exclude_countries` 排除前五个地区；端口从 `20000-20999` 中按槽位顺序取空闲且可绑定的，监听 `127.0.0.1`。槽位是稳定身份：改名/改过滤不会重复播种，停用后重启不重建。
- 条目过滤（`EntryFilter`）：`countries`（配置国家优先，缺失时回落到实测出口国家）、`exclude_countries`、`protocols`、`source_ids`、`tags`、`max_latency_ms`、`ip_families`（按实测出口 IP 的 `v4/v6` 收口；不勾=不限，勾选后未测出出口 IP 的节点不计入）。
- 链路：`fixed`（显式 1..4 跳）、`auto`（整路径自动组合，末跳可变，默认 opt-in）与 `node`（固定落地节点，只优化中转前缀）；auto/node 按过滤条件和跳数上限生成候选，通过端到端探测和候选健康统计选路，并用 `auto_chain_tolerance_ms` 滞回；估算只用于候选排序，单次 timeout 不删除候选。node 链支持 T1/T2/T3 质量分层与分层探测（60/300/900s），落地不可用时返回 `target_unavailable`、不换出口、不回落 auto。
- 引擎：`Policy` 与 `Engine` 双快照；仅节点/链/配置 hash 变化才重建 sing-box Box；旧 Box 排空（30s）后关闭；监听层不随重建中断。
- 状态：SQLite（`modernc.org/sqlite`，WAL）唯一权威；来源原文按 sha256 存 blob；无 sticky 映射表、无 outbox。
- 面板：登录（Bearer token）、概览（合并原状态页 + 3D 节点地球仪，支持亮/暗/跟随系统主题）、来源、节点、链路、端口（按分类分组；每个口可查看「当前候选节点」——请求时现算的过滤 ∧ 健康 ∧ 引擎出站快照，候选行显示国家与出口 IP 版本；账号管理里 specify 的目标节点显示出口 IP/国家/网络类型/延迟/健康/质量档/纯度）、日志（默认是连接表：主机/类型/条目/代理链/下载上传速度与总量/连接时长，可逐条关闭；「原始日志」页签保留 channels=logs 流）、事件、诊断、设置、API 接入。
- 明确不做：rule-set/route 规则路由、旧数据迁移、CF-WS 本机节点、LLM 自愈、旧兼容层、Nx/Turbo/Bazel。

## 环境

- Go 1.26+（当前本机 1.27.4）；`sing-box v1.14.9`（最新稳定版，见 `backend/go.mod`）。
- Node 24（以 `frontend/.nvmrc` 为准；`frontend/package.json` 的 `engines` 要求 >=22.12）、pnpm 12.16.1（`frontend/package.json` 的 `packageManager`，由 corepack 固定）。
- `golangci-lint` v2（`make check-go` 需要；CI 已配置）。
- Docker + buildx（`make image` / `make image-smoke` 需要）。

## 快速开始

```bash
# 全部检查（后端 + 前端；后端需 PATH 中有 golangci-lint）
make check

# 单独运行
PATH="$HOME/.local/bin:$PATH" make check-go   # gofmt/vet/lint/archtest/unit
make check-web                                # pnpm gen:check/lint/lint:deps/typecheck/test
make e2e                                      # 真实适配器端到端（CGO_ENABLED=1，需 gcc）

# 构建：前端产物 embed 进 Go 二进制
make build                                    # → backend/bin/poold

# 构建配置单一来源检查（Node/Go/sing-box tags/pnpm/CI）
make check-build-config

# Agent skill 回归测试（scripts/ci/test_skill_pp.py）
make check-skill

# 容器镜像：构建 + 冒烟（健康检查/鉴权/--version/OCI labels）
make image                                    # → proxy-pool:dev
make image-smoke                              # 冒烟 proxy-pool:dev
```

运行：

```bash
export POOL_ADMIN_TOKEN=$(openssl rand -hex 32)
backend/bin/poold --listen 127.0.0.1:8080 --data-dir ./data
# 浏览器打开 http://127.0.0.1:8080 ，在登录页粘贴上面的 token
curl -H "Authorization: Bearer $POOL_ADMIN_TOKEN" http://127.0.0.1:8080/api/v1/status
```

环境变量/flag：`--listen`/`POOL_LISTEN_ADDR`（默认 `127.0.0.1:8080`）、`--data-dir`/`POOL_DATA_DIR`、`--admin-token` 或 `POOL_ADMIN_TOKEN`/`POOL_ADMIN_TOKEN_FILE`、`--log-level`/`POOL_LOG_LEVEL`、`POOL_CORS_ORIGINS`。`--version` 输出构建信息，`--healthcheck` 用于容器健康检查。

前端开发：

```bash
cd frontend
pnpm install
pnpm dev        # Vite dev server，/api 代理到 127.0.0.1:8080
pnpm check      # gen:check + lint + lint:deps + typecheck + vitest
pnpm e2e        # Playwright（默认 Vite dev + mock API；真实后端见 apps/console/e2e/README.md）
```

## 文档

- [docs/architecture.md](docs/architecture.md) — 后端分层、双快照、选路、数据与观测。
- [docs/api.md](docs/api.md) — OpenAPI 契约与鉴权/错误/分页约定。
- [docs/data.md](docs/data.md) — SQLite 表、来源转换、探测与健康。
- [docs/engine.md](docs/engine.md) — sing-box v1.14.9 嵌入实测、入口协议与快照排空。
- [docs/deploy.md](docs/deploy.md) — Docker / systemd / NAS 部署、备份恢复与优雅关停。
- [docs/plans/chain-optimizer.md](docs/plans/chain-optimizer.md) — 自动链路（fixed/auto）、候选生成、端到端探测与滞回选路的设计与现状。
- [docs/plans/node-chain-optimization.md](docs/plans/node-chain-optimization.md) — 节点链路优化（固定落地 node 链、候选/探测、T1/T2/T3 分层）设计与实现。
- [docs/plans/node-chain-loadtest.md](docs/plans/node-chain-loadtest.md) — 292/289 节点压测与 v2/v3 复测记录。
- [.github/workflows/ci.yml](.github/workflows/ci.yml) — CI：push/PR 全量检查 + 镜像构建冒烟；仅 `v*` tag 或手动 dispatch `publish=true` 才推 GHCR（完整 40 位 sha / `latest` / `v*`），无自动部署；发布与回滚流程见 [docs/deploy.md](docs/deploy.md)。
- [.dsh/skills/proxy-pool-ops/SKILL.md](.dsh/skills/proxy-pool-ops/SKILL.md) — Agent skill：`pp` CLI（配置、快捷命令、退出码、挂载）；部署文档第 8 节有简版说明。
- [docs/REFACTOR.md](docs/REFACTOR.md) — 重构初版的历史共享决策基线（当前实现以 README / docs 与代码为准）。
- 契约唯一源：`backend/api/openapi.yaml`（OpenAPI 3.0.3）；前端类型由 `pnpm gen` 生成到 `frontend/packages/api-client/src/schema.d.ts`。

## 许可与命名

- 内核 `github.com/sagernet/sing-box v1.14.9` 为 GPL-3.0-or-later，并带名称/关联限制条款；分发本二进制需遵守 GPL 义务，且不得使用 `sing-box` 名义暗示官方关联。
- 项目已更名为 `proxy-pool`，不再使用 `mihomo-pool` 名称。

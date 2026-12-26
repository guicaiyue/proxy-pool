---
name: proxy-pool-ops
description: 当用户要求查看/搜索 proxy-pool 节点、查看节点详情或出口画像、查看节点自动访问优化（当前路径/直连/收益）、查看或新增端口（entry）、查看端口分类并新增/重命名/删除分类、查看某个端口此刻会用的候选节点、查看或新增链路（chain，含自动组合链）、探测节点/端口/链路、查看自动链候选，或排查 pp/URL/token 配置问题时使用。不用于修改项目代码、部署发布、管理来源/账户/密码/分区/设置、PATCH 或删除端口与链路、调用非 proxy-pool API，也不用于批量修改。
---

# proxy-pool 运维命令（pp）

本 skill 提供 `scripts/pp` 这一个 Python 3 标准库 CLI，通过 proxy-pool 的 HTTP API 操作节点、端口条目和链路。所有快捷命令都是指向它的软链，按 `argv[0]` 名称分发，不复制实现。

约束：

- 只通过 HTTP API 读取和操作；不读数据库、不直连代理端口、不绕过 API。
- 不提供账户密码 reveal/rotate、来源/分区/设置管理、端口与链路的 PATCH/删除命令。分类是例外且受服务端规则约束：`categories rename` 走 If-Match，`categories delete` 必须带 `--yes`，系统分类在本地就拒绝删除（exit 6，不发请求）。链路只提供 list/get/add/probe/candidates。
- “探测端口”指 `POST /api/v1/entries/{id}/probe`：通过条目监听器发起探测，不是裸 TCP 端口扫描。它依赖条目有运行中的 listener，且通常需要条目下有可用账号/目标；失败时服务端会返回相应 Problem，或 Operation 的 `result.ok=false`。
- `ports add` 是写操作：只有用户明确要求新增端口时才执行；执行前可先加 `--dry-run` 核对请求体。
- `chains add` 是写操作：只有用户明确要求新增链路时才执行；固定链需要显式 `--hops`，自动链需要显式 `--mode auto`，不要静默替用户选择模式；执行前可先加 `--dry-run`。
- 链路分 `fixed`（显式 1..4 跳）、`auto`（整路径自动组合，末跳可变，opt-in）与 `node`（固定落地节点，只优化中转前缀）。node 链用 `--landing-node-key` 指定落地；自动/node 候选由服务端生成并做端到端探测；单次 timeout 不会把候选从列表静默删除，选路由服务端按候选健康与容差决定。
- 节点自动访问优化由服务端按落地节点自动维护（managed node 链），普通 `random`/`sticky`/`specify` 端口无需创建链路；`pp chains add` 只用于用户明确要求创建显式 `fixed`/`auto`/`node` 链。managed 链默认不出现在 `pp chains list`（API `include_managed=true` 才返回，仅供运维/测试），且不可 PATCH/DELETE（409）；managed 链显示名 `node-access:<L>`（库内保留名），用户显式链同名可共存；普通端口收到 `chain.node_switched` 时节点详情会取消过时请求重取，打开详情时每 15 秒兜底轮询。
- managed 链只供普通端口隐式使用，不能被 `entry.chain_id`/`ports add --chain-id` 或 `specify` 账号 chain target 引用（409）；要给端口显式指定链路时只能使用显式链。
- 不存在 `--token` 参数；token 只从环境变量、token 文件或配置文件读取。

## 配置

### URL、token 与优先级

- URL：`--url` > `PROXY_POOL_URL` > 配置文件中的 `PROXY_POOL_URL`。只允许 `http` / `https`；拒绝带 `user:pass@` 凭据、query（`?`）或 fragment（`#`）的 URL；末尾 `/` 会自动去掉。`--url` 非法按 CLI 参数错误处理（exit 2）；环境变量或配置中的 URL 非法按配置错误处理（exit 3）。
- token（按顺序取第一个非空来源）：
  1. 环境变量 `PROXY_POOL_TOKEN`
  2. 环境变量 `PROXY_POOL_TOKEN_FILE` 指向的 token 文件
  3. 配置文件里的 `PROXY_POOL_TOKEN`
  4. 配置文件里的 `PROXY_POOL_TOKEN_FILE` 指向的 token 文件
- token 文件读取后会去掉首尾空白；文件必须存在、可读且非空。
- token 不会进入命令行参数、URL、stdout、stderr 或错误消息；请求只发送 `Authorization: Bearer <token>`。
- 配置文件解析为逐行 `KEY=VALUE`：忽略空行和 `#` 注释（整行注释，或值后面的“空白 + `#`”行尾注释），支持可选的 `export ` 前缀和成对单/双引号。绝不 source/执行 shell，不做变量展开或命令替换；`$(...)` 等按字面值处理。显式指定的配置文件不存在、不可读或格式错误时 exit 3；默认配置文件不存在则忽略。

### 配置文件位置

- 显式指定：环境变量 `PROXY_POOL_CONFIG=/path/to/client.env`
- 默认位置：`${XDG_CONFIG_HOME:-$HOME/.config}/proxy-pool/client.env`

示例（把 `PORT`、`<admin-token>` 换成实际值；不要把真实 token 写进仓库、skill 文档或命令历史）：

```bash
mkdir -p "${XDG_CONFIG_HOME:-$HOME/.config}/proxy-pool"
cat > "${XDG_CONFIG_HOME:-$HOME/.config}/proxy-pool/client.env" <<'EOF'
PROXY_POOL_URL=http://127.0.0.1:PORT
PROXY_POOL_TOKEN=<admin-token>
EOF
chmod 600 "${XDG_CONFIG_HOME:-$HOME/.config}/proxy-pool/client.env"
```

推荐把 token 放在单独文件，再把文件路径写进配置（或用环境变量）：

```bash
printf '%s\n' '<admin-token>' > "$HOME/.config/proxy-pool/token"
chmod 600 "$HOME/.config/proxy-pool/token"
# client.env 中写：
# PROXY_POOL_TOKEN_FILE=/abs/path/to/token
```

权限检查：如果配置文件对 group/other 有访问权限，`pp` 会在 stderr 给出 `chmod 600` 的警告，但不会打印配置值。建议配置文件与 token 文件都设为 `chmod 600`。

环境变量方式（适合 bot/CI 注入，不要把值写进仓库文件）：

```bash
export PROXY_POOL_URL=http://127.0.0.1:PORT
export PROXY_POOL_TOKEN_FILE=/abs/path/to/token
```

说明：

- TLS 使用系统 CA 校验证书，没有跳过校验的开关。
- 默认绕过 `HTTP_PROXY` / `HTTPS_PROXY` / `ALL_PROXY` 等环境代理，避免内部 URL 和 `Authorization` 被发往代理；需要访问真实远程服务时直接配置正确 URL，不要依赖环境代理。
- 不跟随 HTTP 重定向（3xx 按网络/协议错误 exit 8 处理，不会把 `Authorization` 发给 `Location`）。
- 请求默认超时 15 秒，可用 `--timeout SECONDS` 调整；不自动重试任何请求。
- 读取响应体上限 8 MiB。

## 安装快捷命令

`scripts/install-quick-commands.sh` 默认在 `$HOME/.local/bin` 中创建一组指向唯一 `scripts/pp` 的软链：

```bash
.dsh/skills/proxy-pool-ops/scripts/install-quick-commands.sh
.dsh/skills/proxy-pool-ops/scripts/install-quick-commands.sh --dir /custom/bin
.dsh/skills/proxy-pool-ops/scripts/install-quick-commands.sh --dir /custom/bin --uninstall
```

- 安装：创建 `pp`、`pp-status`、`pp-nodes`、`pp-node`、`pp-node-probe`、`pp-node-profile`、`pp-chains`、`pp-chain`、`pp-chain-add`、`pp-chain-probe`、`pp-chain-candidates`、`pp-ports`、`pp-port`、`pp-port-add`、`pp-port-probe`、`pp-port-candidates`、`pp-categories`、`pp-operation`。已指向本 `pp` 的软链会幂等跳过；普通文件或指向其他目标的软链会报错并且不覆盖。
- `--uninstall`：只删除“软链且解析后指向当前 `pp`”的条目；其他文件和软链跳过并提示。
- 安装器不修改 shell rc、token 或配置文件；请自行把目标目录加入 `PATH`。
- 脚本里的相对路径基于 skill 目录定位；`pp` 在 `PATH` 中是什么名字就按什么名字分发（`pp-node` 等）。

仓库外使用（例如 bot 在仓库外运行）：

- 可以把整个 `.dsh/skills/proxy-pool-ops` 目录软链或只读挂载到 bot 的 skills 目录，保持 `scripts/pp` 可执行。
- 把 URL/token 放进 bot 自身环境或仓库外的配置文件（`chmod 600`），或通过 `PROXY_POOL_CONFIG` 指向仓库外文件；不要在仓库内写 token。
- 快捷命令可以安装到 `$HOME/.local/bin` 等仓库外目录，再挂到需要使用的 PATH 中。

## 全局选项与输出

```
pp [GLOBAL OPTIONS] <command> ...
```

| 选项 | 说明 |
| --- | --- |
| `--url URL` | 覆盖 base URL（优先于环境变量和配置） |
| `--timeout SECONDS` | 单次 HTTP 请求超时，默认 15 秒 |
| `--json` | 强制 JSON 输出 |
| `--human` | 强制人类可读输出 |

- 全局选项可以出现在子命令前后任意位置，快捷命令同样适用；`--json` 与 `--human` 不能同时使用（exit 2）。
- 未指定时默认 `auto`：stdout 是 TTY 时用 human，否则用 JSON（脚本/管道默认 JSON）。
- JSON 模式下，成功时 stdout 是 API 返回的 JSON（单页原样；`--all` 合并后固定为 `{"items":[...],"next_cursor":null}`）。错误时 stdout 为空，stderr 输出一行：
  `{"error":{"status":...,"code":...,"title":...,"detail":...,"revision":...}}`
  只包含存在的白名单 Problem 字段，字段值会截断；不会打印原始响应体、请求头或 Authorization。
- human 模式：stdout 只放成功数据摘要/表格，stderr 只放诊断与错误（`error: ...`、`warning: ...`）。输出会转义控制字符，避免终端注入。
- 所有示例中 `--json` 可按需换成 `--human` 或省略。

## 退出码

| 退出码 | 含义 |
| --- | --- |
| 0 | 成功（包括探测动作成功但 `result.ok=false` 的 Operation succeeded） |
| 2 | CLI 参数/用法错误：未知参数、非法 `--url`、非法 ID/limit/mode/strategy、`--cursor` 与 `--all` 同时给出等 |
| 3 | 配置错误：缺 URL/token、配置文件或 token 文件问题、环境/配置中的 URL 非法 |
| 4 | HTTP 401 |
| 5 | HTTP 404 |
| 6 | HTTP 409 / 412（412 的 Problem `revision` 会显示在 stderr） |
| 7 | 其他 4xx（400/403/422/429 等） |
| 8 | 网络/DNS/TLS/超时/重定向/5xx，或响应不是合法 JSON |
| 9 | `--wait` 的 Operation 为 failed/canceled，或等待超时 |
| 130 | SIGINT |

## 命令总览

| 命令 | HTTP | 快捷命令 |
| --- | --- | --- |
| `pp status` | `GET /api/v1/status` | `pp-status` |
| `pp nodes list` | `GET /api/v1/nodes` | `pp-nodes` |
| `pp nodes get KEY` | `GET /api/v1/nodes/{key}` | `pp-node` |
| `pp nodes profile KEY` | `GET /api/v1/nodes/{key}/profile` | `pp-node-profile` |
| `pp nodes probe KEY` | `POST /api/v1/nodes/{key}/probe` | `pp-node-probe` |
| `pp chains list` | `GET /api/v1/chains` | `pp-chains` |
| `pp chains get ID` | `GET /api/v1/chains/{id}` | `pp-chain` |
| `pp chains add` | `POST /api/v1/chains` | `pp-chain-add` |
| `pp chains probe ID` | `POST /api/v1/chains/{id}/probe` | `pp-chain-probe` |
| `pp chains candidates ID` | `GET /api/v1/chains/{id}/candidates` | `pp-chain-candidates` |
| `pp ports list` | `GET /api/v1/entries` | `pp-ports` |
| `pp ports get ID` | `GET /api/v1/entries/{id}` | `pp-port` |
| `pp ports add` | `POST /api/v1/entries` | `pp-port-add` |
| `pp ports probe ID` | `POST /api/v1/entries/{id}/probe` | `pp-port-probe` |
| `pp ports candidates ID` | `GET /api/v1/entries/{id}/candidates` | `pp-port-candidates` |
| `pp categories list` | `GET /api/v1/entry-categories` | `pp-categories` |
| `pp categories add` | `POST /api/v1/entry-categories` | — |
| `pp categories rename ID` | `PATCH /api/v1/entry-categories/{id}` | — |
| `pp categories delete ID` | `DELETE /api/v1/entry-categories/{id}` | — |
| `pp operations get ID` | `GET /api/v1/operations/{id}` | `pp-operation` |

字段以 `backend/api/openapi.yaml` 和 `docs/api.md` 为准。本 skill 只封装上表这些命令；**没封装不等于端点不存在**，下面这些组只走 API 或面板：

| 没封装的组 | 端点 | 什么时候会需要 |
| --- | --- | --- |
| 账户 | `entries/{id}/accounts`（含 reveal/rotate-password） | 把 specify 口按账号钉到某个节点或链路 |
| 来源 | `sources`（含 refresh、runs、runs/{id}/approve） | 导订阅、审批拉回来的候选节点 |
| 端口/链路改删 | `PATCH`/`DELETE entries`、`PATCH`/`DELETE chains`、`chains/{id}/candidates/refresh` | 改端口名/过滤/分类、删端口、刷新自动链候选 |
| 节点改写 | `PATCH nodes/{key}`、`POST nodes/bulk` | 标禁用、改国家/标签 |
| 节点自动访问 | `GET nodes/{key}/access` | 看某个节点下一条连接会走的优化路径（runtime 只读预测，与真实拨号一致）、直连/路径延迟、收益、候选与原因码；检测中途节点被禁用时 Operation 以 target_unavailable 失败且旧结果保留，在途拨号随批次取消停止；`pp` 没有封装，用 HTTP API 或面板（节点详情「自动路径优化」）；节点不存在 404，未装配能力 503 `target_unavailable`，managed 链对 PATCH/DELETE 返回 409 |
| AI 入口可达性 | `GET nodes/{key}/reachability`、`POST nodes/{key}/reachability-check` | 看某个节点此刻能否到达 OpenAI / Anthropic / Gemini / Grok 的公共入口；`pp` 没有封装，用 HTTP API 或面板，长操作照常用 `pp operations get` 轮询 |
| 设置/分区 | `settings`、`zones` | 探测间隔、国家分区 |
| 观测 | `events`、`logs`、`diagnostics`、`snapshot`、`node-status`、`engine`、`engine/reconcile`、`stream` | 排障、看事件流与引擎状态 |

后端加了新端点到要用之前，要一起改三处：`backend/api/openapi.yaml`、`scripts/pp`、`scripts/ci/test_skill_pp.py`，最后同步这张表。

为方便输入，也接受单数别名：`pp port ID` 等价于 `pp ports get ID`，`pp port add ...` 等价于 `pp ports add ...`，`pp port list` / `pp port get ID` / `pp port probe ID` 同理；`pp node KEY` 等价于 `pp nodes get KEY`；`pp chain ID` 等价于 `pp chains get ID`，`pp chain add/list/get/probe/candidates` 同理。快捷命令名（如 `pp-port-add`、`pp-chain-add`）不受影响。

## 命令详解

### status

`pp status [--json]`

返回服务状态摘要：`ok`、`version`、`engine`、`counts`、`health` 等。需要 token。

```bash
pp status --json
pp-status --human
```

### nodes list

```
pp nodes list [--q TEXT] [--country CC] [--protocol PROTO]
              [--source-id ID] [--health unknown|healthy|degraded|down]
              [--disabled true|false] [--tag TAG]
              [--limit N] [--cursor CURSOR] [--all]
```

- 只发送用户明确给出的 query 参数；未给的筛选不会补空值。
- `--disabled` 支持 `--disabled true`、`--disabled=false` 等布尔写法。
- `--limit` 范围 1..200；`--health` 只接受服务端枚举 `unknown/healthy/degraded/down`；`--source-id` 为正整数。
- `--all`：自动跟随 `next_cursor`，保留筛选条件，最多 100 页；遇到重复 cursor 或达到页数上限会停止并在 stderr 给出警告。JSON 输出固定合并成 `{"items":[...],"next_cursor":null}`。
- `--cursor` 与 `--all` 互斥（exit 2）。
- 不使用 `--all` 时原样返回单页 API JSON（含服务端返回的 `next_cursor`）。
- `--q/--country/--protocol/--tag/--cursor` 传空字符串会被视为用法错误。

```bash
pp nodes list --country TR --limit 2 --json
pp nodes list --protocol vmess --health healthy --disabled false --tag mytag --json
pp nodes list --country JP --all --json
pp nodes list --cursor "CURSOR_FROM_PREVIOUS_PAGE" --limit 50 --json
pp-nodes --country TR --limit 2 --json
```

human 表格列：`KEY NAME COUNTRY PROTOCOL HEALTH LATENCY_MS DISABLED TAGS`；有下一页时末尾附 `next_cursor: ...`。

### nodes get

`pp nodes get KEY [--json]`

`KEY` 是节点 `node_key`，会按路径段做 URL 编码（`/`、空格、`?`、`#` 等都会编码，不会被当成分隔符或 query）。

```bash
pp nodes get 'NODE_KEY' --json
pp-node 'NODE_KEY' --human
```

404 时 exit 5。

### nodes profile

`pp nodes profile KEY [--json]`

返回节点出口画像（`exit_ip`、`country`、`city`、`asn`、`org`、`network_type`、`purity` 等）。画像不可用时服务端返回 404（exit 5）。

```bash
pp nodes profile 'NODE_KEY' --json
pp-node-profile 'NODE_KEY'
```

### nodes probe

```
pp nodes probe KEY [--idempotency-key KEY] [--wait]
                   [--wait-timeout SECONDS] [--poll-interval SECONDS]
```

- `POST /api/v1/nodes/{key}/probe` 返回 202 Operation；会创建长操作并更新节点健康状态，按用户要求执行。
- 请求带 `Idempotency-Key`：默认随机 UUID，也可用 `--idempotency-key` 显式指定（非空，不能含控制字符）；同一 key 由服务端在 24h 内去重。
- 默认不等待，直接输出 202 的 Operation JSON/human 摘要。
- `--wait` 时从响应 JSON（必要时回退 `Location`）取出 operation id，轮询 `GET /api/v1/operations/{id}`：`queued/running` 继续，`succeeded` exit 0，`failed/canceled` exit 9，超时 exit 9。默认 `--wait-timeout 300`、`--poll-interval 1`，两者都支持小数。
- 超时：JSON 模式把最新 Operation JSON 输出到 stdout（stderr 提示 operation id）；human 模式只在 stderr 输出错误。failed/canceled 同理，JSON 模式 stdout 输出最终 Operation JSON。
- 轮询期间遇到 401/404/5xx/网络错误按普通 HTTP/网络错误映射退出，不会自动重试。
- node probe 的 Operation `result` 结构是 `{"node_key": "...", "health": {...}}`；human 摘要读取 `health.state`、`health.latency_ms`、`health.last_error`。节点探测结果没有顶层 `ok` 字段。

```bash
pp nodes probe 'NODE_KEY' --idempotency-key my-probe-1 --json
pp nodes probe 'NODE_KEY' --wait --wait-timeout 120 --poll-interval 2 --json
pp-node-probe 'NODE_KEY' --wait --human
```

### chains list

`pp chains list [--limit N] [--cursor CURSOR] [--all]`

- 只对应 `GET /api/v1/chains`；API 支持 `limit`/`cursor`/`mode`/`landing_node_key`/`include_managed` 查询参数，`pp` 只发送 `limit`/`cursor`，不提供也不伪造筛选参数。
- 默认（`include_managed=false`）只返回显式链；managed node 链（服务端为普通端口自动维护）默认隐藏，要看它们需直接调 API 带 `include_managed=true`（仅供运维/测试），或从节点详情的「自动路径优化」查看。
- `--limit` 1..200；`--all` 分页合并契约、最大 100 页与重复 cursor 保护同 `nodes list`。

```bash
pp chains list --limit 2 --json
pp chains list --all --json
pp-chains --limit 2
```

human 表格列：`ID NAME MODE ENABLED HOPS HEALTH LATENCY_MS`；auto/node/managed 链的 `HOPS` 是服务端当前选中的路径（node 链恒以落地节点结尾），未选出时显示 `-`；有下一页时末尾附 `next_cursor: ...`。

### chains get

`pp chains get ID [--json]`

`ID` 必须为正整数（否则 exit 2）；404 时 exit 5。返回链路字段，包括 `mode`、`hops`、`filter`、`min_hops`、`max_hops`、`candidate_limit`、`probe_url`、`landing_node_key`、`candidates_updated_at`、`managed`、`health`、`revision`；显式 node 链创建/更新与候选同事务，候选刷新校验链 revision，过期刷新不覆盖已提交缩容、创建失败不残留空链。auto/node 链的 `hops` 是当前选中的路径，可能为空数组；固定链保持配置的 hops。managed 链可按 ID GET（默认不在 list 出现），但 PATCH/DELETE 会 409。

```bash
pp chains get 1 --json
pp-chain 2 --human
```

### chains add（写操作）

```
pp chains add --name NAME --mode fixed|auto|node
              [--hops KEY,KEY]
              [--landing-node-key KEY]
              [--enabled true|false]
              [--filter-countries CC]... [--filter-protocols PROTO]...
              [--filter-source-ids ID]... [--filter-tags TAG]...
              [--min-hops N] [--max-hops N] [--candidate-limit N]
              [--probe-url URL]
              [--dry-run]
```

- `POST /api/v1/chains`，成功返回 201 Chain。只有用户明确要求新增链路时才执行，尤其是真实环境。
- `--mode` 必填：`fixed` 为显式路径，`auto` 为整路径自动组合（末跳可变，opt-in），`node` 为固定落地节点、只优化中转前缀。
- `node` 链是**显式**固定落地优化（`managed=false`），只有用户明确要求创建时才用 `chains add`；普通端口的自动优化由服务端维护 managed 链，不需要也不应该用 `chains add` 代替；`managed` 字段不接受手动写入。
- 固定链：`--hops` 必填，按顺序用逗号分隔 1..4 个 hop key（例如 `--hops nk_a,nk_b`），不能有重复或空项；不接受自动链专属的 `--filter-*`、`--min-hops`、`--max-hops`、`--candidate-limit`。
- 自动链：不接受 `--hops`；可用 `--filter-countries`、`--filter-protocols`、`--filter-source-ids`、`--filter-tags` 限定候选节点，均为可重复参数，每次一个值，不按逗号拆分；只有传入至少一个过滤项才发送 `filter`，一旦发送四个键都存在（未指定的数组为 `[]`）。`--min-hops` 1..4（服务端默认 1）、`--max-hops` 1..4（默认 2）、`--candidate-limit` 2..32（默认 8）；未传的字段不出现在请求体中；`min_hops` 必须不大于 `max_hops`。
- node 链：`--landing-node-key` 必填，且不接受 `--hops`；`--filter-*` 只作用于中转，不作用于落地；`--min-hops`/`--max-hops` 含落地（1=直连），`--candidate-limit` 2..16；其余规则同 auto。
- `--probe-url` 可选，必须是 http/https URL；为空或不传则使用全局 `probe_latency_url`。
- `--enabled` 支持 `--enabled false` / `--enabled=false`；未传则不出现在请求体中（服务端默认启用）。
- 链的 `filter` 只认 `countries/protocols/source_ids/tags`；`max_latency_ms`、`quality_tiers` 是端口专用过滤轴，出现在链路 create/patch 里服务端会返回 400（`errors[].path` 为 `filter.max_latency_ms` / `filter.quality_tiers`），`pp chains add` 不会发送它们。
- `--dry-run`：只校验参数并打印将要发送的 method/path/JSON body，不发网络请求，也不需要 URL/token；JSON 模式输出 `{"method":"POST","path":"/api/v1/chains","body":{...}}`。
- 不发送 `Idempotency-Key`；不会自动重试。服务端返回 5xx 时请求可能已产生效果也可能没有，手动重试前先用 `pp chains list` 核对。
- 自动链的候选由服务端生成并做端到端探测；`--filter-*` 和 hop 上限只影响候选生成，最终选路由服务端实测结果决定。单次 timeout 不会删除候选，服务端按候选健康与容差选路。
- node 链同样由服务端生成 `前缀 + [landing]` 候选并端到端探测；`--filter-*` 只筛中转不筛落地，`--min-hops`/`--max-hops` 含落地（1=直连），`--candidate-limit` 2..16。落地不可用时明确报错，不换出口、不回落 auto。

```bash
pp chains add --name fixed-a --mode fixed --hops nk_a,nk_b --dry-run --json
pp chains add --name auto-jp --mode auto --filter-countries JP \
  --filter-protocols vmess --filter-source-ids 1 --filter-tags edge \
  --min-hops 1 --max-hops 3 --candidate-limit 8 \
  --probe-url https://example.com/generate_204 --dry-run --json
pp-chain-add --name auto-all --mode auto --dry-run --human
pp chains add --name node-jp --mode node --landing-node-key nk_xxx \
  --min-hops 1 --max-hops 2 --candidate-limit 8 --dry-run --json
```

### chains probe

```
pp chains probe ID [--idempotency-key KEY] [--wait]
                   [--wait-timeout SECONDS] [--poll-interval SECONDS]
```

- `POST /api/v1/chains/{id}/probe` 返回 202 Operation。
- 固定链：探测整条链并更新链健康；Operation `result` 包含 `chain_id` 与 `health`。
- 自动链：探测全部 active 候选路径（端到端），更新候选健康；Operation `result` 汇总各候选结果，详细数据以 JSON 模式查看，或用 `pp chains candidates ID` 查看候选表。单次 timeout 只反映本次探测，不表示候选被删除。
- node 链（含 managed）：探测当前 active 的前缀+落地候选（direct 候选真实直连；中转候选走各自 tag，并由当前引擎代的 path 身份校验后经 `DialChainCandidate` 拨号，待重建旧槽位会被跳过；样本有效期按实际调度层：T1 180s、T2 900s、managed T3 按 T2 900s、显式 T3 2700s；每 tick 先过滤未引用显式链与本轮不可探测落地（缺失/禁用；显式链落地 health 不可用；managed 落地直连 down 仍允许中转）再应用 32 条上限，超限优先最久未测）；Operation `result` 同样返回 `candidates`。managed 链探测不因节点 health down 整轮跳过；直连失败只记 direct 候选路径健康，不阻断中转候选探测与选择；中转成功必须来自近期成功样本（有效期按实际调度层：T1 180s、T2 900s、managed T3 按 T2 900s、显式 T3 2700s）才能恢复落地可达性，失败后旧 EWMA、显式 stale、过期样本都不算。手动 probe 不重新生成候选。
- `Idempotency-Key`、`--wait`、`--wait-timeout`、`--poll-interval` 语义同 `nodes probe`；等待失败/取消/超时 exit 9。
- human 摘要显示 `result.chain_id`、`result.health.state`/`latency_ms` 以及 `result.candidates` 数量；候选明细请用 JSON 或 `pp chains candidates`。

```bash
pp chains probe 1 --idempotency-key chain-probe-1 --json
pp chains probe 1 --wait --wait-timeout 120 --poll-interval 2 --json
pp-chain-probe 1 --wait --human
```

### chains candidates

`pp chains candidates ID [--limit N] [--cursor CURSOR] [--all]`

- `GET /api/v1/chains/{id}/candidates`，返回候选路径及其滚动健康统计（`ChainCandidateList`）。
- `--limit` 1..200；`--all` 分页合并契约同 `nodes list`。
- 候选字段：`slot`、`hops`、`path_key`、`active`、`health{state,latency_ms,ewma_ms,p95_ms,jitter_ms,success_count,failure_count,consecutive_failures,sample_count,last_error,checked_at,stale,source,cooldown_until,updated_at}`。固定链通常没有候选（空列表）；auto/node（含 managed）链返回服务端生成的候选，node 链候选恒以落地节点结尾。
- human 表格列：`SLOT HOPS STATE LATENCY_MS EWMA_MS P95_MS SAMPLES OK FAIL`；有下一页时末尾附 `next_cursor: ...`。

```bash
pp chains candidates 1 --json
pp chains candidates 1 --limit 20 --all --json
pp-chain-candidates 1 --human
```

### ports list

`pp ports list [--limit N] [--cursor CURSOR] [--all]`

- 只对应 `GET /api/v1/entries`。当前 API 只有 `limit` 和 `cursor` 两个 query 参数，CLI 不提供也不伪造任何筛选参数。
- `--limit` 1..200；`--all` 分页合并契约、最大 100 页与重复 cursor 保护同 `nodes list`。

```bash
pp ports list --limit 2 --json
pp ports list --all --json
pp-ports --limit 2
```

human 表格列：`ID NAME LISTEN_HOST PORT MODE STRATEGY ENABLED LISTENER`；有下一页时末尾附 `next_cursor: ...`。

### ports get

`pp ports get ID [--json]`

`ID` 必须为正整数（否则 exit 2）；404 时 exit 5。

```bash
pp ports get 1 --json
pp-port 1 --human
```

### ports add（写操作）

```
pp ports add --name NAME --port PORT --mode random|sticky|specify|chain
             [--listen-host HOST] [--enabled true|false]
             [--strategy rotate|random|least_conn] [--chain-id ID]
             [--category-id ID] [--max-latency-ms MS]
             [--country CC]... [--protocol PROTO]... [--source-id ID]... [--tag TAG]...
             [--dry-run]
```

- `POST /api/v1/entries`，成功返回 201 Entry。只有用户明确要求新增端口时才执行，尤其是真实环境。
- 必填：`--name`（非空）、`--port`（1..65535）、`--mode`。
- 可选：`--listen-host`（不传则由服务端使用默认 `127.0.0.1`）、`--enabled`（支持 `--enabled false` / `--enabled=false`）、`--strategy`、`--chain-id`（正整数）。未传的可选项不会出现在请求体中。
- `--category-id`：把端口放进哪个分类（正整数；不传=未分类）。系统分类只挡住「删除该分类下的端口」和「把端口移出系统分类」，移入是允许的。
- `--max-latency-ms`：延迟门限（1..600000）。带上它才会发送延迟轴，服务端只把「测过速且 `latency_ms ≤ MS`」的节点算候选；**没测过速的节点永远不匹配**。它和四个过滤数组一起构成 `filter`，只有传入任意一项时才发送 `filter`。
  - 例：`--max-latency-ms 500` → `{"filter":{"countries":[],"protocols":[],"source_ids":[],"tags":[],"max_latency_ms":500}}`。
- `pp` 只暴露四个过滤数组和 `--max-latency-ms`；端口过滤的其余轴（`quality_tiers`、`exclude_countries`、`ip_families`、`required_services`）与 `entry.failover` 策略不在 CLI 参数里，需要时直接用 HTTP API 或面板（`pp` 只读命令会原样返回服务端 JSON 中的新字段）。
- 过滤条件：
  - `--country`、`--protocol`、`--source-id`、`--tag` 都是可重复参数，每次一个值，不按逗号拆分（例如 `--country JP --country US --source-id 1 --source-id 2`）。
  - 只有传入至少一个过滤项才发送 `filter`；一旦发送，四个键全部存在：
    `{"countries":[...],"protocols":[...],"source_ids":[...],"tags":[...]}`，未指定的数组为空数组 `[]`。
  - 过滤值不能为空；`--source-id` 为正整数。
- `mode=chain` 建议同时提供 `--chain-id`；缺失时 CLI 只给警告，不复制后端业务规则，最终由服务端校验。`--chain-id` 只能指向显式链：managed 链默认不可见，且被 entry 引用会返回 409。
- `--dry-run`：只校验参数并打印将要发送的 method/path/JSON body，不发网络请求，也不需要 URL/token；JSON 模式输出 `{"method":"POST","path":"/api/v1/entries","body":{...}}`。
- 不发送 `Idempotency-Key`；不会自动重试。服务端返回 5xx 时请求可能已产生效果也可能没有，手动重试前先用 `pp ports list` 核对（避免重复创建）。
- 写操作失败按退出码映射：401→4、409→6、其他 4xx→7、5xx→8。

```bash
pp ports add --name smoke --port 23999 --mode random --dry-run --json
pp ports add --name my-port --port 24000 --mode sticky --enabled false \
  --strategy least_conn --listen-host 127.0.0.1 --country JP --country US --tag edge --json
pp-port-add --name my-chain-port --port 24001 --mode chain --chain-id 3 --dry-run --json
pp ports add --name low-latency --port 24002 --mode random --strategy least_conn \
  --category-id 1 --max-latency-ms 500 --dry-run --json
pp-port-add --name smoke --port 23999 --mode random --dry-run --human
```

### ports probe

```
pp ports probe ID [--idempotency-key KEY] [--wait]
                  [--wait-timeout SECONDS] [--poll-interval SECONDS]
```

- `POST /api/v1/entries/{id}/probe` 返回 202 Operation；通过条目监听器探测，依赖 listener 在运行、条目下有可用账号/目标。如果服务端能接受探测动作但目标不可达，Operation 仍可能 `succeeded` 且 `result.ok=false`——此时退出码是 0，JSON 原样输出，需自行检查 `result.ok`。只有 Operation 状态为 failed/canceled 或等待超时才 exit 9。
- `Idempotency-Key`、`--wait`、`--wait-timeout`、`--poll-interval` 语义同 `nodes probe`。
- entry probe 的 `result` 结构是 `{"entry_id": ..., "ok": true|false, "latency_ms": ..., "error": "...", ...}`；human 摘要显示 `result.entry_id`、`result.ok`、`result.latency_ms`、`result.error`。

```bash
pp ports probe 1 --idempotency-key probe-1 --json
pp ports probe 1 --wait --wait-timeout 60 --poll-interval 1 --json
pp-port-probe 1 --wait --human
```

### ports candidates

`pp ports candidates ID [--json]`

- `GET /api/v1/entries/{id}/candidates`：这个端口**此刻**会用的节点，服务端按请求现算（过滤 ∧ 健康 ∧ 引擎现有出站），不缓存、不定时刷新。两次调用结果可以不同，想再要一份就再调一次。
- 返回 `entry_id`、`mode`、`generated_at`、`engine_checked`、`view_source`、`quality_state`、`quality_source`、`quality_updated_at`、`items[]`（`node_key`、`name`、`protocol`、`country`、`ip_family`、`quality_tier`、`latency_ms`、`health_state`、`checked_at`，按延迟升序、未测速排最后）、`missing_outbound[]`。
- `engine_checked=false`：运行时没提供出站视图，列表只按过滤与健康算，实际拨号还可能被引擎拒掉；`missing_outbound` 是「过滤和健康都过了、但引擎里还没有出站」的节点（下一个引擎重建后才进候选）。
- `view_source`：`runtime` 表示用了运行时已发布的节点路由/健康/质量/出站，`store` 表示运行时视图读不到、回查了存储快照。`quality_state`：`ok`（质量数据可读且当前）、`stale`（最近一次读取失败，继续用上次快照，`quality_updated_at` 给上次成功时间）、`unavailable`（没有任何可用质量快照）、`not_applicable`（该端口没配质量条件）。`quality_source` 为 `runtime/store/none`。`quality_tier` 为 `null` 表示该节点还没评估过质量。
- **503 空态**：端口启用了质量条件而质量数据完全不可用时，接口返回 503 `quality_unavailable`，不是空候选列表，也不会放宽质量筛选；CLI 按 5xx 处理（exit 8），stderr 错误 JSON 里 `code=quality_unavailable`。
- `mode` 是 `chain` 时 `items` 恒为空（走链路，看 `hops`）。未开启 `failover` 的 `specify` 仍按账号 target 严格固定，`items` 为空；**开启 `failover` 的非系统 specify** 返回落地池：`items[]` 另含 `effective_latency_ms`（生效路径延迟）、`exit_ip`/`exit_country`、`occupancy`（本端口其他已启用账号按出口 IP 分组的占用）、`quality_score`、`service_evidence`/`source_missing`，顶层另含 `candidate_count`、`known_exit_count`、`unknown_exit_count` 与 `failover_preview`（逐账号预计 `switch/keep/degraded/waiting_data/unavailable` 与计数，只读预览、不落盘）。`required_services` 要求所选服务的 `node_reachability` 单项新鲜 `pass`；过期/缺失只是证据不足，不等于失败。账号证据（`last_switch`、触发线、待复测等）在 `GET /api/v1/entries/{id}/accounts` 的 `failover` 字段，`pp` 未暴露账号命令，需直接读 API 或面板。
- 普通端口（`random`/`sticky`/`specify` 的 node target）选定的落地节点会自动使用 managed 优化路径；本命令只列落地候选节点、不显示路径。要看某个节点下一条连接会走的路径（只读预测）/直连对比/收益，用 `GET /api/v1/nodes/{key}/access` 或面板的节点详情「自动路径优化」。
- `items` 的健康门禁与实际选路共用 `reachable` 覆盖：落地直连 down 但 managed 链有独立有效端到端样本时仍可入选；延迟/质量层级/IP 版本等其它过滤轴照常生效。
- 只读，不发写请求；节点没测过速时它不会出现在这里——那属于探测节奏（`settings.probe_interval_s`），不是这个命令的问题。

```bash
pp ports candidates 1 --json
pp-port-candidates 1 --human
```

### categories list / add / rename / delete

```
pp categories list [--limit N] [--cursor C] [--all]
pp categories add --name NAME [--dry-run]
pp categories rename ID --name NAME [--dry-run]
pp categories delete ID [--yes] [--dry-run]
```

- `list` → `GET /api/v1/entry-categories`：系统分类排最前；`system: true` 的那个不可删除。
- `add` → `POST /api/v1/entry-categories`：`--name` 1..64 字符，重名返回 409（exit 6）。
- `rename` → `PATCH /api/v1/entry-categories/{id}`：CLI 先从 list 读出该分类的 `revision` 再发 `If-Match`，不让你手抄 revision；分类不存在直接 exit 5，不发 PATCH。
- `delete` → `DELETE /api/v1/entry-categories/{id}`：**必须带 `--yes`**，否则 exit 2 且不发请求——删普通分类不会删端口，只会让这些端口变成「未分类」；系统分类在本地就拒绝（exit 6），连请求都不发。
- `--dry-run` 打印 method/path（rename 还打印 `If-Match`）后退出，不发请求；delete 的 dry-run 不做 `--yes` 检查。

```bash
pp categories list --human
pp categories add --name 日本线 --json
pp categories rename 2 --name JP --json
pp categories delete 2 --yes --json
pp categories delete 1 --yes --json      # 系统分类：exit 6，不发请求
```

### operations get

`pp operations get ID [--json]`

用于查看不带 `--wait` 创建的 Operation，或在 `--wait` 超时后手动续查。`ID` 为服务端返回的 operation id（非空字符串，按路径段编码）。

```bash
pp operations get 'OPERATION_ID' --json
pp-operation 'OPERATION_ID' --human
```

## 字段与协议要点

- 节点列表/详情字段：`key`、`name`、`protocol`、`server`、`port`、`country`、`disabled`、`tags`、`note`、`sources`、`health{state,latency_ms,last_error,checked_at,...}`、`profile`、`quality_tier`、`quality_score`、`quality_reason`、`quality_updated_at`、`next_probe_at`（后五个只读可选）、`revision` 等。`health.state` 枚举：`unknown/healthy/degraded/down`。
- 节点自动访问字段（`GET /api/v1/nodes/{key}/access` 的 `NodeAccessView`）：`node_key`、`state`（`optimized/direct/unmeasured/unavailable/disabled`）、`reason_code`（`transit_faster/direct_faster/direct_unmeasured/transit_unmeasured/within_tolerance_or_dwell/direct_unavailable/landing_unavailable/no_usable_path/pending_engine/not_demanded/no_candidates/cap_exceeded/budget_exhausted/disabled`）、`detail`、`demand`、`managed`、`chain_id`、`chain_enabled`、`candidates_updated_at`、`current`、`direct`、`gain_ms`、`gain_percent`、`candidates[]`、`measured_at`。路径对象（`current`/`direct`）含 `path_key/hops/prefix/direct/selected/latency_ms/ewma_ms/p95_ms/state/sample_count/success_count/failure_count/stale/checked_at/source`；候选对象含 `path_key/hops/prefix/slot/active/selected/health`。`current` 是服务端下一条连接预测（与真实拨号共用只读选择函数，读取不写选择状态/不发事件/不登记需求）；`gain` 只在直连与当前**两侧都满足近期成功样本**（`state=healthy`、`success_count>0`、正延迟、非 stale、`checked_at` 在调度层有效期 `NodeChainCandidateSampleTTL` 内）、同目标同口径时非空，否则双 null 且 `reason_code`/`detail` 给出 direct_unavailable/direct_unmeasured 或“过期/不可比”；过期样本会在 `direct`/`candidates[].health` 中按有效期标 `stale=true`；普通节点无需建链即可看到该视图。冷启动普通端口无候选时首次仍拒绝连接，但会登记有界探索需求，探测成功后新连接才经中转。
- 链路字段：`id`、`name`、`enabled`、`mode`（`fixed/auto/node`）、`hops`（auto/node 为只读选中视图；node 预算按 `candidate_limit×max_hops` 预留）、`filter{countries,protocols,source_ids,tags}`、`min_hops`、`max_hops`、`candidate_limit`、`probe_url`、`landing_node_key`、`candidates_updated_at`、`managed`、`health`、`revision`。固定链 `hops` 是显式配置（1..4 跳）；auto/node 链 `hops` 是当前选中的候选路径，未选出时可为空；`managed=true` 是服务端为普通端口自动维护的节点自动访问链（API/UI 显示名 `node-access:<L>`，库内用保留内部名；用户显式链同名可共存；默认不列在 `/chains`，`include_managed=true` 才返回，PATCH/DELETE 409；与显式 node 链共享 outbound 预算（当前 4096，统一按 `candidate_limit×max_hops` 预留），新增有效引用超预算 409 且不提交；旧库已超额时只允许不增容的净减（禁用/缩容/移走昂贵引用），增加仍拒绝，回到限额后恢复常规校验；显式 node 链更新配置与候选替换原子提交，失败回滚；旧库同名保留名用户链可禁用/改名，managed 自动稳定避让内部名）。
- 自动/node 链候选字段：`id`、`chain_id`、`slot`、`hops`、`path_key`、`active`、`health`；候选健康包含 `state`、`latency_ms`、`ewma_ms`、`p95_ms`、`jitter_ms`、`success_count`、`failure_count`、`consecutive_failures`、`sample_count`、`last_error`、`checked_at`、`stale`、`source`、`cooldown_until`、`updated_at`。
- 端口条目字段：`id`、`name`、`listen_host`、`port`、`enabled`、`mode`（`random/sticky/specify/chain`）、`strategy`（`rotate/random/least_conn`）、`filter{countries,exclude_countries?,protocols,source_ids,tags,ip_families?,max_latency_ms?,quality_tiers?}`、`system_slot`（系统口稳定 key，普通条目为空）、`chain_id`、`category_id`（可空=未分类）、`listener{state,error,since,code?,addr?}`、`revision`。
- 端口分类字段：`id`、`name`（唯一，1..64）、`system`（系统分类不可删除）、`sort_order`、`revision`。删普通分类只把端口 `category_id` 置空，不删端口；系统分类下的端口不可删除、不可移出（409），可以移入。
- 端口候选字段：`entry_id`、`mode`、`generated_at`、`engine_checked`、`view_source`、`quality_state`、`quality_source`、`quality_updated_at`、`items[]{node_key,name,protocol,country,ip_family,quality_tier,latency_ms,health_state,checked_at}`、`missing_outbound[]`；语义见 `ports candidates` 一节。`quality_tier` 为 `null` 表示该节点还没评估过质量；启用了质量条件而质量数据完全不可用时接口返回 503 `quality_unavailable`。
- 节点可达性字段（`GET /api/v1/nodes/{key}/reachability`）：`node_key`、`checked_at`、`status`（`pass/warn/fail/challenge/unknown`）、`items[]{target,name,status,http_status,latency_ms,message,cf_ray}`、`stale`、`stale_reason`（当前只有 `exit_changed`）。`target` 为 `openai/anthropic/gemini/grok`；`http_status`/`latency_ms`/`cf_ray` 无实测值时为 `null`。`stale=true` 表示结果是按旧出口测的、建议重测。尚无结果返回 404（面板显示「尚未检测」）；服务未装配该能力返回 503 `target_unavailable`。检测经该节点当前有效路径（有 managed 优化路径时用其选中的终端 tag，无则直连出站）；结果只供人工判断，不写健康/画像/质量/路径健康、不参与选路；`pass` 不代表任何账号、API Key 或套餐可用。`POST .../reachability-check` 可选 body `{"force":true}`，返回 202 Operation（`kind=node.reachability`，`result={node_key, reachability}`）；结果复用 600s，`force` 只绕过缓存，同节点 10 秒冷却仍生效。
- 设置项：`probe_latency_urls`（心跳地址）与 `probe_ip_urls`（出口 IP 查询地址）各是 1–8 个有序地址，列表权威，`probe_latency_url`/`probe_ip_url` 只是首项镜像；PATCH 只发列表=整组替换并写回首项，只发单值=用该值替换整组，同组两者一起提交返回 400，只改其它设置时保留列表。`pp` 不提供设置管理，改这些值用 HTTP API 或面板。
- Operation 字段：`id`、`kind`（如 `node.probe`、`entry.probe`、`chain.probe`）、`state`（`queued/running/succeeded/failed/canceled`）、`progress{done,total}`、`result`、`error{code,detail}`、时间戳。
- 长操作 202 响应带 Operation JSON 和 `Location`；`Idempotency-Key` 在服务端按 24h 去重。
- HTTP 错误为 `application/problem+json`（RFC 9457）；CLI 仅展示白名单字段 `status/code/title/detail/revision`（412 带 revision）。

## 故障排查

1. exit 2：检查参数拼写、必填项、`--port`/`--limit`/`--min-hops`/`--max-hops`/`--candidate-limit` 范围、`--mode`/`--strategy` 枚举、`--cursor` 与 `--all` 是否冲突、`--hops` 与 `--mode` 是否匹配，以及是否误用了不存在的 `--token`。
2. exit 3：检查 `PROXY_POOL_URL` / `PROXY_POOL_TOKEN` / `PROXY_POOL_TOKEN_FILE` / `PROXY_POOL_CONFIG` 和默认配置文件；确认配置文件权限为 `chmod 600`、没有语法错误、URL 为 http(s) 且无凭据/query/fragment。
3. exit 4：token 无效或缺失；重新确认 token 文件/配置内容（不要把 token 贴到命令或日志里）。
4. exit 5：key、entry id、chain id 或 operation id 不存在或已失效；先 `pp nodes list` / `pp ports list` / `pp chains list` 核对。
5. exit 6：冲突或 revision 不匹配（409/412）；查看 stderr 中的 Problem `revision`。对 managed 链发 PATCH/DELETE 固定返回 409；链路落地不可变/涉及 node 的 mode 转换同样 409。
6. exit 8：网络、TLS、超时、重定向或 5xx；检查 URL、服务状态与网络，再手动重试。`ports candidates` 返回 503 `quality_unavailable` 属于服务端质量数据不可用（不是端口配置错），等下一轮探测或检查质量表读取；`nodes/{key}/reachability` 返回 503 `target_unavailable` 表示进程没装配可达性能力或引擎/出站条件不满足。
7. exit 9：等待的 Operation failed/canceled 或等待超时；用 `pp operations get <id> --json` 查看最终状态/错误，超时后也可继续轮询。
8. 配置权限过宽只产生 stderr 警告，不影响请求；请尽快修正权限。

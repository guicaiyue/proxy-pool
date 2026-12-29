# 端口去模式化与链路收敛

状态：已实施并发布（`v2026.12.29`，2026-12-29 上线）；方案完成于 2026-12-28。复核完成。

## 目标模型

端口只有过滤条件、策略（`rotate` 默认 / `random` / `least_conn`）和可选的自动换绑（`failover`）。
账号只有一个可选属性：指定节点。链路只剩系统自动维护的访问路径（managed node 链），用户不可建、不可管理（`/snapshot` 仍带 managed 链行，见下）。

| 请求 | 选节点 |
|---|---|
| 不带账号 | 按端口策略在过滤后的节点池里选 |
| 带账号，未指定节点 | 按「端口 ID + 用户名」哈希固定（原 sticky） |
| 带账号，指定了节点 | 走该节点；不可用时，开了 `failover` 则换绑，否则报错，不退回节点池 |

### 认证

| 端口 | 请求 | 结果 |
|---|---|---|
| 没有任何账号 | 带或不带凭据 | 匿名放行，忽略凭据 |
| 有账号 | 不带凭据 | 匿名放行 |
| 有账号 | 凭据正确 | 按账号规则选节点（指定节点，否则哈希） |
| 有账号 | 用户不存在、已停用或密码错误 | 拒绝 |

- SOCKS5：有账号的端口上，客户端同时支持两种方式时，改为选用户名密码。
- HTTP CONNECT：有账号的端口上，有 `Proxy-Authorization` 就校验，没有就按匿名处理。匿名放行后不再返回 407，依赖 407 才发凭据的客户端（常见于浏览器）会变成匿名请求。

### 自动换绑

- 开关仍在端口上，默认关，与策略无关。系统端口也允许开启。
- 只作用于指定了节点的账号。未指定节点的账号靠哈希自然换节点。
- 现有触发条件、排序、最低重复率和切换历史不变。`auto_assign`（自动挑选节点）对所有端口开放。

## 线上现状（2026-12-28 查询 `v2026.12.28`）

- 13 个端口：10 个 `random`（含 8 个系统端口）、3 个 `specify`，没有 `sticky` 和 `chain`。
- 12 个账号全部在 3 个 `specify` 端口（ID 5、9、12）上，目标都是节点。`random` 端口没有账号。
- 3 个 `specify` 端口都没开 `failover`。
- 没有手建链路。

升级后的行为变化：端口 5、9、12 监听 `0.0.0.0`，将接受匿名连接。现有带账号的客户端行为不变。

## 数据迁移（`0008` + `0009`）

`entries.mode` 带 `CHECK`，`chain_id` 带外键和索引。重建 `entries` 表时外键开启会级联删除账号，
所以**不重建表**：两列保留为废弃列，`mode` 恒写 `'random'`，`chain_id` 恒为 `NULL`。

`0008_entry_mode_removal.sql` 只处理端口行：
1. `strategy` 为空的端口写 `rotate`，其余保留原值。
2. 全部端口 `mode='random'`、`chain_id=NULL`。

账号目标转换在 `ensureColumns` 补出 `chains.mode`/`landing_node_key` 之后由 Go 的
`migrateLegacyChainAccountTargets` 完成（不重建表、不丢账号）：
1. 指向 `fixed` 链的账号目标改为该链的最后一个 hop（出口节点）。
2. 指向 `node` 链的账号目标改为该链的 `landing_node_key`。
3. 指向 `auto` 链或悬空链的目标清空。

`0009_manual_chain_removal.sql` 在账号目标转换之后执行：删除 `managed=0` 的链及其候选、
候选健康与 `target_health` 行；只保留系统维护的 managed 链（该 SQL 前缀为 9，`Open` 先跑
≤0008 的 SQL 迁移，再跑 Go 账号迁移，最后跑 0009）。

回滚必须同时恢复数据备份。旧版本读迁移后的库会把原 `specify` 端口当作随机端口（`mode` 列恒为
`'random'`），账号出口会改变且不报错。

## 接口变更（不做兼容）

- `Entry`：删除 `mode`、`chain_id`；`EntryMode` 类型删除。
- `Account.target`：只剩 `{node_key}`，所有端口上都可选。
- 删除 `/chains*`（步骤 3）。节点路径仍用 `GET /nodes/{key}/access` 查看。
- `/snapshot` 仍返回 `chains`（现在只剩 managed 链）与 `counts.chains`；`GET /nodes/{key}/access`
  仍带 `chain_id`/`managed`。用户没有链路管理入口，但快照与节点访问视图并未完全隐藏 managed 链。
- `auto_chain_probe_interval_s` 的独立探测 job 已删除；设置键保留，改作 node 链候选慢刷新周期的基础间隔
  （慢刷新为 `max(10 × 间隔, 600s)`，0 时复用 `probe_interval_s`）；路径样本有效期仍按落地 tier 推导。

## 主要风险

- **节点访问调度器**（`app/node_access_*`）按 `specify` 分支选择准入判断。改为：所有端口的节点池都参与调度，
  开了 `failover` 的端口用 `domain.Admits`，其余用 `domain.SelectEntryCandidates`；指定节点账号的落地需求不再限定端口类型。
  这部分经过多轮复核，现有回归测试只允许按新模型改写输入，不得删断言。
- **候选视图**：所有端口返回节点池；开了 `failover` 时附加账号影响预览。

## 实现备注（与初版方案的差异）

- 认证按「端口是否存在任何账号行」判定（含已停用账号）：只有停用账号的端口仍按有账号处理，匿名可连，
  提供凭据会被拒绝。
- 候选视图的 `items` 对所有端口统一走 `domain.SelectEntryCandidates`；`failover` 只额外附带
  `failover_preview`，不再使用原 `specify` 落地池的 `RankCandidates` 行与逐候选 `occupancy` 字段
  （`source_missing` 仍按来源是否为空计算）。
- `RetestOnce`、`DecorateAccounts` 与 `admitNodeTarget` 随 `failover` 一起覆盖所有端口（含系统端口），
  不再限于 `specify`。
- `/snapshot` 仍返回 `chains`（仅 managed 链）与 `counts.chains`；`GET /nodes/{key}/access` 仍带
  `chain_id`/`managed`。
- `auto_chain_probe_interval_s` 的独立探测 job 已删除；设置键保留，只用于 node 链候选慢刷新周期。

## 分工与顺序

| 步 | 内容 | 依赖 |
|---|---|---|
| 1 | 后端模型：`openapi.yaml` 与生成物、domain、store 迁移、runtime、entry 认证、app | 无 |
| 2 | 前端端口与账号界面、mocks、`pp` CLI 与其测试 | 1 的契约 |
| 3 | 删除手动链路与 `auto` 链：后端、链路页面、节点页链路区块、`pp chains` | 1、2 |
| 4 | 文档（`docs/*.md`、README、AGENTS.md、skill） | 3 |
| 5 | 独立子代理复核 | 4 |

步骤 1 的包之间耦合紧，由一个子代理完成。

## 验收

- `make check`、`make e2e`、前端 `pnpm e2e`、`make build`、`make check-skill`、`make image-smoke` 通过。
- 新增测试：认证表四行（SOCKS5 与 HTTP）、三种选节点路径、指定节点故障时开关 `failover` 两种结果、迁移转换账号链路目标（fixed→出口节点、node→落地、auto/悬空清空）。
- 用线上库副本跑一次迁移：13 个端口、12 个账号目标保持不变（线上目标本来就是节点）。

不含提交、推送和部署。

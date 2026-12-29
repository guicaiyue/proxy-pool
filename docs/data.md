# data-probe 层：SQLite store、source 抓取/转换、probe

本文件记录 `backend/internal/adapters/{store,source,probe}` 的实现约定、表结构、转换范围与限制，以及与 `internal/app` / `internal/domain` 的对齐点。实现按 `docs/REFACTOR.md` 与 `internal/app/ports.go` 的端口定义完成。

## 1. store（`internal/adapters/store`）

`Store` 直接实现 `app.Store`（编译期断言 `var _ app.Store = (*Store)(nil)`）。

### 1.1 打开、连接池与 PRAGMA

`Open(dataDir, opts...)`：

- `dataDir` 与所有父目录以 `0700` 创建并强制 `chmod 0700`；数据库文件 `dataDir/pool.db` 强制 `0600`（`-wal`/`-shm` 存在时也设为 `0600`）。
- 写连接池：`SetMaxOpenConns(1)`、`SetMaxIdleConns(1)`。DSN：
  `file:...pool.db?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(1)&_txlock=immediate`
- 读连接池：默认最多 4 连接（`WithReadMaxConns(n)`），`_pragma=query_only(1)` + `busy_timeout(5000)` + `foreign_keys(1)`，WAL 下可并发读。
- `Open` 末尾确保 `settings/control` 行存在（首次运行生成 32 字节 pepper，经 hex 文本存进 settings 文档）。pepper 仅通过 `GetSettings` 返回给应用层，不进入 API JSON（`domain.Settings.Pepper` 为 `json:"-"`）。
- `Store.Tx(ctx, fn)`：在写连接上开 `BEGIN IMMEDIATE` 事务，回调收到绑定该事务的 `*Store`（其读写都走同一 `*sql.Tx`，能读到未提交写）。回调返回错误或 panic 回滚；禁止嵌套事务。
- 错误映射：`sql.ErrNoRows → domain.ErrNotFound`；SQLite UNIQUE/PRIMARY KEY 冲突 → 包装 `domain.ErrConflict`；FOREIGN KEY/CHECK/NOT NULL → 包装 `domain.ErrInvalid`。所有带 `expectRevision` 的方法在不匹配时返回 `*domain.PreconditionError{Revision: 当前 revision}`（`errors.Is(err, domain.ErrPrecondition)` 为真），由 app 映射为 412。

### 1.2 迁移

- 内嵌 `migrations/*.sql`（`go:embed`），`schema_migrations(version, name, applied_at)` 记录已应用版本，`PRAGMA user_version` 同步为最大版本号。
- 每个迁移文件在单独事务中执行（modernc sqlite 支持单次 Exec 多语句）。重复 `Open` 幂等。
- `0002_dns_geo.sql` 之后由 `ensureColumns` 幂等补齐旧库缺失列（`nodes.dns_servers` 与 `node_profiles` 的 `latitude/longitude/network_type/geo_source/hosting/proxy`），因此部分升级过的旧库也能安全打开。
- `0003_auto_chain.sql` 后由 `ensureColumns` 幂等补齐 `chains.mode/filter/min_hops/max_hops/candidate_limit/probe_url`；新增 `chain_candidates` 与 `chain_candidate_health` 表（`IF NOT EXISTS`）。node 链新增 `chains.landing_node_key`、`chains.candidates_updated_at`（`ensureColumns`），以及 `0004_node_quality.sql` 的 `node_quality_state` 表。**2026-12-25**：节点自动访问新增 `chains.managed`（`ensureColumns` 幂等补列，`INTEGER NOT NULL DEFAULT 0`），同落地唯一由 `ensureIndexes` 的部分唯一索引 `(landing_node_key) WHERE managed=1` 保证（应用层再兜底）。
- `0005_entry_categories.sql` 建 `entry_categories` 表与「系统分类唯一」的部分唯一索引；`entries.category_id` 由 `ensureColumns` 幂等补列（`REFERENCES entry_categories(id) ON DELETE SET NULL`），索引由 `ensureIndexes` 建。库打开后 `ensureSystemCategory` 幂等播种系统分类（按 `system = 1` 认，不按名字）。
- 永久系统口：`entries.system_slot` 由 `ensureColumns` 幂等补列（`TEXT NOT NULL DEFAULT ''`），`system_slot <> ''` 的部分唯一索引由 `ensureIndexes` 建；旧库打开时 `ensureSystemCategory` 把系统分类里最早的一条无槽位条目认成 `low_latency`（只认一次，已有 `low_latency` 时不再动）。八个槽位由 `EntryService.EnsureSystemEntries` 在启动时按槽位幂等补齐（旧库升级只补缺失的槽位，已有槽位的名称/过滤/端口不动；`high_quality` 追加在槽位末尾，拿到系统窗口里第一个空闲端口）。
- `0006_node_reachability.sql` 建 `node_reachability` 表（`IF NOT EXISTS`，无 `ensureColumns` 补列）。它只存按需「检测 AI 入口」的最新结果，不参与选路；表结构与语义见下方 `node_reachability` 小节。
- `0008_entry_mode_removal.sql`（SQL）+ `migrateLegacyChainAccountTargets`（Go）：端口去模式化。`entries.mode`/`chain_id` 保留为废弃列（`mode` 恒 `'random'`、`chain_id` 恒 `NULL`），空 `strategy` 写 `rotate`；`entries` 表不重建，避免外键级联删除账号。账号的链路目标在 `ensureColumns` 补出 `chains.mode`/`chains.landing_node_key` 之后由 Go 迁移改为节点（`fixed` 取最后一个 hop，`node` 取 `landing_node_key`，`auto`/悬空清空）。`Open` 分两次执行 SQL 迁移：先跑 ≤0008，再跑账号目标迁移，最后跑 0009。
- `0009_manual_chain_removal.sql`：删除 `managed=0` 的手动链及其 `chain_candidates`、`chain_candidate_health` 与 `target_health` 行；只保留系统维护的 managed node 链。
- 手动节点来源（Go 迁移 `migrateSourcesKindSchema`，`migrate_sources.go`）：`0001` 给 `sources.kind` 加了 `CHECK (kind IN ('url','file'))`，SQLite 不能改 CHECK，因此在 SQL 迁移与 `ensureColumns`（补 `sources.content TEXT NOT NULL DEFAULT ''`）之后，对单条固定连接关掉 `PRAGMA foreign_keys` 重建 `sources`（建 `sources_new` → 复制 → 删 `sources` → 重命名 `sources_new`，从不重命名 `sources` 本身，故 `source_runs/source_nodes` 的 FK 引用不变、不级联删子行），新表**去掉 `kind` CHECK**，之后跑 `PRAGMA foreign_key_check` 确认无违规并恢复 `foreign_keys=ON`。幂等：DDL 已无 kind CHECK 时直接跳过。回滚到不含 manual 的旧二进制时，已存在的 `kind='manual'` 行不会被删，但旧版 `Validate`/Fetch 会拒绝该 kind（手动刷新失败、存量节点保留）。
- `0001_init.sql` 表清单：

| 表 | 关键列 / 约束 |
| --- | --- |
| `settings` | `key` PK（`control` 行存 JSON 文档：pepper + 全部 typed settings） |
| `sources` | `name` UNIQUE，`kind`（`url/file/manual`，SQL 无 CHECK、由 `domain.Source.Validate` 校验），`url`（manual 存空串），`content`（manual 的内联节点正文，其余为空串），`schedule_interval_s`（manual 恒 0），`priority`，`options` JSON，`headers` JSON（密钥，仅 `json:"-"` / `GetSourceHeaders` 暴露），`etag/last_modified/last_run_id/last_sha256/last_ok_at/node_count/next_attempt_at/last_error`，`revision` |
| `source_runs` | `id` 自增，`state IN (queued,running,applied,suspect,approved,failed,not_modified)`，`trigger_kind`，`started_at/finished_at`，`fetched_bytes`，`sha256`，`node_count/prev_node_count`，`diff` JSON，`skipped` JSON，`error`，`not_modified`，`etag/last_modified`，`candidate_nodes` JSON（staged） |
| `source_nodes` | PK `(source_id,node_key)`；`present`、`position`、`record`（`domain.NodeRecord` JSON）、`config_hash`、`first_seen_at/last_seen_at/last_run_id` |
| `nodes` | `node_key` PK；`name/protocol/server/port`、`transport`/`security` JSON、`config` JSON（归一化 outbound，无 tag）、`country/country_source`、`disabled`、`tags`、`note`、`dns_servers` JSON（节点级覆盖，空数组清除）、`first_seen_at/last_seen_at/updated_at`、`revision` |
| `chains` | `name` UNIQUE，`enabled`，`hops` JSON（当前选中路径的只读视图，可为空），`mode`（仅 `node`），`filter` JSON，`min_hops`，`max_hops`，`candidate_limit`，`probe_url`，`landing_node_key`（必填、不可变），`candidates_updated_at`，`managed`（现存行均为 1，程序按需维护的节点自动访问链；部分唯一索引 `(landing_node_key) WHERE managed=1`），`revision`；新列由 `0003`/`ensureColumns` 补齐，手动链由 `0009` 删除 |
| `chain_candidates` | `id` 自增；`chain_id` FK→chains ON DELETE CASCADE；`slot`（engine 候选槽位）；`hops` JSON；`path_key`；`active`；`created_at/updated_at`；UNIQUE `(chain_id,path_key)` 与 `(chain_id,slot)` |
| `chain_candidate_health` | PK `(chain_id,path_key)` FK→chains ON DELETE CASCADE；`state IN (unknown,healthy,degraded,down)`；`latency_ms/ewma_ms/p95_ms/jitter_ms/success_count/failure_count/consecutive_failures/sample_count/last_error/checked_at/stale/source/cooldown_until/recent_samples/updated_at`；`recent_samples` 为最近 20 次探测 `{at,latency_ms,ok}` JSON（`ensureColumns` 补列） |
| `node_quality_state` | PK `node_key` FK→nodes ON DELETE CASCADE；`tier`（1/2/3，T1 高价值/T2 普通/T3 不可用）、`quality_score`、`purity_norm`、`stability_norm`、`bandwidth_mbps`（可空，当前未采集）、`last_probe_at`、`last_tier_change_at`、`reason`、`updated_at` |
| `entry_categories` | `name` UNIQUE，`system`（0/1，`system = 1` 部分唯一索引保证只有一个），`sort_order`，`revision`；系统分类删不掉，删普通分类只把条目置为未分类 |
| `entries` | `port` 1..65535，`strategy`（`rotate/random/least_conn`），`filter` JSON（`countries/exclude_countries/protocols/source_ids/tags/ip_families/max_latency_ms/quality_tiers/required_services`），`failover` JSON（`0007`，可空，任意端口可设），`system_slot`（`low_latency/hk/sg/tw/us/jp/other/high_quality`，普通条目为空，非空值部分唯一），`category_id` FK→entry_categories ON DELETE SET NULL，`listener_state/listener_error/listener_since`，`revision`；`mode`（废弃列，恒 `'random'`）与 `chain_id`（废弃列，恒 `NULL`）仅为兼容旧 schema 保留 |
| `accounts` | `entry_id` FK→entries ON DELETE CASCADE，`username`，`password`（明文列，仅 Reveal/认证用），`enabled`，`target_kind`（`node` 或空）、`target_node_key`（可选指定节点），`target_chain_id`（废弃列，恒 `NULL`），UNIQUE `(entry_id,username)`，`revision` |
| `account_failover_switches` | `0007_port_pool_failover.sql`：每次自动换绑追加一行，`entry_id`/`account_id` FK ON DELETE CASCADE、`old_node_key`、`new_node_key`、`reason`、`basis`、`created_at`；当前绑定仍只在 `accounts.target_*` |
| `target_health` | PK `(target_kind,target_id)`，`target_kind IN (node,chain)`，`state IN (unknown,healthy,degraded,down)`，`latency_ms/checked_at/success_streak/fail_streak/last_error/stale/source/cooldown_until` |
| `node_profiles` | `node_key` PK FK→nodes ON DELETE CASCADE；`exit_ip/country/city/asn/org`、`latitude/longitude`（可空）、`network_type`（residential/datacenter/mobile/proxy/unknown）、`geo_source`、`hosting/proxy`，`purity_score/purity_label/purity_factors/purity_rules_version`，`updated_at` |
| `operations` | `id` PK，`state IN (queued,running,succeeded,failed,canceled)`，`progress_done/progress_total`，`result`/`error` JSON，`idempotency_key`（非空唯一部分索引），时间列 |
| `events` | `seq` 自增，`type`，`data` JSON，`at` |
| `logs` | `seq` 自增，`at`，`level`，`message`，`attrs` JSON（`app.Store.AppendLog/ListLogs` 需要；REFACTOR 表清单外的补充） |
| `zones` | `country` PK，`zone`，`updated_at` |

时间统一存固定宽度 UTC 文本 `2006-01-02T15:04:05.000000000Z`，可直接按字典序比较；Go 侧暴露 `time.Time`/`*time.Time`。

#### `node_reachability`（`0006_node_reachability.sql`）

| 列 | 约束 / 语义 |
| --- | --- |
| `node_key` | PK，`REFERENCES nodes(node_key) ON DELETE CASCADE`；每节点只有一条最新结果（重测覆盖，无历史表） |
| `checked_at` | 探测实际完成的时间；缓存复用（600s）按它判断，所以重启后仍可复用 |
| `status` | `CHECK (status IN ('pass','warn','fail','challenge','unknown'))`，是 `items` 的聚合结果 |
| `items` | JSON 数组（`DEFAULT '[]'`），元素为 `domain.ReachabilityItem`：`target`、`name`、`status`、`http_status`、`latency_ms`、`message`、`cf_ray`；无实测值时 `http_status`/`latency_ms` 是 JSON `null`（不写 0），`cf_ray` 缺失时省略 |
| `exit_ip` / `exit_country` | 检测时的出口 IP 与**选路用出口国家**（配置国家优先，缺失时用实测国家）；读取时与节点当前出口比较，不同则结果标记 `stale=true` / `stale_reason=exit_changed`，不删除行、不改写列 |
| `updated_at` | 行写入时间（store 时钟）；domain 记录里没有这个字段 |

- 写入用 `ON CONFLICT(node_key) DO UPDATE` 覆盖（`PutNodeReachability`），`items` 以规范化 JSON 存，空 `status` 落为 `unknown`。
- 节点删除级联清掉结果；节点列表不联表，不新增列表请求。
- **不落库的字段**：`stale`、`stale_reason` 是读取时计算的；`exit_ip`/`exit_country` 落库但不下发 API。该表与节点健康、`node_profiles`、`node_quality_state` 无写入关系，也不进周期 sweep。**2026-12-25**：检测请求经落地当前有效路径（有 managed node 链时用其选中的终端 tag，否则 `n:` 直连 tag；经 runtime `DialNodeAccess` 或等价接口），不写回任何 health/path health。

#### `entries.failover` 与 `account_failover_switches`（`0007_port_pool_failover.sql`）

- `entries.failover`：JSON 文本，空串表示关闭。值为 `EntryFailover`（`rank_by`、`minimize_reuse`、可选 `country_order`）；任意端口（含系统端口）可设置，只作用于指定了节点的账号。开启前已有绑定不批量迁移，关闭后指定节点的账号严格固定，未指定节点的账号仍按「端口 ID + 用户名」哈希换节点。
- `account_failover_switches`：追加式历史，不随账号/端口删除保留孤儿；`ApplyAccountFailoverSwitches` 在一个事务内校验端口 revision、每个账号 revision/旧 `target` 并写入新 `target` 与历史行，任一不符返回冲突且整批回滚；`LatestAccountFailoverSwitches(entryID)` 取每个账号最新一行供账号视图展示，`ListAccountFailoverSwitches(accountID, limit)` 取该账号历史。历史行不含密码或目标网站内容。
- 服务证据不新增表：`FailoverService.RefreshServices` 每次从 `node_reachability` 读取单项 `items`，只有记录出口 IP/国家与节点当前出口一致且样本在 `reachabilityResultTTL`（600s）内才进入 runtime 服务索引。

### 1.3 与 app/domain 对齐的语义

- `Source`：`UpdateSource` 持久化全部配置 + `State` + `Headers`，revision 每次 +1；`DeleteSource` 按 `expectRevision` 校验后级联删除 `source_runs/source_nodes`，并重算受影响节点。
- `Source.Headers` 为只写密钥：`CreateSource/UpdateSource` 将 `Headers` 存入 `sources.headers`，`GetSourceHeaders` 返回该 map；`GetSource` 返回的 `Source.Headers` 也会被填充（`domain` 标签 `json:"-"` 保证 API 不输出；API 只输出 `options.header_names`）。
- `SourceRun`：`CreateSourceRun` 自增 ID、持久化 `CandidateNodes`（`candidate_nodes` 列）与 diff/skipped，并按源只保留最新 50 条 run（`DefaultRunRetention = 50`）。`GetSourceRun/ListSourceRuns` 不返回候选节点内容（内部仍可由 `ApplySourceRun` 读取；`GetSourceRun` 内部加载候选以支持 `UpdateSourceRun` 不丢 staged 数据）。
- `ApplySourceRun(sourceID, runID)`：
  1. 事务内读取 run 的 `CandidateNodes`；空/重复 node_key 返回 `domain.ErrInvalid`。
  2. 与本源当前 `present=1` 节点做 `domain.DiffNodes`，写回 run.diff。
  3. 更新 `source_nodes`（先全量 `present=0`，再 upsert 候选为 `present=1`，保留 `first_seen_at`）。
  4. 节点有效配置按 `sources.priority ASC, sources.id ASC` 小者胜：对受影响 key 重算 `nodes` 行（name/protocol/server/port/transport/security/config/country；`country_source='manual'` 时不被源覆盖）；用户字段 `disabled/tags/note` 保留。
  5. 不再被任何源提供且**未被引用**的节点删除（级联 profile/health/清 accounts 目标）；被引用（accounts 的 node target）的节点保留并列入 `Protected`；端口只通过过滤条件引用节点，managed 链不锁定节点。旧来源移除后，后续一次 apply 会重新评估所有曾由该源提供的节点，因此解除引用后下一次 apply 会删除孤立节点。
  6. 返回 `app.SourceApplyResult{Diff, Protected, NodeCount=len(Candidates)}`；run 状态由调用方（app）维护。
- `SourceNodeRecords(sourceID)` 返回 `present=1` 的 `domain.NodeRecord`。
- 节点读取：`GetNode/ListNodes` 返回 `domain.Node`（含 `Health` 默认 `unknown`、`Profile` 若存在、`Sources` 全部 source 引用含 present 标志）。`Config` map 内数字以 `json.Number` 保留原样。`ListNodeConfigs/GetNodeConfig` 供 engine 使用，`SourceIDs` 仅含 `present=1` 的来源。
- `ListNodes` 过滤器映射：`Query`（name/node_key/server LIKE，转义 `%_\`）、`Country`（大写）、`Protocol`、`SourceID`（present=1 存在子查询）、`Health`（`unknown` 同时匹配无 health 行与 state=unknown）、`Tag`（`json_each(tags)`）、`Disabled`。游标为 `base64url("k:"+last_node_key)`，按 `node_key` 稳定排序，`limit` 1..200（0 默认 50），取 `limit+1` 判断 next_cursor。
- `UpdateNode/UpdateNodesBulk`：仅持久化可变字段（name/disabled/tags/note/country/country_source）；有变化时 revision+1；`UpdateNodesBulk` 整体事务，任一 key 不存在则全部回滚。
- `SetEntryListenerStatus` 不升 entry revision（REFACTOR 契约要求）。`UpdateEntry/DeleteEntry/CreateAccount/UpdateAccount/DeleteAccount/DeleteChain` 均按 `expectRevision` 返回 `*domain.PreconditionError`。
- 候选写入：`ReplaceNodeChainCandidates(ctx, chainID, expectRevision, candidates, refreshedAt)` 在同一事务内先核对链 revision（与期望不符返回 `*domain.PreconditionError`），再写候选与刷新时间；过期快照（例如缩容前的 catalog 刷新）冲突拒绝，不覆盖新候选。`CreateChainWithCandidates`（创建+候选+刷新时间）单事务提交，失败不残留空链。
- `ReplaceChainCandidates(ctx, chainID, candidates, refreshedAt)` 是 `ReplaceNodeChainCandidates` 的底层实现：在同一个事务（复用 `inTxOrSelf`）内按 `chain_id` 替换候选行并保留同一 `(chain_id,path_key)` 的健康；`refreshedAt` 非 nil 时同事务写 `chains.candidates_updated_at`（`RowsAffected==0` 视为 `ErrNotFound`），打戳失败会让整笔替换回滚，旧候选、旧刷新时间与健康记录保持原样；非 nil 的零时间直接 `ErrInvalid`。`ListChainCandidates` 返回候选及其 `ChainCandidateHealth`；`GetChainCandidateHealth` 返回 `PathHealthIndex`，`SetChainCandidateHealth` 按 `(chain_id,path_key)` upsert 并保留累计计数；删除 chain 时级联清理。候选 `PathKey` 由 hop 序列规范化哈希得出，候选替换/重排不应丢失同一路径的统计。
- 节点自动访问：`chains.managed=1` 的 managed node 链由 `app.NodeAccessService` 维护（见 §2.4）；`store.ListChains` 返回全部链，`/snapshot` 的 `chains` 即这些 managed 链；没有链路管理 API。删除 managed 链级联清候选/健康。`NodeAccessView` 不落库：`app.NodeAccessService.View` 组合 managed 链候选/健康、runtime 当前选择（`CurrentNodeChainPath`/`NodeAccessRuntimeView`）、直连候选与收益；`current` 来自 runtime 当前状态，无状态时回退同一纯选择函数；`gain_ms/gain_percent` 只在直连与当前**两侧都满足近期成功样本**（`domain.CandidateSampleLatency`：state=healthy、success_count>0、正延迟、非 stale、checked_at 在调度层有效期 `NodeChainCandidateSampleTTL` 内（T1 180s、T2 900s、managed T3 按 T2 900s），同目标同口径，优先 EWMA>0 否则 latency_ms）时计算，否则双 null；失败/degraded、显式 stale、过期样本都会令 `reason_code` 退为 `direct_unavailable`/`direct_unmeasured` 且在 `detail` 说明原因，历史 EWMA/P95 仅保留作统计/评分。managed 链库内名为保留前缀 `__node_access__:<L>`，API/UI 经 `app.ChainDisplayName` 显示 `node-access:<L>`。
- 密码：`accounts.password` 明文列；`domain.Account` 无密码字段；`SetAccountPassword` 不改 revision；`RevealAccountPassword` 仅返回密码字符串（审计事件由 app 发布）。
- `PutZones` 为整表替换（保留传入集合，删除未传入的 country）。
- `Settings`：`GetSettings` 返回含 Response 隐藏 pepper 的文档；`UpdateSettings` 精确比对 revision（不匹配返回 `*domain.PreconditionError`），mutate 返回错误则不落盘；revision 为文档规范化 JSON 的 sha256 截断（`set_` 前缀），未改动时保持稳定。探测地址列表与单值镜像的存储规则：`probe_latency_urls` / `probe_ip_urls` 是权威列表，`probe_latency_url` / `probe_ip_url` 是首项镜像；`normalizeProbeDoc` 在读、写和 revision 计算前统一规范化（列表去空白、按原顺序去重，列表为空才回落到单值），所以 revision 与返回的文档始终一致。**旧库升级**：`decodeSettings` 先把列表置空再解码，旧文档只有单值时用原单值构造单元素列表，不会被新默认列表覆盖；没有单值的极旧文档才回落到默认。PATCH 的组冲突（同组列表与单值同时提交）在 `SettingsService.Patch` 里先于写入拒绝（400），只改其它设置时列表保持不变。
- `Operations`：`ListOperations` 使用 offset 游标（`base64url("off:"+n)`），按 `created_at DESC, id DESC`；`FindOperationByIdempotencyKey` 空 key 返回 `false`；`result/error` 以 JSON 持久化（`json.Number` 解码）。
- `Events/Logs`：`AppendEvent` 返回带 `Seq` 与默认 `{}` Data 的事件；`ListEvents` 按 `seq ASC`；`LatestEventSeq` 空表返回 0；`ListLogs` 支持 `level` 过滤与 `after` 排他游标。
- 维护辅助方法（非接口）：`PruneOperationsBefore/PruneEventsBefore/PruneLogsBefore`。

### 1.4 并发与限制

- 写事务串行（写池 1 连接 + immediate），读池并发只读；`go test -race` 覆盖并发读写。
- `DeleteSource`/`ApplySourceRun` 会逐个重算受影响节点，节点量很大时是 O(n) 查询，必要时后续可批量化。
- `nodes` 与 `source_nodes` 之间无外键（保持合并/删除顺序可控），清理在事务内手工完成；`node_profiles` 对 `nodes` 有级联删除。
- 没有 outbox、没有哈希映射表（未指定节点的账号按「端口 ID + 用户名」由 domain HRW 无状态计算）。

## 2. source（`internal/adapters/source`）

实现 `app.SourceFetcher`（`*Fetcher`）与 `app.Converter`（`*Converter`）。

### 2.1 Fetcher

- HTTP/HTTPS（`SourceKindURL`）：
  - 仅 `http`/`https`；超时来自 `Options.TimeoutMS`（0 → 20s），大小上限 `Options.MaxBytes`（0 → 4MiB），`io.LimitReader(max+1)` 超限即报 `too_large`。
  - 条件请求：`If-None-Match`（`req.ETag`）、`If-Modified-Since`（`req.LastModified`）；仅 `200`（返回 body）与 `304`（`NotModified=true`，空 body）被视为成功；其余状态返回 `FetchError{Class: http_status, Status, Temporary}`。
  - 请求头：`req.Headers` 逐项设置（`Host` 走 `Request.Host`）；URL 内嵌 userinfo 在无 `Authorization` 时转 Basic；`User-Agent` 取 `Options.UserAgent`，空则 `proxy-pool/1.0`。
  - 重定向：最多 3 跳（可配 `MaxRedirects`），每跳目标必须是 http/https，否则 `redirect` 错误。
  - 响应 `ETag/Last-Modified` 返回给 app 更新 source state；`SHA256` 为 body 的 hex。
- 文件（`SourceKindFile`，需 `Fetcher.AllowFiles=true`）：
  - 仅绝对路径（或 `file://` URL），`FileRoots` 非空时限制在根目录内；目录/越界分别报 `file_denied`，缺失 `file_not_found`，权限 `file_denied`。
  - 计算弱 ETag `W/"<modtime-ns>-<size>"` 与 `Last-Modified`；`req.ETag` 相等时返回 `NotModified`。
- 手动内联节点（`SourceKindManual = "manual"`）：
  - 正文存 `Source.Content`（≤1MiB 且非空白，URL 允许空串）；**不调用 Fetcher**（`refreshOnce` 直接取 `[]byte(Content)`，不经 `GetSourceHeaders`，仍写 sha256 blob 与 source_runs 差值）。
  - `schedule_interval_s` 在 Create/Update/`applySourceDefaults` 强制为 `0`（scheduler 跳过 `<=0` 的来源），`next_attempt_at` 置空，失败后也不设周期重试。
  - 手工编辑视为明确意图：**不触发 `IsSuspectDrop` suspect 保护**，改少节点也直接应用。
  - `SourceService.Create`/`Update` 在落库前先用 Converter 试转 `Content`，无法转出可用节点返回 400（`source.content` 字段错误）且不保存坏内容；启用的 manual 来源在 Create/Update 成功后立即 `Refresh`（`trigger="create"/"update"`）并返回刷新后的最新 source（含新 revision/state），也可继续手动刷新。删除来源与 URL 来源一样按引用保护清理节点。
- 错误分类：`FetchError{Class, Status, Temporary, RetryAfter, Message, Err}`；错误信息不含 URL/headers/密码/完整路径。`ClassifyFetchError(err) (class, retryable)` 供调度退避使用。
- 退避（`backoff.go`）：基于 `github.com/cenkalti/backoff/v7`，1m 起步、30m 上限、×2、±20% 抖动；`RetryDelay(attempt)`、`NextAttempt(now, attempt)`、`NextAttemptAfterFailure(now, attempt, err)`（永久错误返回零时间）。
- 测试使用 `httptest` 与临时文件，不访问外网。

### 2.2 Converter（clash2singbox 实际用法与支持范围）

依赖 `github.com/xmdhs/clash2singbox v0.2.0`：

- `convert.Clash2sing(c clash.Clash, model.SINGLATEST)`：输入 `github.com/xmdhs/clash2singbox/model/clash.Clash`，输出 `[]singbox.SingBoxOut` 与 `[]*singbox.SingBoxEndpoint`；错误为 `errors.Join` 聚合的 `convert.ErrNotSupportType`/插件错误。
- `convert.ParseURL(line)`：解析单条分享链接为 `clash.Proxies`（支持 ss/vmess/vless/trojan/hysteria/hy2|hysteria2/tuic/socks5/http/https/anytls；`vmess://` 为 base64 JSON，ss 支持 SIP003 plugin opts）。

处理流程：

1. 格式探测：YAML 根映射含 `proxies` 或 `proxy-groups` → Clash YAML；否则 `wrapBareProxyYAML` 识别**裸节点列表**（YAML 根序列且首项为含 `type`/`server` 的映射）或**单个节点映射**（含 `type`/`server` 的映射），包成 `proxies:` 后按 Clash YAML 转换（方便直接粘贴 mihomo/clash 配置里的 `- name: ...` 块）；再否则尝试整段 base64（Std/RawStd/URL/RawURL，先删空白）解码，解出 Clash YAML 或链接列表则按对应格式；再否则原文按链接列表；都不符合返回 `ErrUnsupportedFormat`。`Converter.Convert` 只裁掉正文首尾换行 `\r\n`，不裁首行前导空格，避免缩进的 `- name:` 首行被顶格后与其余字段错位导致 YAML 解析失败。mihomo 的 `dialer-proxy` 在 `clash2singbox v0.2.0` 中只对 WireGuard 映射 `detour`，普通 VLESS/VMess 等节点（如 `xirizhi-us`）不会带入悬空 `detour`；需要中转时由本系统 managed node 链自动优化前缀。
2. Clash YAML：
   - 逐条 `proxies` 单独调用 `convert.Clash2sing(clash.Clash{Proxies: []clash.Proxies{p}})`，坏节点只进 `Skipped`（`Index` 为 proxies 序号，`Name` 为节点名，`Reason` 经过密钥脱敏）。`ssr` 等不支持类型进 `Skipped`；WireGuard 端点在 `model/singbox` 中是 endpoint 而非 outbound，进 `Skipped`。
   - 插件选项修正：`clash.Proxies.PluginOpts` 是 `gopkg.in/yaml.v3` 的 `yaml.Node`，本包按预置依赖使用 `go.yaml.in/yaml/v3` 解码（两者 `yaml.Node` 类型不同），因此 `plugin-opts` 无法经库的 `UnmarshalYAML` 进入 `PluginOpts`。转换后从通用 YAML 文档读取 `plugin-opts`，按 clash2singbox 的格式补回 `ss` 的 `obfs`（`plugin: obfs` → `plugin=obfs-local`，`obfs=<mode>;obfs-host=<host>`）与 `v2ray-plugin`（`tls;host=...;path=...;mode=...;mux`）的 `PluginOpts`，转义规则与库一致（`\ ; =`）。
   - 依赖内部 helper outbound 的节点（`Ignored=true` 的 detour 目标，例如 `plugin: shadow-tls` 的 `*-shadowtls`）无法作为独立节点归属，整条 proxy 进 `Skipped`（reason `helper outbound`），避免产生悬空 detour。
   - `proxy-groups`：仅处理 `type: relay` 且成员 ≥2 的组。对全部 proxies + relay 组再跑一次 `Clash2sing`，只取 tag 以 `-relay-<group>` 结尾的 outbound；中间 `Ignored` 跳进 `Skipped`（`relay hop is internal`）；顶层 relay outbound 去掉 `detour` 后归一化，其 node_key 与其首跳 proxy 相同，按 `duplicate_node_key` 去重。其余组（select/url-test 等）被忽略；`rules/dns/providers/listeners` 等不参与 outbound 生成。
3. 链接列表：逐行跳过空行/`#`/`//` 注释；`ParseURL` 失败进 `Skipped`，reason 用链接脱敏（不含完整链接与凭据）；`Name` 取 fragment，空则 `link-<行号>`；逐个 `Clash2sing` 并走 helper detour 检查。
4. outbound 归一化（`collector.add`）：
   - `json.Marshal(out)`（`SetEscapeHTML(false)`）→ `UseNumber` 解码为 map → 删除 `tag`（relay 另删 `detour`）→ map 键按 encoding/json 排序输出稳定，数字保持 `json.Number`。
   - 提取 `NodeConfig`：`Key` 由 `domain.ComputeNodeKey` 计算：`Protocol=type`、`Server`、`Port=server_port`、`Network=network 或 transport.type`、`TLS=tls.enabled`、`SNI=tls.server_name`、`Transport{type,path,host,service_name}`（`host` 取 `transport.host`，否则 `transport.headers.Host` 首项；统一小写交给 domain）、`Secrets` 取 `password/uuid/auth_str/private_key/pre_shared_key/plugin_opts/username/obfs.password` 经 `domain.CanonicalSecrets` 后 HMAC。
   - `Security{type: none|tls|reality, sni}`；`Config` 即上述无 tag map；`Tags/Country` 初始为空（country 可由后续人工/探测更新）。
   - 按 `node_key` 去重：重复的后续节点进 `Skipped`（`duplicate_node_key`）。
5. 无有效节点时返回 `Skipped` 及 `ErrEmpty`（`ErrUnsupportedFormat`/`ErrInvalidPayload` 分别对应格式不符/YAML 解析失败）；app 将其映射为 `conversion_empty`。

**协议输出 type 命名**：保留 sing-box outbound 类型字符串（`shadowsocks`、`vmess`、`vless`、`trojan`、`hysteria`、`hysteria2`、`tuic`、`anytls`、`http`、`socks`），与 `Config["type"]` 一致，node 的 `protocol` 字段即此值。

**已知限制**：

- `clash.Clash` 的 `MyInt/MyBool` 自定义 `UnmarshalYAML` 方法签名属于 `gopkg.in/yaml.v3`，用 `go.yaml.in/yaml/v3` 解码时不会触发；原生 bool/int 值可正常解码，但诸如 `alterId: "0"`（字符串数字）、`udp: 1`（整数布尔）这类依赖自定义强转的写法可能解码失败（进 `Skipped` 或解析错误）。若后续允许直接依赖 `gopkg.in/yaml.v3`，可移除插件补丁并恢复完整强转。
- WireGuard（endpoint）、shadow-tls 等需要 helper outbound 的节点不在节点目录中。
- relay 组不产生独立节点（去重后丢弃其 detour 语义）；需要多跳请用本系统 `chains`。
- 仅支持 `proxies`/`proxy-groups(relay)`/分享链接；不展开 `providers`/`proxy-providers`、不转 rules/DNS/endpoint。
- `plugin: simple-obfs` 等 clash2singbox 不支持的插件名按库行为进 `Skipped`。

### 2.3 其他辅助（供 app/调度接入）

- `FlightGroup[T].Do(key, fn)`：按 key 单飞（同源并发刷新合并），不同 key 并发；不缓存结果。
- `BlobStore`（`NewBlobStore(dataDir)`）：内容寻址存 `<dataDir>/blobs/sha256/<sha256>`，临时文件 + fsync + rename 原子写入，dir `0700`/file `0600`；`cmd/poold` 已将其注入 `app.Deps.Blobs`，`app.SourceService.Refresh` 在转换/入库前写 blob（未注入时跳过）。
- node 链候选（`internal/app/node_chain.go`）：固定 `landing_node_key` 为最后一跳，节点池排除落地、只生成前缀 `P`（`min_hops..max_hops` 含落地，直连 `[landing]` 是合法基线）；path_key 用 `nodev1` 命名空间哈希，slot 按已有 path_key 稳定保留（不压缩），刷新只在 managed 链创建/候选刷新（节点访问 Reconcile、catalog 刷新、低频慢刷新）触发，探测轮内不重生成。候选替换携带生成候选所用链的 revision 在同一事务内校验（`ReplaceNodeChainCandidates`）：过期 catalog/慢刷新快照冲突失败，不记成功、不覆盖已提交的缩容结果，由下次刷新重读重算；managed 链创建经 `CreateChainWithCandidates` 单事务写入配置、初始候选与刷新时间，失败整体回滚。候选 outbound 预留预算为 `NodeChainOutboundBudget`（4096；统一按 `candidate_limit×max_hops` 预留，输入/存储 `hops` 只是只读选中视图）。`EngineSpec.CandidatePaths` 记录候选 `ac:` tag 在该引擎代承载的 path 身份并参与 `EngineHash`，runtime 的 `outboundView`/`candidateReady` 用它校验当前代槽位身份，待重建期间不把新路径拨到旧槽位；样本有效期由 `domain.NodeChainCandidateSampleTTL` 按实际调度层推导（T1 180s、T2 900s、managed T3 按 T2 900s），`domain.CandidateSampleFresh`/`CandidateSampleLatency` 在落地恢复、候选评分、驻留/转换原因、探测聚合与详情/收益间共用；端口冷启动无候选时 runtime 会为“仅因直探 down 被排除”的过滤匹配落地登记有界 `LandingDemand`（每次决策最多 1 个、多候选轮转、禁用/过滤掉的不登记）。**候选与刷新时间**：`candidates_updated_at` 表示最后一次**成功**的 node 候选刷新时间，与候选行在同一次 `ReplaceChainCandidates` 事务中提交；成功刷新即使活跃 path_key 集合未变或候选为空集合也写入该时间；`changed` 只描述已提交的活跃 path_key 集合是否变化，只控制统计、缓存失效与策略/目录刷新，失败返回 `false`+错误且不推进时间。节点质量/层级由 `app/node_tier.go` 在节点探测后更新；node 链候选探测语义周期为 T1 60s/T2 300s/T3 900s，scheduler job `node_chain_tier1/2/3` 的 tick 为 10s/10s/900s，app 按 chainID 的 FNV-1a 确定性槽位（槽数 `interval/tick`）与 `domain.NodeChainProbeDue` 的周期规则判断到期：从未探测时只在槽位 tick 到期（首个周期内分散）；已探测后 `now` 落在 `lastProbeStart` 之后的新周期（槽位边界已过）且距 `lastProbeStart` 不少于 `interval/2` 即到期——漏拍的 tick 在下一 tick 补测，也不会因探测启动晚于槽位边界几十毫秒而多等一个周期；无内存锚点时以持久化链健康时间作同周期锚点。每 tick 最多 32 条到期链；空轮只读链列表与 tier。managed 链在落地 T3 时经 `nodeChainSchedulingTier` 按 T2 调度，新建首轮不受槽位/到期限制，继续探索中转恢复。每 tick 先收集全部到期链，有到期链才加载完整快照；先过滤本轮快照中明确不可探测的链（落地缺失/禁用；落地直连 down 仍保留），再应用每 tick 最多 32 条上限，超限按最久未测（`Health.CheckedAt` 最老，缺失优先）排序；每轮每链最多探测 2 个候选（当前选中 + 探索位/最佳挑战者），失败候选按 `min(interval*2^min(failures,3), 30m, staleAfter/2)` 的 `cooldown_until` 退避；同链 single-flight 与手动 5s 复用只在 app 内存（不新增表/列/API 字段），链/节点目录/健康变化会失效该缓存。低频慢刷新以 `max(10 × 探测间隔, 600s)`（默认 50min）判断 `now - candidates_updated_at` 是否到期，因此每次成功慢刷新（含集合未变）都会把下一轮慢刷新推后一个完整周期；慢刷新失败不推进时间，下一次到期即可立即重试。

### 2.4 节点自动访问（managed node 链）

- `app.NodeAccessService`（`internal/app/node_access.go`，在 `app.New` 装配为 `a.NodeAccess`）提供 `Reconcile(ctx)` 与 `View(ctx, key)`：
  - 需求来源：启用端口里启用账号的 node target（可静态得知，优先级最高）；端口实际用过的落地（runtime 在 `DialWithRoute` 决定落地后记录 `LandingDemand`，带最近使用时间；有界：最多 128 个、TTL 15min）；端口冷启动完全无候选（且无指定账号绑定）时，按过滤规则（忽略 health 轴）找“仅因直探 down 被排除”的落地登记有界探索需求（每次决策最多 1 个、多候轮转、禁用/过滤掉的不登记；首次连接仍拒绝，待 T2 探测产生近期成功样本后才可拨号）。
  - managed 链形态：`chains.managed=1`、`mode=node`、`landing_node_key=L`、`filter={}`、`min_hops=1`（允许直连与中转竞争）、`max_hops=2`、`candidate_limit=4`、`enabled=1`；库内名 `__node_access__:<L>`（重名时稳定避让 `#2/#3...`；API/UI 经 `ChainDisplayName` 显示 `node-access:<L>`），同一落地唯一（部分唯一索引 + 应用层兜底）。
  - `Reconcile` 单飞：为缺 managed 链的需求落地创建链并生成候选（统一经 `CreateChainWithCandidates`，配置、初始候选与 `candidates_updated_at` 同事务写入，失败不残留空链）；删除落地缺失/禁用的 managed 链；受管链数量上限默认 `NodeAccessMaxLandings = NodeChainOutboundBudget/(candidate_limit×max_hops) = 512`（与出站预算可容纳的链数一致，落地数不超过 512 时全部各自有链、不轮转、不出现排队等名额；`app.Deps.NodeAccessMaxLandings` 仅供测试下调），候选 outbound 总预留受 `NodeChainOutboundBudget=4096` 限制（统一按 `candidate_limit×max_hops` 预留）；`node_chain_budget.go` 的 `nodeChainBudgetGate` 串行化 managed 链写路径与 `Reconcile`；删除失败时按实际成功删除后的剩余 managed 行重算 cap/预算，容量不足则不创建、返回错误，故障消失后下一轮正常收敛；超限按「pinned 优先 → 直连异常或偏慢优先 → 最近使用优先」截断，其余保持直连，状态可观察（`reason_code=cap_exceeded`/`budget_exhausted`，并有日志）；`result.Managed` 按 Reconcile 后实际存在的 managed 行统计（创建失败不误计）；有变化时只调用一次 `catalog.Refresh`；候选刷新失败不破坏已有链；重启后已存在的 managed 链保留（未观察到需求消失不立即删除），超过 TTL 未再被需求且非 pinned 的可清理（重启后首轮宽限：本进程未见过它被需求则保留，直到超 cap 被 LRU 淘汰）。
  - 复用：`runtime/spec.go` 的 `refs` 与 `app/node_chain_probe.go` 的 `nodeChainReferences` 包含所有启用 managed 链；候选/健康/选择状态/outbound tag 复用 `chain_candidates`、`chain_candidate_health`、`n:<chainID>`、`ac:<chainID>:<slot>:<hop>` 与现有探测调度；落地 T3 时 managed 链经 `nodeChainSchedulingTier` 按 T2 中频调度，新建 managed 链首轮不受槽位/到期限制，使直连 down 的落地仍可探索中转恢复；`Reconcile` 由 scheduler 专用 job `node_access.reconcile`（每 10s 唤醒，经 `NodeAccessReconciler`/`MaybeReconcile` 节流与单飞）驱动；`ProbeService` 也可经注入回调或直接调用 `s.nodeAccess.Reconcile`。
  - `View`：组合 managed 链候选/健康、runtime 预测的下一条连接选择（`NodeAccessRuntimeView` 与路由共用只读选择函数，`Evaluated` 时直接采信，不写选择状态/不发事件/不登记需求）、直连候选与收益；候选/直连按同一样本有效期标 `stale`，runtime 预测路径也须通过可用性校验；收益仅两侧都近期成功时计算；见 §1.3「节点自动访问」。

## 3. probe（`internal/adapters/probe`）

实现 `app.Prober`（`*Prober`）。

- `DialerProvider`：`DialerFor(ctx, app.ProbeTarget) (DialFunc, error)`，`DialFunc(ctx, network, address)` 拨通到 `host:port`（域名透传，不本地解析）。
  - `probe.RuntimeDialers{Nodes, Tags, Access}` 适配 `internal/runtime.Manager` 的 `DialNode` / `DialTag`，`Access`（可选 `NodeAccessDialer`）接 `DialNodeAccess`；`Access` 为空且 `Tags` 实现 `NodeAccessDialer` 时回退用 `Tags`（`runtime.Manager` 同时实现两者，`cmd/poold` 注入 `{Nodes: mgr, Tags: mgr}` 即可覆盖 `ProbeTargetNodeAccess`；接口定义在本包以避免 adapters 互导）。
  - node 链候选探测目标 `ProbeTargetChainCandidate` 携带 `ChainID`、终端 `Tag`（`ac:<chainID>:<slot>:<hop>`）与候选 `PathKey`；`RuntimeDialers` 在 `TagDialer` 实现可选 `CandidateDialer` 时调用 `DialChainCandidate`（runtime 校验当前引擎代该 tag 承载同一 path 身份，不匹配则返回可识别的 `outbound not available` 类基础设施错误，按现有规则跳过样本和轮次），否则回退 `DialTag`（测试/旧适配器）。`ProbeTargetNodeAccess` 走 `DialNodeAccess`，共享同一路径身份与样本有效期校验。
  - 入口目标（`ProbeTargetEntry`）不需要 provider：Prober 直连 `entry.ListenHost:Port`（`0.0.0.0`/`::` 归一为 loopback），用内置 SOCKS5 客户端握手（无认证或 RFC 1929 用户名/密码）建立到心跳首项（`LatencyURLs[0]`）的隧道；`Target.Username/Password` 只在内存中使用，不进日志/错误。
- `Probe`（心跳 + 出口画像，两组目标各按序回退）：
  - 目标来源：`ProbeOptions` 只带两组**有序列表** `LatencyURLs` / `IPURLs`，单目标就是单元素列表。设置里的旧单值（`probe_latency_url` / `probe_ip_url`）只在 `app.ProbeService.probeOptions` 这一处边界经 `domain.NormalizeProbeURLs(list, mirror)` 转成列表（去空白、按原顺序去重），执行层不再自行决定优先级。心跳列表全空才用内置 `https://www.gstatic.com/generate_204`，画像列表全空表示不查画像，没有默认出口 IP 服务。非法 URL/未知 target kind 返回 error。
  - 预算：`ProbeOptions.TimeoutMS`（0 → 8000ms）是**每组各一份**的总预算，不是单目标超时；每次尝试按 `attemptBudget(deadline, 剩余目标数)` 即「剩余预算 ÷ 剩余目标数」分配，末项用完剩余预算，上层取消立即停止。短预算下不保证每个目标都拿到足够时间。
  - 心跳：经 dial 建 HTTP(S) 连接按序 GET，计时到响应头（成功最小记 1ms）；仅 200/204 为 `OK=true`，首个成功即停、之后不再请求备用目标；非 200/204、超时、拨号失败都继续下一个目标。整组跑完仍失败时只报一次 `OK=false`（失败等待时间不计入延迟），返回 nil error（`Error` 文本脱敏）。
  - 出口画像：心跳成功后经同一 dial 按序取 JSON（≤64KiB，独立预算），`domain.ParseExitProfile` 兼容 ipify、ipinfo.io、ip-api.com、ipapi.co、ipwho.is、ipapi.is 字段别名（ip/query/origin、country_code/countryCode、city、org/isp/asn/as/connection.*/location.*、lat/lon/loc、hosting/proxy/vpn/mobile 及 security/privacy 嵌套），ASN 从 `AS<num> ...` 或数字解析；按 provider 标记分类 `network_type`（hosting→datacenter、proxy/vpn/tor→proxy、mobile→mobile、明确全 false→residential、无标记→org 关键词或 unknown），并记录 `geo_source`。JSON 解析失败时接受**单个纯文本 IP**，统一用 `netip.ParseAddr` 校验；没有有效 IP（错误页、HTML、空体、非法 IP）继续下一个目标。整组失败不抹掉上一次有效画像、不更新其时间、也不抵消心跳成功（`ExitProfile=nil`，`FailedStage=profile`）。
  - 单目标调用方：入口探测用 `singleTargetOptions` 把两组各自缩短成首项的单元素列表（空组保持为空，不发明默认目标）。node 链候选测量用链的 `probe_url`，为空时只取全局首项（绝不展开整组），以免同轮候选测的是不同站点；候选测量跳过画像（`withoutProfile` 只清空 `IPURLs`）。
  - 日志字段（只进结构化日志，不新增 API 字段）：单次探测 `latency_target_index`（1-based，0=没有成功项）、`latency_attempts`、`latency_fallbacks`、`latency_fallback_used`、`latency_exhausted`、`latency_elapsed_ms`、`profile_target_index/attempts/fallbacks`、`profile_fallback_used`、`profile_exhausted`、`profile_elapsed_ms`、`failed_stage`（`latency`/`profile`），以及 `latency_target`/`profile_target`——只记 `scheme://host/path`，绝不记 query（可能带 token）、凭据或响应正文。整轮 sweep 的 `node probe sweep finished` 另汇总 `latency_fallback_succeeded`、`latency_exhausted`、`profile_fallback_succeeded`、`profile_exhausted`。
- 地理补全：控制面 `app.GeoResolver`（`internal/adapters/geo`）对所有节点只做一轮批量查询：收集本轮唯一出口 IP → `probe_geo_url`（ip-api batch，一次 ≤100 IP）→ 失败/缺失走 `probe_geo_fallback_url`（`{ip}` 模板，限制并发）→ 按 IP 缓存 `probe_geo_ttl_s`。节点已有同 exit_ip 且未过 TTL 的画像时复用，不重复请求；地理查询失败只留空/unknown，不影响健康与延迟。单节点探测与整轮 sweep 走同一路径。
- 节点 sweep 的 profile 跳过：仅当既有 profile 完整（`exit_ip` 非空、`network_type` 非空且非 `unknown`、`country`/`asn`/`latitude` 至少一项）且 `updated_at` 非零、不在未来、年龄小于 `min(probe_geo_ttl_s, 1h)` 时才跳过出口 IP/profile/geo 请求（`probe_geo_ttl_s<=0` 时总是完整探测）；跳过时只测延迟、保留既有 profile、不写 `node_profiles`、不发 `node.profile_updated`，健康/tier 照常更新。down/T3 节点使用关闭画像目标的快速恢复探测（`withoutProfile` 只清空 `IPURLs`，心跳回退列表完整保留；超时 `min(probe_timeout_ms, 2000ms)`），每 4 次恢复探测用一次完整超时，历史 `latency_ms` 大于短超时时立即用完整超时；仍走真实代理延迟探测。sweep 观测只写结构化日志（`node probe sweep finished`，含分段耗时、profile 取/跳过计数、recovery 计数、回退计数与配置快照），不新增表/列或 API 字段；空 tier 轮次与 scheduler tier 成功日志只进进程 debug logger，不写 `logs` 表/SSE。
- 状态机/纯度规则**已在 `internal/domain` 实现并测试**，probe 适配器不再重复：`domain.ApplyProbe/ApplyDialFailure/MarkStale/NextCooldown/ProbeRoundSuspect/HealthState.Usable`、`domain.ScorePurity/DefaultPurityRules/PurityLabel`；app 的 `ProbeService` 负责调用并持久化（`UpdateNodeHealth/PutNodeProfile/SetChainHealth`）。
- node 链候选健康独立于 `target_health` 存储；单次探测 timeout/失败只更新该候选的 `failure_count/consecutive_failures/state` 并追加一条失败样本，不会删除候选或改写链 hops。每次探测（成功/失败）追加到 `recent_samples`（保留最近 20 条）；成功样本以 alpha=0.3 更新 EWMA，`p95_ms` 为最近成功样本的 nearest-rank 真实分位数（成功样本 <5 时为 0，选路回退 EWMA）；连续失败达到阈值才进入 `down` 并在选路时跳过，后续探测成功可恢复。链级 `health` 是该轮选中最优候选的汇总视图，不参与候选选路。managed node 链选中前缀变化时发布 `chain.node_switched`；节点 tier 变化发布 `node.tier_changed`。落地节点不可用时不换出口；路径探测不回写节点健康。
- **managed node 链探测**：落地检查只要求节点存在且未禁用（不因 node health down 整轮跳过）；落地 tier 为 T3 时 managed 链按 T2 中频调度，新建首轮不受槽位/到期限制；中转 hop 仍要求未禁用且 usable；direct 候选 `[L]` 照常真实直连探测（`DialTag(ac:...:0)` 无 detour），中转候选走各自指定 tag（禁止递归走路由）；直连失败只记入 direct 候选路径健康，不阻断中转候选探测与选择。其余（候选集合、冷却、预算每轮最多 2、suspect 丢弃、stale 加罚、事务写健康、增量推送、评估事件）全部复用；`ProbeNodeChain` 供测试/运维直接调用。可达性检查使用 `ProbeTarget{Kind: ProbeTargetNodeAccess}`（`node_access`），经 `probe.RuntimeDialers` 的 `DialNodeAccess` 走落地当前有效路径，不写回任何 health/path health；禁用节点在服务入口/HTTP 创建 Operation 前与拨号时均本地拒绝（`target_unavailable`，不发目标请求），旧检测结果保留可读。探测执行层保留本地策略不可用错误：批次中任一次拨号被本地策略拒绝（如检测中途禁用）即终止整批、返回 `target_unavailable`，保留旧结果与时间戳且不发布完成事件；真实目标网络/HTTP 错误仍按 per-target 分类。

## 3.1 DNS 配置

- 全局 `settings.dns_servers` / `dns_strategy`（默认 `prefer_ipv4`）/ `dns_disable_cache`（默认 `true`，适配节点域名动态 IP）/ `dns_timeout_ms`（默认 3000）；URI 支持 `system`、裸 IP/主机（等价 `udp://`）、`udp://`、`tcp://`、`tls://`、`https://host[:port][/path]`（默认 `/dns-query`），见 `internal/domain/dns.go`。
- `sources.options.dns_servers` 覆盖全局（按 source priority 第一个非空生效）；`nodes.dns_servers` 覆盖来源与全局，空数组清除覆盖恢复继承。
- 任一层 DNS 变更都进入 `EngineSpec.DNS` 并改变 `EngineHash`，触发引擎重建（source 更新也会调用 `CatalogService.Refresh`）。
- `probe_geo_url` / `probe_geo_fallback_url` / `probe_geo_ttl_s` 为控制面地理查询设置，默认 ip-api batch + ipwho.is fallback + 6h TTL。

## 4. 对齐现状与已知限制

已对齐：

- `store.Store` 编译期实现 `app.Store`（含 `Source.Headers`、`SourceRun.CandidateNodes/ETag/LastModified`、`ApplySourceRun` 引用保护与优先级合并、`logs` 表）。
- `source.Fetcher` 实现 `app.SourceFetcher`；`source.Converter` 实现 `app.Converter`，输出 `domain.NodeRecord`（`domain.ComputeNodeKey`）。
- `probe.Prober` 实现 `app.Prober`，输出 `domain.ExitProfile`。
- `cmd/poold` 已装配 `store.Open(dataDir)`、`probe.Prober`（`RuntimeDialers`）、`geo.NewResolver(6h)`、`source.Fetcher{AllowFiles: true}`、`source.Converter`、`source.BlobStore` 与 `source.FlightGroup[domain.SourceRun]`，并注入 `app.Deps`。
- `app.SourceService.Refresh` 已使用注入的 `Blobs`（转换/入库前写原文 blob）与 `Flight`（同源并发刷新单飞），不注入时分别跳过或使用应用内单飞。
- `app.NodeAccessService` 在 `app.New` 装配为 `a.NodeAccess`；`runtime.Manager` 实现 `LandingDemandSource`/`NodeAccessRuntimeSource`/`NodeAccessDialer`；scheduler job `node_access.reconcile` 每 10s 经 `BindNodeAccessReconciler` 调 `MaybeReconcile`（节流/单飞）驱动 managed 链维护；`cmd/poold` 注入 `RuntimeDialers{Nodes, Tags}`（`Tags` 即 `mgr`，覆盖 `DialNodeAccess`）供可达性检查走有效路径。

已知限制：

- node 链候选通过候选终端 tag 探测；`app.ProbeService.ProbeEntry` 覆盖入口路径；单节点 `probe` 对 `NodeKey` 使用 `DialNode`（不经 health/filter 门禁），符合主动探测需求。
- 节点 `protocol` 目前保留 sing-box outbound type 字符串（如 `shadowsocks`/`hysteria2`）；如果前端契约希望 `ss`/`hy2` 这类短名，需要 A 在 domain/API 映射层统一（store/source 仅存该字符串，不另做映射）。
- 纯度规则版本 `purity-v1` 与国家惩罚表由 `domain.DefaultPurityRules` 决定；如需按配置扩展，应改 domain（probe 仅透传 `ExitProfile`）。

## 5. 验证命令

```bash
cd backend
gofmt -l internal/adapters/store internal/adapters/source internal/adapters/probe
go vet ./internal/adapters/store ./internal/adapters/source ./internal/adapters/probe
go test -race -count=1 ./internal/adapters/store ./internal/adapters/source ./internal/adapters/probe
go test -count=1 -short ./...
go run ./tools/archtest
```

测试覆盖：临时文件 DB 的 PRAGMA/权限/迁移幂等（含 0008/0009 与账号目标转换）/事务回滚与 panic 回滚/唯一与外键约束/并发读写；settings revision 412 语义；source/source run 生命周期、diff、suspect/approve 所需 staged 候选保留、优先级合并、引用保护与孤立清理、50 条 run 保留；节点过滤/游标、health/profile、entry/account/zone CRUD 与 listener 状态；operation/event/log；Fetcher HTTP 条件请求、重定向上限、超时、大小上限、文件白名单、错误分类与退避；Converter Clash YAML/分享链接/base64、插件选项、relay/helper 处理、node_key 稳定性与敏感性、密钥不泄漏；Probe 延迟/画像/超时/拨号失败、SOCKS5 入口、多家 IP API fixture 解析、时区注入时钟。

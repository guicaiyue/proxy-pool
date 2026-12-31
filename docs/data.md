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
- `Open` 末尾确保 `settings/control` 行存在（首次运行由 `domain.GeneratePepper` 生成 32 随机字节并 hex 编码成 64 字节串（`domain/settings.go:232-240`），再以 base64 文本存进 settings JSON 的 `pepper` 字段（`adapters/store/settings.go:64,162`））。pepper 仅通过 `GetSettings` 返回给应用层，不进入 API JSON（`domain.Settings.Pepper` 为 `json:"-"`）。
- `Store.Tx(ctx, fn)`：在写连接上开 `BEGIN IMMEDIATE` 事务，回调收到绑定该事务的 `*Store`（其读写都走同一 `*sql.Tx`，能读到未提交写）。回调返回错误或 panic 回滚；禁止嵌套事务。
- 错误映射：`sql.ErrNoRows → domain.ErrNotFound`；SQLite UNIQUE/PRIMARY KEY 冲突 → 包装 `domain.ErrConflict`；FOREIGN KEY/CHECK/NOT NULL → 包装 `domain.ErrInvalid`。所有带 `expectRevision` 的方法在不匹配时返回 `*domain.PreconditionError{Revision: 当前 revision}`（`errors.Is(err, domain.ErrPrecondition)` 为真），由 app 映射为 412。

### 1.2 迁移

- 内嵌 `migrations/*.sql`（`go:embed`），`schema_migrations(version, name, applied_at)` 记录已应用版本，`PRAGMA user_version` 同步为最大版本号。
- 每个迁移文件在单独事务中执行（modernc sqlite 支持单次 Exec 多语句）。重复 `Open` 幂等。
- `0002_dns_geo.sql` 之后由 `ensureColumns` 幂等补齐旧库缺失列（`nodes.dns_servers` 与 `node_profiles` 的 `latitude/longitude/network_type/geo_source/hosting/proxy`），因此部分升级过的旧库也能安全打开。
- `0003_auto_chain.sql` 后由 `ensureColumns` 幂等补齐 `chains.mode/filter/min_hops/max_hops/candidate_limit/probe_url/landing_node_key/candidates_updated_at/managed` 与 `chain_candidate_health.recent_samples`（`columnMigrations` 全部保留，`store.go:491-512`）；0003 新增 `chain_candidates` 与 `chain_candidate_health` 表，0004 建 `node_quality_state` 表，`ensureIndexes` 仍建 `chains (landing_node_key) WHERE managed=1` 部分唯一索引 `idx_chains_managed_landing`（`store.go:517-523`）。**自 `0010` 起这些旧链三表整体冻结保留（不删不写，仅启动迁移只读），`slot` 列随 `chain_candidates` 表一起只剩历史，全部留到第五步再清理。**
- `0005_entry_categories.sql` 建 `entry_categories` 表与「系统分类唯一」的部分唯一索引；`entries.category_id` 由 `ensureColumns` 幂等补列（`REFERENCES entry_categories(id) ON DELETE SET NULL`），索引由 `ensureIndexes` 建。库打开后 `ensureSystemCategory` 幂等播种系统分类（按 `system = 1` 认，不按名字）。
- 永久系统口：`entries.system_slot` 由 `ensureColumns` 幂等补列（`TEXT NOT NULL DEFAULT ''`），`system_slot <> ''` 的部分唯一索引由 `ensureIndexes` 建；旧库打开时 `ensureSystemCategory` 把系统分类里最早的一条无槽位条目认成 `low_latency`（只认一次，已有 `low_latency` 时不再动）。八个槽位由 `EntryService.EnsureSystemEntries` 在启动时按槽位幂等补齐（旧库升级只补缺失的槽位，已有槽位的名称/过滤/端口不动；`high_quality` 追加在槽位末尾，拿到系统窗口里第一个空闲端口）。
- `0006_node_reachability.sql` 建 `node_reachability` 表（`IF NOT EXISTS`，无 `ensureColumns` 补列）。它只存按需「检测 AI 入口」的最新结果，不参与选路；表结构与语义见下方 `node_reachability` 小节。
- `0008_entry_mode_removal.sql`（SQL）+ `migrateLegacyChainAccountTargets`（Go）：端口去模式化。`entries.mode`/`chain_id` 保留为废弃列（`mode` 恒 `'random'`、`chain_id` 恒 `NULL`），空 `strategy` 写 `rotate`；`entries` 表不重建，避免外键级联删除账号。账号的链路目标在 `ensureColumns` 补出 `chains.mode`/`chains.landing_node_key` 之后由 Go 迁移改为节点（`fixed` 取最后一个 hop，`node` 取 `landing_node_key`，`auto`/悬空清空）。`Open` 当前顺序（`store.go:128-159`）：先跑 SQL 迁移 ≤0008 → `ensureColumns` → `migrateLegacyChainAccountTargets` → 跑剩余 SQL 迁移（0009 与 `0010`）→ `migrateSourcesKindSchema` → `migrateNodeAccessTables` → `ensureIndexes` → 开只读连接池。
- `0009_manual_chain_removal.sql`：删除 `managed=0` 的手动链及其 `chain_candidates`、`chain_candidate_health` 与 `target_health` 行（历史迁移步骤；现在节点自动访问数据在 `0010` 新三表，不再依赖 `chains` 行）。
- `0010_node_access_landings_paths.sql`（`migrations/0010_node_access_landings_paths.sql`）：新建 `node_access_landings`、`node_access_paths`、`node_access_path_health` 三表（均 `IF NOT EXISTS`）与两个路径索引；并在同一迁移事务内重建 `target_health` 把 `target_kind` CHECK 从 `('node','chain')` 扩为 `('node','chain','landing')`（SQLite 不能改 CHECK；无外键引用 `target_health`、它自身也无 outbound FK/二级索引/触发器，故事务内 `foreign_keys=ON` 下直接建新表复制、`DROP`+`RENAME`，不能写事务内无效的 `PRAGMA foreign_keys=OFF`，`0010:67-73`）。复制时保留全部原 `'node'` 与 `'chain'` 健康行不动，并从 `chains.mode='node'` 对应的 `target_health('chain')` 行播种 `target_kind='landing'`（`INSERT OR IGNORE`，PK 为 `(landing_node_key)`，多旧链同落地时按 `c.id` 升序首条生效）的健康与 `checked_at`（兼作调度首轮锚点，`0010:90-118`）。旧 `chains` 三表与旧 `'chain'` 健康行不删、不改，冻结到第五步。
- 兼容数据搬迁（Go 迁移 `migrateNodeAccessTables`，`adapters/store/migrate_node_access.go:87-265`）：挂在 `Open` 的 `migrateSourcesKindSchema` 之后、`ensureIndexes` 之前（此时 0010 已建表、读池未开、写库仍单连接，`store.go:144-159`）。一次性、单事务执行；唯一跳过判据是 `settings` 表独立 KV 行 `key='migration.node_access_tables'`（不在 `key='control'` 的 JSON 文档里，所以 `settingsDoc` 序列化不会丢它；**绝不**以「新表是否为空」判断已迁移，否则用户删掉落地后重启会从保留的旧表复活，`migrate_node_access.go:13-19,94-102`）。marker 存在直接 `Commit`；`chains` 表已不存在则只写 marker 后退出。搬迁规则：只读 `mode='node'` 且非空 `landing_node_key` 的旧链（`ORDER BY id ASC`，`:267-287`），每落地取最小旧 `chain id` 为 winner，重复落地行计数 `skipped_landing_rows` 跳过；写 `node_access_landings`（保留旧 `revision`，`<1` 归 1，空 `paths_updated_at` 写 NULL，`ON CONFLICT DO NOTHING`）；候选只搬 winner 链，包含 `active=0` 行（原样保留 0/1），用 `domain.ValidateNodeAccessHops` 校验 hops（仅 1 跳 `[L]` 或 2 跳 `[R,L]`）并取 `tag=domain.PathTerminalTag(hops)`、`relay_node_key` 直连为 `''`、2 跳为 `hops[0]`（`:182-211,334-355`），同 `(landing,tag)` 去重。健康只迁成功映射到 `(chain_id, path_key)` 的候选行（含 `active=0` 路径的健康），非法 `state` 归 `unknown`、`recent_samples` 解析后用 `TrimNodeAccessPathSamples` 截断到最近 20 条（解析失败兜底 `[]`）；反推不出 tag 的孤儿健康行（以及非 winner 链/非法 hops 候选的健康）不迁、原样留在旧表并计入 `skipped_orphan_health` 等 summary 计数（`:213-248,357-374`）。`ON CONFLICT DO NOTHING` 写入与 `PRAGMA foreign_key_check`（失败整事务回滚）后把 summary JSON 写入 marker 行并提交；所有 `INSERT` 带 `ON CONFLICT DO NOTHING` 使异常重入不重复计数/不覆盖新行。
- 手动节点来源（Go 迁移 `migrateSourcesKindSchema`，`migrate_sources.go`）：`0001` 给 `sources.kind` 加了 `CHECK (kind IN ('url','file'))`，SQLite 不能改 CHECK，因此在 SQL 迁移与 `ensureColumns`（补 `sources.content TEXT NOT NULL DEFAULT ''`）之后，对单条固定连接关掉 `PRAGMA foreign_keys` 重建 `sources`（建 `sources_new` → 复制 → 删 `sources` → 重命名 `sources_new`，从不重命名 `sources` 本身，故 `source_runs/source_nodes` 的 FK 引用不变、不级联删子行），新表**去掉 `kind` CHECK**，之后跑 `PRAGMA foreign_key_check` 确认无违规并恢复 `foreign_keys=ON`。幂等：DDL 已无 kind CHECK 时直接跳过。回滚到不含 manual 的旧二进制时，已存在的 `kind='manual'` 行不会被删，但旧版 `Validate`/Fetch 会拒绝该 kind（手动刷新失败、存量节点保留）。
- `0001_init.sql` 表清单：

| 表 | 关键列 / 约束 |
| --- | --- |
| `settings` | `key` PK（`control` 行存 JSON 文档：pepper + 全部 typed settings；另有独立 marker 行 `migration.node_access_tables`） |
| `sources` | `name` UNIQUE，`kind`（`url/file/manual`，SQL 无 CHECK、由 `domain.Source.Validate` 校验），`url`（manual 存空串），`content`（manual 的内联节点正文，其余为空串），`schedule_interval_s`（manual 恒 0），`priority`，`options` JSON，`headers` JSON（密钥，仅 `json:"-"` / `GetSourceHeaders` 暴露），`etag/last_modified/last_run_id/last_sha256/last_ok_at/node_count/next_attempt_at/last_error`，`revision` |
| `source_runs` | `id` 自增，`state IN (queued,running,applied,suspect,approved,failed,not_modified)`，`trigger_kind`，`started_at/finished_at`，`fetched_bytes`，`sha256`，`node_count/prev_node_count`，`diff` JSON，`skipped` JSON，`error`，`not_modified`，`etag/last_modified`，`candidate_nodes` JSON（staged） |
| `source_nodes` | PK `(source_id,node_key)`；`present`、`position`、`record`（`domain.NodeRecord` JSON）、`config_hash`、`first_seen_at/last_seen_at/last_run_id` |
| `nodes` | `node_key` PK；`name/protocol/server/port`、`transport`/`security` JSON、`config` JSON（归一化 outbound，无 tag）、`country/country_source`、`disabled`、`tags`、`note`、`dns_servers` JSON（节点级覆盖，空数组清除）、`first_seen_at/last_seen_at/updated_at`、`revision` |
| `node_access_landings` | `0010` 新表：PK `landing_node_key`（**无** `id/name/enabled/mode/managed` 列，行存在即纳管；故意无外键指向 `nodes`，落地不锁定节点）；`hops` JSON（默认 `'[]'`，DB 里只在创建/迁移写入、路径切换不改它；`/snapshot` 下发内存预测选中路径视图）；`paths_updated_at`（可空，最后成功刷新路径集的时间）；`revision INTEGER NOT NULL DEFAULT 1`（只校验不自增）；`created_at/updated_at`（`0010:11-18`）。落地聚合健康存 `target_health('landing', landing_node_key)` |
| `node_access_paths` | `0010` 新表：PK `(landing_node_key, tag)`；`landing_node_key` FK→`node_access_landings` ON DELETE CASCADE；`relay_node_key`（直连 `''`，中转 `hops[0]`）；`hops` JSON；`tag` 内容 tag（直连 `n:<landing>`、中转 `p:<relay>/<landing>`）；`active`（`CHECK (active IN (0,1))`，被刷新移除的路径软删为 0、重加同 tag 复活为 1）；`created_at/updated_at`；索引 `(landing_node_key, active)` 与 `(relay_node_key)`（`0010:24-37`）。**没有** `id/slot/chain_id/path_key` |
| `node_access_path_health` | `0010` 新表（18 列含 PK）：PK `(landing_node_key, tag)`；FK **只指 `node_access_landings` ON DELETE CASCADE**（不指 `node_access_paths`，所以路径软删/删除不丢健康、删落地级联删健康）；`state IN (unknown,healthy,degraded,down)`、`latency_ms/ewma_ms/p95_ms/jitter_ms/success_count/failure_count/consecutive_failures/sample_count/last_error/checked_at/stale/source/cooldown_until/updated_at`；`recent_samples` 是表定义自带的一等列（不需 `ensureColumns`），存最近 ≤20 次探测 `{at,latency_ms,ok}` JSON（`domain.NodeAccessPathSampleWindow=20`，`domain/node_access_path.go:54-65`）；`source` 为 `active`（路径自测）或 `sweep`（巡检复用）（`0010:39-65`） |
| `chains` | **旧表（冻结保留到第五步，新代码不读写）**：`name UNIQUE/enabled/hops/mode/filter/min_hops/max_hops/candidate_limit/probe_url/landing_node_key/candidates_updated_at/managed/revision`；`chainCols`、旧链 CRUD（`CreateChain`/`ListChains`/`DeleteChain` 等）与 `legacyChain*` 固定值写入已全部删除，`columnMigrations` 的补列项与 `idx_chains_managed_landing` 保留仅为兼容老库 schema 与回滚旧二进制；`chains` 行只在启动迁移（账号目标转换、`0010` 前的数据搬迁）被只读 |
| `chain_candidates` | **旧表（冻结保留到第五步，新代码不读写）**：`id` 自增，`chain_id` FK→`chains` ON DELETE CASCADE，`slot`、`hops`、`path_key`、`active`、时间戳与旧 UNIQUE 约束原样保留；`slot` 与 `path_key` 随旧表一起只剩历史，新模型不分配槽位、不计算 `path_key` |
| `chain_candidate_health` | **旧表（冻结保留到第五步，新代码不读写）**：旧 PK `(chain_id, path_key)` 与列结构保留（含历史 `recent_samples`），升级后不再新增或更新 |
| `node_quality_state` | PK `node_key` FK→nodes ON DELETE CASCADE；`tier`（1/2/3，T1 高价值/T2 普通/T3 不可用）、`quality_score`、`purity_norm`、`stability_norm`、`bandwidth_mbps`（可空，当前未采集）、`last_probe_at`、`last_tier_change_at`、`reason`、`updated_at` |
| `entry_categories` | `name` UNIQUE，`system`（0/1，`system = 1` 部分唯一索引保证只有一个），`sort_order`，`revision`；系统分类删不掉，删普通分类只把条目置为未分类 |
| `entries` | `port` 1..65535，`strategy`（`rotate/random/least_conn`），`filter` JSON（`countries/exclude_countries/protocols/source_ids/tags/ip_families/max_latency_ms/quality_tiers/required_services`），`failover` JSON（`0007`，可空，任意端口可设），`system_slot`（`low_latency/hk/sg/tw/us/jp/other/high_quality`，普通条目为空，非空值部分唯一），`category_id` FK→entry_categories ON DELETE SET NULL，`listener_state/listener_error/listener_since`，`revision`；`mode`（废弃列，恒 `'random'`）与 `chain_id`（废弃列，恒 `NULL`）仅为兼容旧 schema 保留 |
| `accounts` | `entry_id` FK→entries ON DELETE CASCADE，`username`，`password`（明文列，仅 Reveal/认证用），`enabled`，`target_kind`（`node` 或空）、`target_node_key`（可选指定节点），`target_chain_id`（废弃列，恒 `NULL`），UNIQUE `(entry_id,username)`，`revision` |
| `account_failover_switches` | `0007_port_pool_failover.sql`：每次自动换绑追加一行，`entry_id`/`account_id` FK ON DELETE CASCADE、`old_node_key`、`new_node_key`、`reason`、`basis`、`created_at`；当前绑定仍只在 `accounts.target_*` |
| `target_health` | PK `(target_kind,target_id)`，`target_kind IN (node,chain,landing)`（`0010` 重建扩 CHECK，`0010:74-88`），`state IN (unknown,healthy,degraded,down)`，`latency_ms/checked_at/success_streak/fail_streak/last_error/stale/source/cooldown_until`；新代码写 `node` 与 `landing`（`SetNodeAccessLandingHealth`），旧 `chain` 行冻结保留到第五步 |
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
- **不落库的字段**：`stale`、`stale_reason` 是读取时计算的；`exit_ip`/`exit_country` 落库但不下发 API。该表与节点健康、`node_profiles`、`node_quality_state` 无写入关系，也不进周期 sweep。**2026-12-25**：检测请求经落地当前有效路径（有可用受管路径时用其选中内容 tag，否则 `n:` 直连 tag；经 runtime `DialNodeAccess`），不写回任何 health/path health。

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
  5. 不再被任何源提供且**未被引用**的节点删除（级联 profile/health/清 accounts 目标）；被引用（accounts 的 node target）的节点保留并列入 `Protected`；端口只通过过滤条件引用节点，自动访问落地不锁定节点。旧来源移除后，后续一次 apply 会重新评估所有曾由该源提供的节点，因此解除引用后下一次 apply 会删除孤立节点。
  6. 返回 `app.SourceApplyResult{Diff, Protected, NodeCount=len(Candidates)}`；run 状态由调用方（app）维护。
- `SourceNodeRecords(sourceID)` 返回 `present=1` 的 `domain.NodeRecord`。
- 节点读取：`GetNode/ListNodes` 返回 `domain.Node`（含 `Health` 默认 `unknown`、`Profile` 若存在、`Sources` 全部 source 引用含 present 标志）。`Config` map 内数字以 `json.Number` 保留原样。`ListNodeConfigs/GetNodeConfig` 供 engine 使用，`SourceIDs` 仅含 `present=1` 的来源。
- `ListNodes` 过滤器映射：`Query`（name/node_key/server LIKE，转义 `%_\`）、`Country`（大写）、`Protocol`、`SourceID`（present=1 存在子查询）、`Health`（`unknown` 同时匹配无 health 行与 state=unknown）、`Tag`（`json_each(tags)`）、`Disabled`。游标为 `base64url("k:"+last_node_key)`，按 `node_key` 稳定排序，`limit` 1..200（0 默认 50），取 `limit+1` 判断 next_cursor。
- `UpdateNode/UpdateNodesBulk`：仅持久化可变字段（name/disabled/tags/note/country/country_source）；有变化时 revision+1；`UpdateNodesBulk` 整体事务，任一 key 不存在则全部回滚。
- `SetEntryListenerStatus` 不升 entry revision（REFACTOR 契约要求）。`UpdateEntry/DeleteEntry/CreateAccount/UpdateAccount/DeleteAccount/DeleteNodeAccessLanding/ReplaceNodeAccessPaths` 均按 `expectRevision` 返回 `*domain.PreconditionError`（`checkRevision` 走 `precondition`，`store.go:342-347`）。
- `app.Store` 的落地/路径接口共 11 个（`app/ports.go:112-137`，旧链 CRUD/候选接口已删）：`ListNodeAccessLandings`、`GetNodeAccessLanding`、`CreateNodeAccessLandingWithPaths`、`ReplaceNodeAccessPaths`、`DeleteNodeAccessLanding`、`SetNodeAccessLandingHealth`、`ListNodeAccessPaths`、`ListAllNodeAccessPaths`、`GetNodeAccessPathHealth`、`SetNodeAccessPathHealth`、`SetNodeAccessPathHealthBatch`（具体实现均在 `adapters/store/node_access_paths.go`；`CreateNodeAccessLanding` 也是具体 `*Store` 方法但不在 `app.Store` 接口里）。
- 落地写入：`CreateNodeAccessLanding` 校验 `Validate()`（非空 key、非空 `hops` 视图须过 `ValidateNodeAccessHops`）后以 `revision=1` INSERT，主键冲突映射 `domain.ErrConflict`（`node_access_paths.go:76-96`）。`CreateNodeAccessLandingWithPaths(ctx, landing, now, build)` 单事务内建落地行并调 `replaceNodeAccessPathsTx` 写初始 active 路径与 `paths_updated_at=now`，`now` 为零时间直接 `ErrInvalid`，任一步失败整事务回滚不留半建落地（`:98-130`）。
- 路径替换 `ReplaceNodeAccessPaths(ctx, landing, expectRevision, paths, refreshedAt)`：先 `normalizeNodeAccessPaths` 校验每个路径 `ValidateNodeAccessPath`（`tag == PathTerminalTag(hops)`、`relay_node_key` 匹配 hops、无重复 tag，`ValidateNodeAccessPath` 在 `domain/node_access_path.go:159-175`），再在 `inTxOrSelf` 事务里核对当前 `revision == expectRevision`，调 `replaceNodeAccessPathsTx`：传入路径 `INSERT ... ON CONFLICT(landing_node_key, tag) DO UPDATE SET ... active=1`，旧 active 但新集合没有的 tag 只 `UPDATE active=0` **软删**，不动 `node_access_path_health`；`refreshedAt != nil` 时同事务 `UPDATE node_access_landings SET paths_updated_at=?, updated_at=?`（`RowsAffected==0` 报 `ErrNotFound`）；`revision` **从不自增**（注释与实现均如此，`node_access_paths.go:132-164,214-249`）。返回 `changed` 只表示新旧 active tag 集合是否有差集；`refreshedAt` 非 nil 的零时间返回 `ErrInvalid`。
- 路径与健康读取：`ListNodeAccessPaths` 只返回 `active=1` 路径并 LEFT JOIN 健康（无健康为 `unknown`），`ORDER BY tag`（直连 `n:` 字典序在前，`node_access_paths.go:291-327`）；`ListAllNodeAccessPaths` 固定 2 条 SQL 取全部 active 路径与健康并按 `landing_node_key` 分组（内按 tag 排序，无 active 路径的落地不进 map，`:329-387`）；`GetNodeAccessPathHealth` 返回 `domain.PathHealthIndex`（即 `map[string]domain.NodeAccessPathHealth`，**键为内容 tag**，只含 active 路径的健康，`domain/node_access_path.go:177-179`、`node_access_paths.go:389-417`）。`ListNodeAccessLandings` 按 `landing_node_key` 排序并从 `target_health('landing')` 填 `Health`（`node_access_paths.go:24-58`）。
- 路径健康写入：`SetNodeAccessPathHealth` 与 `SetNodeAccessPathHealthBatch` 都先过 `checkActiveNodeAccessPathTx`（要求该 `(landing,tag)` 存在且 `active=1`、`PathTerminalTag(hops)==tag`）再 upsert；批量接口在单事务内先对全部 key（排序后）做完存在性/active/tag 校验再统一写，任一守卫失败整批不写；upsert 时 `recent_samples` 截断到 20 条（`node_access_paths.go:419-479,481-501,701-744`）。`SetNodeAccessLandingHealth` 先确认落地行存在再 `writeHealth(ctx, "landing", landing, health)` 写 `target_health('landing')`（`:276-289`）。`DeleteNodeAccessLanding` 在单事务里校验 revision、删 `target_health('landing')` 行、删 `node_access_landings` 行（FK 级联删 `node_access_paths` 与 `node_access_path_health`；绝不碰旧 `chains` 或 `'chain'` 健康行，`:252-274`）。
- 节点自动访问：`node_access_landings` 行由 `app.NodeAccessService` 维护（见 §2.4）；`/snapshot` 的 `node_access_landings` 就是 `ListNodeAccessLandings` 结果（`hops` 由 `populateNodeAccessLandingView` 用 `SelectNodeAccessCandidate` 无状态预测填入，`catalog.go:259-326`），每项只下发 `landing_node_key/hops/paths_updated_at/revision/health`（`httpapi/convert.go:688-700`），`counts.node_access_landings` 为落地行数；没有链路管理 API。`NodeAccessView` 不落库：`app.NodeAccessService.View` 组合落地行 active 路径/健康、runtime 当前选择（`NodeAccessRuntimeView(landing)` 的 `CurrentTag`）与直连路径；`current` 优先来自 runtime `Evaluated=true` 的下一条连接预测，否则回退同一纯选择函数；`gain_ms/gain_percent` 只在直连与当前**两侧都满足近期成功样本**（`domain.CandidateSampleLatency`：`state=healthy`、`success_count>0`、正延迟、非 stale、`checked_at` 在调度层有效期 `NodeAccessCandidateSampleTTL` 内——T1 180s、T2 900s、落地 T3 按 T2 900s，`domain/node_access_path.go:352-375`——同目标同口径，优先 EWMA>0 否则 latency_ms）时计算，否则双 null；失败/degraded、显式 stale、过期样本都会令 `reason_code` 退为 `direct_unavailable`/`direct_unmeasured` 且在 `detail` 说明原因，历史 EWMA/P95 仅保留作统计/评分。`NodeAccessView.managed` 只在落地行存在时为 true（`app/node_access.go:713-716`），不再有任何 `__node_access__` 库内命名或 `ChainDisplayName` 显示名逻辑。
- 密码：`accounts.password` 明文列；`domain.Account` 无密码字段；`SetAccountPassword` 不改 revision；`RevealAccountPassword` 仅返回密码字符串（审计事件由 app 发布）。
- `PutZones` 为整表替换（保留传入集合，删除未传入的 country）。
- `Settings`：`GetSettings` 返回含 Response 隐藏 pepper 的文档；`UpdateSettings` 精确比对 revision（不匹配返回 `*domain.PreconditionError`），mutate 返回错误则不落盘；revision 为文档规范化 JSON 的 sha256 截断（`set_` 前缀），未改动时保持稳定。探测地址列表与单值镜像的存储规则：`probe_latency_urls` / `probe_ip_urls` 是权威列表，`probe_latency_url` / `probe_ip_url` 是首项镜像；`normalizeProbeDoc` 在读、写和 revision 计算前统一规范化（列表去空白、按原顺序去重，列表为空才回落到单值），所以 revision 与返回的文档始终一致。**旧库升级**：`decodeSettings` 先把列表置空再解码，旧文档只有单值时用原单值构造单元素列表，不会被新默认列表覆盖；没有单值的极旧文档才回落到默认。PATCH 的组冲突（同组列表与单值同时提交）在 `SettingsService.Patch` 里先于写入拒绝（400），只改其它设置时列表保持不变。`node_access_tolerance_ms`（默认 50，0..5000）与 `node_access_probe_interval_s`（默认 0，0..86400）在 JSON 里写新键 `node_access_*`（`store/settings.go:30-31,74-75`）；`decodeSettings` 用 `*int` 双读兼容库内遗留 `auto_chain_*` 键——新键指针非 nil（含显式 0）时新键胜，只有新键缺失才回退旧键值，读取不改盘，下次写只写新键（`:189-207`）；API `PATCH` 传旧 `auto_chain_*` 键会被 HTTP `allowed` 集合与 `app.Settings` 白名单拒绝（400 `unknown or read-only setting`，`httpapi/handlers_settings.go:53-60`、`app/settings.go:37-38,88`）。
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

1. 格式探测：YAML 根映射含 `proxies` 或 `proxy-groups` → Clash YAML；否则 `wrapBareProxyYAML` 识别**裸节点列表**（YAML 根序列且首项为含 `type`/`server` 的映射）或**单个节点映射**（含 `type`/`server` 的映射），包成 `proxies:` 后按 Clash YAML 转换（方便直接粘贴 mihomo/clash 配置里的 `- name: ...` 块）；再否则尝试整段 base64（Std/RawStd/URL/RawURL，先删空白）解码，解出 Clash YAML 或链接列表则按对应格式；再否则原文按链接列表；都不符合返回 `ErrUnsupportedFormat`。`Converter.Convert` 只裁掉正文首尾换行 `\r\n`，不裁首行前导空格，避免缩进的 `- name:` 首行被顶格后与其余字段错位导致 YAML 解析失败。mihomo 的 `dialer-proxy` 在 `clash2singbox v0.2.0` 中只对 WireGuard 映射 `detour`，普通 VLESS/VMess 等节点（如 `xirizhi-us`）不会带入悬空 `detour`；需要中转时由本系统落地自动访问路径自动优化前缀。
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
- relay 组不产生独立节点（去重后丢弃其 detour 语义）；需要经中转访问落地请依赖本系统落地的自动中转路径（`[R, L]`，最多 2 跳，`domain/node_access_landing.go:13-15`）。
- 仅支持 `proxies`/`proxy-groups(relay)`/分享链接；不展开 `providers`/`proxy-providers`、不转 rules/DNS/endpoint。
- `plugin: simple-obfs` 等 clash2singbox 不支持的插件名按库行为进 `Skipped`。

### 2.3 其他辅助（供 app/调度接入）

- `FlightGroup[T].Do(key, fn)`：按 key 单飞（同源并发刷新合并），不同 key 并发；不缓存结果。
- `BlobStore`（`NewBlobStore(dataDir)`）：内容寻址存 `<dataDir>/blobs/sha256/<sha256>`，临时文件 + fsync + rename 原子写入，dir `0700`/file `0600`；`cmd/poold` 已将其注入 `app.Deps.Blobs`，`app.SourceService.Refresh` 在转换/入库前写 blob（未注入时跳过）。
- 落地候选路径生成与刷新（`internal/app/node_access_relays.go`、`node_access_paths.go`）：固定 `landing_node_key` 为最后一跳，路径为直连 `[landing]` 加全局中转排序 `rankNodeChainRelays`（健康延迟升序、同延迟按 key，down/未知记 1e9 仍入选，取最多 `nodeChainNodePoolSize=16` 个节点，`node_access_relays.go:14-40`、`node_access_candidates.go:14-18`）中跳过落地自身与空 key 后的前 3 个中转 `[relay, L]`（`nodeAccessPathsFromRelays`，`node_access_relays.go:46-74`）；落地与路径上没有跳数/候选数/filter 配置字段，路径集合只由落地 key、域常量 `domain.NodeAccessCandidateLimit=4` / `NodeAccessMaxHops=2` 与全局中转排序决定；路径身份就是内容 `tag`（`domain.PathTerminalTag`），无 `path_key` 哈希与 `slot` 槽位；刷新只在落地创建/路径缺失或过期（节点访问 Reconcile、catalog 节点指纹变化 `refreshNodeAccessPathsForCatalog`、低频慢刷新）触发，探测轮内不重生成；Reconcile、catalog 刷新与慢刷新都在循环外只排一次 `rankNodeChainRelays` 并经 `replaceNodeAccessPathsWithSnapshot` 复用同一 relays 列表（`node_access_paths.go:10-23`、`catalog.go:1045-1078`）。候选替换携带生成时读到的落地 `revision` 调 `ReplaceNodeAccessPaths` 在同一事务内校验：过期 revision 冲突失败，不覆盖已提交结果，由下次刷新重读重算（`revision` 本身不自增）。落地创建经 `CreateNodeAccessLandingWithPaths` 单事务写入落地行、初始路径与刷新时间，失败整体回滚。候选 outbound 预留预算为 `NodeAccessOutboundBudget`（4096，`app/node_access_budget.go:13`；每落地由 `domain.NodeAccessOutboundCost()` 恒按 `NodeAccessCandidateLimit×(NodeAccessMaxHops-1)=4` 预留，`domain/node_access_landing.go:61-65`）。候选出站 tag 由路径内容决定：第 0 跳复用 `n:<h0>`，第 `i≥1` 跳为 `p:<h0>/…/<hi>` 且 `detour` 指向前一跳 tag（`domain.PathHopTag`/`PathTerminalTag`，`domain/node_access_path.go:199-225`），`BuildSpec` 按 `landing_node_key` 排落地、按 `tag` 排路径后遍历 active 且 `ValidateNodeAccessPath` 通过的路径，按 tag 去重、同 tag 规格不一致报 `engine_build_failed`（`runtime/spec.go:106-136`）；`CanonicalizeEngineSpec`/`EngineHash` 对出站按 tag 排序，故出站顺序不影响 `EngineHash`（`domain/engine.go:89,101-115`）。runtime 的就绪校验 `outboundView.candidateReadyWithTags` 只检查候选各跳 `PathHopTag` 在当前代存在（预计算 hop tags 来自 `policy_index`，索引与快照指针不一致时回退现算，`runtime/path_identity.go:31-54`、`runtime/policy_index.go:43-71`），待重建旧代只有节点出站时直连路径 `[L]` 因 `n:<L>` 存在而就绪，选中后直连路径 `Managed=true`、`Tag=n:<L>`（无 `chain_id`/`path_key`）。样本有效期由 `domain.NodeAccessCandidateSampleTTL` 按调度层推导（`NodeAccessSchedulingTier`：落地 T1 为 T1 180s、落地 T2 与 T3 均按 T2 900s），`domain.CandidateSampleFresh`/`CandidateSampleLatency` 在落地恢复、路径评分、驻留/转换原因、探测聚合与详情/收益间共用；端口冷启动无候选时 runtime 会为“仅因直探 down 被排除”的过滤匹配落地登记有界 `LandingDemand`（每次决策最多 1 个、多候选轮转、禁用/过滤掉的不登记）。**路径与刷新时间**：`paths_updated_at` 表示最后一次**成功**的路径刷新时间，与路径行在同一次 `ReplaceNodeAccessPaths` 事务中提交；成功刷新即使活跃 tag 集合未变（`changed=false`）或传入集合为空（空集合会把旧 active 全软删为 0）也写入该时间；`changed` 只描述已提交的活跃 tag 集合是否变化，只控制统计、缓存失效与策略/目录刷新，失败返回 `false`+错误且不推进时间（`store/node_access_paths.go:175-249`）。
- 分层调度与慢刷新：路径探测语义周期 T1 60s/T2 300s/T3 900s，scheduler job `node_chain_tier1/2/3` 的 tick 为 10s/10s/900s（job 名与 `BindNodeChainTierProber` 等方法名保留，`adapters/scheduler/scheduler.go:40-58,345-347`）；app 按落地 `landing_node_key` 的 FNV-1a 槽位（输入 `"node-access-probe-slot:" + landing`，槽数 `interval/tick`）与 `domain.NodeAccessProbeDue` 判断到期：从未探测（`Health.CheckedAt == nil`）首轮 `forceDue` 不受槽位限制；已测后 `now` 进入 `lastProbeStart` 之后的新周期（槽位边界已过）且距 `lastProbeStart` ≥ `interval/2` 即到期；无内存锚点时回退持久化落地聚合健康 `CheckedAt`（`domain/node_access_schedule.go:90-117,157-171`、`app/node_access_probe.go:271-275,508-509`）。每 tick 最多 32 个 due 落地；空轮只读落地列表与 tier；过滤引用与落地可探测性后再按 `Health.CheckedAt` 最老（缺失优先）+ `LandingNodeKey` 字典序截断 32 条。落地 T3 一律经 `domain.NodeAccessSchedulingTier` 按 T2 调度，新建首轮继续探索中转恢复。每轮每落地最多探测 2 条路径（当前选中 + 探索位/最佳挑战者，并列「直连优先 → tag」），失败路径按 `min(interval*2^min(failures,3), 30m, staleAfter/2)` 的 `cooldown_until` 退避；按落地的 single-flight 与手动 5s 复用只在 app 内存（不新增表/列/API 字段），catalog 刷新（`Catalog.Refresh` 开头 `forgetAll`，`catalog.go:396`）与节点探测后（`probes.go:515,941`）失效复用缓存（`forgetAll` 保留 1h 内空闲 `lastStart`），删除落地或遇 `ErrNotFound` 调 `forget(landing)`。低频慢刷新以 `max(10 × nodeChainProbeInterval, 600s)`（`nodeChainProbeInterval` 取 `node_access_probe_interval_s` 或回退 `probe_interval_s`，默认 0→回退 `probe_interval_s`）判断 `now - paths_updated_at` 是否到期；`ProbeNodeChainsForTier` 在派发探测前调 `refreshExpiredNodeAccessPaths` 对同调度层过期落地整批慢刷新（不受每 tick 32 个到期落地截断限制（但当个落地正在 `inFlight` 探测时本轮跳过慢刷新，`:416`）），有活跃 tag 集合变化时只调一次 `Catalog.Refresh`；每次成功慢刷新（含集合未变）都写 `paths_updated_at` 把下一轮慢刷新推后一个完整周期；慢刷新失败不推进时间，下一次到期即可立即重试（`node_access_probe.go:24-54,347,402-456`）。

### 2.4 节点自动访问（落地与路径）

- `app.NodeAccessService`（`internal/app/node_access.go`，在 `app.New` 装配为 `a.NodeAccess`）提供 `Reconcile(ctx)` 与 `View(ctx, key)`：
  - 需求来源：启用端口里启用账号的 node target（可静态得知，优先级最高）；端口实际用过的落地（runtime 在 `DialWithRoute` 决定落地后记录 `LandingDemand`，`manager.go:1292,1313,1388`、`node_access.go:350`；带最近使用时间，有界最多 128 个、TTL 15min）；端口冷启动完全无候选（且无指定账号绑定）时，按过滤规则（忽略 health 轴）找“仅因直探 down 被排除”的落地登记有界探索需求（每次决策最多 1 个、多候选轮转、禁用/过滤掉的不登记；首次连接仍拒绝，待探测产生近期成功样本后才可拨号）。
  - 落地形态：`node_access_landings` 一行即一个被纳管的落地，PK `landing_node_key`，行存在即纳管（无 `managed`/`mode`/`enabled`/`name`/`id` 列与字段）；路径行在 `node_access_paths` 以 `(landing_node_key, tag)` 标识、`active` 标记当前生效集合。无 `__node_access__` 库内名或显示名映射。
  - `Reconcile` 单飞（`reconcileMu` + 预算门禁 `nodeAccessBudgetGate`）：为规划选中的落地创建行并生成初始路径（统一经 `CreateNodeAccessLandingWithPaths` 单事务写入）；删除规划差集或不可保留的落地行（`DeleteNodeAccessLanding`，删除前复核保护证据与在途测量，`node_access_discovery.go:840-898`）；落地数上限默认 `NodeAccessMaxLandings = NodeAccessOutboundBudget/(domain.NodeAccessCandidateLimit×(domain.NodeAccessMaxHops-1)) = 4096/4 = 1024`（与出站预算可容纳的落地数一致，落地数不超过 1024 时全部各自有行、不轮转、不出现排队等名额；`app.Deps.NodeAccessMaxLandings` 仅供测试下调），候选 outbound 总预留受 `NodeAccessOutboundBudget=4096` 限制（统一按 `domain.NodeAccessOutboundCost()=4` 预留）；`node_access_budget.go` 的 `nodeAccessBudgetGate`（互斥锁 `lock()`）与 `reconcileMu` 串行化 `Reconcile` 写路径（`node_access_discovery.go:748-751`；其他路径刷新持 `lockNodeAccessLanding` 或 `nodeRefreshMu`）；删除阶段后重读 `ListNodeAccessLandings` 按实际剩余行重算 cap/预算，容量不足则不创建（删除失败不超额创建），故障消失后下一轮正常收敛；超限按「pinned 优先 → 直连异常或偏慢优先 → 最近使用优先」截断（同分 tie-break 改按 landing key 字典序），其余保持直连，状态可观察（`reason_code=cap_exceeded`/`budget_exhausted`，并有日志）；`result.Managed` 按 Reconcile 后实际存在的落地行数统计（创建失败不误计，`node_access_discovery.go:1052`）；有变化时只调用一次 `catalog.Refresh`；路径刷新失败不破坏已有落地行；重启后已存在的落地行保留（未观察到需求消失不立即删除），超过 TTL 未再被需求且非 pinned 的可清理（重启后首轮宽限：本进程未见过它被需求则保留，直到超 cap 被 LRU 淘汰）。
  - 与引擎/探测/选路共用：`BuildSpec` 遍历 `Policy.NodeAccessLandings` 全部落地行（无 `Mode`/`Enabled`/`Managed` 过滤，只看落地 key 非空与 `path.Active`），`nodeAccessReferences` 返回全部非空落地 key（`runtime/spec.go:110-136`、`app/node_access_probe.go:1012-1019`）；`recordOrdinaryLandingDemand` 只在 `!d.Managed` 或该落地仍在策略 `NodeAccessLandings` 里时记需求（`runtime/node_access.go:586-596`）；落地/路径健康/选择状态/出站 tag 落在 `node_access_landings`、`node_access_paths`、`node_access_path_health`、runtime `nodeSel`（按落地 key 存内容 `tag`）与 `n:<L>`/`p:<R>/<L>` tag 上，复用 T1/T2/T3 分层调度；落地 T3 时路径一律经 `nodeChainSchedulingTier` → `domain.NodeAccessSchedulingTier` 按 T2 中频调度，新建首轮不受槽位/到期限制；`Reconcile` 由 scheduler 专用 job `node_access.reconcile`（每 10s 唤醒，经 `NodeAccessReconciler`/`MaybeReconcile` 10s 节流与单飞）驱动（`adapters/scheduler/scheduler.go:79-90,205-209`、`app/node_access.go:237-251`）；`ProbeService` 也可经注入回调或直接调用 `s.nodeAccess.Reconcile`。
  - `View`：组合落地行路径/健康、runtime 预测的下一条连接选择（`NodeAccessRuntimeView(landing)` 返回 `CurrentTag`（string）与按内容 tag 键的 `CandidateReady` map、`Pending`、`Evaluated`，与路由共用只读选择函数，`Evaluated` 时直接采信，不写选择状态/不发事件/不登记需求，`runtime/node_access.go:414-450`、`app/ports.go:390-411`）、直连路径与收益；路径按同一样本有效期标 `stale`，runtime 预测路径也须通过可用性校验；收益仅两侧都近期成功时计算；见 §1.3「节点自动访问」。

## 3. probe（`internal/adapters/probe`）

实现 `app.Prober`（`*Prober`）。

- `DialerProvider`：`DialerFor(ctx, app.ProbeTarget) (DialFunc, error)`，`DialFunc(ctx, network, address)` 拨通到 `host:port`（域名透传，不本地解析）。
  - `probe.RuntimeDialers{Nodes, Tags, Access}` 适配 `internal/runtime.Manager` 的 `DialNode` / `DialTag`，`Access`（可选 `NodeAccessDialer`）接 `DialNodeAccess`；`Access` 为空且 `Tags` 实现 `NodeAccessDialer` 时回退用 `Tags`（`runtime.Manager` 同时实现两者，`cmd/poold` 注入 `{Nodes: mgr, Tags: mgr}` 即可覆盖 `ProbeTargetNodeAccess`；接口定义在本包以避免 adapters 互导）。
  - 落地路径探测目标 `ProbeTargetNodeAccessPath`（`"node_access_path"`，`app/ports.go:608,618-630`）只携带落地 `NodeKey` 与内容 `Tag`（直连 `n:<L>`、中转 `p:<R>/<L>`，无 `ChainID`/`PathKey`）；`RuntimeDialers` 直接调用 `Tags.DialTag` 拨 `target.Tag`（`internal/adapters/probe/dialers.go:84-98`），tag 不在当前引擎代时报 `outbound not available`，被 `isNodeChainProbeInfraFailure` 识别为基础设施失败而不计入路径失败（跳过样本，且若本轮计划探测数 >0 但无样本则 `round.advanced=false` 不写健康不推进调度起点，`node_access_probe.go:809-824,833-843`）。`ProbeTargetNodeAccess`（`"node_access"`）走 `DialNodeAccess` 按落地当前有效路径拨号，不写回健康。
  - 入口目标（`ProbeTargetEntry`）不需要 provider：Prober 直连 `entry.ListenHost:Port`（`0.0.0.0`/`::` 归一为 loopback），用内置 SOCKS5 客户端握手（无认证或 RFC 1929 用户名/密码）建立到心跳首项（`LatencyURLs[0]`）的隧道；`Target.Username/Password` 只在内存中使用，不进日志/错误。
- `Probe`（心跳 + 出口画像，两组目标各按序回退）：
  - 目标来源：`ProbeOptions` 只带两组**有序列表** `LatencyURLs` / `IPURLs`，单目标就是单元素列表。设置里的旧单值（`probe_latency_url` / `probe_ip_url`）只在 `app.ProbeService.probeOptions` 这一处边界经 `domain.NormalizeProbeURLs(list, mirror)` 转成列表（去空白、按原顺序去重），执行层不再自行决定优先级。心跳列表全空才用内置 `https://www.gstatic.com/generate_204`，画像列表全空表示不查画像，没有默认出口 IP 服务。非法 URL/未知 target kind 返回 error。
  - 预算：`ProbeOptions.TimeoutMS`（0 → 8000ms）是**每组各一份**的总预算，不是单目标超时；每次尝试按 `attemptBudget(deadline, 剩余目标数)` 即「剩余预算 ÷ 剩余目标数」分配，末项用完剩余预算，上层取消立即停止。短预算下不保证每个目标都拿到足够时间。
  - 心跳：经 dial 建 HTTP(S) 连接按序 GET，计时到响应头（成功最小记 1ms）；仅 200/204 为 `OK=true`，首个成功即停、之后不再请求备用目标；非 200/204、超时、拨号失败都继续下一个目标。整组跑完仍失败时只报一次 `OK=false`（失败等待时间不计入延迟），返回 nil error（`Error` 文本脱敏）。
  - 出口画像：心跳成功后经同一 dial 按序取 JSON（≤64KiB，独立预算），`domain.ParseExitProfile` 兼容 ipify、ipinfo.io、ip-api.com、ipapi.co、ipwho.is、ipapi.is 字段别名（ip/query/origin、country_code/countryCode、city、org/isp/asn/as/connection.*/location.*、lat/lon/loc、hosting/proxy/vpn/mobile 及 security/privacy 嵌套），ASN 从 `AS<num> ...` 或数字解析；按 provider 标记分类 `network_type`（hosting→datacenter、proxy/vpn/tor→proxy、mobile→mobile、明确全 false→residential、无标记→org 关键词或 unknown），并记录 `geo_source`。JSON 解析失败时接受**单个纯文本 IP**，统一用 `netip.ParseAddr` 校验；没有有效 IP（错误页、HTML、空体、非法 IP）继续下一个目标。整组失败不抹掉上一次有效画像、不更新其时间、也不抵消心跳成功（`ExitProfile=nil`，`FailedStage=profile`）。
  - 单目标调用方：入口探测用 `singleTargetOptions` 把两组各自缩短成首项的单元素列表（空组保持为空，不发明默认目标）。落地路径测量由 `chainCandidateProbeOptions`（`app/probes.go:209-217`）只取全局心跳列表首项（绝不展开整组；路径上没有探测目标配置字段，目标恒取全局设置；未配置心跳目标时 `LatencyURLs` 为 nil），以免同轮候选测的是不同站点；候选测量跳过画像（`withoutProfile` 只清空 `IPURLs`）。
  - 日志字段（只进结构化日志，不新增 API 字段）：单次探测 `latency_target_index`（1-based，0=没有成功项）、`latency_attempts`、`latency_fallbacks`、`latency_fallback_used`、`latency_exhausted`、`latency_elapsed_ms`、`profile_target_index/attempts/fallbacks`、`profile_fallback_used`、`profile_exhausted`、`profile_elapsed_ms`、`failed_stage`（`latency`/`profile`），以及 `latency_target`/`profile_target`——只记 `scheme://host/path`，绝不记 query（可能带 token）、凭据或响应正文。整轮 sweep 的 `node probe sweep finished` 另汇总 `latency_fallback_succeeded`、`latency_exhausted`、`profile_fallback_succeeded`、`profile_exhausted`。
- 地理补全：控制面 `app.GeoResolver`（`internal/adapters/geo`）对所有节点只做一轮批量查询：收集本轮唯一出口 IP → `probe_geo_url`（ip-api batch，一次 ≤100 IP）→ 失败/缺失走 `probe_geo_fallback_url`（`{ip}` 模板，限制并发）→ 按 IP 缓存 `probe_geo_ttl_s`。节点已有同 exit_ip 且未过 TTL 的画像时复用，不重复请求；地理查询失败只留空/unknown，不影响健康与延迟。单节点探测与整轮 sweep 走同一路径。
- 节点 sweep 的 profile 跳过：仅当既有 profile 完整（`exit_ip` 非空、`network_type` 非空且非 `unknown`、`country`/`asn`/`latitude` 至少一项）且 `updated_at` 非零、不在未来、年龄小于 `min(probe_geo_ttl_s, 1h)` 时才跳过出口 IP/profile/geo 请求（`probe_geo_ttl_s<=0` 时总是完整探测）；跳过时只测延迟、保留既有 profile、不写 `node_profiles`、不发 `node.profile_updated`，健康/tier 照常更新。down/T3 节点使用关闭画像目标的快速恢复探测（`withoutProfile` 只清空 `IPURLs`，心跳回退列表完整保留；超时 `min(probe_timeout_ms, 2000ms)`），每 4 次恢复探测用一次完整超时，历史 `latency_ms` 大于短超时时立即用完整超时；仍走真实代理延迟探测。节点健康落库后，`Sweep` 与单节点 `ProbeNode` 调 `recordSweepDirectCandidateSamples` 把可比心跳样本写到该落地 active 直连路径 `[L]`（条件：成功须 `LatencyTargetIndex==1` 且 `LatencyURL` 等于路径探测的全局首个心跳目标（目标为空不复用）；失败须 `opts.TimeoutMS >= settings.ProbeTimeoutMS`（两者 `<=0` 时各按 8000ms 处理）且非基础设施失败，故 down/T3 的 2s 恢复短超时失败不记；`errs` 非空、`result.Suspect` 整轮可疑均不写，`app/probe_sweep_direct.go:23-44,67-85`），落地列表与全量 active 路径各只读一次，待写项按 `landing` 字典序排序后逐落地持 `lockNodeAccessLanding`、锁内重读 `GetNodeAccessPathHealth` 经 `applyNodeAccessCandidateSample` 折算并走 `SetNodeAccessPathHealthBatch` 落库（`source="sweep"`，`probe_sweep_direct.go:87-179`），随后经 `PushNodeAccessPathHealthBatch` 批量推送（一次 `ListAllNodeAccessPaths`、一次 `UpdatePathHealth`、逐落地评估发切换事件与 `node.access_measured`（data 仅 `node_key`/`measured_at`），整批 `notifyFailover`/`notifyFailoverRetest`/`wakeNodeAccess` 各一次，`catalog.go:882-935`），原有 `PushHealth` 照常执行。sweep 观测只写结构化日志（`node probe sweep finished`，含分段耗时、profile 取/跳过计数、recovery 计数、回退计数与配置快照），不新增表/列或 API 字段；空 tier 轮次与 scheduler tier 成功日志只进进程 debug logger，不写 `logs` 表/SSE。
- 状态机/纯度规则**已在 `internal/domain` 实现并测试**，probe 适配器不再重复：`domain.ApplyProbe/ApplyDialFailure/MarkStale/NextCooldown/ProbeRoundSuspect/HealthState.Usable`、`domain.ScorePurity/DefaultPurityRules/PurityLabel`；app 的 `ProbeService` 负责调用并持久化（节点健康 `UpdateNodeHealth`、画像 `PutNodeProfile`、落地聚合健康 `SetNodeAccessLandingHealth`）。
- 落地路径健康独立于节点 `target_health('node')` 存储在 `node_access_path_health`；单次探测 timeout/失败只更新该路径的 `failure_count/consecutive_failures/state` 并追加一条失败样本，不会删除路径或改写落地 `hops`（路径软删只由 `ReplaceNodeAccessPaths` 差集触发）。每次探测（成功/失败）追加到 `recent_samples`（保留最近 20 条）；成功样本以 alpha=0.3 更新 EWMA，`p95_ms` 为最近成功样本的 nearest-rank 真实分位数（成功样本 <5 时为 0，选路回退 EWMA，`domain/node_access_path.go:238-260`）；连续失败达到阈值才进入 `down` 并在选路时跳过，后续探测成功可恢复。落地行 `health` 是该轮选中最优路径的汇总视图（`aggregateNodeAccessHealth` 写 `target_health('landing')`），不参与路径选路。落地选中内容 tag 变化时发布 `node.access_path_switched`；节点 tier 变化发布 `node.tier_changed`。落地节点不可用时不换出口；路径探测不回写节点健康。
- **落地路径探测**：落地检查只要求落地 config 存在且未禁用（`nodeChainLandingProbeable` 不看节点直连健康，不因 node health down 整轮跳过，`node_access_probe.go:207-216`）；落地 tier 为 T3 时一律按 T2 中频调度（`domain.NodeAccessSchedulingTier`），新建首轮（落地 `Health.CheckedAt == nil`）不受槽位/到期限制；`nodeAccessPathHopsUsable` 对中转跳要求存在、未禁用且 `health.Usable`（仅 `down` 不可用，unknown/无记录视为可用），末跳落地只要求存在且未禁用（`:641-658`）；候选自测样本以 `source="active"` 写入（`applyNodeAccessCandidateSample`，`node_access_candidates.go:134-204`）。分层探测（`ProbeNodeChainsForTier`，内部 `mode=nodeChainProbeTier`）在 `probeNodeAccessLandingLocked` 里发现直连路径样本够新（存在记录、`CheckedAt != nil` 且 `now - CheckedAt < staleAfter`，即 `nodeAccessPathExploration` 为 false，不看 `Source`）时把它从传给 `selectNodeChainProbeSet` 的 `selectUsable` 集合移除（计入 `candidatesReusedSweep`，summary 日志 message `node chain tier probe round finished` 带 `reused_sweep_candidates` 与 `*_landings` 键，`node_access_probe.go:279-304,746-763`），2 个名额留给中转；直连过期/缺失照常参与；只剩直连可用且够新时本轮 0 次拨号、按既有样本汇总落地健康不判 down，其余可选中转全在冷却且直连够新时走冷却推迟（`len(selectUsable)>0 && len(selection.probes)==0 && skippedCooldown==len(selectUsable)` 判 `zeroProbeCooldown`，`:775-783`）；手动 `ProbeNodeAccessLanding` 与 `POST /nodes/{key}/access/measure`（`MeasureNow` 内注入 prober → `nodeChainProbeManual`）不移除直连。需要探测直连时 `[L]` 仍真实直连探测（`DialTag` 拨 `n:<L>`，复用节点自身出站、无 detour），中转路径走各自内容 tag（`ProbeTargetNodeAccessPath` 的 `Tag`，禁止递归走路由）；直连失败只记入 direct 路径健康，不阻断中转路径探测与选择。同一落地路径健康经 `SetNodeAccessPathHealthBatch` 单事务写、再写落地聚合 `SetNodeAccessLandingHealth` 并 `PushNodeAccessPathHealth` 增量推送与评估（`node_access_probe.go:901-920`）；`ProbeNodeAccessLanding` 供手动探测/测试调用。可达性检查使用 `ProbeTarget{Kind: ProbeTargetNodeAccess}`（`node_access`），经 `probe.RuntimeDialers` 的 `DialNodeAccess` 走落地当前有效路径，不写回任何 health/path health；禁用节点在服务入口/HTTP 创建 Operation 前与拨号时均本地拒绝（`target_unavailable`，不发目标请求），旧检测结果保留可读。探测执行层保留本地策略不可用错误：批次中任一次拨号被本地策略拒绝（如检测中途禁用）即终止整批、返回 `target_unavailable`，保留旧结果与时间戳且不发布完成事件；真实目标网络/HTTP 错误仍按 per-target 分类。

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
- `app.NodeAccessService` 在 `app.New` 装配为 `a.NodeAccess`；`runtime.Manager` 实现 `LandingDemandSource`/`NodeAccessRuntimeSource`/`NodeAccessDialer`；scheduler job `node_access.reconcile` 每 10s 经 `BindNodeAccessReconciler` 调 `MaybeReconcile`（节流/单飞）驱动落地路径维护；`cmd/poold` 注入 `RuntimeDialers{Nodes: mgr, Tags: mgr}`（`Tags` 即 `mgr`，覆盖 `DialNodeAccess`）供可达性检查走有效路径。

已知限制：

- 落地路径通过内容 `tag`（`ProbeTargetNodeAccessPath`）探测；`app.ProbeService.ProbeEntry` 覆盖入口路径；单节点 `probe` 对 `NodeKey` 使用 `DialNode`（不经 health/filter 门禁），符合主动探测需求。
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

测试覆盖：临时文件 DB 的 PRAGMA/权限/迁移幂等（含 0008/0009/0010、账号目标转换与 `migrateNodeAccessTables` 的 marker 单次搬迁/幂等重开/复活防护/孤儿健康跳过/健康软删保留）/事务回滚与 panic 回滚/唯一与外键约束/并发读写；事务回滚与 panic 回滚/唯一与外键约束/并发读写；settings revision 412 语义；source/source run 生命周期、diff、suspect/approve 所需 staged 候选保留、优先级合并、引用保护与孤立清理、50 条 run 保留；节点过滤/游标、health/profile、entry/account/zone CRUD 与 listener 状态；operation/event/log；Fetcher HTTP 条件请求、重定向上限、超时、大小上限、文件白名单、错误分类与退避；Converter Clash YAML/分享链接/base64、插件选项、relay/helper 处理、node_key 稳定性与敏感性、密钥不泄漏；Probe 延迟/画像/超时/拨号失败、SOCKS5 入口、多家 IP API fixture 解析、时区注入时钟。

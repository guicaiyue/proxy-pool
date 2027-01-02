# proxy-pool API 约定

完整契约见 `backend/api/openapi.yaml`（OpenAPI 3.0.3）；前端 TS 类型从该文件
生成。本文只记录跨端约定与实现细节。

## 基础

- 所有端点位于 `/api/v1`，`/healthz`、`/readyz` 除外。
- 鉴权：`Authorization: Bearer <admin token>`；无 cookie/CSRF。`GET
  /api/v1/auth/session` 返回 `{authenticated:true,kind:"bootstrap"}`，否则 401。
- 错误：`application/problem+json`（RFC 9457），字段
  `{type,title,status,code,detail,instance,errors?,trace_id}`；412 额外带
  `revision`。错误码：`validation_failed, not_found, conflict,
  precondition_failed, unauthenticated, forbidden, source_suspect,
  conversion_empty, engine_build_failed, no_available_node,
  quality_unavailable, target_unavailable, port_in_use, listener_failed,
  operation_failed, internal`。401 带 `WWW-Authenticate: Bearer`，429 带
  `Retry-After`。503 用于 `no_available_node`/`quality_unavailable`/
  `target_unavailable`。
- 并发：可写资源（source/entry/account/node/settings）带不透明
  `revision`；PATCH 必须 `If-Match: "<revision>"`，不匹配返回 412 并在
  `ETag` 与 `Problem.revision` 给出当前 revision。DELETE 带 If-Match 时校验。
- 分页：`?limit=1..200`（默认 50）`&cursor=` → `{items, next_cursor}`；
  `next_cursor` 为 null 表示结束；排序稳定。
- 时间：RFC 3339 UTC；时长字段 `_ms`/`_s`；未知/未测为 `null`，不写 0。
- 长操作：`202 + Location: /api/v1/operations/{id}`，可带 `Idempotency-Key`
  （24h 去重）；`Operation` 状态 `queued/running/succeeded/failed/canceled`。

## 资源

### 快照与状态

- `GET /api/v1/snapshot`：`{revision, generated_at, engine, nodes[NodeBase],
  entries, node_access_landings, zones, counts}`，节点项不含健康/画像（`node_access_landings` 项自带落地聚合 `health`）；`node_access_landings`
  是轻量落地视图（每项仅 `landing_node_key`、`hops`、`paths_updated_at`、`revision`、`health`），
  `counts.node_access_landings` 同步返回落地数量（`/status`、`/diagnostics` 的 `counts` 同此键）；
  `ETag: W/"catalog-<rev>"`。
- `GET /api/v1/node-status`：`{revision, items:[{node_key, health, profile}]}`，
  独立 ETag；画像未知为 null。
- `GET /api/v1/status`、`GET /api/v1/engine`、`GET /api/v1/diagnostics`：
  运行状态与诊断。
- `POST /api/v1/engine/reconcile`：202 Operation；只在 EngineHash 变化时重建。

### 来源

`GET/POST /sources`、`GET/PATCH/DELETE /sources/{id}`、
`POST /sources/{id}/refresh`（202）、`GET /sources/{id}/runs`、
`GET /sources/{id}/runs/{runId}`（含 diff/skipped/error）、
`POST /sources/{id}/runs/{runId}/approve`（202）。

- `Source.state`：`{etag,last_modified,last_run_id,last_sha256,last_ok_at,
  node_count,next_attempt_at}`。
- `Source.kind` 为 `url`（URL 订阅）、`file`（本地文件）或 `manual`（手动内联节点）；`manual` 用 `content` 传分享链接/Clash YAML/裸节点 YAML（`SourceCreate.url` 传 `""`），不走定时抓取、保存即校验并应用、不进 suspect 审批。`Source` 响应恒带 `content`（非 manual 为 `""`）。
- `SourceRun.state`：`queued/running/applied/suspect/approved/failed/
  not_modified`；`diff` 为 `added/removed/changed/unchanged`。
- `headers` 只在创建/更新请求中出现，响应仅 `options.header_names`。

### 节点

- `GET /nodes?q=&country=&protocol=&source_id=&health=&disabled=&tag=&limit=&cursor=`。
- `GET/PATCH /nodes/{key}`；PATCH 支持 `disabled/tags/note/country`。
- `POST /nodes/{key}/probe`（202）、`POST /nodes/probe`（批量，空 body 为 sweep，202）、
  `POST /nodes/bulk`（`{keys,patch}`）、`GET /nodes/{key}/profile`。
- **节点自动访问（节点详情入口）**：`GET /nodes/{key}/access` → 200
  `NodeAccessView`。字段：`node_key`、`state`（`optimized|direct|unmeasured|unavailable|disabled`）、
  `reason_code`（`transit_faster|direct_faster|direct_unmeasured|transit_unmeasured|
  primary_retained|direct_unavailable|landing_unavailable|no_usable_path|
  pending_engine|no_candidates|cap_exceeded|disabled|no_source`）、
  `detail`（人类可读中文说明）、`demand`（任意端口上启用账号指定且未禁用的节点，或最近使用过的落地）、`managed`（该落地是否存在 `node_access_landings` 自动路径配置行，不是恒真标记）、
  `paths_updated_at`（可空，最近一次换链/比选提交时间；周期 keep 轮与手动复测均不改它）、`current`（`NodeAccessPath`，服务端按实际选路状态给出
  当前新连接使用的路径）、`direct`（当前路径恰为直连 `[L]` 时与 `current` 同值，中转路径时为 `null`）、
  `gain_ms`/`gain_percent`（保留字段，**恒 `null`**：每落地只存 1 条当前路径，不再保留直连基线做收益比较）、`candidates[]`
  （`NodeAccessCandidate`，**恒 ≤1 条**——该落地唯一的 active 路径；`NodeAccessCandidateLimit`/4 条候选已删除）、`measured_at`（当前路径最近测量时间）、
  `stale`（**兼容字段，恒 `false`**：路径样本不按年龄过期，也没有路径级健康状态）、`waiting_reason`（`capacity|measurement|pending_engine|no_source`，可空）与 `waiting_detail`、`transit_best_ms`/`transit_measured`（当前路径为中转链且已测得延迟时给出该链 `latency_ms` 与 `1`，直连时为 `null`/`0`）。
  `NodeAccessPath` 字段：`tag/hops/prefix/direct/selected/latency_ms/checked_at`；`NodeAccessCandidate` 字段：`tag/hops/prefix/active/selected/latency_ms/checked_at`——两者都**没有** `ewma_ms/p95_ms/state/sample_count/success_count/failure_count/source`（随 `node_access_path_health` 整表删除）；`tag` 为内容路径 tag（直连 `n:<landing>`、一跳中转 `p:<relay>/<landing>`、双中转 `p:<R1>/<X>/<L>`），`hops` 最多 3 跳。
  `state` 按落地节点健康与当前路径派生：节点被人工禁用 → `disabled`；无可用路径且节点在 `disabled_until` 窗口内 → `unavailable`；否则按选中路径是直连（`direct`）还是中转（`optimized`），从未测过为 `unmeasured`。
  选路不存名次：每落地只有 1 条 active 路径（部分唯一索引保证），`latency_ms` 就是该路径最近实测端到端延迟，`paths_updated_at` 只在换链/比选提交时推进。
  `POST /nodes/{key}/access/measure`（202 Operation，`kind=node.access_measure`）只复测该落地当前那条路径，不发起新的比选，也不改 `paths_updated_at` 或引擎出站集合。
  `current` 来自 runtime 下一次连接预测（`NodeAccessRuntimeView` 与真实路由共用同一只读选择函数；读取不写选择状态、不发事件、不登记需求），
  无状态时回退同一纯选择函数；前端不自行重算，也不用其它数值冒充当前
  路径延迟；未探测、不可用原因必须区分，不显示 0。节点不存在返回
  404；节点存在但尚未建立自动路径行时仍返回 200（`state`/`reason_code`/`waiting_reason` 说明，如 `no_source`/`no_candidates`）；
  进程未装配节点访问能力返回 503 `target_unavailable`。
- AI 入口可达性（按需、只读，不写健康/画像/质量，不参与选路与周期 sweep）：
  检测经该节点**当前有效路径**（该落地有可用自动路径时用其选中内容 tag，否则用 `n:`
  直连 tag，经 runtime `DialNodeAccess`）。
  - `GET /nodes/{key}/reachability` → 200 `{node_key, checked_at, status, items[],
    stale, stale_reason}`。`status` 为 `pass|warn|fail|challenge|unknown`：内置目标
    全部 pass 才汇总 pass，否则取最差（`challenge > fail > warn > unknown`，缺项按
    unknown 计）。`items[]` 每项 `{target, name, status, http_status, latency_ms,
    message, cf_ray}`（`target` 为 `openai/anthropic/gemini/grok/workbuddy`；`http_status`/
    `latency_ms`/`cf_ray` 在无实测值时是 `null`）。尚无结果（从未检测）返回 404；节点
    不存在返回 404；进程未装配可达性能力返回 503 `target_unavailable`。已知出口 IP 或
    选路用出口国家变化后仍返回 200，但带 `stale=true` 且 `stale_reason=exit_changed`，
    表示结果是按旧出口测的、建议重测（不删结果、不改写库）；这两个字段读取时计算，不落库。
  - `POST /nodes/{key}/reachability-check`：禁用节点在创建 Operation 前本地返回 503 `target_unavailable`（不发目标请求；旧结果仍可 GET）；检测中途若某次拨号被本地策略拒绝，Operation 以 `target_unavailable` 失败，旧结果/时间戳保留且不发布完成事件，且在途拨号随批次取消一起停止（不继续占用探测并发）；可选 body `{"force":true}`，返回 202
    Operation（`kind=node.reachability`，`result={node_key, reachability}`）；body 非法
    400，节点不存在 404，未装配能力 503 `target_unavailable`。幂等键作用域为
    `node.reachability:<node_key>:force=<0|1>:<client key>`（客户端 key 为空时不幂等），
     避免不同节点或不同 force 复用同一操作。结果按持久化 `checked_at` 复用 600s（重启
     后仍可复用）；`force=true` 只绕过缓存，不绕过「同节点 10 秒内至多启动一次真实检测」
     的冷却；冷却中、引擎未就绪或该节点在活动引擎代里没有任何可用出站等执行错误写在
     Operation 的 `error` 上，不写进 202 响应（不会用直连替代：有 managed 路径时经其
     终端 tag，无 managed 路径时才用 `n:` 直连 tag；也不会写成所有目标均失败）。同一
    节点已有检测进行时后来者共用该次结果；只有真正完成的检测写入结果并发布一次
    `node.reachability_checked` 事件。
  - 每次真实检测固定探测全部内置 HTTPS 目标（OpenAI `/v1/models`、Anthropic `/v1/messages`、
    Gemini Discovery `?version=v1beta`、xAI `/v1/models`、WorkBuddy 首页 `https://www.workbuddy.ai/`），显式 GET、不跟随重定向、
    不重试、不带凭据；单目标总超时 10s、响应头超时 6s、只读前 8 KiB 正文且正文不落库；
    每节点最多同时 3 个目标请求，各占一个低优先级探测槽位。
- 节点身份 `node_key` 只由规范化配置 + credTag 派生，名称/来源顺序不参与。
- DNS 配置：`nodes[].dns_servers`（节点覆盖，空数组清除）、`sources[].options.dns_servers`（来源覆盖，按来源 priority 取第一个非空）与 `settings.{dns_servers,dns_strategy,dns_disable_cache,dns_timeout_ms}`；节点画像含 `latitude/longitude/network_type/geo_source/hosting/proxy`，地理批量查询由 `settings.probe_geo_url/probe_geo_fallback_url/probe_geo_ttl_s` 控制。

### 端口条目与账号

- `GET/POST /entries`、`GET/PATCH/DELETE /entries/{id}`、
  `POST /entries/{id}/probe`（202）。
- Entry 只有过滤条件、策略 `strategy`（`rotate|random|least_conn`，默认 `rotate`）
  与可选的自动换绑 `failover`，没有模式与 `chain_id`；条目过滤
  `EntryFilter{countries,exclude_countries,protocols,source_ids,tags,max_latency_ms,ip_families,quality_tiers,required_services}`
  （`max_latency_ms` 只纳入最近一次测速不高于该值的节点，未测速节点不计入；
  `countries` 先比节点配置国家，空时回落到实测出口国家；`exclude_countries`
  剔除命中这两个来源任一的国家，国家未知的节点不会被排除（「其它地区」口靠它收口，
  同一代码不能同时出现在允许与排除列表）；
  `ip_families` 取 `[v4]` / `[v6]` / `[v4,v6]`，按**实测出口 IP** 的版本收口，
  勾选后未测出出口 IP 的节点不计入，不传表示不限；
  `quality_tiers` 取 `[1]` / `[2]` / `[3]` / 组合，按节点的**已评估质量层级**收口
  （1=T1 高价值、2=T2 普通、3=T3 不可用），未评估过质量的节点不计入，不传表示不限；
  `required_services` 取 `[openai,anthropic,gemini,grok,workbuddy]` 子集，要求所选项的单项可达性结果
  新鲜且 `pass`（过期、`warn/challenge/unknown/fail` 或缺失都视为证据缺失）；未勾选服务
  不参与判断，未配置时零额外服务探测。`Entry.failover` 可空，任意端口（含系统端口）可设，
  字段为 `rank_by`（`latency|country|quality`）、
  `minimize_reuse` 与可选保序 `country_order`（2 字母代码、去重、必须属于 `countries` 允许集）；
  关闭用显式 `null`，省略表示不变。它只作用于指定了节点的账号；未指定节点的账号按
  「端口 ID + 用户名」哈希固定，随节点池变化自然换节点。
- 分类：`GET/POST /entry-categories`（系统分类固定排第一）、
  `PATCH/DELETE /entry-categories/{id}`。条目用 `category_id` 归类，
  `null` 表示未分类；`PATCH` 省略该字段表示不改，显式 `null` 表示清空。
  系统分类（`system:true`）由服务端播种、不可删除，其下端口不可删除、不可移出
  （删除分类只把条目变成未分类，不删端口）。系统分类按 `system_slot` 播种八个永久口
  （`low_latency`、`hk`、`sg`、`tw`、`us`、`jp`、`other`、`high_quality`），槽位只读、不可由 API 指定；
  `other` 用 `exclude_countries` 排除其余五个地区；`high_quality` 是 `max_latency_ms=1000` +
  `quality_tiers=[1]` 的高质量口。
- `GET /entries/{id}/candidates`：按请求现算的候选节点（过滤 ∧ 健康 ∧ 引擎现有出站），按延迟升序，带
  `latency_ms/health_state/checked_at/ip_family/quality_tier`（`ip_family` 为空表示还没测出出口 IP；
  `quality_tier` 为 `null` 表示还没评估过质量）；
  `engine_checked=false` 表示运行时没提供出站视图（列表只按过滤与健康算），
  `missing_outbound` 是符合条件但引擎里还没有出站的节点（拨不通，等下一次重建）。
  所有端口返回同一**节点池**：满足过滤的节点，附 `path_type`（`direct|transit|unknown`）、
  `exit_ip`/`exit_country`、质量层级、逐服务证据（`services`）与 `source_missing`；候选行按
  有效路径延迟升序，未测节点排后。开启 `failover` 时 `failover_preview` 给出逐账号预计结果与
  `switch/keep/degraded/waiting_data/unavailable` 计数，预览不消费名额、不落盘。
  `unmeasured_count` 表示符合基础条件但没有新鲜有效路径延迟的节点数，`over_limit_count` 表示延迟有效但超出端口上限的节点数。两者都是当前快照的统计，不是任务队列长度。
  `items` 的健康门禁与实际选路同口径：节点必须未人工禁用、不在 `disabled_until` 窗口内
  （`Health.UsableAt`），并且有一条可用当前路径；处于异常禁用窗口的落地即使中转链测通也不入选
  （只能等阶梯探测恢复或 `failover` 换绑），延迟取该落地当前路径的 `latency_ms`（无实测按未测处理）；
  质量层级、IP 版本等其它过滤轴照常生效，不替换落地；候选视图因此与实际拨号一致。
  视图与质量字段（均为必填）：`view_source`（`runtime|store`，优先用运行时已发布的节点路由、
  健康、质量与出站；运行时视图读不到才回查存储并标 `store`）、`quality_state`
  （`ok|stale|unavailable|not_applicable`：`ok`=读到且当前；`stale`=最近一次读取失败、继续
  用上次成功快照；`unavailable`=没有任何可用快照；`not_applicable`=该端口没配质量条件，质量
  层级不参与筛选）、`quality_source`（`runtime|store|none`）、`quality_updated_at`（最近一次
  成功读取质量表的时间，未知为 `null`）。**空态**：端口启用了质量条件（`quality_tiers` 非空）
  而质量数据完全不可用时，接口返回 503 `quality_unavailable`，不放宽筛选、不返回空列表。
  `stale` 时仍按上次快照选路，并在 `quality_updated_at` 给出上次成功时间。
- `listener{state,error,since}` 由 listener 管理回写，不改变 entry revision；
  可选扩展字段 `code`（`port_in_use`/`listener_failed`）与 `addr` 在已知时填充
  （`/diagnostics` 的 listener 行同样可选）。
- 账号：`GET/POST /entries/{id}/accounts`、
  `GET/PATCH/DELETE /entries/{id}/accounts/{accountId}`、
  `POST .../rotate-password`、`POST .../reveal`。列表/详情不含 password；
  reveal/rotate 返回 `{username,password}` 且 `Cache-Control: no-store`。
  `target` 只有可选 `{node_key}`；不传表示按端口 ID + 用户名哈希固定。`AccountCreate/Patch`
  支持 `auto_assign:true`（与 `target` 互斥）由服务端按端口池与排序自动挑选落地，所有端口可用；
  未开启 `failover` 时按延迟默认排序且不迁移已有账号。指定了节点的账号在开启 `failover`
  的端口上带 `failover` 证据视图：`enabled`、`status`（`keep|degraded|waiting_data|unavailable|fixed`）、
  `reason`/`detail`、`needs_retest`/`missing_evidence`、`rank_by`/`minimize_reuse`、
  `effective_latency_ms`/`admission_latency_ms`/`trigger_latency_ms`（触发线为 `2 × max_latency_ms`）、
  `exit_ip`/`exit_country`/`occupancy`、`services`（四项单项结果与 fresh/stale 标记）、
  `source_missing`、`last_switch`（`old_node_key`、`new_node_key`、`reason`、`basis`、`created_at`）。
  未开启自动换绑的端口显示 `fixed`；自动换绑仅在提交事务实际改写目标后更新
  `last_switch` 与 `account.failover_switched` 事件。

### 分区、设置、操作

- 链路没有管理 API：`/chains*` 已删除。`GET /snapshot` 的 `node_access_landings` 返回系统维护的
  自动访问落地轻量列表（无 `id`/`name`/`mode`/`enabled`/`managed`/`candidates` 字段），不可创建/修改/删除；
  节点访问详情用 `GET /nodes/{key}/access`，复测已发布路径用 `POST /nodes/{key}/access/measure`。`managed=true` 代表已纳管；`cap_exceeded` / `capacity` 表示已保存当前路径但正式引擎仅发布直连（默认上限 2048 个落地 = 4096 出站预算 ÷ 每落地最多 2 个中转出站槽），不表示等待比选。路径切换事件为 `node.access_path_switched`
  （payload 含 `landing_node_key`、`old_tag`/`new_tag`、`old_hops`/`new_hops`、`old_prefix`/`new_prefix`、
  `old_state`/`new_state`、`reason`；`reason` 取 `initial`/`latency_order`/`latency_limit`/`current_unavailable`/`recovered`）。`node.access_measured` 已随路径健康表一起退役，不再发布。不再运行分层保活，也没有周期 `probe.sweep`；唯一的周期测量是 `RunRelayScans` 按 `relay_scan_interval_s`（默认 4h）先测各落地当前路径，测通且未超阈值/端口限值时只 keep 刷新该路径 `latency_ms/checked_at`，否则用直连 + 池前 3 非自身链比选并只写最快 1 条。`POST .../access/measure` 只复测当前路径，不改变路径集合与中继集合。路径样本不按时间自动过期。
- `GET /zones`、`PATCH /zones/{country}`（`{zone}`）、`POST /zones/sync`（202）。
- `GET /relays`：当前中继池 `items[]`，包含节点标识、名称、国家、状态（节点级 `health.state` 派生值）、延迟 `latency_ms`（节点 `target_health.latency_ms`，池即按它升序取前 `relay_pool_size` 个）、使用次数 `usage_count`（进程内成功业务拨号，排除探测）、`active_connections`、当前经它中转的 `landing_count` 与 `landing_keys`（按生效路径 `p:` tag 的全部中转 hop 计入）。不返回代理配置或凭据。
- `GET/PATCH /settings`：白名单键 + `If-Match` revision；响应不含任何密钥
  （pepper 永不下发）。
  - 中继池容量 `relay_pool_size`（1..16，默认 10）；`relay_max_latency_ms`（1..60000，默认 400）**字段保留但不再参与池准入**——池按 `target_health.latency_ms` 升序取前 `relay_pool_size` 个可用节点，没有留任、坏样本淘汰或收紧准入；优化触发门槛 `relay_landing_min_latency_ms`（1..60000，默认 700）在周期当前路径延迟达到（`>=`）该值、超匹配端口最严 `max_latency_ms` 或测不通时触发比选；周期检测间隔 `relay_scan_interval_s`（600..86400，默认 14400，单位秒）；节点异常禁用探测阶梯 `node_probe_ladder_s`（1..8 档、每档 1..86400 秒、严格递增，默认 `[5,20,60,600,3600]`，非法 400）。每轮先测当前路径，需要比选时只测直连与池内**前 3 个非自身**中继链（前缀 + `[L]`，支持双中转 `[R1, X, L]`），**只写最快 1 条**并推进 `paths_updated_at`；keep 轮不改路径集合、不推进 `paths_updated_at`。样本不按年龄过期。旧键 `node_access_tolerance_ms`、`node_access_probe_interval_s`、`probe_interval_s` PATCH 均返回 400。
  - 探测地址：`probe_latency_urls`（心跳）与 `probe_ip_urls`（出口画像）各为 1–8 个有序
    http(s) 地址（去空白、按原顺序去重，必须含主机名）。**列表权威**，
    `probe_latency_url` / `probe_ip_url` 是各自列表首项的镜像；GET 总是返回非空列表与首项
    镜像。PATCH 语义：只发列表=整组替换并写回首项；只发单值=用该值替换整组；同一组的单值
    与列表一起提交返回 400 `validation_failed`（`errors[].path` 为该组列表键）；只改其它
    设置时保留原列表。`probe_timeout_ms`（默认 8000，范围 500..60000）是心跳与画像**各自**
    的总预算，不是单目标超时。
- `Node` 增加只读可选字段 `quality_tier`（1/2/3）、`quality_score`、`quality_reason`、`quality_updated_at`、`next_probe_at`；事件包含 `node.health_changed`（data 为派生的 `state` 与 `fail_streak`/`disabled_until`，不落库）、`node.access_path_switched`（落地路径切换）与 `node.tier_changed`。
- `GET /operations/{id}`、`GET /operations?state=&kind=`。

### 连接（进程内）

- `GET /connections`：`items` 按「进行中优先、时间倒序」返回，附 `active` 计数；每项含 `host/port`、`protocol`（socks5/http）、`listen_addr/client_addr`、`username`、`entry_id`、`route`（必填 `node_key/tag/country`，其中 `tag` 为实际拨号的内容 tag（`n:<L>`/`p:<R>/<L>`）；`managed` 仅在走了自动路径（为 true）时返回；`hops` 非空时返回：完整节点路径，直连回退为 `[L]`）、`bytes_up/down`（客户端→目标 / 目标→客户端）、`state`（active/closed）、`started_at/closed_at`、`error`。连接记录反映建立时的路径；`GET /nodes/{key}/access` 的 `current` 反映当前选择，两者语义不同。全部在内存里，重启清空；关闭记录最多留最近 200 条，不走 SSE。
- `POST /connections/{id}/close`：关闭一条活动连接（同时关闭客户端侧，让 relay 退出）；未知 id 返回 404，已关闭返回 409。

### 事件与流

- `GET /events?after_seq=&limit=`、`GET /logs?after=&limit=&level=`。
- `GET /stream?channels=events,operations[,logs]`（SSE）：
  - 响应头 `text/event-stream`、`Cache-Control: no-cache`、`X-Accel-Buffering: no`；
    每 15s `: ping`；Bearer 鉴权。
  - 持久事件 `id: <seq>`，支持 `Last-Event-ID`；超窗先发 `event: stream.gap`。
  - 事件：`engine.rebuilt`、`engine.build_failed`、`source.run_finished`、
    `source.suspect`、`node.catalog_changed`、`node.health_changed`、
    `node.profile_updated`、`node.reachability_checked`、`node.tier_changed`、`entry.listener_changed`、
    `node.access_path_switched`、`operation.updated`、
    `probe.sweep_finished`、`settings.changed`、`stream.gap`、`log`。
  - `log` 无 id 不重放；持久事件的 `data` 是完整 `Event` JSON
    `{seq,type,at,data}`，`stream.gap` 的 `data` 是 `{latest_seq,window}`。
  - 慢消费者缓冲（64）满即断开。

## 生成

契约是唯一源，两份生成物都不手改：

```bash
make gen-api                      # → backend/api/gen/api.gen.go
make check-api                    # 只读：生成器 stdout 与已提交文件逐字节比较
cd frontend && pnpm gen           # → frontend/packages/api-client/src/schema.d.ts
cd frontend && pnpm gen:check     # 只读：openapi-typescript --check
```

- 产物：`backend/api/gen/api.gen.go`（models + std-http server + embedded spec）与
  `frontend/packages/api-client/src/schema.d.ts`。
- `backend/api/oapi-codegen.yaml` 不写死输出路径，由调用方决定：`make gen-api` 传
  `-o api/gen/api.gen.go` 写文件；`make check-api` 让生成器输出到 stdout，再用
  `cmp - api/gen/api.gen.go` 比较。**检查只读**：不覆盖生成物、也不看 git 暂存区，
  因此未暂存但正确的生成物会通过，手改的内容也不会被检查覆盖。
- 生成器固定 `GOTOOLCHAIN=go1.26.0`（embedded spec 的 flate 压缩结果随 Go 版本变化）；
  生成物或契约缺失、契约非法时 `make check-api` 与 `pnpm gen:check` 都非零退出并打印原因。
- `make check` 已包含 `check-api`；CI 仍分开调用 `check-go` 与 `check-api`，只生成一次。
- HTTP 适配器实现 `api.ServerInterface`，所有错误统一渲染为 Problem。

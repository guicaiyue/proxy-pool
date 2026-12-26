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
  quality_unavailable, target_unavailable, chain_unavailable, port_in_use, listener_failed,
  operation_failed, internal`。401 带 `WWW-Authenticate: Bearer`，429 带
  `Retry-After`。503 用于 `no_available_node`/`quality_unavailable`/
  `target_unavailable`/`chain_unavailable`。
- 并发：可写资源（source/entry/account/chain/node/settings）带不透明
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
  entries, chains, zones, counts}`，不含健康/画像；`ETag: W/"catalog-<rev>"`。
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
- `SourceRun.state`：`queued/running/applied/suspect/approved/failed/
  not_modified`；`diff` 为 `added/removed/changed/unchanged`。
- `headers` 只在创建/更新请求中出现，响应仅 `options.header_names`。

### 节点

- `GET /nodes?q=&country=&protocol=&source_id=&health=&disabled=&tag=&limit=&cursor=`。
- `GET/PATCH /nodes/{key}`；PATCH 支持 `disabled/tags/note/country`。
- `POST /nodes/{key}/probe`（202）、`POST /nodes/probe`（批量，空 body 为 sweep，202）、
  `POST /nodes/bulk`（`{keys,patch}`）、`GET /nodes/{key}/profile`。
- **节点自动访问（节点详情入口，2026-12-25 实施，2026-12-26 随 `v2026.12.26` 上线）**：`GET /nodes/{key}/access` → 200
  `NodeAccessView`。字段：`node_key`、`state`（`optimized|direct|unmeasured|unavailable|disabled`）、
  `reason_code`（`transit_faster|direct_faster|direct_unmeasured|transit_unmeasured|
  within_tolerance_or_dwell|direct_unavailable|landing_unavailable|no_usable_path|
  pending_engine|not_demanded|no_candidates|cap_exceeded|budget_exhausted|disabled`）、
  `detail`（人类可读中文说明）、`demand`、`managed`、`chain_id`（可空）、`chain_enabled`、
  `candidates_updated_at`（可空）、`current`（`NodeAccessPath`，服务端按实际选路状态给出
  当前新连接使用的路径）、`direct`（直连候选 `[L]` 的测量）、`gain_ms`/`gain_percent`
  （直连基线延迟 - 当前路径延迟；仅直连与当前**两侧都满足近期成功样本**——`state=healthy`、
  `success_count>0`、正延迟、非 stale、`checked_at` 在调度层有效期 `NodeChainCandidateSampleTTL` 内（T1 180s、T2 900s、managed T3 按 T2 900s、显式 T3 2700s）、同目标同口径——
  时计算，否则双 `null`；失败/degraded、显式 stale、过期样本会让 `reason_code` 退为
  `direct_unavailable`/`direct_unmeasured` 且 `detail` 说明不可比/过期原因）、`candidates[]`
  （`NodeAccessCandidate`：`path_key/hops/prefix/slot/active/selected/health`，`health`
  复用 `ChainCandidateHealth`；过期样本按有效期展示 `stale=true`）、`measured_at`（当前
  路径最近测量时间）。`NodeAccessPath` 字段：`path_key/hops/prefix/direct/selected/latency_ms/
  ewma_ms/p95_ms/state/sample_count/success_count/failure_count/stale/checked_at/source`。
  `current` 来自 runtime 下一次连接预测（`NodeAccessRuntimeView` 与真实路由共用同一只读选择函数；读取不写选择状态、不发事件、不登记需求），
  无状态时回退同一纯选择函数；前端不自行重算最佳路径，也不用所有候选最小值冒充当前
  路径延迟；未探测、不可用、未切换原因必须区分，不显示 0 或“最快”。节点不存在返回
  404；节点存在但尚未被需求时仍返回 200（`state`/`reason_code` 说明，如 `not_demanded`）；
  进程未装配节点访问能力返回 503 `target_unavailable`。
- AI 入口可达性（按需、只读，不写健康/画像/质量/路径健康，不参与选路与周期 sweep）：
  检测经该节点**当前有效路径**（有 managed node 链时用其选中的终端 tag，否则用 `n:`
  直连 tag，经 runtime `DialNodeAccess` 或等价接口）。
  - `GET /nodes/{key}/reachability` → 200 `{node_key, checked_at, status, items[],
    stale, stale_reason}`。`status` 为 `pass|warn|fail|challenge|unknown`：四个内置目标
    全部 pass 才汇总 pass，否则取最差（`challenge > fail > warn > unknown`，缺项按
    unknown 计）。`items[]` 每项 `{target, name, status, http_status, latency_ms,
    message, cf_ray}`（`target` 为 `openai/anthropic/gemini/grok`；`http_status`/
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
     终端 tag，无 managed 路径时才用 `n:` 直连 tag；也不会写成四家服务均失败）。同一
    节点已有检测进行时后来者共用该次结果；只有真正完成的检测写入结果并发布一次
    `node.reachability_checked` 事件。
  - 每次真实检测固定四个 HTTPS 目标（OpenAI `/v1/models`、Anthropic `/v1/messages`、
    Gemini Discovery `?version=v1beta`、xAI `/v1/models`），显式 GET、不跟随重定向、
    不重试、不带凭据；单目标总超时 10s、响应头超时 6s、只读前 8 KiB 正文且正文不落库；
    每节点最多同时 3 个目标请求，各占一个低优先级探测槽位。
- 节点身份 `node_key` 只由规范化配置 + credTag 派生，名称/来源顺序不参与。
- DNS 配置：`nodes[].dns_servers`（节点覆盖，空数组清除）、`sources[].options.dns_servers`（来源覆盖，按来源 priority 取第一个非空）与 `settings.{dns_servers,dns_strategy,dns_disable_cache,dns_timeout_ms}`；节点画像含 `latitude/longitude/network_type/geo_source/hosting/proxy`，地理批量查询由 `settings.probe_geo_url/probe_geo_fallback_url/probe_geo_ttl_s` 控制。

### 端口条目与账号

- `GET/POST /entries`、`GET/PATCH/DELETE /entries/{id}`、
  `POST /entries/{id}/probe`（202）。
- Entry 模式 `random|sticky|specify|chain`；random 策略
  `rotate|random|least_conn`；条目过滤
  `EntryFilter{countries,exclude_countries,protocols,source_ids,tags,max_latency_ms,ip_families,quality_tiers,required_services}`
  （`max_latency_ms` 只纳入最近一次测速不高于该值的节点，未测速节点不计入；
  `countries` 先比节点配置国家，空时回落到实测出口国家；`exclude_countries`
  剔除命中这两个来源任一的国家，国家未知的节点不会被排除（「其它地区」口靠它收口，
  同一代码不能同时出现在允许与排除列表）；
  `ip_families` 取 `[v4]` / `[v6]` / `[v4,v6]`，按**实测出口 IP** 的版本收口，
  勾选后未测出出口 IP 的节点不计入，不传表示不限；
  `quality_tiers` 取 `[1]` / `[2]` / `[3]` / 组合，按节点的**已评估质量层级**收口
  （1=T1 高价值、2=T2 普通、3=T3 不可用），未评估过质量的节点不计入，不传表示不限；
  `required_services` 取 `[openai,anthropic,gemini,grok]` 子集，要求所选项的单项可达性结果
  新鲜且 `pass`（过期、`warn/challenge/unknown/fail` 或缺失都视为证据缺失）；未勾选服务
  不参与判断，未配置时零额外服务探测。**2026-12-26**：`Entry.failover` 可空，
  仅非系统 `specify` 端口可设，字段为 `rank_by`（`latency|country|quality`）、
  `minimize_reuse` 与可选保序 `country_order`（2 字母代码、去重、必须属于 `countries` 允许集）；
  关闭用显式 `null`，省略表示不变。系统端口/非 specify 端口写入 `failover` 返回 400。
  链的 `filter` 仍是 `Filter`，
  没有 `max_latency_ms`/`exclude_countries`/`ip_families`/`quality_tiers` 轴（链的 `countries` 同样先比
  配置国家、缺失时回落实测出口国家）。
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
  开启 `failover` 的非系统 `specify` 端口返回**落地池**：只含满足原始准入（`max_latency_ms`
  采用生效路径延迟、国家/服务/质量/可用性硬条件）的节点，附 `effective_latency_ms`（生效路径）、
  `exit_ip`/`exit_country`、`occupancy`（本端口其他已启用账号按规范化出口 IP 分组的占用，
  同 IP 多 node_key 合计）、`quality_score`、`service_evidence`/`source_missing` 与
  `unknown_exit_count`（出口 IP 未知的候选数）；`failover_preview` 给出逐账号预计结果与
  `switch/keep/degraded/waiting_data/unavailable` 计数，预览不消费名额、不落盘。
  未开启 `failover` 的 specify 与 chain 入口保持空列表（specify 严格固定、chain 走链路）。
  `items` 的健康门禁与实际选路共用同一个 `reachable` 覆盖（2026-12-25）：`random`/`sticky`
  在落地 managed node 链有独立有效端到端样本时，落地直连 `down` 仍可入选；延迟、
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
  `AccountCreate/Patch` 支持 `auto_assign:true`（与 `target` 互斥）由服务端按端口池与排序
  自动挑选落地；禁用 `failover` 时按延迟默认排序且不迁移已有账号。specify 账号响应带
  `failover` 证据视图：`enabled`、`status`（`keep|degraded|waiting_data|unavailable|fixed`）、
  `reason`/`detail`、`needs_retest`/`missing_evidence`、`rank_by`/`minimize_reuse`、
  `effective_latency_ms`/`admission_latency_ms`/`trigger_latency_ms`（触发线为 `2 × max_latency_ms`）、
  `exit_ip`/`exit_country`/`occupancy`、`services`（四项单项结果与 fresh/stale 标记）、
  `source_missing`、`last_switch`（`old_node_key`、`new_node_key`、`reason`、`basis`、`created_at`）。
  未开启自动换绑的 specify 显示 `fixed`；自动换绑仅在提交事务实际改写目标后更新
  `last_switch` 与 `account.failover_switched` 事件。

### 链、分区、设置、操作

- `GET/POST /chains`（`GET` 支持 `mode`、`landing_node_key` 过滤与 `include_managed`；
  `include_managed` 默认 `false`：只返回显式链，`true` 才含 managed 链，仅供运维/测试）、
  `GET/PATCH/DELETE /chains/{id}`、
  `POST /chains/{id}/probe`、`GET /chains/{id}/candidates`、`POST /chains/{id}/candidates/refresh`（202 Operation，node/auto 手动刷新候选）。
- 链写入（`POST /chains`、`PATCH /chains/{id}`）的 `filter` 只认
  `countries/protocols/source_ids/tags`；携带条目专用过滤轴 `filter.max_latency_ms` 或
  `filter.quality_tiers` 时返回 400 `validation_failed`，`errors[].path` 为
  `filter.max_latency_ms` / `filter.quality_tiers`（domain 校验同样拒绝，避免写入被静默忽略）。
- `Chain` 字段：`id/name/enabled/mode/hops/filter/min_hops/max_hops/candidate_limit/probe_url/landing_node_key/candidates_updated_at/managed/revision/health`。`mode` 为 `fixed`（默认）、`auto` 或 `node`；固定链 `hops` 为 1..4 个不重复非禁用节点；auto/node 的 `hops` 是服务端当前选中的候选路径，未选出时可为空数组。`filter` 复用 `countries/protocols/source_ids/tags`。`managed` 为只读（`ChainCreate`/`ChainPatch` 不接受）；`managed=true` 是程序按需维护的节点自动访问链，默认不在 `GET /chains` 列出，PATCH/DELETE 返回 409 `conflict`。
- 自动链（`mode=auto`）是 opt-in：`min_hops` 1..4（默认 1）、`max_hops` 1..4（默认 2）、`candidate_limit` 2..32（默认 8）；`probe_url` 可空（回落到全局 `probe_latency_url`）。候选路径由服务端生成并做端到端探测，估算只用于候选排序，选路以实测候选健康为准；单次 timeout 不会删除候选。自动选路可能改变最后一跳/出口 IP，需要固定出口时使用 fixed 链。
- `GET /chains/{id}/candidates` 返回 `ChainCandidateList`：`{items:[{id,chain_id,slot,hops,path_key,active,health}], next_cursor}`；`health` 含 `state/latency_ms/ewma_ms/p95_ms/jitter_ms/success_count/failure_count/consecutive_failures/sample_count/last_error/checked_at/stale/source/cooldown_until/updated_at`，以及可选的 `recent_samples`（最近 20 条 `{at,latency_ms,ok}`）。`p95_ms` 为最近成功样本的 nearest-rank 真实分位（成功样本 <5 时为 0）。支持 `limit`/`cursor` 分页；固定链通常返回空列表。
- `POST /chains/{id}/probe` 返回 202 Operation：固定链探测整链；自动链探测全部 active 候选路径并更新候选健康，Operation `result` 汇总各候选结果（详细候选请查 candidates 或 Operation JSON）。
- node 链（`mode=node`）是“固定落地节点”的链路优化：创建与更新分别在同一事务内提交配置、初始/新候选与刷新时间（候选写入校验生成所用链 revision，过期刷新冲突不覆盖已提交结果；创建失败不残留空链、同名可重试）；`landing_node_key` 必填、创建后不可变；`min_hops/max_hops` 指含落地的总跳数；`candidate_limit` 2..16；输入/存储的 `hops` 是只读选中视图，候选生成与预算都不依赖它（预算统一按 `candidate_limit×max_hops` 预留，上限 4096）；候选恒为 `前缀 + [landing]`，前缀不含 landing，`filter` 只筛中转。`PATCH` 携带 `landing_node_key` 或涉及 node 的 mode 转换返回 409 `conflict`。落地不可用返回 `target_unavailable`，无可用前缀返回 `chain_unavailable`，不换出口、不回落 auto。启用且被引用（或 managed）node 链候选 outbound 预留总数受预算限制（当前常量 4096；按 `candidate_limit×max_hops` 统一预留，超限 409；所有会新增有效显式引用的 entry/account/chain 写入与 Reconcile 在共享预算门禁下串行检查，重复引用只计一次，超限 409 且不提交；删除失败不占用未释放容量；旧库已超额时只允许不增容的净减（如禁用/缩容/移走昂贵引用），增加仍拒绝，回到限额后恢复常规校验；显式 node 链更新配置与候选替换原子提交，失败回滚配置/revision/候选与预算）。**2026-12-25**：显式 node 链（`managed=false`）仍只被 `entry.mode=chain`/`specify` 链目标引用时构建；普通端口自动使用的 managed 链（`managed=true`、`filter={}`、`min_hops=1`、`max_hops=2`、`candidate_limit=4`；库内使用保留名 `__node_access__:<L>`（旧库已有同名用户链时稳定避让 `#2/#3...`），API `name` 仍显示 `node-access:<L>`，同落地唯一，用户同名显式链可共存且不会被覆盖/删除）由 `NodeAccessService` 按需创建/删除，与显式 node 链共享 outbound 预算、按落地共享候选/探测/健康/选择；普通 `random`/`sticky` 冷启动完全无候选时首次仍拒绝连接，但会为过滤匹配且仅因直探失败被排除的落地登记有界探索需求（Reconcile 建 managed 链并探测出近期成功样本后才放行）；默认不列在 `/chains`（`include_managed=true` 才返回），PATCH/DELETE 返回 409；managed 链不能被 `entry.chain_id` 或 `specify` 账号 chain target 引用（409 `conflict`），只供普通端口隐式使用；用户无需创建、选择链路。`chain.node_switched` 对显式与 managed 链的选择变化都发布（payload 含 `landing_node_key`）。节点详情展示自动优化用 `GET /nodes/{key}/access`。
- `POST /chains/{id}/probe` 对 node 链（含 managed 链，测试/运维）同样在 Operation `result` 返回 `candidates`；手动 probe 不重新生成候选。node 链候选探测语义周期为落地节点 tier 的 60s/300s/900s（显式链 T3 跳过候选优化；managed 链在落地 T3 时按 T2 中频调度、新建首轮不受槽位/到期限制，以继续探索中转恢复），调度 job tick 为 T1/T2 10s、T3 900s，app 按 chainID 确定性槽位 + `lastProbeStart + interval` 判断到期（每 tick 最多 32 条到期链；空轮不加载完整探测快照）。手动 probe 与 tier 共用同链 single-flight：并发调用合并为一次真实探测，手动 probe 在最近结果 5s 内复用且不再拨号；复用只写 `node chain probe reused` 日志，Operation `result` **不新增** `reused` 字段。每轮每链最多探测 2 个候选（当前选中候选 + 未测/老化探索位或最佳挑战者），失败候选按 cooldown 退避；候选集合/slot/`EngineHash` 不变。未被 entry/specify 引用的**显式** node 链不构建 outbound、不自动探测；managed 链由普通端口隐式使用并纳入构建/探测。**2026-12-25**：managed 链探测中落地只要求存在且未禁用（不因节点 health down 整轮跳过）；direct 候选照常真实直连探测，中转候选走各自指定 tag；直连失败只记入 direct 候选健康，不阻断中转候选探测与选择。
- `GET /zones`、`PATCH /zones/{country}`（`{zone}`）、`POST /zones/sync`（202）。
- `GET/PATCH /settings`：白名单键 + `If-Match` revision；响应不含任何密钥
  （pepper 永不下发）。`auto_chain_tolerance_ms`（默认 50，范围 0..5000）控制自动链与 node 链（含 managed）切换滞回：当前候选仍可用且新最优分数没有超过容差时保持当前候选。`auto_chain_probe_interval_s`（默认 0，范围 0..86400）：0 复用节点 probe sweep，>0 由独立调度 job 按周期探测自动链。
  - 探测地址：`probe_latency_urls`（心跳）与 `probe_ip_urls`（出口画像）各为 1–8 个有序
    http(s) 地址（去空白、按原顺序去重，必须含主机名）。**列表权威**，
    `probe_latency_url` / `probe_ip_url` 是各自列表首项的镜像；GET 总是返回非空列表与首项
    镜像。PATCH 语义：只发列表=整组替换并写回首项；只发单值=用该值替换整组；同一组的单值
    与列表一起提交返回 400 `validation_failed`（`errors[].path` 为该组列表键）；只改其它
    设置时保留原列表。`probe_timeout_ms`（默认 8000，范围 500..60000）是心跳与画像**各自**
    的总预算，不是单目标超时。
- `Node` 增加只读可选字段 `quality_tier`（1/2/3）、`quality_score`、`quality_reason`、`quality_updated_at`、`next_probe_at`；事件新增 `chain.node_switched` 与 `node.tier_changed`（`chain.node_switched` 也用于 managed 链的自动路径切换）。
- `GET /operations/{id}`、`GET /operations?state=&kind=`。

### 连接（进程内）

- `GET /connections`：`items` 按「进行中优先、时间倒序」返回，附 `active` 计数；每项含 `host/port`、`protocol`（socks5/http）、`listen_addr/client_addr`、`username`、`entry_id`、`route`（`node_key/chain_id/path_key/tag/country`，2026-12-25 另含可选 `managed`：是否走了 managed node 链路径；`hops`：完整节点路径，直连回退为 `[L]`）、`bytes_up/down`（客户端→目标 / 目标→客户端）、`state`（active/closed）、`started_at/closed_at`、`error`。连接记录反映建立时的路径；`GET /nodes/{key}/access` 的 `current` 反映当前选择，两者语义不同。全部在内存里，重启清空；关闭记录最多留最近 200 条，不走 SSE。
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
    `chain.auto_switched`、`chain.node_switched`、`operation.updated`、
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

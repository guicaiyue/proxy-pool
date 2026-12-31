# Engine / Runtime / Entry（B 负责人范围）

范围：`backend/internal/adapters/singbox/**`（sing-box 嵌入）、`backend/internal/runtime/**`（快照、Engine 生命周期、路由）、`backend/internal/entry/**`（自持 mixed listener）。唯一契约/领域类型来自 `internal/domain` 与 `internal/app`，本范围不修改它们。

## 0. P0 实测结论（sing-box v1.14.9 官方 Go 库，本机 `go test -race` 验证）

### 0.1 真实 API 签名（v1.14.9）

```go
// github.com/sagernet/sing/service
func ExtendContext(ctx context.Context) context.Context // 克隆 service registry，供每个 Box 独占注册

// github.com/sagernet/sing-box/include
func Context(ctx context.Context) context.Context // 全新注册表（inbound/outbound/dns/service/...）

// github.com/sagernet/sing-box
func New(options box.Options) (*Box, error)
type box.Options struct {
    option.Options
    Context                    context.Context
    PlatformLogWriter          log.PlatformWriter
    NetworkNamespaceHolderArgs []string
}
func (s *Box) Start() error
func (s *Box) Close() error
func (s *Box) Outbound() adapter.OutboundManager

// github.com/sagernet/sing-box/adapter
type OutboundManager interface {
    Outbounds() []Outbound
    Outbound(tag string) (Outbound, bool)
    Default() Outbound
    ...
}
type Outbound interface {
    Type() string; Tag() string; Network() []string; Dependencies() []string
    N.Dialer // DialContext(ctx, network string, destination M.Socksaddr) (net.Conn, error)
}

// github.com/sagernet/sing/common/metadata
func ParseSocksaddrHostPort(host string, port uint16) Socksaddr // 非 IP 时 Fqdn=host，不解析
```

Embedding 结构（实际可用，见 `internal/adapters/singbox/builder.go`）：

```go
ctx, cancel := newBoxContext() // include.Context(context.Background()) 后 service.ExtendContext，再 WithCancel
opts := option.Options{
    Log: &option.LogOptions{Disabled: true}, // 仅静默输出，无 PlatformLogWriter
    Outbounds: parsed,                        // []option.Outbound
    DNS: dnsOptions, // 来自 spec.DNS：始终含 local；配置的 udp/tcp/tls/https 服务器按确定性 tag 加入
    Route: &option.RouteOptions{
        Final: finalTag, // 无 outbound 时为空
        DefaultDomainResolver: &option.DomainResolveOptions{Server: "local"},
    },
}
b, err := box.New(box.Options{Context: ctx, Options: opts})
err = b.Start()
```

不配置：inbounds、`experimental.cache_file`、`PlatformLogWriter`、`clash_api`、services/api、route rules/rule_set、endpoint 等。

节点域名解析：`EngineSpec.DNS` 参与 `EngineHash`。每个节点/链式 hop 的 outbound
`Options["domain_resolver"]` 指向有效 DNS 服务器的确定性 tag（`pp-dns:<sha1 前 8 位>`，
或 `local`）。优先级：节点级 `dns_servers` > 第一个非空 source `dns_servers` > 全局
`settings.dns_servers` > `local`。`strategy`、`timeout`、`disable_cache` 同时写入
sing-box DNS 选项与每个 `domain_resolver`；DoH/DoT 服务器主机名自身通过 `local` bootstrap。
`ValidateOutbound` 在验证单节点时会去掉 `domain_resolver`，完整解析器与服务器定义在
`Build` 时一起验证。

`option.Outbound` 通过 `github.com/sagernet/sing/common/json` 的
`UnmarshalExtendedContext[option.Outbound](ctx, raw)` 解析，ctx 必须来自 `include.Context` 链（携带 OutboundOptionsRegistry）。直接构造 option 时字段 `Options` 必须是**指针**类型（例如 `&option.SOCKSOutboundOptions{}`）；直接传值会在 `outbound.Register` 处 panic。

### 0.2 实测行为

| 验证 | 结果 |
| --- | --- |
| outbound-only Box 创建 / Start / Close | 通过；零 outbound 也能 `New+Start`（`Final` 为空），Dial 任意 tag 报错 |
| `Outbound().Outbound(tag).DialContext(ctx,"tcp", M.ParseSocksaddrHostPort("fqdn.invalid", 443))` | 通过；本地 SOCKS5 测试上游收到 `fqdn.invalid:443`，**域名原样透传，无本地解析** |
| 链（detour） | 通过；`c:1:1`（`detour:"c:1:0"`）拨号时第一跳上游收到第二跳服务器 `127.0.0.1:<portB>`，终端跳上游收到原始目标 `target.invalid:8080` |
| 两个/八个 Box 并发创建、Start、Close | 通过（`-race`），但**必须串行化 `include.Context`**：`include.InboundRegistry()` 在 `include/quic_stub.go:48` 写全局 `naive.ConfigureHTTP3ListenerFunc`，并发调用 `include.Context` 会被 `-race` 抓成 DATA RACE；`singbox` 包用 `includeMu` 包住 `include.Context`（每次仍新建注册表 + `service.ExtendContext`） |
| `Box.Close` 对直拨连接的影响 | **会关闭**通过 `Outbound().DialContext` 直拨的连接：默认 dialer 调用 `route.ConnectionManager.TrackConn`，而 `Box.Close` 的 scope 调用 `ConnectionManager.CloseAll()`（与“只跟踪经 router 的连接”的猜测相反）。因此旧代必须 **drain 后再 Close**（见 runtime.EngineHandle） |
| sing-box 连接包装层与半关闭 | 上游 `route.trackedConn` 嵌入 `net.Conn` 且未实现 `CloseWrite`，会吞掉半关闭导致 entry 隧道在客户端 EOF 后挂起；`runtime.trackedConn.CloseWrite` 沿 `Upstream() any` 解包找到底层 TCPConn；entry relay 也做同样的解包并在不支持时降级为完整关闭 |
| 服务器域名多地址时的握手失败 | **不换地址**：outbound 每次新建连接才解析服务器域名（AnyTLS/mux 有可复用会话时不解析），拿到地址后只循环到第一个 TCP 能连上的（`common/dialer/resolve.go` → `N.DialSerial`；`N.DialParallel` 只在 IPv4 与 IPv6 两族之间竞速，同族内不竞速），代理握手在这一条连接上做，失败原样返回。域名里只要有一个地址「TCP 通但不服务该端口」，排到第一位的那次新建连接就失败。链式 hop 同样在本地解析（`domain_resolver.server` 非空时 detour 拨号器外仍包解析层），且中转对任何地址都「连得上」，所以必取第一个地址。处理见 §2「服务器地址回退」 |
| `sing-anytls v0.0.11` 的数据竞争 | 落地 hop 经 **AnyTLS 中转**握手失败时，`session.Stream.dieErr` 被 `Write` 读、被会话接收循环写，没有锁，`-race` 会报（与本仓库代码无关，关掉地址回退原样复现）。本包的链式回退用例因此用 SOCKS5 中转 |
| 版本号 | 库内 `version.Version` 默认 `"unknown"`（仅 cmd 构建注入）；`Builder.SingBoxVersion()` 从 `debug.ReadBuildInfo` 读 `github.com/sagernet/sing-box` 版本，读不到时回退固定 `v1.14.9` |

### 0.3 混合入口协议复用可行性

- `sing-box v1.14.9` **没有** `transport/http` 包；HTTP 代理握手实现在 `github.com/sagernet/sing/protocol/http`：`HandleConnectionEx(ctx, conn, *http.Reader, *auth.Authenticator, N.TCPConnectionHandlerEx, source, onClose) error`。
- `github.com/sagernet/sing/protocol/socks`：`HandleConnectionEx(ctx, conn, *bufio.Reader, *auth.Authenticator, HandlerEx, PacketListener, udpTimeout, source, onClose) error`。`auth.Authenticator` 是静态 `userMap`，`Verify` 用 `common.Contains`（非常量时间）；且帮助函数在 SOCKS5 下会自动接受 `UDP ASSOCIATE`（先回成功再走 packet handler），无法逐连接读实时 Policy。
- 结论：**不采用** sing 的两个 HandleConnectionEx，也不新增 `things-go/go-socks5` / `elazarl/goproxy` 依赖；`internal/entry` 用标准库自实现混合握手（SOCKS5 用户名密码 + HTTP CONNECT/Basic 认证 + 域名透传），满足常量时间比较、实时 Policy 回调、显式拒绝 UDP ASSOCIATE/BIND、仅 HTTP CONNECT。无需 A 再加依赖。

## 1. runtime（`internal/runtime`）

对外实现 `app.EngineRuntime` 与 entry 的认证/拨号端口；`runtime.Manager` 也可直接作为 `entry.PolicyView`（`EntryAuth` / `AccountPassword`）并满足 `entry.DialFunc` 签名（`Dial`）。

### 1.1 快照

- `SetPolicy(domain.PolicySnapshot)` / `Policy()`：`atomic.Pointer`，写入时 `clonePolicySnapshot` 深拷贝 Entries/Accounts/`NodeAccessLandings`（含各自 `Paths` 与 `Health.RecentSamples` 等）/Nodes/Filter 等切片与指针（`runtime/manager.go:135-141,464-515`），随后 `pruneNodeAccessSelections` 清理不在新策略里的落地选择状态；调用方修改原对象不影响快照。
- `SetHealth(domain.HealthIndex)` / `Health()`：`atomic.Pointer`，写入时拷贝 map。
- `SetQuality(domain.QualityIndex)` / `Quality()`：可选接口方法（`app.QualityIndexSetter`），发布节点质量层级索引；写入时 `Clone()`，`Quality()` 返回副本供候选视图使用，连接决策路径（`Decide`）直接读已发布索引、不逐连接复制整表。质量层级与 `PolicySnapshot` 相互独立，单独升降级不触发策略或 Box 重建，也不改变 `EngineHash`。
- `SetPathHealth(domain.PathHealthIndex)` / `SetNodeAccessTolerance(ms int)` / `SetCandidateSampleTTL(d time.Duration)`：可选接口方法（`app.PathHealthSetter`、`app.NodeAccessToleranceSetter`、`app.CandidateSampleTTLSetter`，`app/ports.go:541-565`），用于推送落地路径健康与切换容差；另有增量 `UpdatePathHealth`（合并键，不覆盖其他落地，`runtime/manager.go:371-389`）。`SetCandidateSampleTTL` 仍保留并由 app 推送 `3 × nodeChainProbeInterval`（`catalog.go:984-986`），但落地选路、可达性覆盖与详情按落地 tier 的 `domain.NodeAccessCandidateSampleTTL`（`nodeAccessSampleTTL`，`runtime/node_access.go:65-75`）推导，不读取该全局 `sampleTTL`。同样不触发 Box 重建，也不改变 `EngineHash`。
- `RoutingView()`（`app.RoutingViewSource`）：一次返回已发布的节点路由、健康、质量与活动代节点出站集合（健康与质量是副本，路由切片与不可变策略快照共享），供 `GET /entries/{id}/candidates` 与选路共用同一份视图；运行时视图不可用时候选接口才回查存储并标 `view_source=store`。它不重建引擎、不修改已发布状态。
- **生效路径、服务索引与账号 gate（2026-12-26）**：`RoutingView()` 还返回 `Effective`
  （按落地计算：受管路径选中且可用时取该路径的近期成功样本延迟；否则取直连，
  要求节点未禁用、健康 usable 且活动代有 `n:<key>` tag；延迟只在样本未过期时提供，
  否则留空）与 `Services`（`FailoverService.RefreshServices` 发布的服务索引）。
  `Manager` 实现 `ServiceIndexSetter`、`AccountGateSetter`、`ObservationGenerationSource`
  与 `SetAccountUnavailableNotifier`；`ObservationGeneration` 在策略、健康、质量、路径健康、
  服务、gate、选路状态变化时自增，`RoutingView` 读取前后若代次变化则重试至多 4 次。
  `SetServices`/`SetAccountGates` 不触发 Box 重建、不改变 `EngineHash`。
- 落地路径使用 `PathHealthIndex`（`map[string]domain.NodeAccessPathHealth`，**键为内容 `tag`** 即 `n:<L>`/`p:<R>/<L>`，不再是 `path_key` 哈希，`domain/node_access_path.go:177-179`）。runtime 持有按落地 key 索引的选择状态 `nodeSel map[domain.NodeKey]*nodeAccessSelectionState`（`runtime/manager.go:52`），`EvaluateNodeAccessSelection(landing domain.NodeKey) (app.NodeAccessSelectionTransition, bool)` 实现 `app.NodeAccessSelectionEvaluator`：若落地已不在策略 `NodeAccessLandings` 里走 `dropNodeAccessSelection` 返回 `current_unavailable` 迁移；正常落地则从当前策略/健康/路径健康与活动引擎代重算并对比上次上报状态，只有真实切换才返回 transition，由 app `CatalogService` 发 `node.access_path_switched`（`runtime/node_access_selection.go:94-184`、`app/node_access_selection.go:52-97`）。
- 节点自动访问：`Manager` 实现 `app.LandingDemandSource`（`LandingDemand()` 返回端口最近使用过的落地，最多 128 个、TTL 15min；冷启动无候选时还包含按过滤规则有界登记的探索落地）与 `app.NodeAccessRuntimeSource`（`NodeAccessRuntimeView(landing domain.NodeKey)`（`runtime/node_access.go:414-450`、`app/ports.go:386-411`）返回：`CurrentTag`（string，下一条连接预测选中的内容 tag，与路由共用 `computeNodeAccessSelection` 只读函数，不写选择状态/不发事件/不登记需求）、`CandidateReady`（`map[string]bool`，键为内容 tag，标记该路径是否在活动引擎代「每一跳 tag 均存在」，由 `outboundView.candidateReadyWithTags` 校验 `PathHopTag`；预计算 tag 来自 `SetPolicy` 构建的 `policy_index`，索引与快照指针不一致时回退现算，`runtime/policy_index.go:43-80,85-94`、`runtime/path_identity.go:31-54`）、`Pending`（引擎构建/待协调标志 `reconcilePending || building`，或尚无 active 引擎时置 true）与 `Evaluated=true`）。选择状态存于 `nodeSel[landing]` 的 `tag`/`since`/`lastSwitch`（不再是 `n:<chainID>` 键），`EvaluateNodeAccessSelection` 与 `CurrentNodeAccessPath(landing)`（返回当前选中内容 tag，只读，`runtime/node_access_selection.go:139-147`）都以它为源；切换原因字符串常量名仍保留 `NodeChainReasonInitial/Faster/CurrentUnavailable/Recovered`（值 `initial`/`faster`/`current_unavailable`/`recovered`，`runtime/node_access_selection.go:19-23,226-238`）。驻留 120s（`NodeAccessDwell`）、切换冷却 60s（`NodeAccessSwitchCooldown`）、容差 `node_access_tolerance_ms` 与按落地 tier 的样本有效期机制共用。
- 这些状态变化（健康、质量、路径健康/容差、策略重发）都不触发 Box 重建，也不改变 EngineHash。

### 1.2 EngineSpec 与 BuildSpec

`BuildSpec(app.EngineInput{Revision, Policy, Nodes})` 确定性、无副作用：

1. 遍历排序后的 `Nodes`：跳过 `Disabled`；`nodeOutbound` 从 `NodeConfig`（`Protocol/Server/Port`，缺失时回退 `Config["type"/"server"/"server_port"]`）构造 `domain.OutboundSpec`：
   - `Tag = "n:" + node_key`（`runtime.NodeTag`）
   - `Type/Server/ServerPort` 取自节点，`Options` = `NodeConfig.Config` 去掉 `type/tag/server/server_port/detour` 后的剩余键
   - 逐个调用 `EngineBuilder.ValidateOutbound`，失败节点**跳过**（坏节点隔离，避免污染整包构建）
2. 落地路径：遍历 `input.Policy.NodeAccessLandings`（先按 `LandingNodeKey` 排序，落地内 `Paths` 按 `Tag` 排序，`runtime/spec.go:106-116`；端口隐式使用、无 `Mode`/`Enabled`/`Managed` 过滤，只看 `cand.Active && len(cand.Hops)>0` 且 `domain.ValidateNodeAccessPath(l.LandingNodeKey, cand.RelayNodeKey, cand.Tag, cand.Hops) == nil`），路径 `[L]` 或 `[R, L]` 第 0 跳复用节点出站 `n:<h0>`，只为第 `i≥1` 跳生成专属出站（直连 `[L]` 不生成专属出站，终点 tag 为 `n:<L>`）：
   - `Tag = domain.PathHopTag(hops, i)`（`p:<R>/<L>`），`Detour = domain.PathHopTag(hops, i-1)`（`i=1` 时即 `n:<R>`），路径内容与 tag 必须一致（`ValidateNodeAccessPath`），终点 tag 为 `domain.PathTerminalTag(hops)`
   - 候选内任一 hop 无效/禁用或 `nodeOutbound` 失败则 `candidateOutbounds` 返回 false 跳过该路径；同一 tag 跨落地/路径只生成一次（`candidateOutboundsSeen`），同 tag 规格不一致时报 `engine_build_failed`（`spec.go:120-135,150-179`）
   - 候选 outbounds 参与 `EngineHash`；tag 只含路径节点 key、不含 chainID/slot，同一组路径内容无论输入顺序如何出站集合与 hash 都不变，路径健康更新也不改变 hash
3. 填 `BuilderVersion` / `SingBoxVersion`（来自 builder），经 `domain.CanonicalizeEngineSpec` 按 tag 排序。Hash 使用 `domain.EngineHash`（含 builder/sing-box 版本、key 序归一）。`EngineSpec` 只含 `BuilderVersion`/`SingBoxVersion`/`DNS`/`Outbounds`，不含候选路径表；运行时 `outboundView.candidateReady` 以「候选每一跳 tag 在当前代存在」统一判断候选就绪，覆盖路由、可达性、候选探测、`DialNodeAccess` 与节点详情。

与 app 对齐：`EngineService.Reconcile` 计算 `domain.EngineHash(spec)`；`Manager.Apply` 内部对同一 spec 归一后算出的 hash 与之相同（`TestApplyHashMatchesDomainEngineHash` 验证）。`Apply` 对空版本 spec 会回填 builder 版本，不改变 hash。

### 1.3 生命周期

- 状态：`app.EngineStatus.State` 取值 `empty/ready/building/failed/draining`（复用 `app.EngineState*` 常量）。`Status()` 返回副本（`Since` 深拷贝）。
- `Apply(ctx, spec)`：同步、与后台单飞共享 `buildMu`；若活动代 hash 相同且未关闭则 no-op；成功则 swap 新 `EngineHandle`、`retire` 旧代、`Generation++`、发 `engine.rebuilt` 事件；失败保留旧 Activity Engine、记录 `last_error`、状态 `failed`、返回 `engine_build_failed` 并发出 `engine.build_failed` 事件。
- `RequestReconcile(spec)`：后台 worker 防抖（默认 **300ms**）合并请求，单飞构建；同 hash no-op；失败保留旧 Engine 并按 `retry_base`（1s）指数退避到 `retry_max`（30s）重试；新请求重置防抖与退避。非法 spec 记录失败事件且不进入重试循环。
- `Close()`：置 closed + cancel，状态 `draining`，等 worker 退出，强制关闭活动 EngineHandle 与跟踪连接（同时强关仍在 drain 的退休代，`Manager.draining` 跟踪），状态回 `empty`；幂等。
- 事件：`Options.OnEvent(EngineEvent)`，Type 为 `engine.rebuilt` / `engine.build_failed`，携带 `At/Hash/PrevHash/Outbounds/Error`（无凭据）。`app.EngineService` 自行发持久事件时可把 `OnEvent` 留空避免重复。

### 1.4 EngineHandle 引用计数与 drain

- 初始 refs=1（Manager 持有）；每次拨号先 `Acquire`，连接包装为 `trackedConn`（map 跟踪）；`Close` 时 untrack + `Release`。
- 被替换后 `retire()`：标记 `replaced`、释放 Manager 引用；`refs==0 && conns==0` 立即 `engine.Close()`（singbox Engine.Close 先 cancel context 再 `Box.Close`）；否则启动 drain 定时器（默认 **30s**，`Options.DrainTimeout` 可配）。
- drain 定时器只回收**空闲**连接：`trackedConn` 包装 `Read`/`Write` 记录最近一次成功数据传输的时间（原子时间戳）；退休代上连续无读写满 `drainTimeout` 的连接会被关闭，仍在传输数据的连接不会被切断，可以跨任意次引擎重建存活到自然结束。定时器按最早的空闲截止时间重装，直到该代没有连接/引用。
- 在途拨号：`Acquire` 后尚未 `Track` 的拨号在退休后仍可完成；若退休代只剩在途拨号引用（没有 tracked 连接），`drainTimeout` 到点后 `forceClose()` 中止拨号并关闭引擎，避免卡死拨号永久占住旧代。
- `forceClose()` 立即关闭所有跟踪连接并 `engine.Close()`；幂等。用于 `Manager.Close`（进程关停，同时强关仍在 drain 的退休代）与上面的在途拨号兜底；`EngineHandle.Close()` 等价。
- 为什么必须 drain：见 0.2，`Box.Close` 会关闭所有直拨连接。
- `trackedConn` 提供 `CloseWrite` 解包（见 0.2）。

### 1.5 路由（策略 / 账号哈希 / 指定节点 + managed 路径）

- `Decide(entryID, username)` 读当前 Policy/Health 与活动 Engine 的 outbound tag 集合（无活动 Engine 视为无出站）；候选/链 hop 就绪由 `outboundView` 校验每一跳 tag 在当前代存在（tag 由路径内容决定），旧代没有对应 `p:` tag 时该候选不就绪。入口不存在/禁用 → `target_unavailable`。
- 匿名连接（不带凭据）或端口没有任何账号：按 `entry.Strategy` 选落地。候选集用
  `domain.SelectEntryCandidates(policy.Nodes, health, quality, services, effective, entry.Filter, now)`
  （按生效路径延迟、`reachable` 覆盖与必需服务证据筛选，质量条件读已发布的 `QualityIndex`）再按
  `NodeTag` 是否在 Engine 中过滤；选定落地后经 `resolveNodeAccess` 使用该落地的 managed 路径或直连。
  - `rotate`：每 entry 独立的原子计数器（首个请求计数 0），`domain.RotatePick`。
  - `random`：`domain.RandomPick`；支持注入 `Options.Rand`（测试可复现），未注入用 `math/rand/v2` 全局源。
  - `least_conn`：按当前节点活跃连接数（Manager 维护 `loads`，任意通过路由/DialNode/DialNodeAccess 建立的连接在打开期间 +1，关闭/强制关闭时 -1）选最少，平局随机（`domain.LeastConnPick`）。
  - 无候选 → `no_available_node`。
- 带账号但未指定节点：对候选调用 `domain.StickyPick(entryID, username, candidates)`，即
  `SHA256("sticky:v1\0"+entryID+"\0"+username+"\0"+nodeKey)` 取最大；无状态、首选取 down 时取次高、
  恢复自动回原桶；无候选 → `no_available_node`。选定落地后经 `resolveNodeAccess`；优化只换中转前缀，
  不改变哈希映射的落地。
- 带账号且指定节点：`domain.ResolveAccount(policy.Accounts, entryID, username)` 必须存在且启用；
  选定 `Target.NodeKey` 后经 `resolveNodeAccess`（managed 路径或直连；落地禁用/缺失或 health down
  且无可用端到端路径 → `target_unavailable`，不回退）。
- **自动换绑的拨号门**：`entry.Failover != nil` 的端口（含系统端口）上指定节点的账号
  读取 `AccountGate`：`allow` 正常拨号，`wait` 返回 `target_unavailable`（提交中的换绑），
  `deny` 返回明确不可用（无可用替补）。当前目标不可用或被 gate 时，对**尚未转发业务数据**
  的新连接最多调用一次不可用通知器（`NotifyAccountUnavailable`），拿到已提交的新目标或
  gate 变为 `allow` 后重新决策一次；仍不可用则返回 `target_unavailable`。未开启
  `failover` 的端口不读 gate、不通知，保持严格固定。端口没有任何账号时客户端凭据被忽略，
  走上面的 strategy 路径；有账号的端口里未知/停用用户由 entry 认证层拒绝。
- **节点自动访问（落地受管路径）**：`resolveNodeAccess(p, health, tags, L)` 经 `managedChainForLanding` 在 `p.NodeAccessLandings` 找 `LandingNodeKey == L` 的落地行（至多一条，PK 保证；走 `policyIndex.managedByLanding` 或线性扫描，`runtime/policy_index.go:96-112`、`runtime/node_access.go:28-38,324-336`）；有则 `evalNodeAccess` 复用 `SelectNodeAccessCandidateLookup` 与 `m.nodeSel[L]` 选择状态（驻留 120s/切换冷却 60s/容差 `m.NodeAccessTolerance()`，候选就绪由 `tags.candidateReadyWithTags` 校验各跳 tag 在当前代存在且 tag 与 `Hops` 内容一致，`node_access.go:118-212`），选中后返回 `RouteDecision{Tag: chosen.Tag, Node: L, Managed: true, Hops: chosen.Hops}`（直连候选 Tag 为 `n:<L>`、中转 `p:<R>/<L>`；`RouteDecision` 只有 `EntryID/Tag/Node/Managed/Hops` 字段，无 `ChainID`/`PathKey`，`runtime/types.go:180-193`）。落地行不存在或无选中路径时，仅当落地未禁用、`nodeRouteUsable`（health usable）且 `n:<L>` tag 存在才回退直连（`RouteDecision{Tag: NodeTag(L), Node: L, Managed: false, Hops: [L]}`；注意待重建旧代只有节点出站时直连候选 `[L]` 已因 `n:<L>` 存在而就绪，走上面受管分支返回 `Managed=true` 且 `Tag=n:<L>`）；否则返回 `target_unavailable`（包装 `ErrTargetUnavailable`；`no_available_node` 由 `decideWith` 上游候选池为空/策略挑不出节点返回），绝不换落地、不回退到其它节点（`node_access.go:337-344`、`manager.go:1284-1285,1301-1302`）。`recordOrdinaryLandingDemand` 在 `d.Managed` 且落地不在策略快照 `NodeAccessLandings` 里时不记需求（`node_access.go:586-596`）。`reachable` 覆盖（`nodeAccessReachable`，`node_access.go:273-317`）：遍历 `p.NodeAccessLandings`，只对**直连节点健康已不 usable**（否则跳过）且落地未禁用的落地，检查是否存在「各跳就绪、hop 可用且 `NodeAccessCandidateUsableLookup` 通过（直连 down 时须有近期成功端到端样本 `CandidateSampleFresh`，有效期按 `nodeAccessSampleTTL` = `NodeAccessCandidateSampleTTL(落地 tier)`）」的 active 候选则 `reachable[L]=true`；`SelectEntryCandidates`/`MatchesWithReachability` 允许 health down 但 `reachable` 的节点通过健康门禁，其它过滤轴照常生效。候选集为空且没有可用过滤匹配节点时，`decideWith` 仍返回 `no_available_node`，但会调用 `recordExplorationDemand` 为「通过全部过滤轴、仅因直探 down 被排除且 tag 已构建」的落地登记有界探索需求（单次决策最多 1 个、多个候选按 entry 轮转，遵守禁用/过滤/去重/128 上限，`node_access.go:509-524`）；待 Reconcile 建落地路径并探测出近期成功样本后，`reachable` 与候选才放行。`RouteDecision`/`domain.DialRoute` 含 `Managed`、`Hops` 与 `Tag`；连接记录用建立时 route（`DialWithRoute` 填 `DialRoute{NodeKey: decision.Node, Tag: decision.Tag, Managed: decision.Managed, Hops: decision.Hops, Country: 当时有效出口国家}`，`manager.go:1096-1107`）。
- 健康：`down` 排除；`unknown`/`stale`/`degraded` 可用（通过 `domain.HealthState.Usable` 与 `domain.Filter.Matches`）。端口选中的落地有独立有效端到端路径样本时经 `reachable` 覆盖放行 health down 的落地，仅作用于健康门禁，其它过滤轴不变；节点健康与路径健康分离（路径探测不回写节点健康）。
- 错误同时包装 runtime sentinel（`ErrNoAvailableNode`/`ErrTargetUnavailable`/`ErrClosed`）与 `*app.Error`（`no_available_node`/`target_unavailable`/`internal`），`errors.Is` 与 `app.CodeOf` 均可用。

### 1.6 认证与拨号端口

- `EntryAuth(entryID) (exists, hasAccounts)`：entry 存在且启用时返回；`hasAccounts` 表示该端口是否存在任何账号（含停用账号）。匿名访问始终允许；entry 层只在客户端提供凭据且 `hasAccounts` 时校验（SOCKS5 有账号时优先用户名密码方式，HTTP CONNECT 有 `Proxy-Authorization` 才校验）。
- `AccountPassword(entryID, username)`：要求 entry 启用、账号在 Policy 中存在且启用；密码通过 `Options.Credentials` 回调**实时**读取（供 app/store 轮换后立即生效）。常量时间比较由 entry 侧完成（SHA-256 + `subtle.ConstantTimeCompare`）。
- `Dial(ctx, entryID, username, network, host, port)`：先 `Acquire` 活动代（旧代连接保持到自然结束，连续空闲满 drain 超时才回收），路由决策（`username` 为空表示匿名），调用 `Engine.DialContext(tag, network, Dest{host,port})`（FQDN 透传），成功则包装跟踪并计负载；失败释放引用。
- 额外探测/直拨辅助：`DialTag`（任意 engine tag 原始拨号；落地路径探测 `ProbeTargetNodeAccessPath` 由 `probe.RuntimeDialers` 直接调用它拨 `target.Tag`（即候选内容 `tag`），`adapters/probe/dialers.go:84-98`，tag 不存在报 `outbound not available`，被 app 侧 `isNodeChainProbeInfraFailure` 归为基础设施失败）、`DialNode`（不按健康/过滤拦截，供探测恢复）、`DialNodeAccess`（按该落地当前有效路径拨号——有 managed 路径用其选中终端 tag，否则 `n:` 直连 tag；供可达性检查走有效路径，不写回 health/path health；每次拨号前按当前策略确认落地存在且未禁用，旧引擎代仍带标签也不出站）。`NodeTag` 导出（转发 `domain.NodeOutboundTag`）。

## 2. singbox adapter（`internal/adapters/singbox`）

- `Builder` 实现 `runtime.EngineBuilder`：`BuilderVersion() = "singbox-adapter/1"`，`SingBoxVersion()` 见 0.2。
- `Build(ctx, spec)`：逐节点组合出 `{"type","tag","server","server_port","detour",...options}`（Options 中的冲突字段被 spec 字段覆盖；`type/tag` 始终取自 spec），用 `singjson.UnmarshalExtendedContext` 解析；重复/空 tag 直接报错；`box.New + Start`；成功后按 tag 索引 `b.Outbound().Outbound(tag)`；**全有或全无**，任何失败返回 error 且调用方保留旧 Engine。
- `ValidateOutbound(ctx, spec)` / 包级 `ValidateOutbound(spec)`：单 outbound 解析 + 临时 `box.New`（不 Start）校验；带 `Detour` 的 chain hop 用 stub `direct` outbound 占位，校验后关闭。捕获未知类型、字段类型错误、依赖缺失等；不拨号、不检查服务器可达性。
- `Engine`：`HasTag`（关闭后 false）、`DialContext(ctx, tag, network, runtime.Dest)`（`M.ParseSocksaddrHostPort`，未知名报错且关闭后拒绝）、`Close`（幂等：cancel context → `Box.Close`）、`Spec`。
- 并发安全：`includeMu` 串行 `include.Context`；每个 Engine 独立 context/cancel；`Builder` 可被多 goroutine 并发调用 `Build/ValidateOutbound`（`-race` 测试）。
- 服务器地址回退（`dial_fallback.go`，针对 0.2「握手失败不换地址」）：
  - **做什么**：`Engine.DialContext` 在一次拨号失败后，对**同一个 tag** 再拨，最多 `maxDialAttempts = 3` 次；再拨时把本次拨号已经用作首选的服务器地址排到 DNS 回答末尾，于是下一次从没试过的地址开始。只换服务器地址：选路结果、引擎代、tag 都不变，runtime 的四个拨号入口（`DialWithRoute`（含 `Dial`）/`DialNode`/`DialTag`/`DialNodeAccess`）都经过这里，数据面与探测面行为一致。
  - **怎么接进 sing-box**：`newBoxContext` 包一层 outbound 注册表，每个 outbound 构造时拿到的 `adapter.DNSRouter` 是 `orderedDNSRouter`（sing-box 在构造拨号器时从 ctx 取 router）；它只在拨号 ctx 带有本次拨号的记录时重排 `Lookup` 结果，其余查询（DoH 引导等）原样透传。覆盖只针对 `DNSRouter` 一个键、其余服务实时委托给 Box 注册表，不做快照（`box.New` 在创建 outbound 之后还会注册服务）。排序发生在 `Lookup` 之后，开不开 DNS 缓存都生效。
  - **不改 spec**：没有新的 outbound 选项，`EngineSpec`/`EngineHash`/`BuilderVersion` 都不变，上线不触发额外重建。记录只活在一次拨号里，不拉黑地址、不写 DNS 缓存、不跨连接共享。
  - **何时再拨**（全部满足）：outbound 类型在 `fallbackTypes`（`anytls`/`vless`/`vmess`/`trojan`/`shadowsocks`）；失败的那次确实解析过服务器域名，且回答里还有没当过首选的地址；ctx 未结束、引擎未关闭；距第一次尝试开始不超过 `dialRetryWindow = 5s`；错误不是本机发起的 TCP 连接失败（那说明 sing-box 已经把所有地址试过一遍）。不匹配错误文本——直连 AnyTLS 报 `failed to create session: EOF`，经中转报 `use of closed network connection`，Trojan 报裸 `EOF`。
  - **为什么只有这几种类型**：它们的 `DialContext` 只和代理服务器交互，返回惰性流，目标站要到第一次写才接触，所以失败一定发生在到服务器这一段。`socks`/`http`/`hysteria2` 等在 `DialContext` 里就向目标发请求，错误可能是目标站的答复，换服务器地址没有意义。
  - **边界**：只对 `DialContext` 返回的失败生效——不带 TLS 的 shadowsocks/vmess/vless 没有同步握手，坏地址要到首次读才暴露，回退帮不上；全部地址都坏、或只有一个地址时等同于没有回退；入口拨号本身没有超时，回退最多给一次拨号增加「5s 窗口内的失败尝试」。
  - **链式**：记录按「tag + 服务器域名」区分，中转和落地同域名时互不影响。中转握手失败时 sing-box 自己会让落地换下一个地址并重拨中转，这次中转的解析同样被重排，所以可能在一次尝试内就恢复（`Attempts=1`）。
  - **可观测**：`Builder.OnDialFallback` 上报换过地址的拨号（`DialFallback{Tag, Attempts, Recovered, Err, Switched}`）。`cmd/poold` 把每条写进进程 debug 日志；恢复成功的拨号另写一条持久日志 `outbound dial recovered after switching server address`（info），按「服务器域名 + 被换掉的地址」每 10 分钟至多一条并带期间次数（持久日志表没有清理，不能逐条写）。恢复成功的节点探测依然是 healthy，这条日志是「节点部分损坏」的唯一痕迹。

## 3. entry（`internal/entry`）

- `Manager` 实现 `app.ListenerManager`：`Sync(ctx, []domain.Entry)`、`Status()`、`Close(ctx)`；另有 `DetailOf/Details` 暴露 `Detail{EntryID,State,Code,Error,Addr,Since}`（`Code` = `port_in_use`/`listener_failed`）。
- listener diff 键：`(entryID, ListenHost, Port, Enabled)`。相同则完全不动（不重启、不改 Since、不改重试定时器）；非 listener 字段（name/filter/strategy/failover/accounts）不参与。关闭/删除/禁用会关闭 listener、停重试定时器并使旧 accept loop/定时器失效（epoch 递增）。`Sync` 返回所有 entry 的 `domain.ListenerStatus{State,Error,Since}`（State：`starting/running/stopped/error`）。
- 绑定失败：state=`error`，端口占用识别为 `CodePortInUse`（`syscall.EADDRINUSE`），其余 `listener_failed`；按 5s→10s→20s→40s→60s 封顶 60s 退避重试（`Options.BackoffBase/Max` 可调，默认 5s/60s），端口释放后自动恢复 running；不影响其他 entry/Engine。
- `Close`：停止定时器、关闭所有 listener 与活动连接、等待 handler/accept goroutine（或 ctx 取消），端口释放；幂等；关闭后 `Sync` 返回错误。
- 协议：
  - 首字节 0x05 → SOCKS5；0x04 直接关闭（不支持 SOCKS4）；其余 → HTTP。
  - SOCKS5：认证状态实时读取 `PolicyView.EntryAuth`（`hasAccounts`）。有账号的端口优先 `0x02` 用户名密码：客户端同时提供 `0x00` 与 `0x02` 时选 `0x02`，校验失败回 `0x01 0x01` 并断开；客户端只提供 `0x00` 时按匿名连接（`username` 为空）。没有账号的端口忽略凭据：优先 `0x00`，只提供 `0x02` 时也接受并忽略用户名密码（`username` 为空）。仅 `CONNECT(0x01)`；`BIND(0x02)`、`UDP ASSOCIATE(0x03)` 及其他命令明确回 `0x07`（command not supported）；ATYP 支持 IPv4/IPv6/域名（域名原样透传）；拨号失败映射 0x05/0x06/0x03/0x04/0x01。
  - HTTP：仅 `CONNECT`（其他方法 `405` + `Allow: CONNECT`）；有账号的端口仅在请求带 `Proxy-Authorization: Basic` 时校验，凭据错误/未知用户回 `407` + `Proxy-Authenticate: Basic realm="proxy-pool"`；不带该头按匿名连接（不再先回 407）；没有账号的端口忽略该头。authority 解析支持 `host:port`、缺省端口 443、IPv6 `[::1]:443`；拨号失败 `502`。
  - 认证：用户名即路由键原样传给 `DialFunc`；密码比较用 SHA-256 摘要 + `subtle.ConstantTimeCompare`（长度无关）；每次认证尝试都实时读 Policy/凭据回调，无需重启 listener；错误回调 `OnError` 只带错误文本，不写密码。
  - relay：双向 copy + 半关闭传播（解包 `Upstream()`/`Unwrap()`），不支持半关闭时降级关闭对端，避免挂起。
- 限制：不实现 SOCKS5 UDP ASSOCIATE/BIND（按需求拒绝）；HTTP 仅 CONNECT，不代理普通 HTTP 请求。

## 4. 测试与门禁（本机实测）

```text
cd backend
go test -race -count=1 -timeout 120s ./internal/adapters/singbox ./internal/runtime ./internal/entry
ok  github.com/guicaiyue/proxy-pool/backend/internal/adapters/singbox 1.051s
ok  github.com/guicaiyue/proxy-pool/backend/internal/runtime     1.341s
ok  github.com/guicaiyue/proxy-pool/backend/internal/entry       1.042s

golangci-lint run ./internal/adapters/singbox/... ./internal/runtime/... ./internal/entry/...
0 issues.
```

覆盖要点：

- singbox：FQDN 透传、链 detour 逐跳目标、`Engine.Close` 关闭直拨连接 + 关闭后拒拨、8 路并发 Build/Dial/Close（-race）、ValidateOutbound（有效/未知类型/字段类型错/空 tag/detour hop）、零 outbound 构建、重复 tag、取消上下文。服务器地址回退（`dial_fallback_test.go`）：本地 AnyTLS/Trojan 服务监听 `127.0.0.2`/`127.0.0.3`，`127.0.0.4` 同端口「接受 TCP 后立即关闭」，一个可编排回答顺序的本地 UDP DNS 经 `EngineDNS` 接入，全部走真实 `Builder.Build`，不依赖任何外部域名——钉住 sing-box「握手失败不换地址」、换地址后第 2 次成功且坏地址只连 1 次、开 DNS 缓存仍成立、三地址两坏第 3 次成功、全坏时次数封顶、单地址/IP 字面量/无地址可连/超出时间窗/ctx 取消时不再拨、空闲会话复用不解析、链式落地与链式中转、socks 不参与。这些用例需要 Linux 的 `127.0.0.0/8` 回环别名，绑定不了时自动跳过。
- runtime：BuildSpec 节点/候选 outbound/过滤/校验跳过/确定性、版本进入 hash、Policy/Health 不重建且快照隔离、认证端口、rotate/random/least_conn、无指定节点账号的 HRW 最小迁移与恢复、指定节点不可用时不回退、自动换绑 gate/通知（含系统端口）、Dial 路由与负载计数、Apply 失败保留旧 Engine 与事件、同 hash no-op、hash 与 `domain.EngineHash` 一致、drain 等待/空闲超时回收/活跃连接跨重建存活/在途拨号超时中止/手动引用计数、RequestReconcile 防抖单飞失败重试、非法 spec、Close 强关、状态 building/ready/empty。
- entry：真实 loopback SOCKS5/HTTP CONNECT 认证表（无账号/有账号 × 匿名/正确/未知/错密码）、错口令 407 / SOCKS auth fail 且不拨号、无账号忽略凭据、不支持命令 0x07、HTTP 405、域名透传、实时策略（改密码/切匿名无需重启）、listener diff 不重启（Since 不变）、改端口/禁用/删除释放端口、端口占用错误 + 退避恢复、多 entry 单点失败互不影响、Close 释放端口与连接、5s→60s 退避序列、缺省端口 443、拨号失败错误码。
- 节点自动访问：候选 tag 与 BuildSpec/EngineHash、路径选择与容差滞回、PathHealth 更新不重建、路径探测与软删保留健康、单次 timeout 保留路径（`internal/domain/node_access_model_test.go`、`node_access_selection_test.go`、`internal/app/node_access_*_test.go`、`node_chain_test.go`（保留的旧测试文件名）、`internal/runtime/node_access_test.go` 等）。
- 另在 /tmp 镜像做过一次全链路临时测试（未入库，避免跨包 import 破坏 archtest）：entry(真实 listener) → runtime.Manager（账号认证 + 节点路由）→ singbox Engine → 本地 SOCKS5 上游；验证认证 + FQDN、HTTP CONNECT + Basic 认证，通过。

## 5. 与 app / 装配层的接口现状

已对齐并直接使用：

- `runtime.Manager` 实现 `app.EngineRuntime`（`BuildSpec(EngineInput)`、`Apply(ctx,spec)`、`SetPolicy`、`SetHealth`、`Status()`、`Close() error`）；`Status.State` 复用 `app.EngineState*`，`Apply` 成功 status.Hash == `domain.EngineHash(spec)`。
- `entry.Manager` 实现 `app.ListenerManager`（`Sync(ctx, []domain.Entry)`、`Status()`、`Close(ctx)`）；返回 `domain.ListenerStatus`（`Since *time.Time`）。
- domain 类型：`PolicySnapshot`（`NodeAccessLandings` 字段）/`NodeAccessLanding`/`NodeAccessPath`/`NodeAccessPathHealth`/`NodeAccessPathSample`/`Entry`/`Account`/`PathHealthIndex`（`map[string]NodeAccessPathHealth`，键为 tag）/`NodeRoute`/`Filter`/`HealthIndex`/`SelectEntryCandidates`/`StickyPick`/`RotatePick`/`RandomPick`/`LeastConnPick`/`NodeOutboundTag`/`PathHopTag`/`PathTerminalTag`/`EngineSpec`/`OutboundSpec`/`EngineHash`/`CanonicalizeEngineSpec`/`ValidateNodeAccessHops`/`ValidateNodeAccessPath`/`ResolveAccount`；节点自动访问相关 `NodeAccessCandidateLimit=4`/`NodeAccessMaxHops=2`/`NodeAccessOutboundCost()`/`NodeAccessDwell`/`NodeAccessSwitchCooldown`/`NodeAccessTierInterval`/`NodeAccessSchedulingTier`/`NodeAccessCandidateSampleTTL`/`NodeAccessProbeSlot`/`NodeAccessProbeDue`/`SelectNodeAccessCandidate`/`SelectNodeAccessCandidateLookup`/`NodeAccessCandidateUsable`/`NodeAccessCandidateUsableLookup`/`SelectCandidatesWithReachability`/`Filter.MatchesWithReachability`/`DialRoute{NodeKey,Tag,Country,Managed,Hops}`/`EffectivePathObservation{Managed,Tag,...}`/`CandidateSampleFresh`/`CandidateSampleLatency`/`CandidateSampleExpired`/`Filter.MatchesIgnoringHealth`（`Chain`/`ChainCandidate`/`ChainCandidateHealth`/`ValidateChainHops` 已删除）。
- 节点 tag 约定 `n:<node_key>`（`runtime.NodeTag`/`domain.NodeOutboundTag`）；落地路径 tag（同时也是 `NodeAccessPath.Tag` 与 `PathHealthIndex` 键）用 `domain.PathHopTag`/`PathTerminalTag`：第 0 跳 `n:<h0>`，第 `i≥1` 跳 `p:<h0>/…/<hi>`，直连 `[L]` 终点 tag 为 `n:<L>`（1..2 跳，`node_access_path.go:199-225`）。

已装配：

1. **凭据回调**：`cmd/poold` 将 `credentialLookup(st)` 注入 `runtime.Options.Credentials`；密码实时从 store 读取，轮换后无需重启 listener。
2. **事件接线**：`cmd/poold` 的 `runtime.Options.OnEvent` 把 `engine.rebuilt`/`engine.build_failed` 发布到事件总线；`EntryManager` 的 `OnChange`/`OnError` 记录日志与事件。`app.EngineService.Reconcile` 优先走 `RequestReconcile`（异步路径由 runtime 发事件），同步 `Apply` 回退路径由 app 发布事件，两条路径不重复发。
3. **入口状态字段**：`domain.ListenerStatus` 为 `{State,Error,Since}`，`entry.Detail.Code` 提供 `port_in_use`/`listener_failed`；`cmd/poold` 的 `entryListenerDetails` 实现 `app.ListenerDetailSource`，`EntryService` 将 `Code`/`Addr` 合并后写入 store 并在 `entry.listener_changed` 事件中携带。
4. **同步 vs 防抖**：`app.EngineRuntime.Apply` 仍是同步单飞；`runtime.Manager.RequestReconcile`（300ms 防抖 + 失败退避重试）通过可选的 `app.RequestReconciler` 接口被 `EngineService.Reconcile` 检测并优先使用，运行时事件由 `OnEvent` 发出，旧 Engine 在失败时保留。
5. **entry 持久化**：`EntryService` 在 listener 同步后调用 `store.SetEntryListenerStatus` 保存状态；启动时 `cmd/poold` 对已持久化 entries 调用 `entryMgr.Sync` 并回写状态。
6. **落地路径健康推送**：`CatalogService` 全量推送走 `pushNodeAccessPathStateWithEval`（`catalog.go:959-994`，公开 `PushPathHealth` 调它并附 `notifyFailover`）：经一次 `ListAllNodeAccessPaths` 汇总全部落地 active 路径健康为以内容 `tag` 为键的 `PathHealthIndex`（0 落地时跳过批量读但推空 map 清空 runtime 旧健康）推给 runtime `PathHealthSetter.SetPathHealth`，并读设置推 `NodeAccessToleranceSetter.SetNodeAccessTolerance(settings.NodeAccessToleranceMS)` 与 `CandidateSampleTTLSetter.SetCandidateSampleTTL(3 × nodeChainProbeInterval)`；`Refresh` 路径在 `reconcile` 前先 `evaluate=false` 只推状态、引擎 reconcile 后再评估（`catalog.go:414-424`）。单落地路径探测后走增量 `PushNodeAccessPathHealth(landing)`（`UpdatePathHealth` + 单落地评估 + `node.access_measured`），sweep 复用走 `PushNodeAccessPathHealthBatch`。这些路径都不调用 engine reconcile、不触发重建。
7. **质量索引推送**：`CatalogService` 的质量推送（`pushQuality`/`PushHealth`） 独立读取 `node_quality_state`，经 `domain.NewQualityIndex` 归一后推给 `QualityIndexSetter`（`Manager.SetQuality`）；读取失败只记限频告警并按「上次快照仍在用（stale）/没有可用快照（unavailable）」记录，不中断路径健康推送、容差更新与落地选路评估（`catalog.go:505-539`），成功读取空表是有效空快照并清除已发布层级。该路径不调用 engine reconcile、不改变 `EngineHash`。
8. **出口画像变化重发策略**：`CatalogService.PublishPolicyForExitChange` 比较「实测出口 IP + 选路用出口国家」与上次已发布快照，只有变化时才 `PublishPolicy`；单节点探测结束后调用一次，整轮 sweep 合并为每轮至多一次，发送失败把 key 记为 pending 留待下一轮重试。策略重发不调用 reconcile，因此不会改变 `EngineHash` 或重建 sing-box。
9. **AI 入口可达性**：`ReachabilityService` 经节点当前有效路径发探测（`DialNodeAccess`——落地有可用受管路径时用其选中内容 tag，否则 `n:` 直连 tag；不再固定直连，`runtime/node_access.go:458-507`）、把结果写入 `node_reachability` 并发布 `node.reachability_checked`；不调用 `SetHealth`/`SetQuality`/`SetPolicy`/`Apply`，不写回任何 health/path health，不参与 sweep 与选路；引擎未就绪或该节点没有可用出站时直接返回 `target_unavailable`（不回退直连）；探测执行层保留本地策略不可用错误，批次中任一次拨号被本地策略拒绝（例如检测中途节点被禁用）即终止整批并以 `target_unavailable` 失败，旧结果/时间戳保留且不发布完成事件，不依赖写库前节点状态；HTTP Transport 底层拨号绑定本次探测上下文（pctx），批次取消或超时会同步终止在途拨号，释放全局探测并发槽位。
10. **节点自动访问运行时接口**：`runtime.Manager` 实现 `app.LandingDemandSource`（`LandingDemand()`，供 `NodeAccessService.Reconcile` 计算需求）与 `app.NodeAccessRuntimeSource`（`NodeAccessRuntimeView(landing)`，返回 `CurrentTag` 供节点访问视图读取当前选择）；`probe.RuntimeDialers` 的 `Nodes`/`Tags` 之外有可选 `Access`（`NodeAccessDialer`），空时回退到实现了 `NodeAccessDialer` 的 `Tags`；`runtime.Manager` 实现 `DialNodeAccess`，可达性检查因此走有效路径。`cmd/poold` 装配 `NodeAccessService`，并通过 `scheduler.BindNodeAccessReconciler` 每 10s 触发 `MaybeReconcile`（节流/单飞）；scheduler 另有 `DialNodeAccess` 的探测接线（见 §5 第 9 条）。

已知边界：

1. **BuildSpec 静默隔离**：无效节点/落地路径在 `BuildSpec` 中跳过（不入 outbounds），没有回传 `skipped` 列表；如需在事件/日志中报告坏节点，需要扩展 `EngineInput`/返回或预过滤。
2. **HTTP 入口范围**：entry 仅支持 HTTP CONNECT（+基本认证）；普通 HTTP 明文代理（absolute-form GET）有意不支持并返回 405。
3. **Engine drain 超时**：`engine_drain_timeout_s` 是旧代上空闲连接的回收超时（仍在传输的连接不会被切断）；在进程启动时读取，运行期修改保存后于下次启动生效（runtime 暂无热更新 setter）。

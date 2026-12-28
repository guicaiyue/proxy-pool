package app

import (
	"context"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// Clock is injected everywhere the app needs the current time. Neither the app
// nor the domain may call time.Now directly.
type Clock interface {
	Now() time.Time
}

// Page is a cursor page request. Limit is 1..200 (default 50). Cursor is the
// opaque next_cursor from the previous page.
type Page struct {
	Limit  int
	Cursor string
}

// NodeFilter narrows the node list.
type NodeFilter struct {
	Query    string
	Country  string
	Protocol string
	SourceID int64
	Health   domain.HealthState
	Disabled *bool
	Tag      string
}

// OperationFilter narrows the operation list.
type OperationFilter struct {
	State domain.OperationState
	Kind  string
}

// SourceApplyResult is returned after a source run is applied to the catalog.
type SourceApplyResult struct {
	Diff      domain.NodeDiff
	Protected []domain.NodeKey
	NodeCount int
}

// Store is the persistence port implemented by adapters/store. Every mutating
// method that takes expectRevision must return app.ErrPrecondition when the
// revision does not match. Mutate callbacks run inside the store transaction;
// returning an error rolls the whole transaction back.
type Store interface {
	// Settings.
	GetSettings(ctx context.Context) (domain.Settings, error)
	UpdateSettings(ctx context.Context, expectRevision string, mutate func(*domain.Settings) error) (domain.Settings, error)

	// Sources.
	ListSources(ctx context.Context) ([]domain.Source, error)
	GetSource(ctx context.Context, id int64) (domain.Source, error)
	CreateSource(ctx context.Context, src domain.Source) (domain.Source, error)
	UpdateSource(ctx context.Context, id int64, expectRevision string, mutate func(*domain.Source) error) (domain.Source, error)
	DeleteSource(ctx context.Context, id int64, expectRevision string) error
	GetSourceHeaders(ctx context.Context, id int64) (map[string]string, error)
	SourceNodeRecords(ctx context.Context, sourceID int64) ([]domain.NodeRecord, error)
	CreateSourceRun(ctx context.Context, run domain.SourceRun) (domain.SourceRun, error)
	UpdateSourceRun(ctx context.Context, sourceID, runID int64, mutate func(*domain.SourceRun) error) (domain.SourceRun, error)
	GetSourceRun(ctx context.Context, sourceID, runID int64) (domain.SourceRun, error)
	ListSourceRuns(ctx context.Context, sourceID int64, limit int) ([]domain.SourceRun, error)
	// ApplySourceRun applies the candidate nodes staged with the run to the
	// catalog: it updates source-node references, recomputes the merged node
	// config by source priority (smaller priority wins), protects nodes that
	// are referenced by entries/accounts/chains, and deletes orphans. The run
	// must already be persisted with CandidateNodes.
	ApplySourceRun(ctx context.Context, sourceID, runID int64) (SourceApplyResult, error)

	// Nodes and health.
	ListNodes(ctx context.Context, filter NodeFilter, page Page) ([]domain.Node, string, error)
	GetNode(ctx context.Context, key domain.NodeKey) (domain.Node, error)
	UpdateNode(ctx context.Context, key domain.NodeKey, mutate func(*domain.Node) error) (domain.Node, error)
	UpdateNodesBulk(ctx context.Context, keys []domain.NodeKey, mutate func(*domain.Node)) ([]domain.Node, error)
	ListNodeConfigs(ctx context.Context) ([]domain.NodeConfig, error)
	GetNodeConfig(ctx context.Context, key domain.NodeKey) (domain.NodeConfig, error)
	GetHealthIndex(ctx context.Context) (domain.HealthIndex, error)
	UpdateNodeHealth(ctx context.Context, key domain.NodeKey, mutate func(*domain.Health) error) (domain.Health, error)
	GetNodeProfile(ctx context.Context, key domain.NodeKey) (domain.NodeProfile, bool, error)
	PutNodeProfile(ctx context.Context, key domain.NodeKey, profile domain.NodeProfile) error

	// Entries and their listeners.
	ListEntries(ctx context.Context) ([]domain.Entry, error)
	GetEntry(ctx context.Context, id int64) (domain.Entry, error)
	CreateEntry(ctx context.Context, entry domain.Entry) (domain.Entry, error)
	UpdateEntry(ctx context.Context, id int64, expectRevision string, mutate func(*domain.Entry) error) (domain.Entry, error)
	DeleteEntry(ctx context.Context, id int64, expectRevision string) error
	SetEntryListenerStatus(ctx context.Context, entryID int64, status domain.ListenerStatus) error

	// Entry categories.
	ListEntryCategories(ctx context.Context) ([]domain.EntryCategory, error)
	GetEntryCategory(ctx context.Context, id int64) (domain.EntryCategory, error)
	CreateEntryCategory(ctx context.Context, category domain.EntryCategory) (domain.EntryCategory, error)
	UpdateEntryCategory(ctx context.Context, id int64, expectRevision string, mutate func(*domain.EntryCategory) error) (domain.EntryCategory, error)
	DeleteEntryCategory(ctx context.Context, id int64, expectRevision string) error

	// Accounts. Passwords are stored reversibly and never appear on the
	// domain.Account record.
	ListAccounts(ctx context.Context, entryID int64) ([]domain.Account, error)
	GetAccount(ctx context.Context, entryID, id int64) (domain.Account, error)
	CreateAccount(ctx context.Context, account domain.Account, password string) (domain.Account, error)
	UpdateAccount(ctx context.Context, entryID, id int64, expectRevision string, mutate func(*domain.Account) error) (domain.Account, error)
	DeleteAccount(ctx context.Context, entryID, id int64, expectRevision string) error
	SetAccountPassword(ctx context.Context, entryID, id int64, password string) error
	RevealAccountPassword(ctx context.Context, entryID, id int64) (string, error)

	// Chains.
	ListChains(ctx context.Context) ([]domain.Chain, error)
	GetChain(ctx context.Context, id int64) (domain.Chain, error)
	CreateChain(ctx context.Context, chain domain.Chain) (domain.Chain, error)
	// CreateChainWithCandidates creates a chain and writes its initial
	// candidates together with the refresh time in one transaction. A failed
	// candidate write rolls the chain row back, so explicit and managed node
	// chains never leave a candidate-less row behind.
	CreateChainWithCandidates(ctx context.Context, chain domain.Chain, now time.Time, build func(domain.Chain) []domain.ChainCandidate) (domain.Chain, error)
	UpdateChain(ctx context.Context, id int64, expectRevision string, mutate func(*domain.Chain) error) (domain.Chain, error)
	// UpdateChainWithCandidates applies an If-Match chain update and replaces
	// the chain's active candidates in one transaction. build receives the
	// updated chain and the previously active candidates; refreshedAt stamps
	// candidates_updated_at when non-nil. A failed candidate write rolls the
	// chain row and revision back, so configuration and candidates never
	// diverge.
	UpdateChainWithCandidates(ctx context.Context, id int64, expectRevision string, mutate func(*domain.Chain) error, refreshedAt *time.Time, build func(domain.Chain, []domain.ChainCandidate) []domain.ChainCandidate) (domain.Chain, error)
	// ReplaceNodeChainCandidates replaces a node chain's active candidates only
	// if the chain still has expectRevision at commit time. The revision check
	// and candidate/timestamp write share one transaction, so a refresh built
	// from an outdated chain snapshot conflicts instead of overwriting a newer
	// update; callers retry the refresh from fresh state.
	ReplaceNodeChainCandidates(ctx context.Context, chainID int64, expectRevision string, candidates []domain.ChainCandidate, refreshedAt *time.Time) error
	DeleteChain(ctx context.Context, id int64, expectRevision string) error
	SetChainHealth(ctx context.Context, chainID int64, health domain.Health) error
	// ReplaceChainCandidates replaces the active candidate paths of a chain.
	// When refreshedAt is non-nil it also records the chain's last successful
	// candidate refresh time, and both writes commit atomically in one store
	// transaction: a failed timestamp write rolls the candidate changes back.
	// A nil refreshedAt leaves the stored time untouched (auto refreshes and
	// candidate clears); a non-nil zero time is invalid. Node callers always
	// pass their injected clock time, even when the active path_key set is
	// unchanged or the refreshed candidate list is empty.
	ReplaceChainCandidates(ctx context.Context, chainID int64, candidates []domain.ChainCandidate, refreshedAt *time.Time) error
	ListChainCandidates(ctx context.Context, chainID int64) ([]domain.ChainCandidate, error)
	GetChainCandidateHealth(ctx context.Context, chainID int64) (domain.PathHealthIndex, error)
	SetChainCandidateHealth(ctx context.Context, chainID int64, pathKey string, health domain.ChainCandidateHealth) error
	// SetChainCandidateHealthBatch upserts candidate health for one node chain
	// in a single transaction. It validates chain existence, mode=node,
	// landing_node_key and that every path_key is an active valid candidate;
	// any guard failure rolls the whole batch back.
	SetChainCandidateHealthBatch(ctx context.Context, chainID int64, landing domain.NodeKey, health map[string]domain.ChainCandidateHealth) error

	// Node quality/tier state.
	GetNodeQualityState(ctx context.Context, key domain.NodeKey) (domain.NodeQualityState, bool, error)
	ListNodeQualityStates(ctx context.Context) ([]domain.NodeQualityState, error)
	SetNodeQualityState(ctx context.Context, state domain.NodeQualityState) error
	DeleteNodeQualityState(ctx context.Context, key domain.NodeKey) error

	// Zones.
	ListZones(ctx context.Context) ([]domain.Zone, error)
	PutZones(ctx context.Context, zones []domain.Zone) error

	// Operations.
	CreateOperation(ctx context.Context, op domain.Operation) (domain.Operation, error)
	GetOperation(ctx context.Context, id string) (domain.Operation, error)
	UpdateOperation(ctx context.Context, id string, mutate func(*domain.Operation) error) (domain.Operation, error)
	ListOperations(ctx context.Context, filter OperationFilter, page Page) ([]domain.Operation, string, error)
	FindOperationByIdempotencyKey(ctx context.Context, key string) (domain.Operation, bool, error)

	// Events and logs.
	AppendEvent(ctx context.Context, evt domain.Event) (domain.Event, error)
	ListEvents(ctx context.Context, afterSeq int64, limit int) ([]domain.Event, error)
	LatestEventSeq(ctx context.Context) (int64, error)
	AppendLog(ctx context.Context, entry domain.LogEntry) (domain.LogEntry, error)
	ListLogs(ctx context.Context, after int64, limit int, level string) ([]domain.LogEntry, error)
}

// FetchRequest asks the source adapter to fetch one source. Headers contains
// decrypted secret headers; they must never be logged.
type FetchRequest struct {
	Source       domain.Source
	Headers      map[string]string
	ETag         string
	LastModified string
}

// FetchResult is the outcome of one fetch. NotModified means the conditional
// request answered 304 and Body is empty.
type FetchResult struct {
	NotModified  bool
	Body         []byte
	ETag         string
	LastModified string
	SHA256       string
	Bytes        int64
}

// SourceFetcher is implemented by adapters/source.
type SourceFetcher interface {
	Fetch(ctx context.Context, req FetchRequest) (FetchResult, error)
}

// ConvertRequest asks the converter to turn a fetched payload into normalized
// node records.
type ConvertRequest struct {
	Source  domain.Source
	Payload []byte
	Pepper  []byte
}

// ConvertResult is the converter output. Nodes with invalid entries are
// reported in Skipped instead of failing the whole source.
type ConvertResult struct {
	Nodes   []domain.NodeRecord
	Skipped []domain.SkippedNode
}

// Converter is implemented by adapters/source.
type Converter interface {
	Convert(ctx context.Context, req ConvertRequest) (ConvertResult, error)
}

// BlobRef identifies a persisted source payload.
type BlobRef struct {
	SHA256 string
	Size   int64
	Path   string
}

// BlobStore persists fetched source payloads content-addressed (the raw
// subscription text is written before the database run/application). It is
// optional; adapters/source.BlobStore satisfies it (or a thin wrapper does).
type BlobStore interface {
	Put(data []byte) (BlobRef, error)
}

// SourceFlight collapses concurrent refreshes of the same source into one
// execution. adapters/source.FlightGroup[domain.SourceRun] satisfies it
// directly (Do(key string, fn func() (T, error)) (T, bool, error)); when nil,
// SourceService falls back to an equivalent in-package single-flight.
type SourceFlight interface {
	Do(key string, fn func() (domain.SourceRun, error)) (domain.SourceRun, bool, error)
}

// EngineInput is everything the runtime needs to compile the desired engine
// generation. Nodes contains all catalog nodes; the runtime selects enabled
// nodes and the hops of referenced chains.
type EngineInput struct {
	Revision string
	Policy   domain.PolicySnapshot
	Nodes    []domain.NodeConfig
	// Settings carries the control-plane settings (DNS config). Nil means
	// defaults.
	Settings *domain.Settings
}

// EngineStatus is the active engine generation status.
type EngineStatus struct {
	// Pending reports that the runtime still has a reconcile target queued,
	// building or waiting to retry, which may differ from the active
	// generation described by the other fields. It is runtime-internal state
	// for the app's reconcile short-circuit, never part of the API payload.
	Pending    bool       `json:"-"`
	Hash       string     `json:"hash"`
	State      string     `json:"state"`
	Generation int64      `json:"generation"`
	Outbounds  int        `json:"outbounds"`
	Since      *time.Time `json:"since"`
	LastError  string     `json:"last_error,omitempty"`
}

// EngineRuntime is implemented by internal/runtime. BuildSpec must be
// deterministic and side-effect free; Apply swaps generations, drains and
// closes the old engine, and keeps the old engine on build failure.
type EngineRuntime interface {
	BuildSpec(input EngineInput) (domain.EngineSpec, error)
	Apply(ctx context.Context, spec domain.EngineSpec) (EngineStatus, error)
	// SetPolicy and SetHealth atomically publish cheap state. They must never
	// trigger a box rebuild.
	SetPolicy(snapshot domain.PolicySnapshot)
	SetHealth(index domain.HealthIndex)
	Status() EngineStatus
	Close() error
}

// EngineOutboundSource is an optional EngineRuntime capability: which node
// outbounds the active engine generation actually contains. A node without an
// outbound cannot be dialed, so it is not a candidate even when the filter and
// health would allow it.
type EngineOutboundSource interface {
	NodeOutbounds() (map[domain.NodeKey]bool, error)
}

// QualityIndexSetter is an optional EngineRuntime capability: the persisted
// quality tier of every evaluated node, published alongside health so an
// entry's quality-tier gate routes on the current evaluation instead of the
// last policy build. Tiers change during probe rounds, and probes never rebuild
// the policy snapshot, so without this push a T1 port would keep routing on
// stale tiers until the next source refresh.
type QualityIndexSetter interface {
	SetQuality(index domain.QualityIndex)
}

// RoutingView is the routing state the runtime has published right now: the
// node routes of the policy snapshot, the health index, the quality index and
// the node outbounds of the active engine generation. Candidate views are
// computed from it so a stable system lists exactly the nodes a connection
// would draw from.
type RoutingView struct {
	// Loaded reports whether a policy snapshot has been published. A runtime
	// that has not published one cannot route anything yet, so its view must
	// not be used as the routing source.
	Loaded bool
	// Nodes are the routing-relevant node routes of the published policy. The
	// slice is immutable and shared with the published snapshot.
	Nodes []domain.NodeRoute
	// Health and Quality are copies the caller owns.
	Health  domain.HealthIndex
	Quality domain.QualityIndex
	// Outbounds reports which node outbounds the active engine generation
	// contains.
	Outbounds map[domain.NodeKey]bool
	// Reachable reports the landing nodes whose direct health is down but that
	// are still routable through a fresh end-to-end managed-path sample. It is
	// the reachability override ordinary candidate selection applies so the
	// candidate view matches what a connection would draw from.
	Reachable map[domain.NodeKey]bool
	// Services is the published AI-entry status index. Required-service gates
	// read it so a fresh explicit pass is the only accepted evidence.
	Services domain.ServiceIndex
	// Effective is the effective path of every landing node right now (the
	// managed path a new connection would select, else the direct route).
	// Candidate views, pool decisions and routing all read this one map.
	Effective map[domain.NodeKey]domain.EffectivePathObservation
	// Direct is the path each landing would use without its managed chain,
	// computed from the same policy/health/outbound snapshot as Effective.
	// Discovery uses it to decide whether removing a chain would lose a port
	// admission; it is not a second routing source.
	Direct map[domain.NodeKey]domain.EffectivePathObservation
	// Generation increases whenever routing state that affects a decision is
	// published (policy, health, quality, path health, services, outbounds).
	// Optimistic failover commits compare it to abandon stale candidate sets.
	Generation uint64
}

// RoutingViewSource is the single optional EngineRuntime capability the
// candidate view reads its routing state from. It never rebuilds the engine and
// never mutates published state. A runtime that does not implement it (test
// fakes, minimal runtimes) makes the candidate view fall back to the persisted
// snapshot and report that through view_source.
type RoutingViewSource interface {
	RoutingView() RoutingView
}

// ServiceIndexSetter is an optional EngineRuntime capability: the app publishes
// the fresh AI-entry status index so required-service filters and runtime
// routing use the same evidence.
type ServiceIndexSetter interface {
	SetServices(index domain.ServiceIndex)
}

// AccountGateSetter is an optional EngineRuntime capability: the app publishes
// the per-account dial gate derived from the committed failover decision. The
// runtime consults it before dialing a failover-managed specify account.
type AccountGateSetter interface {
	SetAccountGates(gates map[domain.AccountGateKey]domain.AccountGate)
}

// ObservationGenerationSource is an optional EngineRuntime capability used by
// the failover allocator to detect that the routing observation set changed
// between candidate evaluation and commit.
type ObservationGenerationSource interface {
	ObservationGeneration() uint64
}

// FailoverRetester is an optional capability the runtime invokes when a new
// connection finds the committed target unusable. It runs the same allocation
// pass (short locks, no network probes inside the lock) and reports whether a
// new binding may already be committed, so the caller re-decides at most once.
type FailoverRetester interface {
	NotifyAccountUnavailable(entryID int64, username string) bool
}

// LandingDemand is one landing node demanded by ordinary entry traffic and
// the last time the runtime routed to it. It drives on-demand creation of
// managed node-access chains.
type LandingDemand struct {
	Key      domain.NodeKey
	LastUsed time.Time
}

// LandingDemandSource is an optional EngineRuntime capability: the landing
// nodes ordinary entries (random/sticky/specify node target) recently routed
// to, most recently used first and bounded by the runtime. The app bounds and
// prioritizes the set again before creating managed chains.
type LandingDemandSource interface {
	LandingDemand() []LandingDemand
}

// NodeAccessRuntimeView is the live runtime state of one managed node-access
// chain: the currently selected path key, which candidate paths have all their
// outbounds in the active engine generation, and whether an engine rebuild or
// reconcile is pending (candidate tags may be transiently stale).
type NodeAccessRuntimeView struct {
	// CurrentPathKey is the managed candidate path the runtime would choose
	// for the next connection (computed read-only with the same selection
	// function routing uses) when Evaluated is true.
	CurrentPathKey string
	CandidateReady map[string]bool
	Pending        bool
	// Evaluated means the runtime computed CurrentPathKey as the next-selection
	// prediction (an empty key means no managed candidate is selectable, not
	// "fall back to an independent selector"). Older/fake runtimes leave it
	// false so the view keeps its stateless fallback.
	Evaluated bool
}

// NodeAccessRuntimeSource is an optional EngineRuntime capability used by the
// node access view to report what a new connection would actually use. When a
// runtime does not implement it, or has not evaluated a chain yet, the view
// falls back to the same pure selection function (domain.SelectNodeAccessCandidate)
// without mutating selection state.
type NodeAccessRuntimeSource interface {
	NodeAccessRuntimeView(chainID int64) NodeAccessRuntimeView
}

// EntryCandidateRow is one node the entry would route to right now.
type EntryCandidateRow struct {
	NodeKey  domain.NodeKey `json:"node_key"`
	Name     string         `json:"name"`
	Protocol string         `json:"protocol"`
	Country  string         `json:"country"`
	// IPFamily is the family ("v4"/"v6") of the node's measured exit IP, or
	// empty when the node was never profiled.
	IPFamily string `json:"ip_family"`
	// QualityTier is the persisted quality tier (1 = T1 high value), or nil
	// when the node was never evaluated.
	QualityTier *domain.NodeTier `json:"quality_tier,omitempty"`
	// LatencyMS is the effective-path latency a new connection would use
	// (managed path sample when one is selected, else direct health latency).
	LatencyMS *int64 `json:"latency_ms"`
	// PathType describes the effective path behind LatencyMS: direct, transit
	// (a managed transit prefix to the landing) or unknown when no path state
	// is known yet. It is never inferred from the latency number.
	PathType    string             `json:"path_type"`
	HealthState domain.HealthState `json:"health_state"`
	CheckedAt   *time.Time         `json:"checked_at"`
	// ExitIP is the node's measured exit IP ("" when unknown); ExitCountry is
	// the measured exit country; Occupancy counts enabled accounts of this
	// entry currently bound to the same normalized exit group.
	ExitIP        string                  `json:"exit_ip,omitempty"`
	ExitCountry   string                  `json:"exit_country,omitempty"`
	Occupancy     int                     `json:"occupancy,omitempty"`
	Services      []EntryCandidateService `json:"services,omitempty"`
	SourceMissing bool                    `json:"source_missing,omitempty"`
}

// EntryCandidateService is one AI-entry evidence row for a candidate node.
type EntryCandidateService struct {
	Service     string                    `json:"service"`
	Status      domain.ReachabilityStatus `json:"status"`
	CheckedAt   *time.Time                `json:"checked_at"`
	Fresh       bool                      `json:"fresh"`
	Stale       bool                      `json:"stale"`
	StaleReason string                    `json:"stale_reason"`
}

// EntryFailoverPreviewAccount is one account's would-be decision when the
// entry's failover policy is enabled (or with its current policy when enabled).
type EntryFailoverPreviewAccount struct {
	AccountID          int64                        `json:"account_id"`
	Username           string                       `json:"username"`
	CurrentNodeKey     domain.NodeKey               `json:"current_node_key"`
	Status             domain.AccountFailoverStatus `json:"status"`
	Reason             domain.FailoverReason        `json:"reason"`
	ReplacementNodeKey domain.NodeKey               `json:"replacement_node_key,omitempty"`
	Detail             string                       `json:"detail"`
}

// EntryFailoverPreview summarizes which accounts would be affected before an
// entry enables failover.
type EntryFailoverPreview struct {
	Enabled             bool                          `json:"enabled"`
	RankBy              domain.FailoverRank           `json:"rank_by"`
	MinimizeReuse       bool                          `json:"minimize_reuse"`
	TotalAccounts       int                           `json:"total_accounts"`
	KeepAccounts        int                           `json:"keep_accounts"`
	DegradedAccounts    int                           `json:"degraded_accounts"`
	SwitchAccounts      int                           `json:"switch_accounts"`
	WaitingAccounts     int                           `json:"waiting_accounts"`
	UnavailableAccounts int                           `json:"unavailable_accounts"`
	Accounts            []EntryFailoverPreviewAccount `json:"accounts"`
}

// EntryCandidates is the live candidate set of one entry, computed on demand
// from the filter, the health index and the active engine generation. It is
// never cached: the answer describes what a connection opened right now would
// draw from.
type EntryCandidates struct {
	EntryID int64               `json:"entry_id"`
	Mode    domain.EntryMode    `json:"mode"`
	Items   []EntryCandidateRow `json:"items"`
	// MissingOutbound lists nodes that pass the filter and health checks but
	// have no outbound in the active engine (they are not dialable yet).
	MissingOutbound []domain.NodeKey `json:"missing_outbound"`
	// EngineChecked is false when the runtime could not be asked; Items then
	// come from filter and health only.
	EngineChecked bool      `json:"engine_checked"`
	GeneratedAt   time.Time `json:"generated_at"`
	// ViewSource says whether the view was computed from the routing state the
	// runtime published (runtime) or from the persisted snapshot used only when
	// that view cannot be read (store).
	ViewSource domain.ViewSource `json:"view_source"`
	// QualityState says how trustworthy the quality tiers behind the view are:
	// ok / stale / unavailable, or not_applicable when the entry's routing
	// carries no quality condition while the data is healthy.
	QualityState domain.QualityState `json:"quality_state"`
	// QualitySource says where those tiers came from: runtime, store or none.
	QualitySource domain.QualitySource `json:"quality_source"`
	// QualityUpdatedAt is the time of the last successful quality read, nil
	// when unknown.
	QualityUpdatedAt *time.Time `json:"quality_updated_at"`
	// CandidateCount is len(Items). KnownExitCount is the number of distinct
	// normalized exit IPs among the candidates; UnknownExitCount is the number
	// of candidates whose exit IP is still unknown ("出口待确认").
	CandidateCount   int `json:"candidate_count"`
	KnownExitCount   int `json:"known_exit_count"`
	UnknownExitCount int `json:"unknown_exit_count"`
	// EligibleCount counts nodes that satisfy the durable filter axes, a known
	// usable effective path, a present source and (when checked) an active
	// outbound. It intentionally excludes the latency gate and required-service
	// evidence, so EligibleCount = admitted + ToExploreCount + OverLimitCount +
	// service-pending fresh nodes.
	EligibleCount int `json:"eligible_count"`
	// ToExploreCount is the subset of EligibleCount whose effective path has no
	// fresh latency sample yet.
	ToExploreCount int `json:"to_explore_count"`
	// OverLimitCount is the subset of EligibleCount with a fresh effective
	// latency above the entry's max_latency_ms.
	OverLimitCount int `json:"over_limit_count"`
	// FailoverPreview is the account impact preview for specify entries (nil
	// for other modes).
	FailoverPreview *EntryFailoverPreview `json:"failover_preview,omitempty"`
}

// RequestReconciler is an optional EngineRuntime capability implemented by
// internal/runtime.Manager: it queues the desired spec into a debounced,
// single-flight worker that retries failed builds with exponential backoff
// while keeping the previous engine active. When the runtime implements it,
// EngineService.Reconcile enqueues instead of calling Apply synchronously so
// failures are retried automatically.
type RequestReconciler interface {
	RequestReconcile(spec domain.EngineSpec)
}

// PathHealthSetter is an optional runtime capability used to publish rolling
// auto-chain candidate measurements without rebuilding the engine.
type PathHealthSetter interface {
	SetPathHealth(index domain.PathHealthIndex)
}

// PathHealthUpdater is an optional runtime capability used to merge candidate
// measurements for a subset of paths (one chain) into the current index
// without dropping other chains and without rebuilding the engine.
type PathHealthUpdater interface {
	UpdatePathHealth(index domain.PathHealthIndex)
}

// CandidateSampleTTLSetter is an optional runtime capability used to publish
// how long a successful candidate path sample stays fresh (three node-chain
// probe intervals). Runtime routing/selection and the node-access view share
// this validity window.
type CandidateSampleTTLSetter interface {
	SetCandidateSampleTTL(d time.Duration)
}

// AutoChainToleranceSetter is an optional runtime capability used to publish
// the hysteresis tolerance for auto-chain selection without rebuilding.
type AutoChainToleranceSetter interface {
	SetAutoChainTolerance(toleranceMS int)
}

// ListenerManager is implemented by internal/runtime or internal/entry. Sync
// reconciles the listener set against the entries: it stops listeners for
// disabled/removed entries, starts/changes listeners for enabled entries, and
// leaves unaffected listeners untouched. It returns the resulting status for
// every entry.
type ListenerManager interface {
	Sync(ctx context.Context, entries []domain.Entry) (map[int64]domain.ListenerStatus, error)
	Status() map[int64]domain.ListenerStatus
	Close(ctx context.Context) error
}

// ListenerDetail carries the parts of a listener's detailed status that the
// minimal ListenerManager.Sync surface does not expose (notably the stable
// failure code).
type ListenerDetail struct {
	Code string
	Addr string
}

// ListenerDetailSource is an optional capability that lets the app carry
// listener error codes (port_in_use / listener_failed) without widening the
// ListenerManager interface. internal/entry.Manager exposes DetailOf; cmd/poold
// adapts it to this interface.
type ListenerDetailSource interface {
	ListenerDetail(entryID int64) (ListenerDetail, bool)
}

// ConnectionRegistry is the live entry-connection source. Implementations keep
// active connections and a bounded closed history; closing is best-effort and
// must be safe for an already-ended connection.
type ConnectionRegistry interface {
	ListConnections() []domain.Connection
	CloseConnection(id uint64) error
}

// ProbeTargetKind is what a probe dials.
type ProbeTargetKind string

const (
	ProbeTargetNode           ProbeTargetKind = "node"
	ProbeTargetChain          ProbeTargetKind = "chain"
	ProbeTargetChainCandidate ProbeTargetKind = "chain_candidate"
	ProbeTargetEntry          ProbeTargetKind = "entry"
	// ProbeTargetNodeAccess dials one node through its current effective path
	// (managed node-access path when present, else the direct node outbound).
	// It never writes health or path health.
	ProbeTargetNodeAccess ProbeTargetKind = "node_access"
)

// ProbeTarget identifies one probe target. Username/Password are only set for
// entry probes and must never be logged.
type ProbeTarget struct {
	Kind    ProbeTargetKind
	NodeKey domain.NodeKey
	ChainID int64
	// Tag is the engine outbound tag for ProbeTargetChainCandidate.
	// PathKey is the candidate path identity expected at Tag; the runtime
	// candidate dialer rejects a tag whose active generation carries a
	// different path, so a probe never measures a reused slot.
	PathKey    string
	Tag        string
	EntryID    int64
	ListenHost string
	Port       int
	Username   string
	Password   string
}

// ProbeOptions configures how a probe measures latency and the exit profile.
// Each target group is an ordered list the app layer has already selected; the
// adapter executes exactly that order and never re-derives a business rule from
// a single value. A single-target probe passes a one-element list. An empty
// heartbeat list uses the adapter default (DefaultLatencyURL) and an empty
// profile list sends no profile request.
type ProbeOptions struct {
	// LatencyURLs is the ordered heartbeat target list.
	LatencyURLs []string
	// IPURLs is the ordered exit-profile target list.
	IPURLs    []string
	TimeoutMS int
	Source    string
}

// GeoOptions configures the control-plane geo lookup for exit IPs. The lookup
// runs from the control plane (not through the node) and is independent of
// node health.
type GeoOptions struct {
	BatchURL    string
	FallbackURL string
	TimeoutMS   int
	Concurrency int
}

// GeoResolver resolves geo/network information for exit IPs. It returns a map
// keyed by IP; missing or failed IPs are simply absent (geo failure never
// affects node health).
type GeoResolver interface {
	Resolve(ctx context.Context, ips []string, opts GeoOptions) map[string]domain.ExitProfile
}

// ProbeOutcome is one probe result. OK=false is a normal measurement failure
// and is returned with a nil error.
type ProbeOutcome struct {
	Target      ProbeTarget
	At          time.Time
	OK          bool
	LatencyMS   int64
	Error       string
	ExitProfile *domain.ExitProfile

	// The fields below are log-only fallback diagnostics. They are never
	// persisted and never serialized into an API view.
	//
	// LatencyURL is the heartbeat target that succeeded (empty when none) and
	// LatencyTargetIndex is its 1-based position in the ordered list; 0 means no
	// target succeeded. LatencyFallbacks counts the earlier targets that failed
	// before that success and LatencyExhausted is 1 when the group ran out of
	// targets or budget. LatencyAttempts is the number of targets tried and
	// LatencyElapsedMS is the wall time of the whole heartbeat group.
	LatencyURL         string
	LatencyTargetIndex int
	LatencyAttempts    int
	LatencyFallbacks   int
	LatencyExhausted   int
	LatencyElapsedMS   int64
	// ProfileURL/ProfileTargetIndex/ProfileAttempts/ProfileFallbacks describe
	// the exit-profile group the same way, and ProfileExhausted is 1 when every
	// profile target failed or returned no valid exit IP.
	ProfileURL         string
	ProfileTargetIndex int
	ProfileAttempts    int
	ProfileFallbacks   int
	ProfileExhausted   int
	ProfileElapsedMS   int64
	// FailedStage names the stage that failed: ProbeStageLatency when no
	// heartbeat target succeeded, ProbeStageProfile when the heartbeat
	// succeeded but no profile target yielded a valid exit IP, and empty when
	// nothing failed. A profile failure never clears OK.
	FailedStage string
}

// Probe failure stages reported in ProbeOutcome.FailedStage (log-only).
const (
	ProbeStageLatency = "latency"
	ProbeStageProfile = "profile"
)

// Prober is implemented by adapters/probe. It dials through the runtime.
type Prober interface {
	Probe(ctx context.Context, target ProbeTarget, opts ProbeOptions) (ProbeOutcome, error)
}

// Scheduler is implemented by adapters/scheduler. The adapter calls back into
// app services (source refresh, probe sweep) on its own cadence.
type Scheduler interface {
	EnsureSource(source domain.Source) error
	RemoveSource(sourceID int64) error
	EnsureProbe(interval time.Duration) error
	EnsureAutoChainProbe(interval time.Duration) error
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
}

// AutoChainProber is the subset of app.ProbeService the scheduler needs for
// the independent auto-chain probe job.
type AutoChainProber interface {
	ProbeAllAutoChains(ctx context.Context) error
}

// StreamMessage is one SSE message delivered by EventBus.
type StreamMessage struct {
	Event string
	ID    int64
	Data  []byte
	Log   bool
}

// EventBus publishes persisted events and ephemeral logs to SSE subscribers.
type EventBus interface {
	Publish(ctx context.Context, event domain.Event) error
	PublishLog(ctx context.Context, entry domain.LogEntry)
	// Subscribe returns a message channel and an unsubscribe function. channels
	// is a subset of events, operations, logs. lastEventID > 0 replays
	// persisted events with seq > lastEventID (events/operations only).
	Subscribe(channels []string, lastEventID int64) (<-chan StreamMessage, func())
	LatestSeq() int64
}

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
	UpdateChain(ctx context.Context, id int64, expectRevision string, mutate func(*domain.Chain) error) (domain.Chain, error)
	DeleteChain(ctx context.Context, id int64, expectRevision string) error
	SetChainHealth(ctx context.Context, chainID int64, health domain.Health) error
	// SetChainCandidatesUpdatedAt records the last candidate refresh time.
	// A zero at uses the store's current UTC clock.
	SetChainCandidatesUpdatedAt(ctx context.Context, chainID int64, at time.Time) error
	// Auto-chain candidates.
	ReplaceChainCandidates(ctx context.Context, chainID int64, candidates []domain.ChainCandidate) error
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

// EntryCandidateRow is one node the entry would route to right now.
type EntryCandidateRow struct {
	NodeKey  domain.NodeKey `json:"node_key"`
	Name     string         `json:"name"`
	Protocol string         `json:"protocol"`
	Country  string         `json:"country"`
	// IPFamily is the family ("v4"/"v6") of the node's measured exit IP, or
	// empty when the node was never profiled.
	IPFamily    string             `json:"ip_family"`
	LatencyMS   *int64             `json:"latency_ms"`
	HealthState domain.HealthState `json:"health_state"`
	CheckedAt   *time.Time         `json:"checked_at"`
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
)

// ProbeTarget identifies one probe target. Username/Password are only set for
// entry probes and must never be logged.
type ProbeTarget struct {
	Kind    ProbeTargetKind
	NodeKey domain.NodeKey
	ChainID int64
	// Tag is the engine outbound tag for ProbeTargetChainCandidate.
	Tag        string
	EntryID    int64
	ListenHost string
	Port       int
	Username   string
	Password   string
}

// ProbeOptions configures how a probe measures latency and the exit profile.
type ProbeOptions struct {
	LatencyURL string
	IPURL      string
	TimeoutMS  int
	Source     string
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
}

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

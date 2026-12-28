package app

import (
	"context"
	"errors"
	"log/slog"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// Deps are the ports the app needs. Only Clock and Store are required for
// construction; optional adapters may be nil while the system is being wired.
type Deps struct {
	Clock           Clock
	Store           Store
	Fetcher         SourceFetcher
	Converter       Converter
	Blobs           BlobStore
	Flight          SourceFlight
	Engine          EngineRuntime
	Listeners       ListenerManager
	ListenerDetails ListenerDetailSource
	Prober          Prober
	Geo             GeoResolver
	Scheduler       Scheduler
	Bus             EventBus
	// Logger receives process debug logs (for example empty probe rounds that
	// are deliberately not published to the durable log bus). Nil discards.
	Logger *slog.Logger
	// Connections exposes the live entry-connection tracker for the panel.
	Connections ConnectionRegistry
	// ReachabilityTargets overrides the four built-in AI-entry targets used by
	// the on-demand reachability check. Nil or empty keeps
	// domain.DefaultReachabilityTargets(); tests and e2e point the same target
	// keys at local servers instead of the real providers.
	ReachabilityTargets []domain.ReachabilityTarget
}

// App is the composition root of the application services.
type App struct {
	clock           Clock
	store           Store
	fetcher         SourceFetcher
	converter       Converter
	blobs           BlobStore
	flight          SourceFlight
	engine          EngineRuntime
	listeners       ListenerManager
	listenerDetails ListenerDetailSource
	prober          Prober
	geo             GeoResolver
	scheduler       Scheduler
	bus             EventBus

	Catalog       *CatalogService
	EngineService *EngineService
	Nodes         *NodeService
	Entries       *EntryService
	Categories    *CategoryService
	Accounts      *AccountService
	Chains        *ChainService
	Zones         *ZoneService
	Settings      *SettingsService
	Sources       *SourceService
	Operations    *OperationService
	Probes        *ProbeService
	Connections   *ConnectionService
	// NodeAccess maintains the managed node-access chains of demanded landing
	// nodes and renders the node access view.
	NodeAccess *NodeAccessService
	// Reachability is the on-demand AI-entry reachability check. It is nil
	// when the store, the prober or the engine runtime lacks the optional
	// capability it needs; the HTTP handler then answers 503
	// target_unavailable instead of pretending the services are unreachable.
	Reachability *ReachabilityService
	// Failover evaluates and commits custom-port pool failover and previews
	// the pool. It is always wired; the store must implement the optional
	// account-switch capability for commits to succeed.
	Failover *FailoverService
}

// New wires the application services. It does not start background work;
// callers invoke Scheduler.Start and listen when ready.
func New(deps Deps) (*App, error) {
	if deps.Clock == nil {
		return nil, errors.New("app: clock is required")
	}
	if deps.Store == nil {
		return nil, errors.New("app: store is required")
	}
	bus := deps.Bus
	if bus == nil {
		bus = NewHub(deps.Clock, deps.Store)
	}
	a := &App{
		clock:           deps.Clock,
		store:           deps.Store,
		fetcher:         deps.Fetcher,
		converter:       deps.Converter,
		blobs:           deps.Blobs,
		flight:          deps.Flight,
		engine:          deps.Engine,
		listeners:       deps.Listeners,
		listenerDetails: deps.ListenerDetails,
		prober:          deps.Prober,
		geo:             deps.Geo,
		scheduler:       deps.Scheduler,
		bus:             bus,
	}
	nodeFlights := newNodeChainProbeCoordinator()
	budgetGate := &nodeChainBudgetGate{}
	a.Catalog = &CatalogService{clock: a.clock, store: a.store, bus: a.bus, engine: a.engine, nodeFlights: nodeFlights}
	a.EngineService = &EngineService{clock: a.clock, store: a.store, bus: a.bus, engine: a.engine, catalog: a.Catalog}
	a.Catalog.engineSvc = a.EngineService

	a.Nodes = &NodeService{clock: a.clock, store: a.store, bus: a.bus, catalog: a.Catalog}
	a.Entries = &EntryService{clock: a.clock, store: a.store, bus: a.bus, listeners: a.listeners, listenerDetails: a.listenerDetails, catalog: a.Catalog, engine: a.engine, bindProbe: defaultBindProbe, budget: budgetGate}
	a.Categories = &CategoryService{clock: a.clock, store: a.store}
	a.Accounts = &AccountService{clock: a.clock, store: a.store, bus: a.bus, catalog: a.Catalog, budget: budgetGate}
	a.Chains = &ChainService{clock: a.clock, store: a.store, bus: a.bus, catalog: a.Catalog, nodeFlights: nodeFlights, budget: budgetGate}
	a.Zones = &ZoneService{clock: a.clock, store: a.store, bus: a.bus, catalog: a.Catalog}
	a.Settings = &SettingsService{clock: a.clock, store: a.store, bus: a.bus, scheduler: a.scheduler, catalog: a.Catalog}
	a.Sources = &SourceService{clock: a.clock, store: a.store, bus: a.bus, fetcher: a.fetcher, converter: a.converter, blobs: a.blobs, flight: a.flight, scheduler: a.scheduler, catalog: a.Catalog}
	a.Operations = &OperationService{clock: a.clock, store: a.store, bus: a.bus}
	a.Probes = &ProbeService{clock: a.clock, store: a.store, bus: a.bus, prober: a.prober, geo: a.geo, catalog: a.Catalog, nodeFlights: nodeFlights, logger: deps.Logger}
	a.NodeAccess = newNodeAccessService(a.clock, a.store, a.bus, a.Catalog, a.engine, nodeFlights, budgetGate)
	a.NodeAccess.SetChainProbeOutcome(func(ctx context.Context, chainID int64) (nodeAccessProbeOutcome, error) {
		before := a.NodeAccess.chainSampleCount(ctx, chainID)
		_, outcome, err := a.Probes.probeNodeChainWithOutcome(ctx, chainID)
		if err != nil {
			return nodeAccessProbeOutcome{}, err
		}
		if a.NodeAccess.chainSampleCount(ctx, chainID) > before {
			return nodeAccessProbeOutcome{Probed: true}, nil
		}
		// Reused only means this call joined another flight; it does not prove
		// that the shared result carried a sample. A zero-sample failure can
		// also be reused (inflight wait or cached window), so only Sampled may
		// suppress the measurement waiting reason.
		if outcome.Sampled {
			return nodeAccessProbeOutcome{Reused: true}, nil
		}
		return nodeAccessProbeOutcome{}, nil
	})
	a.Catalog.nodeAccess = a.NodeAccess
	a.Connections = &ConnectionService{registry: deps.Connections}
	// Optional capability wiring: the reachability check needs the persisted
	// result store (adapters/store), the per-target prober
	// (adapters/probe) and a runtime that reports node outbounds. app.Store,
	// app.Prober and app.EngineRuntime stay unchanged for every other service.
	if rs, ok := deps.Store.(reachabilityStore); ok {
		if _, ok := deps.Prober.(reachabilityTargetProber); ok {
			if re, ok := deps.Engine.(reachabilityEngine); ok {
				a.Reachability = &ReachabilityService{
					clock:   a.clock,
					store:   rs,
					nodes:   a.store,
					bus:     a.bus,
					engine:  re,
					prober:  a.Probes,
					targets: append([]domain.ReachabilityTarget(nil), deps.ReachabilityTargets...),
				}
			}
		}
	}
	a.Failover = newFailoverService(a.clock, a.store, a.bus, a.Catalog, a.engine)
	a.Failover.SetEntries(a.Entries)
	a.Failover.SetAccounts(a.Accounts)
	a.Failover.SetReachability(a.Reachability)
	a.Failover.SetNodeAccess(a.NodeAccess)
	a.Failover.SetNodeProber(a.Probes.ProbeNode)
	a.Catalog.failover = a.Failover
	a.Entries.failover = a.Failover
	a.Accounts.failover = a.Failover
	if a.Reachability != nil {
		a.Reachability.afterExecute = func(ctx context.Context) {
			a.Failover.RefreshServices(ctx)
			a.Failover.MaybeReconcileAsync()
		}
	}
	return a, nil
}

// Bus returns the event bus used by services (useful for the SSE handler).
func (a *App) Bus() EventBus { return a.bus }

// Clock returns the injected clock.
func (a *App) Clock() Clock { return a.clock }

// Close stops the scheduler and closes the engine runtime.
func (a *App) Close(ctx context.Context) error {
	var first error
	if a.scheduler != nil {
		if err := a.scheduler.Stop(ctx); err != nil && first == nil {
			first = err
		}
	}
	if a.listeners != nil {
		if err := a.listeners.Close(ctx); err != nil && first == nil {
			first = err
		}
	}
	if a.engine != nil {
		if err := a.engine.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// ListEvents returns persisted events afterSeq and the latest sequence.
func (a *App) ListEvents(ctx context.Context, afterSeq int64, limit int) ([]domain.Event, int64, error) {
	limit = normalizeLimit(limit, 50, 200)
	events, err := a.store.ListEvents(ctx, afterSeq, limit)
	if err != nil {
		return nil, 0, mapStoreErr(err)
	}
	latest, err := a.store.LatestEventSeq(ctx)
	if err != nil {
		return nil, 0, mapStoreErr(err)
	}
	return events, latest, nil
}

// ListLogs returns persisted logs for the logs view.
func (a *App) ListLogs(ctx context.Context, after int64, limit int, level string) ([]domain.LogEntry, error) {
	limit = normalizeLimit(limit, 50, 200)
	logs, err := a.store.ListLogs(ctx, after, limit, level)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	return logs, nil
}

// ListenerStatuses returns the current listener status per entry id.
func (a *App) ListenerStatuses() map[int64]domain.ListenerStatus {
	if a.listeners == nil {
		return map[int64]domain.ListenerStatus{}
	}
	st := a.listeners.Status()
	if st == nil {
		return map[int64]domain.ListenerStatus{}
	}
	out := make(map[int64]domain.ListenerStatus, len(st))
	for id, status := range st {
		if a.listenerDetails != nil {
			if d, ok := a.listenerDetails.ListenerDetail(id); ok {
				status.Code = d.Code
				status.Addr = d.Addr
			}
		}
		out[id] = status
	}
	return out
}

// ResolveTarget reports whether an account target currently resolves to an
// enabled node or chain. It is a pure read used for API validation.
func (a *App) ResolveTarget(ctx context.Context, target *domain.AccountTarget) error {
	if target == nil {
		return nil
	}
	if err := target.Validate(); err != nil {
		return WrapInvalid("target", err)
	}
	switch target.Kind {
	case domain.TargetKindNode:
		node, err := a.store.GetNode(ctx, target.NodeKey)
		if err != nil {
			return mapStoreErr(err)
		}
		if node.Disabled {
			return &Error{Code: CodeTargetUnavailable, Detail: "target node is disabled"}
		}
	case domain.TargetKindChain:
		chain, err := a.store.GetChain(ctx, *target.ChainID)
		if err != nil {
			return mapStoreErr(err)
		}
		if chain.Managed {
			return ConflictError("managed node-access chains cannot be referenced by an account")
		}
		if !chain.Enabled {
			return &Error{Code: CodeChainUnavailable, Detail: "target chain is disabled"}
		}
	}
	return nil
}

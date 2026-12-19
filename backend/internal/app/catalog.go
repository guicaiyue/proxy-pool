package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"sync"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// CatalogCounts are the resource counts in /snapshot.
type CatalogCounts struct {
	Nodes   int `json:"nodes"`
	Entries int `json:"entries"`
	Chains  int `json:"chains"`
	Sources int `json:"sources"`
	Zones   int `json:"zones"`
}

// CatalogView is the /snapshot payload backing structure. It contains no
// health or exit profile.
type CatalogView struct {
	Revision    string
	GeneratedAt time.Time
	Engine      EngineStatus
	Nodes       []domain.NodeBase
	Entries     []domain.Entry
	Chains      []domain.Chain
	Zones       []domain.Zone
	Counts      CatalogCounts
}

// NodeStatusItem pairs one node with its health and exit profile.
type NodeStatusItem struct {
	NodeKey domain.NodeKey
	Health  domain.Health
	Profile *domain.NodeProfile
}

// NodeStatusView is the /node-status payload backing structure.
type NodeStatusView struct {
	Revision string
	Items    []NodeStatusItem
}

// CatalogService builds policy snapshots and views. The revision is derived
// from the canonical policy content; health never participates.
type CatalogService struct {
	clock       Clock
	store       Store
	bus         EventBus
	engine      EngineRuntime
	engineSvc   *EngineService
	nodeFlights *nodeChainProbeCoordinator

	nodeRefreshMu sync.Mutex
	nodeCatalogFP string
}

// BuildPolicy builds the policy snapshot from the store.
func (c *CatalogService) BuildPolicy(ctx context.Context) (domain.PolicySnapshot, error) {
	entries, err := c.store.ListEntries(ctx)
	if err != nil {
		return domain.PolicySnapshot{}, mapStoreErr(err)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].ID < entries[j].ID })

	accounts := make([]domain.Account, 0)
	for _, e := range entries {
		list, err := c.store.ListAccounts(ctx, e.ID)
		if err != nil {
			return domain.PolicySnapshot{}, mapStoreErr(err)
		}
		accounts = append(accounts, list...)
	}
	sort.Slice(accounts, func(i, j int) bool {
		if accounts[i].EntryID != accounts[j].EntryID {
			return accounts[i].EntryID < accounts[j].EntryID
		}
		return accounts[i].ID < accounts[j].ID
	})

	chains, err := c.store.ListChains(ctx)
	if err != nil {
		return domain.PolicySnapshot{}, mapStoreErr(err)
	}
	sort.Slice(chains, func(i, j int) bool { return chains[i].ID < chains[j].ID })
	for i := range chains {
		if chains[i].Mode != domain.ChainModeAuto && chains[i].Mode != domain.ChainModeNode {
			continue
		}
		candidates, err := c.store.ListChainCandidates(ctx, chains[i].ID)
		if err != nil {
			return domain.PolicySnapshot{}, mapStoreErr(err)
		}
		chains[i].Candidates = candidates
	}

	zones, err := c.store.ListZones(ctx)
	if err != nil {
		return domain.PolicySnapshot{}, mapStoreErr(err)
	}
	sort.Slice(zones, func(i, j int) bool { return zones[i].Country < zones[j].Country })

	configs, err := c.store.ListNodeConfigs(ctx)
	if err != nil {
		return domain.PolicySnapshot{}, mapStoreErr(err)
	}
	routes := make([]domain.NodeRoute, 0, len(configs))
	for _, cfg := range configs {
		routes = append(routes, domain.NodeRoute{
			Key:       cfg.Key,
			Protocol:  cfg.Protocol,
			Country:   cfg.Country,
			SourceIDs: cfg.SourceIDs,
			Tags:      cfg.Tags,
			Disabled:  cfg.Disabled,
		})
	}
	sort.Slice(routes, func(i, j int) bool { return routes[i].Key < routes[j].Key })

	snap := domain.PolicySnapshot{
		GeneratedAt: c.clock.Now(),
		Entries:     entries,
		Accounts:    accounts,
		Chains:      chains,
		Zones:       zones,
		Nodes:       routes,
	}
	rev, err := policyRevision(snap)
	if err != nil {
		return domain.PolicySnapshot{}, InternalError("compute policy revision", err)
	}
	snap.Revision = rev
	return snap, nil
}

func policyRevision(snap domain.PolicySnapshot) (string, error) {
	doc := snap
	doc.Revision = ""
	doc.GeneratedAt = time.Time{}
	raw, err := domain.CanonicalJSON(doc)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return "rev_" + hex.EncodeToString(sum[:8]), nil
}

// Snapshot builds the /snapshot view.
func (c *CatalogService) Snapshot(ctx context.Context) (CatalogView, error) {
	snap, err := c.BuildPolicy(ctx)
	if err != nil {
		return CatalogView{}, err
	}
	if err := c.populateAutoChainView(ctx, snap.Chains, snap.Nodes); err != nil {
		return CatalogView{}, err
	}
	nodes, err := listAllNodes(ctx, c.store)
	if err != nil {
		return CatalogView{}, err
	}
	sources, err := c.store.ListSources(ctx)
	if err != nil {
		return CatalogView{}, mapStoreErr(err)
	}
	engine := EngineStatus{State: EngineStateEmpty}
	if c.engine != nil {
		engine = c.engine.Status()
	}
	bases := make([]domain.NodeBase, 0, len(nodes))
	for _, n := range nodes {
		bases = append(bases, n.NodeBase)
	}
	return CatalogView{
		Revision:    snap.Revision,
		GeneratedAt: snap.GeneratedAt,
		Engine:      engine,
		Nodes:       bases,
		Entries:     snap.Entries,
		Chains:      snap.Chains,
		Zones:       snap.Zones,
		Counts: CatalogCounts{
			Nodes:   len(nodes),
			Entries: len(snap.Entries),
			Chains:  len(snap.Chains),
			Sources: len(sources),
			Zones:   len(snap.Zones),
		},
	}, nil
}

// populateAutoChainView fills the read-only Hops view for auto and node chains
// in snapshot responses. It uses the same selection rule as the runtime.
func (c *CatalogService) populateAutoChainView(ctx context.Context, chains []domain.Chain, routes []domain.NodeRoute) error {
	needsSelection := false
	for _, ch := range chains {
		if ch.Mode == domain.ChainModeAuto || ch.Mode == domain.ChainModeNode {
			needsSelection = true
			break
		}
	}
	if !needsSelection {
		return nil
	}
	health, err := c.store.GetHealthIndex(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	settings, err := c.store.GetSettings(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	for i := range chains {
		switch chains[i].Mode {
		case domain.ChainModeAuto:
			chains[i].Hops = selectAutoChainHops(chains[i].Candidates, pathHealthFromCandidates(chains[i].Candidates), routes, health, settings.AutoChainToleranceMS)
		case domain.ChainModeNode:
			chains[i].Hops = selectNodeChainHops(chains[i].Candidates, pathHealthFromCandidates(chains[i].Candidates), routes, health, settings.AutoChainToleranceMS)
		default:
			continue
		}
	}
	return nil
}

// NodeStatus builds the /node-status view. Its revision changes with health
// and profile updates and is independent of the catalog revision.
func (c *CatalogService) NodeStatus(ctx context.Context) (NodeStatusView, error) {
	nodes, err := listAllNodes(ctx, c.store)
	if err != nil {
		return NodeStatusView{}, err
	}
	health, err := c.store.GetHealthIndex(ctx)
	if err != nil {
		return NodeStatusView{}, mapStoreErr(err)
	}
	items := make([]NodeStatusItem, 0, len(nodes))
	for _, n := range nodes {
		h := domain.Health{State: domain.HealthUnknown}
		if v, ok := health[n.Key]; ok {
			h = v
		}
		profile, ok, err := c.store.GetNodeProfile(ctx, n.Key)
		if err != nil {
			return NodeStatusView{}, mapStoreErr(err)
		}
		var pp *domain.NodeProfile
		if ok {
			p := profile
			pp = &p
		}
		items = append(items, NodeStatusItem{NodeKey: n.Key, Health: h, Profile: pp})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].NodeKey < items[j].NodeKey })
	raw, err := domain.CanonicalJSON(items)
	if err != nil {
		return NodeStatusView{}, InternalError("compute node-status revision", err)
	}
	sum := sha256.Sum256(raw)
	return NodeStatusView{Revision: "ns_" + hex.EncodeToString(sum[:8]), Items: items}, nil
}

// Refresh publishes the new policy and health to the runtime and reconciles the
// engine. It is safe to call after any policy or catalog change.
func (c *CatalogService) Refresh(ctx context.Context) error {
	// Invalidate reusable node-chain probe results before any early return so
	// catalog/node changes are never masked by a stale 5s result. A slow
	// candidate refresh triggered by a probe leader exempts its own flight via
	// the coordinator generation.
	c.nodeFlights.forgetAll()
	if c.engine == nil {
		return nil
	}
	// Refresh node-chain candidates when the node catalog changed. This does
	// not call Refresh recursively; the current pass publishes the result.
	c.refreshNodeChainCandidatesForCatalog(ctx)
	snap, err := c.BuildPolicy(ctx)
	if err != nil {
		return err
	}
	c.engine.SetPolicy(snap)
	if health, err := c.store.GetHealthIndex(ctx); err == nil {
		c.engine.SetHealth(health)
	}
	// Publish path health/tolerance before reconciling so the builder sees the
	// latest policy, but defer node-chain selection evaluation until after the
	// reconcile so a synchronous rebuild has the new outbound tags in place.
	_ = c.pushAutoChainRuntimeStateWithEval(ctx, false)
	if c.engineSvc != nil {
		_, err = c.engineSvc.Reconcile(ctx)
		if err != nil {
			return err
		}
	}
	c.evaluateNodeChainSelectionsForStore(ctx)
	return nil
}

// HealthSummary aggregates node health counts for status/diagnostics views.
func (c *CatalogService) HealthSummary(ctx context.Context) (domain.HealthCounts, error) {
	idx, err := c.store.GetHealthIndex(ctx)
	if err != nil {
		return domain.HealthCounts{}, mapStoreErr(err)
	}
	return domain.SummarizeHealth(idx), nil
}

// PushHealth publishes the current health index to the runtime without
// rebuilding the engine.
func (c *CatalogService) PushHealth(ctx context.Context) error {
	if c.engine == nil {
		return nil
	}
	health, err := c.store.GetHealthIndex(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	c.engine.SetHealth(health)
	_ = c.pushAutoChainRuntimeState(ctx)
	return nil
}

// PublishPolicy publishes the current policy snapshot only.
func (c *CatalogService) PublishPolicy(ctx context.Context) error {
	if c.engine == nil {
		return nil
	}
	snap, err := c.BuildPolicy(ctx)
	if err != nil {
		return err
	}
	c.engine.SetPolicy(snap)
	_ = c.pushAutoChainRuntimeState(ctx)
	return nil
}

// PushPathHealth publishes auto-chain candidate health and tolerance to the
// runtime without rebuilding the engine.
func (c *CatalogService) PushPathHealth(ctx context.Context) error {
	if c.engine == nil {
		return nil
	}
	return c.pushAutoChainRuntimeState(ctx)
}

// PushNodeChainPathHealth publishes one node chain's candidate health to the
// runtime incrementally (preserving other chains' entries) and evaluates only
// that chain's selection, publishing chain.node_switched on a real transition.
// It never rebuilds the engine, never performs a full catalog push and never
// triggers a reconcile. Runtimes without incremental merge fall back to one
// full path-health push without evaluating all chains.
func (c *CatalogService) PushNodeChainPathHealth(ctx context.Context, chainID int64) error {
	if c.engine == nil {
		return nil
	}
	health, err := c.store.GetChainCandidateHealth(ctx, chainID)
	if err != nil {
		return mapStoreErr(err)
	}
	if updater, ok := c.engine.(PathHealthUpdater); ok {
		if len(health) > 0 {
			updater.UpdatePathHealth(health)
		}
	} else if err := c.pushAutoChainRuntimeStateWithEval(ctx, false); err != nil {
		return err
	}
	c.evaluateNodeChainSelection(ctx, chainID)
	return nil
}

func (c *CatalogService) pushAutoChainRuntimeState(ctx context.Context) error {
	return c.pushAutoChainRuntimeStateWithEval(ctx, true)
}

// collectPathHealth gathers the candidate health of every auto and node chain
// into one flat index. Other chain modes carry no candidate health.
func (c *CatalogService) collectPathHealth(ctx context.Context, chains []domain.Chain) (domain.PathHealthIndex, error) {
	index := domain.PathHealthIndex{}
	for _, ch := range chains {
		if ch.Mode != domain.ChainModeAuto && ch.Mode != domain.ChainModeNode {
			continue
		}
		health, err := c.store.GetChainCandidateHealth(ctx, ch.ID)
		if err != nil {
			return nil, mapStoreErr(err)
		}
		for k, v := range health {
			index[k] = v
		}
	}
	return index, nil
}

func (c *CatalogService) pushAutoChainRuntimeStateWithEval(ctx context.Context, evaluate bool) error {
	if c.engine == nil {
		return nil
	}
	chains, err := c.store.ListChains(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	index, err := c.collectPathHealth(ctx, chains)
	if err != nil {
		return err
	}
	if setter, ok := c.engine.(PathHealthSetter); ok {
		setter.SetPathHealth(index)
	}
	if settings, err := c.store.GetSettings(ctx); err == nil {
		if setter, ok := c.engine.(AutoChainToleranceSetter); ok {
			setter.SetAutoChainTolerance(settings.AutoChainToleranceMS)
		}
	}
	// Ask the runtime to re-evaluate node-chain selection after the new policy,
	// health and path health are visible. Only real transitions publish events.
	if evaluate {
		c.evaluateNodeChainSelections(ctx, chains)
	}
	return nil
}

func (c *CatalogService) evaluateNodeChainSelectionsForStore(ctx context.Context) {
	if c.engine == nil {
		return
	}
	if _, ok := c.engine.(NodeChainSelectionEvaluator); !ok {
		return
	}
	chains, err := c.store.ListChains(ctx)
	if err != nil {
		return
	}
	c.evaluateNodeChainSelections(ctx, chains)
}

// NodeChainHops returns the current read-only selected path of a node chain
// using the same stateless selection rule as the snapshot/chain views. The
// boolean reports whether the chain exists and uses node mode.
func (c *CatalogService) NodeChainHops(ctx context.Context, chainID int64) ([]domain.NodeKey, bool) {
	chain, err := c.store.GetChain(ctx, chainID)
	if err != nil || chain.Mode != domain.ChainModeNode {
		return nil, false
	}
	candidates, err := c.store.ListChainCandidates(ctx, chainID)
	if err != nil {
		return nil, true
	}
	configs, err := c.store.ListNodeConfigs(ctx)
	if err != nil {
		return nil, true
	}
	health, err := c.store.GetHealthIndex(ctx)
	if err != nil {
		return nil, true
	}
	settings, err := c.store.GetSettings(ctx)
	if err != nil {
		return nil, true
	}
	hops := selectNodeChainHops(candidates, pathHealthFromCandidates(candidates), nodeRoutesFromConfigs(configs), health, settings.AutoChainToleranceMS)
	return hops, true
}

// refreshNodeChainCandidatesForCatalog regenerates candidates for enabled
// node chains when the node catalog fingerprint changed. Candidate sets are
// stable for the same node catalog, so this converges after one pass.
func (c *CatalogService) refreshNodeChainCandidatesForCatalog(ctx context.Context) {
	chains, err := c.store.ListChains(ctx)
	if err != nil {
		return
	}
	hasNode := false
	for _, ch := range chains {
		if ch.Mode == domain.ChainModeNode {
			hasNode = true
			break
		}
	}
	if !hasNode {
		return
	}
	configs, err := c.store.ListNodeConfigs(ctx)
	if err != nil {
		return
	}
	fp := nodeCatalogFingerprint(configs)
	c.nodeRefreshMu.Lock()
	defer c.nodeRefreshMu.Unlock()
	if fp == c.nodeCatalogFP {
		return
	}
	hadErr := false
	for _, ch := range chains {
		if ch.Mode != domain.ChainModeNode || !ch.Enabled {
			continue
		}
		if _, err := replaceNodeChainCandidates(ctx, c.store, ch); err != nil {
			hadErr = true
		}
	}
	if !hadErr {
		c.nodeCatalogFP = fp
	}
}

// nodeCatalogFingerprint hashes the node catalog attributes that participate
// in candidate generation (identity, filter fields, validity inputs and the
// raw config). Health is deliberately excluded: health only affects ordering.
func nodeCatalogFingerprint(configs []domain.NodeConfig) string {
	type fpNode struct {
		Key       domain.NodeKey `json:"key"`
		Protocol  string         `json:"protocol"`
		Server    string         `json:"server"`
		Port      int            `json:"port"`
		Transport domain.Transport
		Security  domain.Security
		Country   string         `json:"country"`
		Tags      []string       `json:"tags"`
		Disabled  bool           `json:"disabled"`
		SourceIDs []int64        `json:"source_ids"`
		Config    map[string]any `json:"config,omitempty"`
	}
	items := make([]fpNode, 0, len(configs))
	for _, cfg := range configs {
		items = append(items, fpNode{
			Key:       cfg.Key,
			Protocol:  cfg.Protocol,
			Server:    cfg.Server,
			Port:      cfg.Port,
			Transport: cfg.Transport,
			Security:  cfg.Security,
			Country:   cfg.Country,
			Tags:      cfg.Tags,
			Disabled:  cfg.Disabled,
			SourceIDs: cfg.SourceIDs,
			Config:    cfg.Config,
		})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Key < items[j].Key })
	raw, err := domain.CanonicalJSON(items)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func listAllNodes(ctx context.Context, store Store) ([]domain.Node, error) {
	out := make([]domain.Node, 0)
	cursor := ""
	for {
		items, next, err := store.ListNodes(ctx, NodeFilter{}, Page{Limit: 200, Cursor: cursor})
		if err != nil {
			return nil, mapStoreErr(err)
		}
		out = append(out, items...)
		if next == "" || len(items) == 0 {
			break
		}
		cursor = next
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

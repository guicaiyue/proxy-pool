package app

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// candidateStore adds the two reads Candidates needs to catStore.
type candidateStore struct {
	*catStore
	configs    []domain.NodeConfig
	health     domain.HealthIndex
	quality    domain.QualityIndex
	qualityErr error
}

func (s *candidateStore) ListNodeConfigs(context.Context) ([]domain.NodeConfig, error) {
	return s.configs, nil
}

func (s *candidateStore) GetHealthIndex(context.Context) (domain.HealthIndex, error) {
	return s.health, nil
}

func (s *candidateStore) ListNodeQualityStates(context.Context) ([]domain.NodeQualityState, error) {
	if s.qualityErr != nil {
		return nil, s.qualityErr
	}
	out := make([]domain.NodeQualityState, 0, len(s.quality))
	for key, tier := range s.quality {
		out = append(out, domain.NodeQualityState{NodeKey: key, Tier: tier})
	}
	return out, nil
}

// noopEngine satisfies EngineRuntime without the NodeOutbounds capability.
type noopEngine struct{}

func (noopEngine) BuildSpec(EngineInput) (domain.EngineSpec, error) { return domain.EngineSpec{}, nil }
func (noopEngine) Apply(context.Context, domain.EngineSpec) (EngineStatus, error) {
	return EngineStatus{}, nil
}
func (noopEngine) SetPolicy(domain.PolicySnapshot) {}
func (noopEngine) SetHealth(domain.HealthIndex)    {}
func (noopEngine) Status() EngineStatus            { return EngineStatus{} }
func (noopEngine) Close() error                    { return nil }

// taggingEngine is the runtime view: which node outbounds the engine has.
type taggingEngine struct {
	noopEngine
	tags map[domain.NodeKey]bool
}

func (e taggingEngine) NodeOutbounds() (map[domain.NodeKey]bool, error) { return e.tags, nil }

// viewEngine is a runtime that publishes its routing state, so the candidate
// view can read routes, health, quality and outbounds in one place instead of
// re-reading the store.
type viewEngine struct {
	noopEngine
	view RoutingView
}

func (e viewEngine) RoutingView() RoutingView { return e.view }

func latencyPtr(v int64) *int64 { return &v }

func candidateFixture() *candidateStore {
	at := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	fast, slow := int64(120), int64(800)
	return &candidateStore{
		catStore: newCatStore(),
		configs: []domain.NodeConfig{
			{Key: "nk_fast", Name: "Fast 01", Protocol: "vless", Country: "JP"},
			{Key: "nk_slow", Name: "Slow 01", Protocol: "ss", Country: "HK"},
			{Key: "nk_new", Name: "New 01", Protocol: "trojan", Country: "SG"},
		},
		health: domain.HealthIndex{
			"nk_fast": {State: domain.HealthHealthy, LatencyMS: &fast, CheckedAt: &at},
			"nk_slow": {State: domain.HealthHealthy, LatencyMS: &slow},
			"nk_new":  {State: domain.HealthUnknown},
		},
	}
}

func newCandidateService(t *testing.T, st *candidateStore, engine EngineRuntime, entry domain.Entry) *EntryService {
	t.Helper()
	st.entrySeq = 1
	entry.ID = 1
	entry.Revision = "1"
	st.entries = []domain.Entry{entry}
	svc := newEntryService(t, st, nil)
	svc.engine = engine
	return svc
}

func TestCandidatesOnlyReturnsMeasuredFastNodes(t *testing.T) {
	store := candidateFixture()
	limit := domain.SystemCategoryLowLatencyMS
	svc := newCandidateService(t, store, taggingEngine{tags: map[domain.NodeKey]bool{
		"nk_fast": true, "nk_slow": true, "nk_new": true,
	}}, domain.Entry{
		Name: "fast", ListenHost: "127.0.0.1", Port: 20000,
		Mode: domain.EntryModeRandom, Strategy: domain.StrategyRotate,
		Filter: domain.Filter{MaxLatencyMS: &limit},
	})

	got, err := svc.Candidates(context.Background(), 1)
	if err != nil {
		t.Fatalf("Candidates: %v", err)
	}
	if !got.EngineChecked {
		t.Fatal("engine_checked = false although the runtime answered")
	}
	if len(got.Items) != 1 || got.Items[0].NodeKey != "nk_fast" {
		t.Fatalf("items = %+v, want only nk_fast", got.Items)
	}
	row := got.Items[0]
	if row.Name != "Fast 01" || row.Protocol != "vless" || row.Country != "JP" {
		t.Fatalf("row metadata = %+v", row)
	}
	if row.LatencyMS == nil || *row.LatencyMS != 120 || row.HealthState != domain.HealthHealthy || row.CheckedAt == nil {
		t.Fatalf("row health = %+v", row)
	}
	if len(got.MissingOutbound) != 0 {
		t.Fatalf("missing_outbound = %v, want empty", got.MissingOutbound)
	}
}

// TestCandidatesQualityTierGate pins the entry side of the quality-tier axis:
// a T1-only entry lists only evaluated T1 nodes (a T2 node and an unevaluated
// node are excluded even when fast), and the rows carry the tier the drawer
// shows.
func TestCandidatesQualityTierGate(t *testing.T) {
	store := candidateFixture()
	store.quality = domain.QualityIndex{
		"nk_fast": domain.NodeTierHigh,
		"nk_slow": domain.NodeTierNormal,
		// nk_new stays unevaluated.
	}
	limit := domain.SystemCategoryHighQualityMS
	svc := newCandidateService(t, store, taggingEngine{tags: map[domain.NodeKey]bool{
		"nk_fast": true, "nk_slow": true, "nk_new": true,
	}}, domain.Entry{
		Name: "high quality", ListenHost: "127.0.0.1", Port: 20000,
		Mode: domain.EntryModeRandom, Strategy: domain.StrategyLeastConn,
		Filter: domain.Filter{
			MaxLatencyMS: &limit,
			QualityTiers: []domain.NodeTier{domain.NodeTierHigh},
		},
	})

	got, err := svc.Candidates(context.Background(), 1)
	if err != nil {
		t.Fatalf("Candidates: %v", err)
	}
	if len(got.Items) != 1 || got.Items[0].NodeKey != "nk_fast" {
		t.Fatalf("items = %+v, want only the T1 node", got.Items)
	}
	if row := got.Items[0]; row.QualityTier == nil || *row.QualityTier != domain.NodeTierHigh {
		t.Fatalf("row quality tier = %v, want T1", row.QualityTier)
	}
}

func TestCandidatesReportNodesWithoutEngineOutbound(t *testing.T) {
	store := candidateFixture()
	limit := domain.SystemCategoryLowLatencyMS
	svc := newCandidateService(t, store, taggingEngine{tags: map[domain.NodeKey]bool{
		"nk_slow": true,
	}}, domain.Entry{
		Name: "fast", ListenHost: "127.0.0.1", Port: 20000,
		Mode: domain.EntryModeRandom, Strategy: domain.StrategyRotate,
		Filter: domain.Filter{MaxLatencyMS: &limit},
	})

	got, err := svc.Candidates(context.Background(), 1)
	if err != nil {
		t.Fatalf("Candidates: %v", err)
	}
	if len(got.Items) != 0 {
		t.Fatalf("items = %+v, want none: the only fast node has no outbound", got.Items)
	}
	if len(got.MissingOutbound) != 1 || got.MissingOutbound[0] != "nk_fast" {
		t.Fatalf("missing_outbound = %v, want [nk_fast]", got.MissingOutbound)
	}
}

func TestCandidatesFallBackToFilterWhenRuntimeCannotBeAsked(t *testing.T) {
	store := candidateFixture()
	limit := domain.SystemCategoryLowLatencyMS
	svc := newCandidateService(t, store, noopEngine{}, domain.Entry{
		Name: "fast", ListenHost: "127.0.0.1", Port: 20000,
		Mode: domain.EntryModeRandom, Strategy: domain.StrategyRotate,
		Filter: domain.Filter{MaxLatencyMS: &limit},
	})

	got, err := svc.Candidates(context.Background(), 1)
	if err != nil {
		t.Fatalf("Candidates: %v", err)
	}
	if got.EngineChecked {
		t.Fatal("engine_checked = true although the runtime has no NodeOutbounds capability")
	}
	if len(got.Items) != 1 || got.Items[0].NodeKey != "nk_fast" {
		t.Fatalf("items = %+v, want nk_fast from filter+health", got.Items)
	}
}

func TestCandidatesEmptyForSpecifyAndChainModes(t *testing.T) {
	for _, mode := range []domain.EntryMode{domain.EntryModeSpecify, domain.EntryModeChain} {
		store := candidateFixture()
		chainID := int64(1)
		entry := domain.Entry{
			Name: "pinned", ListenHost: "127.0.0.1", Port: 20000,
			Mode: mode, Strategy: domain.StrategyRotate,
		}
		if mode == domain.EntryModeChain {
			entry.ChainID = &chainID
		}
		svc := newCandidateService(t, store, taggingEngine{tags: map[domain.NodeKey]bool{"nk_fast": true}}, entry)
		got, err := svc.Candidates(context.Background(), 1)
		if err != nil {
			t.Fatalf("%s: Candidates: %v", mode, err)
		}
		if len(got.Items) != 0 || len(got.MissingOutbound) != 0 {
			t.Fatalf("%s: items = %+v, want none (routing does not draw from the filter)", mode, got.Items)
		}
		if got.Mode != mode {
			t.Fatalf("%s: mode = %q", mode, got.Mode)
		}
	}
}

func TestCandidatesSortFastestFirstWithUnmeasuredLast(t *testing.T) {
	store := candidateFixture()
	at := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	store.configs = []domain.NodeConfig{
		{Key: "nk_a", Name: "A", Protocol: "ss", Country: "JP"},
		{Key: "nk_b", Name: "B", Protocol: "ss", Country: "JP"},
		{Key: "nk_c", Name: "C", Protocol: "ss", Country: "JP"},
	}
	store.health = domain.HealthIndex{
		"nk_a": {State: domain.HealthHealthy, LatencyMS: latencyPtr(300), CheckedAt: &at},
		"nk_b": {State: domain.HealthHealthy, LatencyMS: latencyPtr(100), CheckedAt: &at},
		"nk_c": {State: domain.HealthUnknown},
	}
	svc := newCandidateService(t, store, taggingEngine{tags: map[domain.NodeKey]bool{
		"nk_a": true, "nk_b": true, "nk_c": true,
	}}, domain.Entry{
		Name: "any", ListenHost: "127.0.0.1", Port: 20000,
		Mode: domain.EntryModeRandom, Strategy: domain.StrategyRotate,
	})

	got, err := svc.Candidates(context.Background(), 1)
	if err != nil {
		t.Fatalf("Candidates: %v", err)
	}
	order := make([]domain.NodeKey, 0, len(got.Items))
	for _, row := range got.Items {
		order = append(order, row.NodeKey)
	}
	want := []domain.NodeKey{"nk_b", "nk_a", "nk_c"}
	if len(order) != len(want) {
		t.Fatalf("order = %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order = %v, want %v", order, want)
		}
	}
	if got.Items[len(got.Items)-1].LatencyMS != nil {
		t.Fatal("unmeasured node is not last")
	}
}

func TestCandidatesUnknownEntry(t *testing.T) {
	store := candidateFixture()
	svc := newCandidateService(t, store, noopEngine{}, domain.Entry{
		Name: "x", ListenHost: "127.0.0.1", Port: 20000,
		Mode: domain.EntryModeRandom, Strategy: domain.StrategyRotate,
	})
	if _, err := svc.Candidates(context.Background(), 99); err == nil {
		t.Fatal("missing entry returned no error")
	}
}

// TestCandidatesPreferPublishedRuntimeView pins the source of the view: when the
// runtime publishes its routing state, the candidate list is computed from that
// state (routes, health, quality, outbounds), not from the store. The store here
// deliberately disagrees, so reading it would list nothing.
func TestCandidatesPreferPublishedRuntimeView(t *testing.T) {
	store := candidateFixture()
	at := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	store.health = domain.HealthIndex{"nk_fast": {State: domain.HealthDown}}
	store.quality = domain.QualityIndex{"nk_fast": domain.NodeTierNormal}

	engine := viewEngine{view: RoutingView{
		Loaded:    true,
		Nodes:     []domain.NodeRoute{{Key: "nk_fast", Protocol: "vless", Country: "JP", ExitIP: "203.0.113.7"}},
		Health:    domain.HealthIndex{"nk_fast": {State: domain.HealthHealthy, LatencyMS: latencyPtr(120), CheckedAt: &at}},
		Quality:   domain.QualityIndex{"nk_fast": domain.NodeTierHigh},
		Outbounds: map[domain.NodeKey]bool{"nk_fast": true},
	}}
	limit := domain.SystemCategoryHighQualityMS
	svc := newCandidateService(t, store, engine, domain.Entry{
		Name: "high quality", ListenHost: "127.0.0.1", Port: 20000,
		Mode: domain.EntryModeRandom, Strategy: domain.StrategyLeastConn,
		Filter: domain.Filter{
			MaxLatencyMS: &limit,
			QualityTiers: []domain.NodeTier{domain.NodeTierHigh},
		},
	})

	got, err := svc.Candidates(context.Background(), 1)
	if err != nil {
		t.Fatalf("Candidates: %v", err)
	}
	if got.ViewSource != domain.ViewSourceRuntime {
		t.Fatalf("view_source = %q, want runtime", got.ViewSource)
	}
	if got.QualitySource != domain.QualitySourceRuntime || got.QualityState != domain.QualityStateOK {
		t.Fatalf("quality source/state = %q/%q, want runtime/ok", got.QualitySource, got.QualityState)
	}
	if !got.EngineChecked {
		t.Fatal("engine_checked = false although the runtime published outbounds")
	}
	if len(got.Items) != 1 || got.Items[0].NodeKey != "nk_fast" {
		t.Fatalf("items = %+v, want the runtime's T1 node", got.Items)
	}
	row := got.Items[0]
	if row.QualityTier == nil || *row.QualityTier != domain.NodeTierHigh {
		t.Fatalf("row quality tier = %v, want T1 from the runtime index", row.QualityTier)
	}
	if row.IPFamily != domain.IPFamilyV4 {
		t.Fatalf("row ip family = %q, want v4 from the runtime route", row.IPFamily)
	}
	if row.Name != "Fast 01" || row.Protocol != "vless" || row.Country != "JP" {
		t.Fatalf("row metadata = %+v", row)
	}
}

// TestCandidatesRuntimeViewWithoutPolicyFallsBackToStore pins that a runtime
// that has published no policy yet is not used as the routing source: the view
// says so instead of pretending the runtime selects nothing.
func TestCandidatesRuntimeViewWithoutPolicyFallsBackToStore(t *testing.T) {
	store := candidateFixture()
	limit := domain.SystemCategoryLowLatencyMS
	svc := newCandidateService(t, store, viewEngine{view: RoutingView{Loaded: false}}, domain.Entry{
		Name: "fast", ListenHost: "127.0.0.1", Port: 20000,
		Mode: domain.EntryModeRandom, Strategy: domain.StrategyRotate,
		Filter: domain.Filter{MaxLatencyMS: &limit},
	})

	got, err := svc.Candidates(context.Background(), 1)
	if err != nil {
		t.Fatalf("Candidates: %v", err)
	}
	if got.ViewSource != domain.ViewSourceStore {
		t.Fatalf("view_source = %q, want store", got.ViewSource)
	}
	if len(got.Items) != 1 || got.Items[0].NodeKey != "nk_fast" {
		t.Fatalf("items = %+v, want the store snapshot's fast node", got.Items)
	}
}

// TestCandidatesStoreFallbackMarksItsSource pins the fallback labeling: a
// runtime without the published-view capability makes the view come from the
// store, and the tier column reports where the tiers came from.
func TestCandidatesStoreFallbackMarksItsSource(t *testing.T) {
	store := candidateFixture()
	store.quality = domain.QualityIndex{"nk_fast": domain.NodeTierHigh}
	limit := domain.SystemCategoryLowLatencyMS
	svc := newCandidateService(t, store, taggingEngine{tags: map[domain.NodeKey]bool{"nk_fast": true}}, domain.Entry{
		Name: "fast", ListenHost: "127.0.0.1", Port: 20000,
		Mode: domain.EntryModeRandom, Strategy: domain.StrategyRotate,
		Filter: domain.Filter{MaxLatencyMS: &limit},
	})

	got, err := svc.Candidates(context.Background(), 1)
	if err != nil {
		t.Fatalf("Candidates: %v", err)
	}
	if got.ViewSource != domain.ViewSourceStore {
		t.Fatalf("view_source = %q, want store", got.ViewSource)
	}
	if got.QualitySource != domain.QualitySourceStore {
		t.Fatalf("quality_source = %q, want store", got.QualitySource)
	}
	// No quality condition on this entry and healthy data: the tier column does
	// not gate anything, so the state says so.
	if got.QualityState != domain.QualityStateNotApplicable {
		t.Fatalf("quality_state = %q, want not_applicable", got.QualityState)
	}
	if got.QualityUpdatedAt == nil {
		t.Fatal("quality_updated_at is nil although the tiers were just read")
	}
	if row := got.Items[0]; row.QualityTier == nil || *row.QualityTier != domain.NodeTierHigh {
		t.Fatalf("row quality tier = %v, want T1 from the store", row.QualityTier)
	}
}

// TestCandidatesStaleQualityKeepsRoutingOnSnapshot pins the stale case: the
// runtime keeps the last published tiers, the entry still routes on them, and the
// view reports stale with the time of the last successful read.
func TestCandidatesStaleQualityKeepsRoutingOnSnapshot(t *testing.T) {
	store := candidateFixture()
	at := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	store.quality = nil
	engine := viewEngine{view: RoutingView{
		Loaded:    true,
		Nodes:     []domain.NodeRoute{{Key: "nk_fast", Protocol: "vless", Country: "JP"}},
		Health:    domain.HealthIndex{"nk_fast": {State: domain.HealthHealthy, LatencyMS: latencyPtr(120)}},
		Quality:   domain.QualityIndex{"nk_fast": domain.NodeTierHigh},
		Outbounds: map[domain.NodeKey]bool{"nk_fast": true},
	}}
	limit := domain.SystemCategoryHighQualityMS
	svc := newCandidateService(t, store, engine, domain.Entry{
		Name: "high quality", ListenHost: "127.0.0.1", Port: 20000,
		Mode: domain.EntryModeRandom, Strategy: domain.StrategyLeastConn,
		Filter: domain.Filter{
			MaxLatencyMS: &limit,
			QualityTiers: []domain.NodeTier{domain.NodeTierHigh},
		},
	})
	catalog := &CatalogService{clock: &fixedClock{now: at}}
	catalog.noteQualityRead(at, nil)
	catalog.noteQualityRead(at.Add(time.Minute), errors.New("database is locked"))
	svc.catalog = catalog

	got, err := svc.Candidates(context.Background(), 1)
	if err != nil {
		t.Fatalf("Candidates: %v", err)
	}
	if got.QualityState != domain.QualityStateStale {
		t.Fatalf("quality_state = %q, want stale", got.QualityState)
	}
	if got.QualitySource != domain.QualitySourceRuntime {
		t.Fatalf("quality_source = %q, want runtime", got.QualitySource)
	}
	if got.QualityUpdatedAt == nil || !got.QualityUpdatedAt.Equal(at) {
		t.Fatalf("quality_updated_at = %v, want the last successful read %v", got.QualityUpdatedAt, at)
	}
	if len(got.Items) != 1 || got.Items[0].NodeKey != "nk_fast" {
		t.Fatalf("items = %+v, want the T1 node from the last snapshot", got.Items)
	}
}

// TestCandidatesDegradeWhenQualityIsUnreadable pins the "no usable snapshot"
// case for an entry without a quality condition: the list still answers, the
// tier column is empty, and the state says the data is unavailable.
func TestCandidatesDegradeWhenQualityIsUnreadable(t *testing.T) {
	store := candidateFixture()
	store.qualityErr = errors.New("database is locked")
	limit := domain.SystemCategoryLowLatencyMS
	svc := newCandidateService(t, store, taggingEngine{tags: map[domain.NodeKey]bool{"nk_fast": true}}, domain.Entry{
		Name: "fast", ListenHost: "127.0.0.1", Port: 20000,
		Mode: domain.EntryModeRandom, Strategy: domain.StrategyRotate,
		Filter: domain.Filter{MaxLatencyMS: &limit},
	})

	got, err := svc.Candidates(context.Background(), 1)
	if err != nil {
		t.Fatalf("Candidates: %v", err)
	}
	if got.ViewSource != domain.ViewSourceStore {
		t.Fatalf("view_source = %q, want store", got.ViewSource)
	}
	if got.QualityState != domain.QualityStateUnavailable {
		t.Fatalf("quality_state = %q, want unavailable", got.QualityState)
	}
	if got.QualitySource != domain.QualitySourceNone {
		t.Fatalf("quality_source = %q, want none", got.QualitySource)
	}
	if len(got.Items) != 1 || got.Items[0].NodeKey != "nk_fast" {
		t.Fatalf("items = %+v, want the filter+health candidates", got.Items)
	}
	if got.Items[0].QualityTier != nil {
		t.Fatalf("row quality tier = %v, want nil while the table is unreadable", got.Items[0].QualityTier)
	}
}

// TestCandidatesQualityGateFailsWhenQualityIsUnreadable pins the opposite case:
// an entry that requires a quality tier must report the data problem instead of
// showing zero candidates or silently dropping the gate.
func TestCandidatesQualityGateFailsWhenQualityIsUnreadable(t *testing.T) {
	store := candidateFixture()
	store.qualityErr = errors.New("database is locked")
	limit := domain.SystemCategoryHighQualityMS
	svc := newCandidateService(t, store, taggingEngine{tags: map[domain.NodeKey]bool{"nk_fast": true}}, domain.Entry{
		Name: "high quality", ListenHost: "127.0.0.1", Port: 20000,
		Mode: domain.EntryModeRandom, Strategy: domain.StrategyLeastConn,
		Filter: domain.Filter{
			MaxLatencyMS: &limit,
			QualityTiers: []domain.NodeTier{domain.NodeTierHigh},
		},
	})

	_, err := svc.Candidates(context.Background(), 1)
	if err == nil {
		t.Fatal("a quality-gated entry listed candidates while the quality table was unreadable")
	}
	code, _ := CodeOf(err)
	if code != CodeQualityUnavailable {
		t.Fatalf("problem code = %q, want %q", code, CodeQualityUnavailable)
	}
	if status := AsError(err).HTTPStatus(); status != 503 {
		t.Fatalf("http status = %d, want 503", status)
	}
}

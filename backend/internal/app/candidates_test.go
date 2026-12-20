package app

import (
	"context"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// candidateStore adds the two reads Candidates needs to catStore.
type candidateStore struct {
	*catStore
	configs []domain.NodeConfig
	health  domain.HealthIndex
}

func (s *candidateStore) ListNodeConfigs(context.Context) ([]domain.NodeConfig, error) {
	return s.configs, nil
}

func (s *candidateStore) GetHealthIndex(context.Context) (domain.HealthIndex, error) {
	return s.health, nil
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

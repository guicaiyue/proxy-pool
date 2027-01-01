package app

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type relayOverviewTestStore struct {
	Store
	landingHealth map[domain.NodeKey]domain.Health
}

func (relayOverviewTestStore) GetNode(_ context.Context, key domain.NodeKey) (domain.Node, error) {
	return domain.Node{NodeBase: domain.NodeBase{Key: key, Name: "Relay " + string(key), Country: "JP", Server: "private.example.test"}}, nil
}

func (s relayOverviewTestStore) GetNodeAccessLanding(_ context.Context, key domain.NodeKey) (domain.NodeAccessLanding, error) {
	if h, ok := s.landingHealth[key]; ok {
		return domain.NodeAccessLanding{LandingNodeKey: key, Health: h}, nil
	}
	return domain.NodeAccessLanding{}, domain.ErrNotFound
}

type relayOverviewTestEngine struct {
	EngineRuntime
	view RoutingView
}

func (e relayOverviewTestEngine) RoutingView() RoutingView { return e.view }

func (relayOverviewTestEngine) RelayUsage([]domain.NodeKey) map[domain.NodeKey]RelayUsage {
	return map[domain.NodeKey]RelayUsage{"nk_a": {UsageCount: 4, ActiveConnections: 2}, "nk_excluded": {UsageCount: 100}}
}

func TestRelayOverviewUsesMembersAndEffectivePathsOnly(t *testing.T) {
	ms := int64(42)
	e := relayOverviewTestEngine{view: RoutingView{
		Loaded: true,
		Health: domain.HealthIndex{"nk_a": {State: domain.HealthHealthy, LatencyMS: &ms}},
		Effective: map[domain.NodeKey]domain.EffectivePathObservation{
			"nk_z":       {Known: true, Usable: true, Transit: true, Tag: "p:nk_a/nk_z"},
			"nk_c":       {Known: true, Usable: true, Transit: true, Tag: "p:nk_a/nk_c"},
			"nk_via2":    {Known: true, Usable: true, Transit: true, Tag: "p:nk_x/nk_a/nk_via2"},
			"nk_direct":  {Known: true, Usable: true, Tag: "n:nk_direct"},
			"nk_down":    {Known: true, Transit: true, Tag: "p:nk_a/nk_down"},
			"nk_pending": {Usable: true, Transit: true, Tag: "p:nk_a/nk_pending"},
			"nk_other":   {Known: true, Usable: true, Transit: true, Tag: "p:nk_excluded/nk_other"},
		},
	}}
	access := &NodeAccessService{scans: &relayScanner{pool: relayPool{
		slots: []relayPoolSlot{{key: "nk_b"}, {key: "nk_a"}},
	}}}
	a := App{store: relayOverviewTestStore{}, engine: e, NodeAccess: access}
	overview, err := a.Relays(context.Background())
	if err != nil || len(overview.Items) != 2 {
		t.Fatalf("overview=%+v err=%v", overview, err)
	}
	b, item := overview.Items[0], overview.Items[1]
	if item.NodeKey != "nk_a" || item.Name != "Relay nk_a" || item.Country != "JP" || item.State != domain.HealthHealthy || item.LatencyMS == nil || *item.LatencyMS != ms || item.UsageCount != 4 || item.ActiveConnections != 2 || item.LandingCount != 3 || !slices.Equal(item.LandingKeys, []domain.NodeKey{"nk_c", "nk_via2", "nk_z"}) {
		t.Fatalf("used relay = %+v", item)
	}
	if b.NodeKey != "nk_b" || b.State != domain.HealthUnknown || b.LatencyMS != nil || b.UsageCount != 0 || b.ActiveConnections != 0 || b.LandingCount != 0 || b.LandingKeys == nil {
		t.Fatalf("unused relay = %+v", b)
	}
	encoded, err := json.Marshal(overview)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"items":[{"node_key":"nk_b","name":"Relay nk_b","country":"JP","state":"unknown","latency_ms":null,"usage_count":0,"active_connections":0,"landing_count":0,"landing_keys":[]}`
	if !strings.HasPrefix(string(encoded), want) || strings.Contains(string(encoded), "private.example.test") {
		t.Fatalf("invalid public relay overview: %s", encoded)
	}
}

func TestRelaysReturnsEmptyItemsWithoutMembers(t *testing.T) {
	a, err := New(Deps{Clock: &fixedClock{}, Store: newMemStore()})
	if err != nil {
		t.Fatal(err)
	}
	overview, err := a.Relays(context.Background())
	if err != nil || overview.Items == nil || len(overview.Items) != 0 {
		t.Fatalf("overview=%+v err=%v, want non-nil empty items", overview, err)
	}
}

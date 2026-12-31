package runtime

import (
	"reflect"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func policyIndexTestSnapshot() domain.PolicySnapshot {
	return domain.PolicySnapshot{
		Nodes: []domain.NodeRoute{
			{Key: "nk_a", Protocol: "socks", Country: "US"},
			{Key: "nk_dup", Protocol: "socks", Country: "US"},
			{Key: "nk_dup", Protocol: "vless", Country: "JP", Disabled: true},
			{Key: "nk_disabled", Protocol: "socks", Disabled: true},
			{Key: "land_a", Protocol: "socks", Country: "JP"},
			{Key: "land_b", Protocol: "socks", Country: "SG"},
			{Key: "", Protocol: "socks", Country: "ZZ"},
		},
		NodeAccessLandings: []domain.NodeAccessLanding{
			// First landing row for land_a wins over the later duplicate.
			{LandingNodeKey: "land_a", Revision: "first"},
			{LandingNodeKey: "land_a", Revision: "second"},
			// First landing row for land_b wins over later duplicate.
			{LandingNodeKey: "land_b", Revision: "first"},
			// Empty landing key must never be indexed.
			{LandingNodeKey: ""},
			{LandingNodeKey: "land_b", Revision: "second"},
		},
	}
}

func TestPolicyIndexMatchesLinear(t *testing.T) {
	m := NewManager(newFakeBuilder(), Options{Debounce: time.Hour})
	t.Cleanup(func() { _ = m.Close() })
	m.SetPolicy(policyIndexTestSnapshot())
	p := m.policy.Load()
	if p == nil || m.policyIndexFor(p) == nil {
		t.Fatal("expected published policy index for loaded snapshot")
	}

	health := domain.HealthIndex{
		"nk_a":         {State: domain.HealthDown},
		"land_a":       {State: domain.HealthUnknown},
		"land_b":       {State: domain.HealthHealthy},
		"nk_disabled":  {State: domain.HealthHealthy},
		"nk_missing_h": {State: domain.HealthHealthy},
	}
	keys := []domain.NodeKey{"", "nk_a", "nk_dup", "nk_disabled", "land_a", "land_b", "missing_1", "missing_2", "nk_missing_h"}
	for _, r := range p.Nodes {
		keys = append(keys, r.Key)
	}
	lookup := m.nodeRouteLookup(p)
	for _, key := range keys {
		gotLanding, gotOK := m.managedChainForLanding(p, key)
		wantLanding, wantOK := managedChainForLanding(p.NodeAccessLandings, key)
		if gotOK != wantOK || (gotOK && !reflect.DeepEqual(gotLanding, wantLanding)) {
			t.Errorf("managedChainForLanding(%q) = (%+v, %v), want (%+v, %v)", key, gotLanding, gotOK, wantLanding, wantOK)
		}
		gotRoute, gotRO := m.findNodeRoute(p, key)
		wantRoute, wantRO := findNodeRoute(p.Nodes, key)
		if gotRO != wantRO || !reflect.DeepEqual(gotRoute, wantRoute) {
			t.Errorf("findNodeRoute(%q) = (%+v, %v), want (%+v, %v)", key, gotRoute, gotRO, wantRoute, wantRO)
		}
		lookRoute, lookOK := lookup(key)
		if lookOK != wantRO || !reflect.DeepEqual(lookRoute, wantRoute) {
			t.Errorf("nodeRouteLookup(%q) = (%+v, %v), want (%+v, %v)", key, lookRoute, lookOK, wantRoute, wantRO)
		}
		if got := m.nodeAccessLandingUsable(p, key); got != nodeAccessLandingUsable(p.Nodes, key) {
			t.Errorf("nodeAccessLandingUsable(%q) = %v, want %v", key, got, nodeAccessLandingUsable(p.Nodes, key))
		}
		if got := m.nodeRouteUsable(p, health, key); got != nodeRouteUsable(p.Nodes, health, key) {
			t.Errorf("nodeRouteUsable(%q) = %v, want %v", key, got, nodeRouteUsable(p.Nodes, health, key))
		}
	}

	// Explicit spot checks on tricky cases.
	if c, ok := m.managedChainForLanding(p, "land_a"); !ok || c.Revision != "first" {
		t.Fatalf("land_a landing = (%+v, ok %v), want first landing row", c, ok)
	}
	if c, ok := m.managedChainForLanding(p, "land_b"); !ok || c.Revision != "first" {
		t.Fatalf("land_b landing = (%+v, ok %v), want first landing row", c, ok)
	}
	if _, ok := m.managedChainForLanding(p, ""); ok {
		t.Fatal("empty landing key must not match an empty-landing row")
	}
	if r, ok := m.findNodeRoute(p, "nk_dup"); !ok || r.Protocol != "socks" || r.Country != "US" {
		t.Fatalf("duplicate route lookup must return first entry, got %+v ok=%v", r, ok)
	}
}

func TestPolicyIndexFallbackOnPointerMismatch(t *testing.T) {
	m := NewManager(newFakeBuilder(), Options{Debounce: time.Hour})
	t.Cleanup(func() { _ = m.Close() })
	m.SetPolicy(policyIndexTestSnapshot())
	p := m.policy.Load()
	if m.policyIndexFor(p) == nil {
		t.Fatal("expected matching index before mismatch injection")
	}

	// Simulate a transient window where the index belongs to a different
	// snapshot pointer (or is nil): every helper must fall back to linear scan.
	other := policyIndexTestSnapshot()
	other.NodeAccessLandings[0].Revision = "other"
	for _, mode := range []string{"other_pointer", "nil_index"} {
		if mode == "other_pointer" {
			m.policyIdx.Store(newPolicyIndex(&other))
		} else {
			m.policyIdx.Store(nil)
		}
		if m.policyIndexFor(p) != nil {
			t.Fatalf("%s: policyIndexFor must reject mismatched index", mode)
		}
		for _, key := range []domain.NodeKey{"land_a", "land_b", "", "nk_dup", "missing", "nk_a"} {
			gotL, gotOK := m.managedChainForLanding(p, key)
			wantL, wantOK := managedChainForLanding(p.NodeAccessLandings, key)
			if gotOK != wantOK || (gotOK && gotL.Revision != wantL.Revision) {
				t.Errorf("%s: fallback managedChainForLanding(%q) = (%+v, %v), want (%+v, %v)", mode, key, gotL, gotOK, wantL, wantOK)
			}
			gotR, gotRO := m.findNodeRoute(p, key)
			wantR, wantRO := findNodeRoute(p.Nodes, key)
			if gotRO != wantRO || !reflect.DeepEqual(gotR, wantR) {
				t.Errorf("%s: fallback findNodeRoute(%q) = (%+v, %v), want (%+v, %v)", mode, key, gotR, gotRO, wantR, wantRO)
			}
			lookup := m.nodeRouteLookup(p)
			lookR, lookOK := lookup(key)
			if lookOK != wantRO || !reflect.DeepEqual(lookR, wantR) {
				t.Errorf("%s: fallback nodeRouteLookup(%q) = (%+v, %v), want (%+v, %v)", mode, key, lookR, lookOK, wantR, wantRO)
			}
		}
	}
}

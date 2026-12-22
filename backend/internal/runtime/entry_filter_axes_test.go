package runtime

import (
	"testing"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestDecideHonoursCountryAndIPFamilyAxes pins the routing side of the new
// filter axes: the policy snapshot the manager is handed must keep
// exclude_countries and ip_families, otherwise snapshot cloning would silently
// widen the candidate set back to nodes the operator excluded.
func TestDecideHonoursCountryAndIPFamilyAxes(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	applyBase(t, m, "nk_v4_us", "nk_v6_us", "nk_v4_hk", "nk_v4_unlabelled")

	fast := int64(100)
	healthy := domain.HealthIndex{
		"nk_v4_us":         {State: domain.HealthHealthy, LatencyMS: &fast},
		"nk_v6_us":         {State: domain.HealthHealthy, LatencyMS: &fast},
		"nk_v4_hk":         {State: domain.HealthHealthy, LatencyMS: &fast},
		"nk_v4_unlabelled": {State: domain.HealthHealthy, LatencyMS: &fast},
	}
	routes := []domain.NodeRoute{
		{Key: "nk_v4_us", ExitIP: "1.2.3.4", ExitCountry: "us"},
		{Key: "nk_v6_us", ExitIP: "2001:db8::1", ExitCountry: "us"},
		{Key: "nk_v4_hk", ExitIP: "5.6.7.8", ExitCountry: "hk"},
		{Key: "nk_v4_unlabelled", ExitIP: "9.9.9.9"},
	}

	// Country allow list + IPv4-only: exactly nk_v4_us survives. The measured
	// exit country stands in for the missing configured country.
	m.SetHealth(healthy)
	m.SetPolicy(domain.PolicySnapshot{
		Entries: []domain.Entry{{
			ID: 1, Enabled: true, Mode: domain.EntryModeRandom, Strategy: domain.StrategyRotate,
			Filter: domain.Filter{Countries: []string{"us"}, IPFamilies: []string{domain.IPFamilyV4}},
		}},
		Nodes: routes,
	})
	for i := 0; i < 8; i++ {
		decision, err := m.Decide(1, "")
		if err != nil {
			t.Fatalf("decide %d: %v", i, err)
		}
		if decision.Node != "nk_v4_us" {
			t.Fatalf("decide %d picked %q, want nk_v4_us (US exit over IPv4 only)", i, decision.Node)
		}
	}

	// Catch-all bucket: everything except Hong Kong, IPv4 only. The node with
	// no known country stays eligible (it is not a positive exclude match).
	m.SetPolicy(domain.PolicySnapshot{
		Entries: []domain.Entry{{
			ID: 2, Enabled: true, Mode: domain.EntryModeRandom, Strategy: domain.StrategyRotate,
			Filter: domain.Filter{ExcludeCountries: []string{"hk"}, IPFamilies: []string{domain.IPFamilyV4}},
		}},
		Nodes: routes,
	})
	seen := map[domain.NodeKey]bool{}
	for i := 0; i < 12; i++ {
		decision, err := m.Decide(2, "")
		if err != nil {
			t.Fatalf("catch-all decide %d: %v", i, err)
		}
		if decision.Node == "nk_v4_hk" {
			t.Fatalf("catch-all entry routed to excluded HK node")
		}
		if decision.Node == "nk_v6_us" {
			t.Fatalf("catch-all entry routed to an IPv6 exit")
		}
		seen[decision.Node] = true
	}
	if !seen["nk_v4_unlabelled"] {
		t.Fatal("unlabelled IPv4 node never selected by the catch-all entry")
	}

	// A v4-only gate with no measured exit leaves the entry unavailable
	// instead of silently routing to an unmeasured node.
	m.SetPolicy(domain.PolicySnapshot{
		Entries: []domain.Entry{{
			ID: 3, Enabled: true, Mode: domain.EntryModeRandom, Strategy: domain.StrategyRotate,
			Filter: domain.Filter{IPFamilies: []string{domain.IPFamilyV4}},
		}},
		Nodes: []domain.NodeRoute{{Key: "nk_v4_us"}, {Key: "nk_v6_us"}},
	})
	if _, err := m.Decide(3, ""); err == nil {
		t.Fatal("family-gated entry routed without a measured exit IP")
	}
}

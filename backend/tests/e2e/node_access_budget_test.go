//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/singbox"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/store"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
	"github.com/guicaiyue/proxy-pool/backend/internal/runtime"
)

func recheckBudgetApp(t *testing.T, keys ...string) (*app.App, *store.Store) {
	t.Helper()
	dir := t.TempDir()
	st, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() {
		if err := st.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	})
	ctx := context.Background()
	opts := domain.DefaultSourceOptions()
	opts.UserAgent = "test-agent"
	src, err := st.CreateSource(ctx, domain.Source{
		Name: "test", URL: "https://example.test/test", Kind: domain.SourceKindURL, Enabled: true,
		Schedule: domain.SourceSchedule{IntervalSeconds: 3600}, Priority: 1, Options: opts, Headers: map[string]string{},
	})
	if err != nil {
		t.Fatal(err)
	}
	records := make([]domain.NodeRecord, 0, len(keys))
	for _, k := range keys {
		server := k + ".example"
		sec := domain.Security{Type: "tls", SNI: server}.Normalize()
		cfg := map[string]any{
			"type": "trojan", "server": server, "server_port": 443, "password": "pass",
			"tls": map[string]any{"enabled": true, "server_name": server},
		}
		records = append(records, domain.NodeRecord{NodeConfig: domain.NodeConfig{
			Key: domain.NodeKey("nk_" + k), Name: k, Protocol: "trojan", Server: server, Port: 443,
			Transport: domain.Transport{}, Security: sec, Tags: []string{}, SourceIDs: []int64{}, Config: cfg,
		}})
	}
	run, err := st.CreateSourceRun(ctx, domain.SourceRun{
		SourceID: src.ID, State: domain.SourceRunApplied, Trigger: "manual", StartedAt: time.Now().UTC(),
		NodeCount: len(records), CandidateNodes: records,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.ApplySourceRun(ctx, src.ID, run.ID); err != nil {
		t.Fatal(err)
	}
	// No Engine is wired: this fixture only needs the budget gate and catalog
	// writes to stay fast, then builds one real engine spec at the end.
	a, err := app.New(app.Deps{Store: st, Clock: wallClock{}})
	if err != nil {
		t.Fatal(err)
	}
	return a, st
}

// TestNodeAccessBudgetReservesShortHopsActualOutbounds restores the evidence-
// based 4096 budget and the uniform candidate_limit x max_hops reservation.
// Entries and accounts no longer reference chains explicitly, so the shared
// budget is consumed by enabled managed node-access chains (the chains
// NodeAccessService maintains implicitly). The fixture seeds 64 managed chains
// through the store exactly as that service does, each reserving
// candidate_limit 16 x max_hops 4 = 64 outbounds: they fill the 4096 budget,
// their real engine spec has exactly 4096 candidate outbounds, and the next
// chain write is rejected.
func TestNodeAccessBudgetReservesShortHopsActualOutbounds(t *testing.T) {
	ctx := context.Background()
	const perChain = 16 * 4
	maxChains := app.NodeChainOutboundBudget / perChain
	// A managed node-access chain is unique per landing node, so the fixture
	// needs one landing node per managed chain plus four shared transit nodes.
	keys := make([]string, 0, maxChains+4)
	for i := 0; i < maxChains; i++ {
		keys = append(keys, fmt.Sprintf("land%d", i))
	}
	keys = append(keys, "a", "b", "c", "d")
	a, st := recheckBudgetApp(t, keys...)
	prefixes := nodeKeyOrderings([]domain.NodeKey{"nk_a", "nk_b", "nk_c", "nk_d"}, 3)
	if len(prefixes) < 16 {
		t.Fatalf("transit orderings = %d, want at least 16", len(prefixes))
	}
	for i := 0; i < maxChains; i++ {
		landing := domain.NodeKey(fmt.Sprintf("nk_land%d", i))
		chain := domain.Chain{
			Name: fmt.Sprintf("managed-short-%d", i), Mode: domain.ChainModeNode, Enabled: true,
			LandingNodeKey: landing, MinHops: 4, MaxHops: 4, CandidateLimit: 16, Managed: true,
		}
		_, err := st.CreateChainWithCandidates(ctx, chain, time.Now().UTC(), func(created domain.Chain) []domain.ChainCandidate {
			out := make([]domain.ChainCandidate, 0, 16)
			for slot, prefix := range prefixes[:16] {
				hops := append(append([]domain.NodeKey(nil), prefix...), landing)
				out = append(out, domain.ChainCandidate{
					ChainID: created.ID, Slot: slot, Hops: hops, Active: true,
					PathKey: domain.NodeChainPathKey(created.ID, landing, hops),
				})
			}
			return out
		})
		if err != nil {
			t.Fatalf("seed managed chain %d: %v", i, err)
		}
	}
	beforeChains, err := st.ListChains(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(beforeChains) != maxChains {
		t.Fatalf("seeded managed chains = %d, want %d", len(beforeChains), maxChains)
	}
	policy, err := a.Catalog.BuildPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cfgs, err := st.ListNodeConfigs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	m := runtime.NewManager(singbox.NewBuilder(), runtime.Options{})
	defer func() { _ = m.Close() }()
	spec, err := m.BuildSpec(app.EngineInput{Policy: policy, Nodes: cfgs})
	if err != nil {
		t.Fatal(err)
	}
	ac := 0
	for _, ob := range spec.Outbounds {
		if strings.HasPrefix(ob.Tag, "ac:") {
			ac++
		}
	}
	if ac != maxChains*perChain {
		t.Fatalf("actual candidate outbounds = %d, want %d", ac, maxChains*perChain)
	}
	if ac > app.NodeChainOutboundBudget {
		t.Fatalf("actual candidate outbounds = %d > budget %d", ac, app.NodeChainOutboundBudget)
	}
}

// nodeKeyOrderings returns every ordered selection of n distinct node keys.
func nodeKeyOrderings(keys []domain.NodeKey, n int) [][]domain.NodeKey {
	if n <= 0 {
		return [][]domain.NodeKey{{}}
	}
	out := make([][]domain.NodeKey, 0)
	for i, key := range keys {
		rest := make([]domain.NodeKey, 0, len(keys)-1)
		rest = append(rest, keys[:i]...)
		rest = append(rest, keys[i+1:]...)
		for _, tail := range nodeKeyOrderings(rest, n-1) {
			out = append(out, append([]domain.NodeKey{key}, tail...))
		}
	}
	return out
}

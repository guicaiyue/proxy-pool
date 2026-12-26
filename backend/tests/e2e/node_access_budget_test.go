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
// based 4096 budget and the uniform candidate_limit x max_hops reservation:
// a node chain created with Hops=[landing] but max_hops=4 still reserves 64
// outbounds, so 64 referenced chains fill the budget and their real engine
// spec has exactly 4096 candidate outbounds; the 65th chain is rejected.
func TestNodeAccessBudgetReservesShortHopsActualOutbounds(t *testing.T) {
	ctx := context.Background()
	a, st := recheckBudgetApp(t, "land", "a", "b", "c", "d")
	const perChain = 16 * 4
	maxChains := app.NodeChainOutboundBudget / perChain
	for i := 0; i < maxChains; i++ {
		c, err := a.Chains.Create(ctx, app.ChainInput{
			Name: fmt.Sprintf("short-%d", i), Mode: domain.ChainModeNode, Enabled: true,
			LandingNodeKey: "nk_land", Hops: []domain.NodeKey{"nk_land"},
			CandidateLimit: 16, MinHops: 4, MaxHops: 4,
		})
		if err != nil {
			t.Fatalf("create chain %d within budget: %v", i, err)
		}
		id := c.ID
		if _, err := a.Entries.Create(ctx, app.EntryInput{
			Name: fmt.Sprintf("port-%d", i), Port: 20000 + i, Mode: domain.EntryModeChain,
			Enabled: true, ChainID: &id,
		}); err != nil {
			t.Fatalf("reference chain %d within budget: %v", i, err)
		}
	}
	beforeChains, err := st.ListChains(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Chains.Create(ctx, app.ChainInput{
		Name: "short-over", Mode: domain.ChainModeNode, Enabled: true,
		LandingNodeKey: "nk_land", Hops: []domain.NodeKey{"nk_land"},
		CandidateLimit: 16, MinHops: 4, MaxHops: 4,
	}); err == nil {
		t.Fatal("65th short-hops chain accepted over the 4096 budget")
	} else if code, _ := app.CodeOf(err); code != app.CodeConflict {
		t.Fatalf("over-budget chain code = %q, want conflict (err=%v)", code, err)
	}
	afterChains, err := st.ListChains(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(afterChains) != len(beforeChains) {
		t.Fatalf("rejected chain changed rows: %d -> %d", len(beforeChains), len(afterChains))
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

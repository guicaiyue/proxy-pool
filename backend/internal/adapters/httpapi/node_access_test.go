package httpapi

import (
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestNodeAccessEndpointAndManagedChainAPI covers the HTTP surface of the
// automatic node-access feature: the read-only access view, default hiding of
// managed chains, and the guards that keep managed chains system-maintained.
func TestNodeAccessEndpointAndManagedChainAPI(t *testing.T) {
	env := newNodeChainEnv(t)
	seedHealthyNode(env.store, "nk_l", "US")
	seedHealthyNode(env.store, "nk_a", "JP")
	now := env.clock.Now()

	env.store.mu.Lock()
	env.store.chains[1] = &fakeChain{chain: domain.Chain{
		ID: 1, Name: "node-access:nk_l", Enabled: true, Mode: domain.ChainModeNode,
		LandingNodeKey: "nk_l", MinHops: 1, MaxHops: 2, CandidateLimit: 4, Managed: true,
	}, rev: 1}
	env.store.candidates[1] = []domain.ChainCandidate{
		{ID: 1, ChainID: 1, Slot: 0, Hops: []domain.NodeKey{"nk_l"}, PathKey: "nk_l", Active: true},
		{ID: 2, ChainID: 1, Slot: 1, Hops: []domain.NodeKey{"nk_a", "nk_l"}, PathKey: "nk_a>nk_l", Active: true},
	}
	env.store.candidateHealth[1] = domain.PathHealthIndex{
		"nk_l":      measuredHealth(280, now),
		"nk_a>nk_l": measuredHealth(40, now),
	}
	env.store.chains[2] = &fakeChain{chain: domain.Chain{
		ID: 2, Name: "explicit-fixed", Enabled: true, Mode: domain.ChainModeFixed,
		Hops: []domain.NodeKey{"nk_a"},
	}, rev: 1}
	env.store.mu.Unlock()

	// --- access view ------------------------------------------------------
	resp, body := env.do(http.MethodGet, "/api/v1/nodes/nk_l/access", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET node access = %d %s", resp.StatusCode, body)
	}
	view := decodeMap(t, body)
	if view["node_key"] != "nk_l" || view["state"] != "optimized" || view["reason_code"] != "transit_faster" {
		t.Fatalf("access state = %v/%v/%v", view["node_key"], view["state"], view["reason_code"])
	}
	if view["managed"] != true || view["demand"] != false || mustNumber(t, view["chain_id"], "chain_id") != 1 {
		t.Fatalf("access managed/demand/chain_id = %v/%v/%v", view["managed"], view["demand"], view["chain_id"])
	}
	current := mustMap(t, view["current"], "current")
	if current["path_key"] != "nk_a>nk_l" || current["direct"] != false || current["selected"] != true {
		t.Fatalf("access current = %v", current)
	}
	if hops := nodeAccessStrings(t, current["hops"], "current.hops"); !sameStrings(hops, []string{"nk_a", "nk_l"}) {
		t.Fatalf("access current hops = %v", hops)
	}
	if prefix := nodeAccessStrings(t, current["prefix"], "current.prefix"); !sameStrings(prefix, []string{"nk_a"}) {
		t.Fatalf("access current prefix = %v", prefix)
	}
	direct := mustMap(t, view["direct"], "direct")
	if direct["path_key"] != "nk_l" || direct["direct"] != true {
		t.Fatalf("access direct = %v", direct)
	}
	gain := mustNumber(t, view["gain_ms"], "gain_ms")
	if gain < 239.9 || gain > 240.1 {
		t.Fatalf("gain_ms = %v, want 240", gain)
	}
	candidates, _ := view["candidates"].([]any)
	if len(candidates) != 2 {
		t.Fatalf("access candidates = %d, want 2", len(candidates))
	}
	selected := 0
	for _, raw := range candidates {
		c := mustMap(t, raw, "candidate")
		if c["selected"] == true {
			selected++
			if c["path_key"] != "nk_a>nk_l" {
				t.Fatalf("selected candidate = %v", c["path_key"])
			}
		}
	}
	if selected != 1 {
		t.Fatalf("selected candidates = %d, want 1", selected)
	}

	// Unknown node → 404; the endpoint never creates any state.
	resp, body = env.do(http.MethodGet, "/api/v1/nodes/nk_missing/access", nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET unknown node access = %d %s, want 404", resp.StatusCode, body)
	}
	env.store.mu.Lock()
	_, createdByView := env.store.chains[99]
	env.store.mu.Unlock()
	if createdByView {
		t.Fatal("access view created a chain")
	}

	// --- chain listing hides managed unless include_managed=true ----------
	resp, body = env.do(http.MethodGet, "/api/v1/chains", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET chains = %d %s", resp.StatusCode, body)
	}
	list := decodeMap(t, body)
	items, _ := list["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("default chain list = %v, want only the explicit chain", items)
	}
	first := mustMap(t, items[0], "chain")
	if first["id"] != float64(2) || first["managed"] != false {
		t.Fatalf("default chain item = %v", first)
	}
	resp, body = env.do(http.MethodGet, "/api/v1/chains?include_managed=true", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET chains include_managed = %d %s", resp.StatusCode, body)
	}
	items, _ = decodeMap(t, body)["items"].([]any)
	if len(items) != 2 {
		t.Fatalf("include_managed chain list = %d, want 2", len(items))
	}
	byID := map[float64]map[string]any{}
	for _, raw := range items {
		c := mustMap(t, raw, "chain")
		byID[c["id"].(float64)] = c
	}
	if byID[1]["managed"] != true || byID[2]["managed"] != false {
		t.Fatalf("chain managed flags = %v / %v", byID[1]["managed"], byID[2]["managed"])
	}
	if byID[2]["name"] != "explicit-fixed" {
		t.Fatalf("include_managed leaked managed chain under explicit id: %v", byID[2])
	}

	// --- managed chains cannot be patched/deleted -------------------------
	resp, body = env.do(http.MethodPatch, "/api/v1/chains/1", map[string]any{"name": "renamed"}, map[string]string{"If-Match": "chn1"})
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("PATCH managed chain = %d %s, want 409", resp.StatusCode, body)
	}
	resp, body = env.do(http.MethodDelete, "/api/v1/chains/1", nil, map[string]string{"If-Match": "chn1"})
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("DELETE managed chain = %d %s, want 409", resp.StatusCode, body)
	}

	// --- managed chains cannot be referenced by entries or accounts -------
	resp, body = env.do(http.MethodPost, "/api/v1/entries", map[string]any{
		"name": "via-managed", "port": 18099, "mode": "chain", "chain_id": 1,
	}, nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("POST entry referencing managed chain = %d %s, want 409", resp.StatusCode, body)
	}
	resp, body = env.do(http.MethodPost, "/api/v1/entries", map[string]any{
		"name": "random-port", "port": 18100, "mode": "random",
	}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST random entry = %d %s", resp.StatusCode, body)
	}
	entry := decodeMap(t, body)
	entryID := int64(mustNumber(t, entry["id"], "entry id"))
	resp, body = env.do(http.MethodPost, "/api/v1/entries/"+itoa(entryID)+"/accounts", map[string]any{
		"username": "alice", "enabled": true, "target": map[string]any{"kind": "chain", "chain_id": 1},
	}, nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("POST account targeting managed chain = %d %s, want 409", resp.StatusCode, body)
	}
	// The explicit chain on the same landing remains a valid reference.
	resp, body = env.do(http.MethodPost, "/api/v1/entries", map[string]any{
		"name": "via-explicit", "port": 18098, "mode": "chain", "chain_id": 2,
	}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST entry referencing explicit chain = %d %s", resp.StatusCode, body)
	}
}

func measuredHealth(ms float64, at time.Time) domain.ChainCandidateHealth {
	lat := int64(ms)
	return domain.ChainCandidateHealth{
		State: domain.HealthHealthy, LatencyMS: &lat, EWMAms: ms, P95ms: ms,
		SampleCount: 5, SuccessCount: 5, CheckedAt: &at, UpdatedAt: at, Source: "active",
	}
}

func mustMap(t *testing.T, v any, name string) map[string]any {
	t.Helper()
	m, ok := v.(map[string]any)
	if !ok {
		t.Fatalf("%s = %v, want object", name, v)
	}
	return m
}

func mustNumber(t *testing.T, v any, name string) float64 {
	t.Helper()
	n, ok := v.(float64)
	if !ok {
		t.Fatalf("%s = %v, want number", name, v)
	}
	return n
}

func nodeAccessStrings(t *testing.T, v any, name string) []string {
	t.Helper()
	raw, ok := v.([]any)
	if !ok {
		t.Fatalf("%s = %v, want array", name, v)
	}
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		s, ok := item.(string)
		if !ok {
			t.Fatalf("%s item = %v, want string", name, item)
		}
		out = append(out, s)
	}
	return out
}

func sameStrings(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func itoa(v int64) string { return strconv.FormatInt(v, 10) }

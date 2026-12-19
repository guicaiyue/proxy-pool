package httpapi

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type nodeChainTestProber struct{}

func (nodeChainTestProber) Probe(_ context.Context, target app.ProbeTarget, _ app.ProbeOptions) (app.ProbeOutcome, error) {
	return app.ProbeOutcome{Target: target, OK: true, LatencyMS: 42, At: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}, nil
}

func newNodeChainEnv(t *testing.T) *testEnv {
	t.Helper()
	clock := &testClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	st := newFakeStore()
	hub := app.NewHub(clock, st)
	a, err := app.New(app.Deps{Clock: clock, Store: st, Bus: hub, Prober: nodeChainTestProber{}})
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	token := "test-admin-token"
	srv, err := New(Deps{
		App: a, Clock: clock, AdminToken: token,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), DisableRequestLog: true,
	})
	if err != nil {
		t.Fatalf("httpapi.New: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	env := &testEnv{t: t, store: st, app: a, bus: hub, clock: clock, srv: srv, http: ts, url: ts.URL, token: token}
	t.Cleanup(func() {
		ts.Close()
		_ = a.Close(context.Background())
	})
	return env
}

func seedHealthyNode(store *fakeStore, key, country string) {
	lat := int64(50)
	store.seedNode(domain.Node{
		NodeBase: domain.NodeBase{
			Key: domain.NodeKey(key), Name: key, Protocol: "vless", Server: key + ".example", Port: 443,
			Country: country, Revision: "nd1",
		},
		Health: domain.Health{State: domain.HealthHealthy, LatencyMS: &lat},
	})
}

func pollNodeChainOperation(t *testing.T, env *testEnv, loc string) map[string]any {
	t.Helper()
	if !strings.HasPrefix(loc, "/api/v1/operations/") {
		t.Fatalf("unexpected Location %q", loc)
	}
	opID := strings.TrimPrefix(loc, "/api/v1/operations/")
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		resp, body := env.do(http.MethodGet, "/api/v1/operations/"+opID, nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("get operation: %d %s", resp.StatusCode, body)
		}
		final := decodeMap(t, body)
		state, _ := final["state"].(string)
		if state == "succeeded" || state == "failed" || state == "canceled" {
			return final
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("operation did not finish")
	return nil
}

func TestNodeChainHTTPContract(t *testing.T) {
	env := newNodeChainEnv(t)
	seedHealthyNode(env.store, "nk_l", "US")
	seedHealthyNode(env.store, "nk_a", "JP")
	seedHealthyNode(env.store, "nk_b", "JP")
	env.store.candidateHealth[1] = domain.PathHealthIndex{}

	// Node create requires mode=node + landing_node_key.
	resp, body := env.do(http.MethodPost, "/api/v1/chains", map[string]any{
		"name": "node-one", "mode": "node", "landing_node_key": "nk_l",
		"min_hops": 1, "max_hops": 2, "candidate_limit": 4,
	}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create node chain: %d %s", resp.StatusCode, body)
	}
	chain := decodeMap(t, body)
	if chain["mode"] != "node" || chain["landing_node_key"] != "nk_l" {
		t.Fatalf("create response = %v", chain)
	}
	if chain["candidates_updated_at"] == nil || chain["candidates_updated_at"] == "" {
		t.Fatalf("candidates_updated_at = %v", chain["candidates_updated_at"])
	}
	id := int64(chain["id"].(float64))
	rev := chain["revision"].(string)
	hops, _ := chain["hops"].([]any)
	if len(hops) == 0 || hops[len(hops)-1] != "nk_l" {
		t.Fatalf("selected hops = %v, want landing last", hops)
	}
	// GET candidates all end at landing with namespaced path keys.
	resp, body = env.do(http.MethodGet, "/api/v1/chains/1/candidates", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list candidates: %d %s", resp.StatusCode, body)
	}
	list := decodeMap(t, body)
	items, _ := list["items"].([]any)
	if len(items) == 0 {
		t.Fatalf("candidates = %v", list)
	}
	for _, raw := range items {
		item := raw.(map[string]any)
		hs, _ := item["hops"].([]any)
		if len(hs) == 0 || hs[len(hs)-1] != "nk_l" {
			t.Fatalf("candidate hops = %v", hs)
		}
		hopsKeys := make([]domain.NodeKey, 0, len(hs))
		for _, h := range hs {
			hopsKeys = append(hopsKeys, domain.NodeKey(h.(string)))
		}
		if want := domain.NodeChainPathKey(id, "nk_l", hopsKeys); item["path_key"] != want {
			t.Fatalf("path_key = %v, want %s", item["path_key"], want)
		}
	}

	// List filter by mode and landing_node_key.
	resp, body = env.do(http.MethodGet, "/api/v1/chains?mode=node", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list mode=node: %d %s", resp.StatusCode, body)
	}
	if got := decodeMap(t, body)["items"].([]any); len(got) != 1 {
		t.Fatalf("mode=node items = %v", got)
	}
	resp, body = env.do(http.MethodGet, "/api/v1/chains?mode=node&landing_node_key=nk_l", nil, nil)
	if resp.StatusCode != http.StatusOK || len(decodeMap(t, body)["items"].([]any)) != 1 {
		t.Fatalf("landing filter = %d %s", resp.StatusCode, body)
	}
	resp, body = env.do(http.MethodGet, "/api/v1/chains?mode=node&landing_node_key=nk_other", nil, nil)
	if resp.StatusCode != http.StatusOK || len(decodeMap(t, body)["items"].([]any)) != 0 {
		t.Fatalf("landing filter miss = %d %s", resp.StatusCode, body)
	}
	resp, body = env.do(http.MethodGet, "/api/v1/chains?mode=auto", nil, nil)
	if resp.StatusCode != http.StatusOK || len(decodeMap(t, body)["items"].([]any)) != 0 {
		t.Fatalf("mode=auto filter = %d %s", resp.StatusCode, body)
	}

	// PATCH carrying landing_node_key is rejected with 409 and leaves the row.
	resp, body = env.do(http.MethodPatch, "/api/v1/chains/1", map[string]any{"landing_node_key": "nk_a"}, map[string]string{"If-Match": `"` + rev + `"`})
	requireProblem(t, resp, body, http.StatusConflict, "conflict")
	_, body = env.do(http.MethodGet, "/api/v1/chains/1", nil, nil)
	if got := decodeMap(t, body); got["landing_node_key"] != "nk_l" {
		t.Fatalf("landing changed after rejected patch: %v", got)
	}

	// Mode transition involving node is a 409 conflict.
	resp, body = env.do(http.MethodPatch, "/api/v1/chains/1", map[string]any{"mode": "auto"}, map[string]string{"If-Match": `"` + rev + `"`})
	requireProblem(t, resp, body, http.StatusConflict, "conflict")

	// A normal patch succeeds and keeps landing immutable.
	resp, body = env.do(http.MethodPatch, "/api/v1/chains/1", map[string]any{"name": "node-renamed"}, map[string]string{"If-Match": `"` + rev + `"`})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("patch node chain: %d %s", resp.StatusCode, body)
	}
	patched := decodeMap(t, body)
	if patched["name"] != "node-renamed" || patched["landing_node_key"] != "nk_l" {
		t.Fatalf("patched = %v", patched)
	}
	rev = patched["revision"].(string)

	// Refresh endpoint: 202 Operation with chain_id/changed/candidates result.
	seedHealthyNode(env.store, "nk_c", "JP")
	resp, body = env.do(http.MethodPost, "/api/v1/chains/1/candidates/refresh", nil, map[string]string{"Idempotency-Key": "node-refresh-1"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("refresh candidates: %d %s", resp.StatusCode, body)
	}
	final := pollNodeChainOperation(t, env, resp.Header.Get("Location"))
	if final["kind"] != "chain.candidates_refresh" {
		t.Fatalf("refresh op kind = %v", final["kind"])
	}
	result, _ := final["result"].(map[string]any)
	if result == nil || result["chain_id"] != float64(id) {
		t.Fatalf("refresh result = %v", final["result"])
	}
	if result["changed"] != true {
		t.Fatalf("refresh changed = %v, want true", result["changed"])
	}
	refreshed, _ := result["candidates"].([]any)
	if len(refreshed) == 0 {
		t.Fatalf("refresh candidates = %v", result)
	}

	// Probe on a node chain returns candidates in the operation result.
	resp, body = env.do(http.MethodPost, "/api/v1/chains/1/probe", nil, map[string]string{"Idempotency-Key": "node-probe-1"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("probe node chain: %d %s", resp.StatusCode, body)
	}
	probeFinal := pollNodeChainOperation(t, env, resp.Header.Get("Location"))
	if probeFinal["state"] != "succeeded" {
		t.Fatalf("probe op = %v", probeFinal)
	}
	probeResult, _ := probeFinal["result"].(map[string]any)
	if probeResult == nil || probeResult["health"] == nil {
		t.Fatalf("probe result = %v", probeFinal["result"])
	}
	probeCands, _ := probeResult["candidates"].([]any)
	if len(probeCands) == 0 {
		t.Fatalf("probe result missing candidates: %v", probeResult)
	}
	_ = rev
}

func TestNodeQualityFieldsInHTTPResponse(t *testing.T) {
	env := newNodeChainEnv(t)
	tier := domain.NodeTierHigh
	score := 0.75
	updated := time.Date(2026, 1, 2, 1, 2, 3, 0, time.UTC)
	next := updated.Add(5 * time.Minute)
	env.store.seedNode(domain.Node{
		NodeBase:    domain.NodeBase{Key: "nk_q", Name: "q", Protocol: "vless", Server: "q.example", Port: 443, Revision: "nd1"},
		Health:      domain.Health{State: domain.HealthHealthy},
		QualityTier: &tier, QualityScore: &score, QualityReason: "stable high quality",
		QualityUpdatedAt: &updated, NextProbeAt: &next,
	})
	resp, body := env.do(http.MethodGet, "/api/v1/nodes/nk_q", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get node: %d %s", resp.StatusCode, body)
	}
	node := decodeMap(t, body)
	if node["quality_tier"] != float64(1) || node["quality_score"] != 0.75 ||
		node["quality_reason"] != "stable high quality" {
		t.Fatalf("node quality fields = %v", node)
	}
	if node["quality_updated_at"] == nil || node["next_probe_at"] == nil {
		t.Fatalf("node quality timestamps = %v / %v", node["quality_updated_at"], node["next_probe_at"])
	}
	// Without quality state the optional fields are omitted, not zeroed.
	env.store.seedNode(domain.Node{
		NodeBase: domain.NodeBase{Key: "nk_plain", Name: "plain", Protocol: "vless", Server: "p.example", Port: 443, Revision: "nd1"},
		Health:   domain.Health{State: domain.HealthUnknown},
	})
	resp, body = env.do(http.MethodGet, "/api/v1/nodes/nk_plain", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get plain node: %d %s", resp.StatusCode, body)
	}
	raw := decodeMap(t, body)
	for _, field := range []string{"quality_tier", "quality_score", "quality_reason", "quality_updated_at", "next_probe_at"} {
		if _, ok := raw[field]; ok {
			t.Fatalf("plain node unexpectedly has %s: %v", field, raw)
		}
	}
	rawJSON, _ := json.Marshal(raw)
	if strings.Contains(string(rawJSON), "quality_") {
		t.Fatalf("plain node JSON contains quality fields: %s", rawJSON)
	}
}

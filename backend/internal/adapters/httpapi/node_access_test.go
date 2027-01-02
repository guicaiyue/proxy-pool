package httpapi

import (
	"encoding/json"
	"net/http"
	"strconv"
	"testing"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestNodeAccessEndpointAndManagedLandingAPI covers the HTTP surface of the
// automatic node-access feature: the read-only access view, default hiding of
// managed landings, and the guards that keep managed paths system-maintained.
func TestNodeAccessEndpointAndManagedLandingAPI(t *testing.T) {
	env := newNodeAccessEnv(t)
	seedHealthyNode(env.store, "nk_l", "US")
	seedHealthyNode(env.store, "nk_a", "JP")
	now := env.clock.Now()

	transitLatency := int64(40)
	env.store.mu.Lock()
	env.store.nodeAccessLandings["nk_l"] = &fakeNodeAccessLanding{
		landing: domain.NodeAccessLanding{LandingNodeKey: "nk_l", PathsUpdatedAt: &now},
		rev:     1,
	}
	// The new model keeps one active path per landing and stores the latest
	// latency/checked_at directly on the path row (no separate health table).
	env.store.nodeAccessPaths["nk_l"] = []domain.NodeAccessPath{
		{
			LandingNodeKey: "nk_l", RelayNodeKey: "nk_a",
			Hops: []domain.NodeKey{"nk_a", "nk_l"}, Tag: "p:nk_a/nk_l",
			Active: true, LatencyMS: &transitLatency, CheckedAt: &now,
		},
	}
	env.store.mu.Unlock()

	// --- access view ------------------------------------------------------
	resp, body := env.do(http.MethodGet, "/api/v1/nodes/nk_l/access", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET node access = %d %s", resp.StatusCode, body)
	}
	view := decodeMap(t, body)
	if view["node_key"] != "nk_l" || view["state"] != "optimized" || view["reason_code"] != "primary_retained" {
		t.Fatalf("access state = %v/%v/%v", view["node_key"], view["state"], view["reason_code"])
	}
	if view["managed"] != true || view["demand"] != false {
		t.Fatalf("access managed/demand = %v/%v", view["managed"], view["demand"])
	}
	if _, has := view["chain_id"]; has {
		t.Fatalf("access view must not expose chain_id: %v", view)
	}
	if _, has := view["chain_enabled"]; has {
		t.Fatalf("access view must not expose chain_enabled: %v", view)
	}
	if _, has := view["candidates_updated_at"]; has {
		t.Fatalf("access view must not expose candidates_updated_at: %v", view)
	}
	if view["paths_updated_at"] == nil || view["paths_updated_at"] == "" {
		t.Fatalf("access view paths_updated_at missing: %v", view)
	}
	current := mustMap(t, view["current"], "current")
	rankKey := "scan" + "_" + "rank"
	for _, retired := range []string{rankKey, "health", "ewma_ms", "p95_ms", "sample_count", "success_count", "failure_count", "stale", "source"} {
		if _, has := current[retired]; has {
			t.Fatalf("current path still exposes retired field %s: %v", retired, current)
		}
	}
	if current["tag"] != "p:nk_a/nk_l" || current["direct"] != false || current["selected"] != true {
		t.Fatalf("access current = %v", current)
	}
	if current["latency_ms"] != float64(40) || current["checked_at"] == nil {
		t.Fatalf("access current sample = %v/%v, want 40/checked_at", current["latency_ms"], current["checked_at"])
	}
	if hops := nodeAccessStrings(t, current["hops"], "current.hops"); !sameStrings(hops, []string{"nk_a", "nk_l"}) {
		t.Fatalf("access current hops = %v", hops)
	}
	if prefix := nodeAccessStrings(t, current["prefix"], "current.prefix"); !sameStrings(prefix, []string{"nk_a"}) {
		t.Fatalf("access current prefix = %v", prefix)
	}
	// One path per landing means no separate direct baseline is retained: the
	// transit-only landing reports no direct candidate and no gain comparison.
	if view["direct"] != nil {
		t.Fatalf("access direct = %v, want null with one retained path", view["direct"])
	}
	if view["gain_ms"] != nil || view["gain_percent"] != nil {
		t.Fatalf("access gain = %v/%v, want null without a retained direct baseline", view["gain_ms"], view["gain_percent"])
	}
	// Discovery observability fields: a settled fresh transit path has no
	// waiting reason and reports its best fresh transit measurement.
	if view["stale"] != false || view["waiting_reason"] != nil || (view["waiting_detail"] != nil && view["waiting_detail"] != "") {
		t.Fatalf("access waiting fields = stale %v waiting_reason %v waiting_detail %v, want false/nil/empty",
			view["stale"], view["waiting_reason"], view["waiting_detail"])
	}
	for _, forbidden := range []string{"last_attempt_at", "queued_count", "untested_count"} {
		if _, has := view[forbidden]; has {
			t.Fatalf("access view must not expose %s: %v", forbidden, view)
		}
	}
	if best := mustNumber(t, view["transit_best_ms"], "transit_best_ms"); best != 40 {
		t.Fatalf("transit_best_ms = %v, want 40", best)
	}
	if measured := mustNumber(t, view["transit_measured"], "transit_measured"); measured != 1 {
		t.Fatalf("transit_measured = %v, want 1", measured)
	}
	candidates, _ := view["candidates"].([]any)
	if len(candidates) != 1 {
		t.Fatalf("access candidates = %d, want the single active path", len(candidates))
	}
	selected := 0
	for _, raw := range candidates {
		c := mustMap(t, raw, "candidate")
		for _, forbidden := range []string{"slot", "path_key", rankKey, "health", "ewma_ms", "p95_ms", "sample_count", "success_count", "failure_count", "stale", "source"} {
			if _, has := c[forbidden]; has {
				t.Fatalf("access candidate must not expose %s: %v", forbidden, c)
			}
		}
		if c["tag"] != "p:nk_a/nk_l" || c["active"] != true {
			t.Fatalf("active candidate = %v", c)
		}
		if c["latency_ms"] != float64(40) || c["checked_at"] == nil {
			t.Fatalf("candidate sample = %v/%v, want 40/checked_at", c["latency_ms"], c["checked_at"])
		}
		if c["selected"] == true {
			selected++
		}
	}
	if selected != 1 {
		t.Fatalf("selected candidates = %d, want 1", selected)
	}

	// Snapshot must expose lightweight NodeAccessLanding rows, not Chain rows.
	resp, body = env.do(http.MethodGet, "/api/v1/snapshot", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET snapshot = %d %s", resp.StatusCode, body)
	}
	snap := decodeMap(t, body)
	if _, has := snap["chains"]; has {
		t.Fatalf("snapshot must not expose chains key: %v", snap)
	}
	counts := mustMap(t, snap["counts"], "snapshot.counts")
	if _, has := counts["chains"]; has {
		t.Fatalf("snapshot counts must not expose chains: %v", counts)
	}
	if mustNumber(t, counts["node_access_landings"], "counts.node_access_landings") != 1 {
		t.Fatalf("snapshot node_access_landings count = %v, want 1", counts)
	}
	landings, _ := snap["node_access_landings"].([]any)
	if len(landings) != 1 {
		t.Fatalf("snapshot node_access_landings = %v", snap["node_access_landings"])
	}
	landingObj := mustMap(t, landings[0], "landing")
	wantLandingKeys := map[string]bool{"landing_node_key": true, "hops": true, "revision": true, "paths_updated_at": true}
	if len(landingObj) != len(wantLandingKeys) {
		t.Fatalf("landing field set = %v, want 4 fields", landingObj)
	}
	for k := range landingObj {
		if !wantLandingKeys[k] {
			t.Fatalf("unexpected landing key %q in %v", k, landingObj)
		}
	}
	if landingObj["landing_node_key"] != "nk_l" || landingObj["paths_updated_at"] == nil {
		t.Fatalf("landing row = %v", landingObj)
	}
	landingJSON, err := json.Marshal(nodeAccessLandingToGen(domain.NodeAccessLanding{
		LandingNodeKey: "nk_l", PathsUpdatedAt: &now,
	}))
	if err != nil {
		t.Fatalf("marshal landing: %v", err)
	}
	mappedLanding := decodeMap(t, landingJSON)
	for k := range mappedLanding {
		if !wantLandingKeys[k] {
			t.Fatalf("nodeAccessLandingToGen emitted %q: %v", k, mappedLanding)
		}
	}

	// Unknown node → 404; the endpoint never creates any state.
	resp, body = env.do(http.MethodGet, "/api/v1/nodes/nk_missing/access", nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET unknown node access = %d %s, want 404", resp.StatusCode, body)
	}
	env.store.mu.Lock()
	_, createdByView := env.store.nodeAccessLandings["nk_missing"]
	landingCount := len(env.store.nodeAccessLandings)
	env.store.mu.Unlock()
	if createdByView || landingCount != 1 {
		t.Fatalf("access view created a landing: missing=%v count=%d, want 1 seeded landing", createdByView, landingCount)
	}

	// --- chain management API is gone --------------------------------------
	resp, body = env.do(http.MethodGet, "/api/v1/chains", nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /api/v1/chains = %d %s, want 404 after chain API removal", resp.StatusCode, body)
	}
	resp, body = env.do(http.MethodPatch, "/api/v1/chains/1", map[string]any{"name": "renamed"}, map[string]string{"If-Match": "chn1"})
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("PATCH /api/v1/chains/1 = %d %s, want 404 after chain API removal", resp.StatusCode, body)
	}

	// --- managed chains cannot be referenced by entries or accounts -------
	// The entry and account contracts have no chain reference anymore, so a
	// managed node-access chain can never be selected explicitly: a legacy body
	// carrying mode/chain_id is accepted as a plain entry that exposes no chain.
	resp, body = env.do(http.MethodPost, "/api/v1/entries", map[string]any{
		"name": "via-managed", "port": 18099, "mode": "chain", "chain_id": 1,
	}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST entry with legacy chain body = %d %s", resp.StatusCode, body)
	}
	entry := decodeMap(t, body)
	if _, has := entry["chain_id"]; has {
		t.Fatalf("entry response still exposes chain_id: %v", entry)
	}
	if _, has := entry["mode"]; has {
		t.Fatalf("entry response still exposes mode: %v", entry)
	}
	if entry["strategy"] != "rotate" {
		t.Fatalf("entry strategy = %v, want the rotate default", entry["strategy"])
	}
	entryID := int64(mustNumber(t, entry["id"], "entry id"))
	// A chain target is gone from the account contract too: only node_key is a
	// valid target, so the legacy chain reference is rejected instead of silently
	// resolving to a managed chain.
	resp, body = env.do(http.MethodPost, "/api/v1/entries/"+itoa(entryID)+"/accounts", map[string]any{
		"username": "alice", "enabled": true, "target": map[string]any{"kind": "chain", "chain_id": 1},
	}, nil)
	requireProblem(t, resp, body, http.StatusBadRequest, "validation_failed")
	// A plain port keeps working without any mode field.
	resp, body = env.do(http.MethodPost, "/api/v1/entries", map[string]any{
		"name": "random-port", "port": 18100,
	}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST plain entry = %d %s", resp.StatusCode, body)
	}
}

// TestNodeAccessMeasureEndpoint covers POST /api/v1/nodes/{key}/access/measure:
// unknown nodes are 404, a valid call runs an idempotent operation returning
// the measure outcome plus the refreshed access view for an unranked
// direct-only landing, and an unmanaged node without a source reports why it
// cannot be measured.
func TestNodeAccessMeasureEndpoint(t *testing.T) {
	env := newNodeAccessEnv(t)
	seedHealthyNode(env.store, "nk_l", "US")
	seedHealthyNode(env.store, "nk_a", "JP")
	now := env.clock.Now()
	env.store.mu.Lock()
	env.store.nodes["nk_l"].cfg.SourceIDs = []int64{1}
	env.store.nodeAccessLandings["nk_l"] = &fakeNodeAccessLanding{
		landing: domain.NodeAccessLanding{LandingNodeKey: "nk_l", PathsUpdatedAt: &now},
		rev:     1,
	}
	directLatency := int64(280)
	env.store.nodeAccessPaths["nk_l"] = []domain.NodeAccessPath{
		{
			LandingNodeKey: "nk_l", Hops: []domain.NodeKey{"nk_l"}, Tag: "n:nk_l",
			Active: true, LatencyMS: &directLatency, CheckedAt: &now,
		},
	}
	env.store.mu.Unlock()

	resp, body := env.do(http.MethodPost, "/api/v1/nodes/nk_missing/access/measure", nil,
		map[string]string{"Idempotency-Key": "measure-missing"})
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("POST measure unknown node = %d %s, want 404", resp.StatusCode, body)
	}

	resp, body = env.do(http.MethodPost, "/api/v1/nodes/nk_l/access/measure", nil,
		map[string]string{"Idempotency-Key": "measure-nk-l"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST measure nk_l = %d %s, want 202", resp.StatusCode, body)
	}
	loc := resp.Header.Get("Location")
	if loc == "" {
		t.Fatalf("POST measure nk_l missing Location: %s", body)
	}
	op := pollNodeAccessOperation(t, env, loc)
	if op["kind"] != "node.access_measure" {
		t.Fatalf("measure operation kind = %v, want node.access_measure", op["kind"])
	}
	if op["state"] != "succeeded" {
		t.Fatalf("measure operation state = %v, want succeeded: %v", op["state"], op)
	}
	result := mustMap(t, op["result"], "measure result")
	if result["node_key"] != "nk_l" || result["created"] != false || result["managed"] != true || result["probed"] != true {
		t.Fatalf("measure result = %v, want existing landing probed for nk_l", result)
	}
	view := mustMap(t, result["view"], "measure view")
	if view["node_key"] != "nk_l" || view["managed"] != true || view["state"] != "direct" {
		t.Fatalf("measure view = %v, want managed direct nk_l", view)
	}
	candidates, _ := view["candidates"].([]any)
	if len(candidates) != 1 {
		t.Fatalf("uncompared landing candidates = %v, want only direct", candidates)
	}
	direct := mustMap(t, candidates[0], "direct candidate")
	if direct["tag"] != "n:nk_l" {
		t.Fatalf("direct candidate = %v", direct)
	}
	if _, has := view["chain_id"]; has {
		t.Fatalf("measure view must not expose chain_id: %v", view)
	}
	if view["paths_updated_at"] == nil {
		t.Fatalf("measure view missing paths_updated_at: %v", view)
	}

	// nk_a has no managed chain and no source: the operation still succeeds and
	// reports the waiting reason instead of pretending a path was measured.
	resp, body = env.do(http.MethodPost, "/api/v1/nodes/nk_a/access/measure", nil,
		map[string]string{"Idempotency-Key": "measure-nk-a"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST measure nk_a = %d %s, want 202", resp.StatusCode, body)
	}
	op = pollNodeAccessOperation(t, env, resp.Header.Get("Location"))
	if op["state"] != "succeeded" {
		t.Fatalf("measure nk_a state = %v, want succeeded: %v", op["state"], op)
	}
	result = mustMap(t, op["result"], "measure nk_a result")
	if result["managed"] != false || result["created"] != false || result["probed"] != false {
		t.Fatalf("measure nk_a result = %v, want no chain and no probe", result)
	}
	if result["waiting_reason"] != "no_source" {
		t.Fatalf("measure nk_a waiting_reason = %v, want no_source", result["waiting_reason"])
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

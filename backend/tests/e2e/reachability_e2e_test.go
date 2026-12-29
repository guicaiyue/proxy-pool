//go:build e2e

package e2e

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"fmt"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// builtinTargetCount is how many built-in reachability targets one check
// probes; assertions stay correct when a provider is added.
var builtinTargetCount = len(domain.DefaultReachabilityTargets())

// reachabilityTargetHits counts how many requests each local AI-entry endpoint
// received. Paths mirror the built-in target keys.
type reachabilityTargetHits struct {
	openai    atomic.Int64
	anthropic atomic.Int64
	gemini    atomic.Int64
	grok      atomic.Int64
	workbuddy atomic.Int64
}

func (h *reachabilityTargetHits) total() int64 {
	return h.openai.Load() + h.anthropic.Load() + h.gemini.Load() + h.grok.Load() + h.workbuddy.Load()
}

// newReachabilityTargetServer serves the expected anonymous responses so
// domain.ClassifyTargetProbe classifies every target as pass without ever
// leaving the machine.
func newReachabilityTargetServer(t *testing.T, hits *reachabilityTargetHits) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/openai":
			hits.openai.Add(1)
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":{"message":"You didn't provide an API key","type":"invalid_request_error","param":null,"code":"invalid_api_key"}}`))
		case "/anthropic":
			hits.anthropic.Add(1)
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"type":"error","error":{"type":"authentication_error","message":"x-api-key header is required"}}`))
		case "/gemini":
			hits.gemini.Add(1)
			_, _ = w.Write([]byte(`{"kind":"discovery#restDescription","discoveryVersion":"v1","id":"generativelanguage:v1beta","name":"generativelanguage","version":"v1beta","rootUrl":"http://127.0.0.1/"}`))
		case "/grok":
			hits.grok.Add(1)
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"code":"Unauthenticated","error":"no api key provided"}`))
		case "/workbuddy":
			hits.workbuddy.Add(1)
			_, _ = w.Write([]byte(`<!DOCTYPE html><html lang="en-US"><head><script type="text/javascript" data-wb-injected="head-bootstrap"></script><title>WorkBuddy</title></head><body></body></html>`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// localReachabilityTargets keeps the built-in keys (the aggregate and the
// classifier are keyed off them) but points every URL at the local server.
func localReachabilityTargets(baseURL string) []domain.ReachabilityTarget {
	targets := domain.DefaultReachabilityTargets()
	for i := range targets {
		targets[i].URL = baseURL + "/" + targets[i].Key
		targets[i].TimeoutMS = 5000
		targets[i].HeaderTimeoutMS = 3000
	}
	return targets
}

// TestReachabilityVerticalSlice exercises the on-demand AI-entry reachability
// check over the real store/probe/runtime/sing-box/httpapi adapters:
//
//   - every built-in target is a local HTTP server reached through the node's real
//     sing-box outbound (the instrumented SOCKS5 upstream counts every
//     connection: exactly one per target, no direct bypass),
//   - the check writes the result and publishes node.reachability_checked once,
//   - node health/profile/quality and the engine generation are unchanged,
//   - a second plain check reuses the persisted result without new requests,
//   - force inside the per-node start cooldown fails with a retryable conflict
//     and sends nothing,
//   - an exit change marks the stored result stale instead of hiding it, and a
//     later check clears the flag.
func TestReachabilityVerticalSlice(t *testing.T) {
	hits := &reachabilityTargetHits{}
	target := newReachabilityTargetServer(t, hits)

	up := newInstrumentedSOCKSServer(t)
	fixture := "proxies:\n" + proxyYAML("e2e-reach-node", up.addr)
	sub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/clash.yaml" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/yaml")
		_, _ = w.Write([]byte(fixture))
	}))
	defer sub.Close()

	targets := localReachabilityTargets(target.URL)
	stack := newE2EStack(t, wallClock{}, nil, func(d *app.Deps) {
		d.ReachabilityTargets = targets
	})
	e := stack.env
	if stack.app.Reachability == nil {
		t.Fatal("App.Reachability is nil, want the capability wired with the real adapters")
	}

	// Import one node from a source fixture and wait for the engine generation
	// that carries its outbound.
	src := e.doOK(http.MethodPost, "/api/v1/sources", map[string]any{
		"name":     "e2e-reach-fixture",
		"url":      sub.URL + "/clash.yaml",
		"enabled":  true,
		"schedule": map[string]any{"interval_seconds": 3600},
	}, nil, http.StatusCreated)
	srcID := int64(mustNumber(t, src["id"], "source.id"))
	resp, data := e.do(http.MethodPost, fmt.Sprintf("/api/v1/sources/%d/refresh", srcID), nil,
		map[string]string{"Idempotency-Key": "e2e-reach-refresh-1"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("source refresh = %d: %s", resp.StatusCode, data)
	}
	if op := e.waitOperation(resp.Header.Get("Location")); op["kind"] != "source.refresh" {
		t.Fatalf("source refresh operation kind = %v", op["kind"])
	}
	engineBefore := e.waitEngineReady("")
	key := reachNodeKey(t, e, "e2e-reach-node")

	snapBefore := e.doOK(http.MethodGet, "/api/v1/snapshot", nil, nil, http.StatusOK)
	nodeBefore := e.doOK(http.MethodGet, "/api/v1/nodes/"+key, nil, nil, http.StatusOK)

	// --- first check -------------------------------------------------------
	resp, data = e.do(http.MethodPost, "/api/v1/nodes/"+key+"/reachability-check", nil,
		map[string]string{"Idempotency-Key": "e2e-reach-check-1"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("reachability check = %d: %s", resp.StatusCode, data)
	}
	op := e.waitOperation(resp.Header.Get("Location"))
	if op["kind"] != "node.reachability" {
		t.Fatalf("operation kind = %v, want node.reachability", op["kind"])
	}
	result := mustMap(t, op["result"], "operation result")
	if mustString(t, result["node_key"], "result.node_key") != key {
		t.Fatalf("result node_key = %v, want %s", result["node_key"], key)
	}
	reach := mustMap(t, result["reachability"], "result.reachability")
	if reach["status"] != "pass" {
		t.Fatalf("reachability status = %v, want pass (items=%v)", reach["status"], reach["items"])
	}
	checkedAt := mustString(t, reach["checked_at"], "result.checked_at")
	if reach["stale"] != false {
		t.Fatalf("fresh check stale = %v, want false", reach["stale"])
	}
	items := mustItems(t, reach["items"])
	if len(items) != builtinTargetCount {
		t.Fatalf("items = %d, want %d", len(items), builtinTargetCount)
	}
	wantStatus := map[string]float64{"openai": 401, "anthropic": 401, "gemini": 200, "grok": 401, "workbuddy": 200}
	for _, item := range items {
		targetKey := mustString(t, item["target"], "item.target")
		if item["status"] != "pass" {
			t.Fatalf("item %s status = %v, want pass (message=%v)", targetKey, item["status"], item["message"])
		}
		if item["http_status"] != wantStatus[targetKey] {
			t.Fatalf("item %s http_status = %v, want %v", targetKey, item["http_status"], wantStatus[targetKey])
		}
		if latency, ok := item["latency_ms"].(float64); !ok || latency < 1 {
			t.Fatalf("item %s latency_ms = %v, want >= 1", targetKey, item["latency_ms"])
		}
		if item["cf_ray"] != nil {
			t.Fatalf("item %s cf_ray = %v, want null", targetKey, item["cf_ray"])
		}
	}

	// Every target was contacted exactly once, through exactly one connection
	// to the node's SOCKS5 upstream: no retry, no reuse, no direct bypass.
	if got := up.connects.Load(); got != int64(builtinTargetCount) {
		t.Fatalf("node upstream connections = %d, want %d (one per target)", got, builtinTargetCount)
	}
	if got := up.dials.Load(); got != int64(builtinTargetCount) {
		t.Fatalf("node upstream dials = %d, want %d", got, builtinTargetCount)
	}
	if got := hits.total(); got != int64(builtinTargetCount) {
		t.Fatalf("target requests = %d, want %d (openai=%d anthropic=%d gemini=%d grok=%d workbuddy=%d)",
			got, builtinTargetCount, hits.openai.Load(), hits.anthropic.Load(), hits.gemini.Load(), hits.grok.Load(), hits.workbuddy.Load())
	}
	if hits.openai.Load() != 1 || hits.anthropic.Load() != 1 || hits.gemini.Load() != 1 || hits.grok.Load() != 1 || hits.workbuddy.Load() != 1 {
		t.Fatalf("per-target requests = %d/%d/%d/%d/%d, want 1 each",
			hits.openai.Load(), hits.anthropic.Load(), hits.gemini.Load(), hits.grok.Load(), hits.workbuddy.Load())
	}

	// The result is persisted and readable.
	stored := e.doOK(http.MethodGet, "/api/v1/nodes/"+key+"/reachability", nil, nil, http.StatusOK)
	if stored["checked_at"] != checkedAt || stored["status"] != "pass" || stored["stale"] != false {
		t.Fatalf("stored result = %v", stored)
	}
	if got := mustItems(t, stored["items"]); len(got) != builtinTargetCount {
		t.Fatalf("stored items = %d, want %d", len(got), builtinTargetCount)
	}

	// Exactly one event, carrying node/status/time.
	events := eventDataList(t, e, "node.reachability_checked")
	if len(events) != 1 {
		t.Fatalf("node.reachability_checked events = %d, want 1", len(events))
	}
	if events[0]["node_key"] != key || events[0]["status"] != "pass" {
		t.Fatalf("event payload = %v", events[0])
	}
	if _, ok := events[0]["checked_at"].(string); !ok {
		t.Fatalf("event checked_at = %v", events[0]["checked_at"])
	}

	// The check is read-only: node state, catalog revision and the engine
	// generation are untouched (health/profile/quality/policy/engine hash).
	nodeAfter := e.doOK(http.MethodGet, "/api/v1/nodes/"+key, nil, nil, http.StatusOK)
	if !reflect.DeepEqual(nodeBefore, nodeAfter) {
		t.Fatalf("node state changed across the check:\nbefore=%v\nafter=%v", nodeBefore, nodeAfter)
	}
	engineAfter := e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK)
	if !reflect.DeepEqual(engineBefore, engineAfter) {
		t.Fatalf("engine status changed across the check: before=%v after=%v", engineBefore, engineAfter)
	}
	snapAfter := e.doOK(http.MethodGet, "/api/v1/snapshot", nil, nil, http.StatusOK)
	if snapBefore["revision"] != snapAfter["revision"] {
		t.Fatalf("catalog revision changed across the check: %v -> %v", snapBefore["revision"], snapAfter["revision"])
	}

	// --- cache reuse: no new request, no new write, no new event -----------
	resp, data = e.do(http.MethodPost, "/api/v1/nodes/"+key+"/reachability-check", nil,
		map[string]string{"Idempotency-Key": "e2e-reach-check-2"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("cached check = %d: %s", resp.StatusCode, data)
	}
	cached := e.waitOperation(resp.Header.Get("Location"))
	if cached["state"] != "succeeded" {
		t.Fatalf("cached check state = %v (%v)", cached["state"], cached["error"])
	}
	cachedReach := mustMap(t, mustMap(t, cached["result"], "cached result")["reachability"], "cached reachability")
	if cachedReach["checked_at"] != checkedAt {
		t.Fatalf("cached check checked_at = %v, want %s", cachedReach["checked_at"], checkedAt)
	}
	if got := up.connects.Load(); got != int64(builtinTargetCount) {
		t.Fatalf("cached check opened %d node connections, want %d", got, builtinTargetCount)
	}
	if got := hits.total(); got != int64(builtinTargetCount) {
		t.Fatalf("cached check sent %d target requests, want %d", got, builtinTargetCount)
	}
	if got := len(eventDataList(t, e, "node.reachability_checked")); got != 1 {
		t.Fatalf("cached check published %d events, want 1", got)
	}
	if got := e.doOK(http.MethodGet, "/api/v1/engine", nil, nil, http.StatusOK); !reflect.DeepEqual(got, engineAfter) {
		t.Fatalf("engine changed across the cached check: %v -> %v", engineAfter, got)
	}

	// --- cooldown: a forced check immediately after is refused, no requests -
	resp, data = e.do(http.MethodPost, "/api/v1/nodes/"+key+"/reachability-check", map[string]any{"force": true},
		map[string]string{"Idempotency-Key": "e2e-reach-check-3"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("forced check = %d: %s", resp.StatusCode, data)
	}
	refused := e.waitOperationFinal(resp.Header.Get("Location"))
	if refused["state"] != "failed" {
		t.Fatalf("forced check inside the cooldown state = %v, want failed", refused["state"])
	}
	if errMap, ok := refused["error"].(map[string]any); !ok || errMap["code"] != "conflict" {
		t.Fatalf("cooldown error = %v, want conflict", refused["error"])
	}
	if got := hits.total(); got != int64(builtinTargetCount) {
		t.Fatalf("refused check sent %d target requests, want %d", got, builtinTargetCount)
	}
	if got := up.connects.Load(); got != int64(builtinTargetCount) {
		t.Fatalf("refused check opened %d node connections, want %d", got, builtinTargetCount)
	}

	// --- exit change marks the stored result stale -------------------------
	// The imported node has no configured country, so setting one changes the
	// routed exit country and invalidates the measured result.
	e.patchNode(key, map[string]any{"country": "JP"})
	stale := e.doOK(http.MethodGet, "/api/v1/nodes/"+key+"/reachability", nil, nil, http.StatusOK)
	if stale["stale"] != true || stale["stale_reason"] != "exit_changed" {
		t.Fatalf("stale markers = %v/%v, want true/exit_changed", stale["stale"], stale["stale_reason"])
	}
	if stale["checked_at"] != checkedAt {
		t.Fatalf("stale result checked_at = %v, want %s", stale["checked_at"], checkedAt)
	}
	if got := mustItems(t, stale["items"]); len(got) != builtinTargetCount {
		t.Fatalf("stale result items = %d, want %d", len(got), builtinTargetCount)
	}

	// --- a later check clears the stale flag -------------------------------
	// The per-node start cooldown is 10s; wait it out and probe again.
	time.Sleep(11 * time.Second)
	e.waitEngineReady("")
	resp, data = e.do(http.MethodPost, "/api/v1/nodes/"+key+"/reachability-check", map[string]any{"force": true},
		map[string]string{"Idempotency-Key": "e2e-reach-check-4"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("re-check after stale = %d: %s", resp.StatusCode, data)
	}
	rechecked := e.waitOperation(resp.Header.Get("Location"))
	recheckedReach := mustMap(t, mustMap(t, rechecked["result"], "re-check result")["reachability"], "re-check reachability")
	if recheckedReach["status"] != "pass" || recheckedReach["stale"] != false {
		t.Fatalf("re-checked result = %v", recheckedReach)
	}
	if recheckedReach["checked_at"] == checkedAt {
		t.Fatalf("re-check did not advance checked_at: %v", recheckedReach["checked_at"])
	}
	clear := e.doOK(http.MethodGet, "/api/v1/nodes/"+key+"/reachability", nil, nil, http.StatusOK)
	if clear["stale"] != false || clear["stale_reason"] != nil {
		t.Fatalf("stale markers after re-check = %v/%v, want false/null", clear["stale"], clear["stale_reason"])
	}
	if got := hits.total(); got != int64(2*builtinTargetCount) {
		t.Fatalf("target requests after re-check = %d, want %d", got, 2*builtinTargetCount)
	}
	if got := up.connects.Load(); got != int64(2*builtinTargetCount) {
		t.Fatalf("node connections after re-check = %d, want %d", got, 2*builtinTargetCount)
	}
	if got := len(eventDataList(t, e, "node.reachability_checked")); got != 2 {
		t.Fatalf("reachability events = %d, want 2", got)
	}
}

// reachNodeKey resolves an imported node's key by its source name.
func reachNodeKey(t *testing.T, e *env, name string) string {
	t.Helper()
	snap := e.doOK(http.MethodGet, "/api/v1/snapshot", nil, nil, http.StatusOK)
	rawNodes, _ := snap["nodes"].([]any)
	for _, raw := range rawNodes {
		node := mustMap(t, raw, "snapshot node")
		if mustString(t, node["name"], "node.name") == name {
			return mustString(t, node["key"], "node.key")
		}
	}
	t.Fatalf("node %q not found in snapshot", name)
	return ""
}

func mustItems(t *testing.T, raw any) []map[string]any {
	t.Helper()
	rawItems, _ := raw.([]any)
	out := make([]map[string]any, 0, len(rawItems))
	for _, item := range rawItems {
		out = append(out, mustMap(t, item, "reachability item"))
	}
	return out
}

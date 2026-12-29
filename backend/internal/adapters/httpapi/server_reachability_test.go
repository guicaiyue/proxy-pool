package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// reachabilityHTTPStore adds the optional reachability persistence capability
// to the shared HTTP fake store.
type reachabilityHTTPStore struct {
	*fakeStore
	mu    sync.Mutex
	reach map[domain.NodeKey]domain.NodeReachability
}

func newReachabilityHTTPStore() *reachabilityHTTPStore {
	return &reachabilityHTTPStore{fakeStore: newFakeStore(), reach: map[domain.NodeKey]domain.NodeReachability{}}
}

func (s *reachabilityHTTPStore) GetNodeReachability(_ context.Context, key domain.NodeKey) (domain.NodeReachability, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.reach[key]
	if !ok {
		return domain.NodeReachability{}, false, nil
	}
	return rec, true, nil
}

func (s *reachabilityHTTPStore) PutNodeReachability(_ context.Context, rec domain.NodeReachability) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reach[rec.NodeKey] = rec
	return nil
}

// reachabilityHTTPProber is a fake Prober with the per-target reachability
// capability. It never dials anything and reports every target as pass.
type reachabilityHTTPProber struct {
	mu    sync.Mutex
	calls int
}

func (p *reachabilityHTTPProber) Probe(_ context.Context, _ app.ProbeTarget, _ app.ProbeOptions) (app.ProbeOutcome, error) {
	return app.ProbeOutcome{}, errors.New("reachability HTTP test prober: Probe is not used")
}

func (p *reachabilityHTTPProber) ProbeReachabilityTarget(_ context.Context, _ domain.NodeKey, target domain.ReachabilityTarget) (domain.ReachabilityItem, error) {
	p.mu.Lock()
	p.calls++
	p.mu.Unlock()
	if target.Key == "grok" {
		// No response metadata: the API must serialize http_status, latency_ms
		// and cf_ray as null.
		return domain.ReachabilityItem{
			Target:  target.Key,
			Name:    target.Name,
			Status:  domain.ReachabilityPass,
			Message: "符合预期",
		}, nil
	}
	code := 401
	latency := int64(120)
	return domain.ReachabilityItem{
		Target:     target.Key,
		Name:       target.Name,
		Status:     domain.ReachabilityPass,
		HTTPStatus: &code,
		LatencyMS:  &latency,
		Message:    "符合预期",
		CFRay:      "ray-" + target.Key,
	}, nil
}

func (p *reachabilityHTTPProber) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

// reachabilityHTTPEngine is a ready fake engine that lists the node outbounds
// the reachability check needs.
type reachabilityHTTPEngine struct {
	mu        sync.Mutex
	outbounds map[domain.NodeKey]bool
}

func newReachabilityHTTPEngine(keys ...domain.NodeKey) *reachabilityHTTPEngine {
	e := &reachabilityHTTPEngine{outbounds: map[domain.NodeKey]bool{}}
	for _, k := range keys {
		e.outbounds[k] = true
	}
	return e
}

func (e *reachabilityHTTPEngine) BuildSpec(app.EngineInput) (domain.EngineSpec, error) {
	return domain.EngineSpec{}, nil
}

func (e *reachabilityHTTPEngine) Apply(context.Context, domain.EngineSpec) (app.EngineStatus, error) {
	return e.Status(), nil
}

func (e *reachabilityHTTPEngine) SetPolicy(domain.PolicySnapshot) {}
func (e *reachabilityHTTPEngine) SetHealth(domain.HealthIndex)    {}
func (e *reachabilityHTTPEngine) Close() error                    { return nil }

func (e *reachabilityHTTPEngine) Status() app.EngineStatus {
	return app.EngineStatus{State: app.EngineStateReady}
}

func (e *reachabilityHTTPEngine) NodeOutbounds() (map[domain.NodeKey]bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make(map[domain.NodeKey]bool, len(e.outbounds))
	for k, v := range e.outbounds {
		out[k] = v
	}
	return out, nil
}

func newReachabilityHTTPEnv(t *testing.T) (*testEnv, *reachabilityHTTPStore, *reachabilityHTTPProber) {
	t.Helper()
	clock := &testClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	st := newReachabilityHTTPStore()
	seedReachabilityHTTPNode(st.fakeStore, "nk_a")
	seedReachabilityHTTPNode(st.fakeStore, "nk_b")
	hub := app.NewHub(clock, st)
	prober := &reachabilityHTTPProber{}
	engine := newReachabilityHTTPEngine("nk_a", "nk_b")
	a, err := app.New(app.Deps{Clock: clock, Store: st, Bus: hub, Prober: prober, Engine: engine})
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	if a.Reachability == nil {
		t.Fatal("App.Reachability is nil, want the capability wired")
	}
	token := "test-admin-token"
	srv, err := New(Deps{
		App: a, Clock: clock, AdminToken: token,
		Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		DisableRequestLog: true,
	})
	if err != nil {
		t.Fatalf("httpapi.New: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	env := &testEnv{t: t, store: st.fakeStore, app: a, bus: hub, clock: clock, srv: srv, http: ts, url: ts.URL, token: token}
	t.Cleanup(func() {
		ts.Close()
		_ = a.Close(context.Background())
	})
	return env, st, prober
}

func seedReachabilityHTTPNode(store *fakeStore, key string) {
	store.seedNode(domain.Node{
		NodeBase: domain.NodeBase{
			Key: domain.NodeKey(key), Name: key, Protocol: "vless", Server: key + ".example", Port: 443,
			Country: "JP", Revision: "nd1",
		},
		Profile: &domain.NodeProfile{ExitIP: "198.51.100.10", Country: "JP"},
	})
}

func pollReachabilityOperation(t *testing.T, env *testEnv, loc string) map[string]any {
	t.Helper()
	if !strings.HasPrefix(loc, "/api/v1/operations/") {
		t.Fatalf("unexpected Location %q", loc)
	}
	opID := strings.TrimPrefix(loc, "/api/v1/operations/")
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		resp, body := env.do(http.MethodGet, "/api/v1/operations/"+opID, nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("get operation: %d %s", resp.StatusCode, body)
		}
		final := decodeMap(t, body)
		switch final["state"] {
		case "succeeded", "failed", "canceled":
			return final
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("operation did not finish")
	return nil
}

// advanceTestClock moves the shared HTTP test clock so the service sees the
// per-node start cooldown expire.
func advanceTestClock(clock *testClock, d time.Duration) {
	clock.mu.Lock()
	clock.now = clock.now.Add(d)
	clock.mu.Unlock()
}

func (e *testEnv) doOKForReachability(t *testing.T, method, path string) map[string]any {
	t.Helper()
	resp, body := e.do(method, path, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("%s %s = %d, want 200: %s", method, path, resp.StatusCode, body)
	}
	return decodeMap(t, body)
}

func TestNodeReachabilityGet404BeforeFirstCheck(t *testing.T) {
	env, _, prober := newReachabilityHTTPEnv(t)
	seedReachabilityHTTPNode(env.store, "nk_a")

	resp, body := env.do(http.MethodGet, "/api/v1/nodes/nk_a/reachability", nil, nil)
	p := requireProblem(t, resp, body, http.StatusNotFound, "not_found")
	if p.Detail == "" {
		t.Fatal("404 detail is empty")
	}
	if prober.callCount() != 0 {
		t.Fatalf("GET probed %d targets, want 0", prober.callCount())
	}

	// A missing node is also 404, and never starts a probe.
	resp, body = env.do(http.MethodGet, "/api/v1/nodes/nk_missing/reachability", nil, nil)
	requireProblem(t, resp, body, http.StatusNotFound, "not_found")
}

func TestNodeReachabilityCheckOperationThenGet(t *testing.T) {
	env, _, prober := newReachabilityHTTPEnv(t)
	seedReachabilityHTTPNode(env.store, "nk_a")

	resp, body := env.do(http.MethodPost, "/api/v1/nodes/nk_a/reachability-check", nil, nil)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("check status = %d, body=%s", resp.StatusCode, body)
	}
	loc := resp.Header.Get("Location")
	final := pollReachabilityOperation(t, env, loc)
	if final["kind"] != "node.reachability" {
		t.Fatalf("operation kind = %v", final["kind"])
	}
	if final["state"] != "succeeded" {
		t.Fatalf("operation state = %v (%v)", final["state"], final["error"])
	}
	result, ok := final["result"].(map[string]any)
	if !ok {
		t.Fatalf("operation result = %T", final["result"])
	}
	if result["node_key"] != "nk_a" {
		t.Fatalf("operation result node_key = %v", result["node_key"])
	}
	opReach, ok := result["reachability"].(map[string]any)
	if !ok {
		t.Fatalf("operation result reachability = %T", result["reachability"])
	}
	if opReach["status"] != "pass" || opReach["node_key"] != "nk_a" {
		t.Fatalf("operation reachability = %v", opReach)
	}
	if _, hasCheckedAt := opReach["checked_at"].(string); !hasCheckedAt {
		t.Fatalf("operation reachability checked_at = %v", opReach["checked_at"])
	}

	// GET returns the stored result with all built-in targets and nullable fields.
	resp, body = env.do(http.MethodGet, "/api/v1/nodes/nk_a/reachability", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get status = %d, body=%s", resp.StatusCode, body)
	}
	got := decodeMap(t, body)
	if got["node_key"] != "nk_a" || got["status"] != "pass" {
		t.Fatalf("reachability = %v", got)
	}
	if stale, present := got["stale"]; !present || stale != false {
		t.Fatalf("stale = %v (present=%v), want false", stale, present)
	}
	if reason, present := got["stale_reason"]; !present || reason != nil {
		t.Fatalf("stale_reason = %v (present=%v), want null", reason, present)
	}
	if _, ok := got["checked_at"].(string); !ok {
		t.Fatalf("checked_at = %v", got["checked_at"])
	}
	items, ok := got["items"].([]any)
	if want := len(domain.DefaultReachabilityTargets()); !ok || len(items) != want {
		t.Fatalf("items = %v, want %d entries", got["items"], want)
	}
	byTarget := map[string]map[string]any{}
	for _, raw := range items {
		item, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("item = %T", raw)
		}
		byTarget[item["target"].(string)] = item
	}
	openai := byTarget["openai"]
	if openai["status"] != "pass" || openai["http_status"] != float64(401) || openai["latency_ms"] != float64(120) {
		t.Fatalf("openai item = %v", openai)
	}
	if openai["cf_ray"] != "ray-openai" || openai["message"] == "" {
		t.Fatalf("openai item message/cf_ray = %v", openai)
	}
	grok := byTarget["grok"]
	for _, field := range []string{"http_status", "latency_ms", "cf_ray"} {
		if v, present := grok[field]; present && v != nil {
			t.Fatalf("grok %s = %v, want null", field, v)
		}
	}
	if want := len(domain.DefaultReachabilityTargets()); prober.callCount() != want {
		t.Fatalf("target probes = %d, want %d", prober.callCount(), want)
	}
}

func TestNodeReachabilityCheckBodyAndIdempotency(t *testing.T) {
	env, _, _ := newReachabilityHTTPEnv(t)
	seedReachabilityHTTPNode(env.store, "nk_a")
	seedReachabilityHTTPNode(env.store, "nk_b")
	headers := map[string]string{"Idempotency-Key": "reach-key-1"}

	resp, body := env.do(http.MethodPost, "/api/v1/nodes/nk_a/reachability-check", map[string]any{"force": true}, headers)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("forced check: %d %s", resp.StatusCode, body)
	}
	op := decodeMap(t, body)
	opID, _ := op["id"].(string)
	if opID == "" {
		t.Fatalf("operation id = %v", op["id"])
	}

	// The same key, node and force value replays the same operation.
	resp, body = env.do(http.MethodPost, "/api/v1/nodes/nk_a/reachability-check", map[string]any{"force": true}, headers)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("idempotent replay: %d %s", resp.StatusCode, body)
	}
	again := decodeMap(t, body)
	if again["id"] != opID {
		t.Fatalf("idempotent replay id = %v, want %s", again["id"], opID)
	}
	if loc := resp.Header.Get("Location"); loc != "/api/v1/operations/"+opID {
		t.Fatalf("idempotent Location = %q", loc)
	}

	// The same key aimed at another node must not replay the first operation.
	resp, body = env.do(http.MethodPost, "/api/v1/nodes/nk_b/reachability-check", map[string]any{"force": true}, headers)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("other node check: %d %s", resp.StatusCode, body)
	}
	other := decodeMap(t, body)
	if other["id"] == opID {
		t.Fatalf("same key for another node replayed operation %s", opID)
	}

	// The same key with a different force value is a different request.
	resp, body = env.do(http.MethodPost, "/api/v1/nodes/nk_a/reachability-check", map[string]any{"force": false}, headers)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("force=false check: %d %s", resp.StatusCode, body)
	}
	plain := decodeMap(t, body)
	if plain["id"] == opID {
		t.Fatalf("same key with force=false replayed the forced operation %s", opID)
	}

	// An invalid body is rejected synchronously.
	resp, body = env.do(http.MethodPost, "/api/v1/nodes/nk_a/reachability-check", map[string]any{"force": "yes"}, nil)
	requireProblem(t, resp, body, http.StatusBadRequest, "validation_failed")
	resp, body = env.do(http.MethodPost, "/api/v1/nodes/nk_a/reachability-check", "not-json", nil)
	requireProblem(t, resp, body, http.StatusBadRequest, "validation_failed")

	// A check on a missing node is rejected with 404 before any operation.
	resp, body = env.do(http.MethodPost, "/api/v1/nodes/nk_missing/reachability-check", nil, nil)
	requireProblem(t, resp, body, http.StatusNotFound, "not_found")
}

func TestNodeReachabilityCheckReusesFreshResult(t *testing.T) {
	env, _, prober := newReachabilityHTTPEnv(t)
	seedReachabilityHTTPNode(env.store, "nk_a")

	resp, body := env.do(http.MethodPost, "/api/v1/nodes/nk_a/reachability-check", nil, nil)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("first check: %d %s", resp.StatusCode, body)
	}
	first := pollReachabilityOperation(t, env, resp.Header.Get("Location"))
	if first["state"] != "succeeded" {
		t.Fatalf("first check state = %v", first["state"])
	}

	// A second plain check inside the TTL completes from the cache and does not
	// probe again (the clock does not move in this env).
	resp, body = env.do(http.MethodPost, "/api/v1/nodes/nk_a/reachability-check", nil, nil)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("second check: %d %s", resp.StatusCode, body)
	}
	second := pollReachabilityOperation(t, env, resp.Header.Get("Location"))
	if second["state"] != "succeeded" {
		t.Fatalf("second check state = %v (%v)", second["state"], second["error"])
	}
	firstResult := first["result"].(map[string]any)["reachability"].(map[string]any)
	secondResult := second["result"].(map[string]any)["reachability"].(map[string]any)
	if firstResult["checked_at"] != secondResult["checked_at"] {
		t.Fatalf("cached check returned a new checked_at: %v -> %v", firstResult["checked_at"], secondResult["checked_at"])
	}
	if prober.callCount() != len(domain.DefaultReachabilityTargets()) {
		t.Fatalf("target probes = %d, want %d (the second check reused the result)", prober.callCount(), len(domain.DefaultReachabilityTargets()))
	}
}

func TestNodeReachabilityExitChangeMarksStale(t *testing.T) {
	env, _, _ := newReachabilityHTTPEnv(t)

	resp, body := env.do(http.MethodPost, "/api/v1/nodes/nk_a/reachability-check", nil, nil)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("check: %d %s", resp.StatusCode, body)
	}
	op := pollReachabilityOperation(t, env, resp.Header.Get("Location"))
	if op["state"] != "succeeded" {
		t.Fatalf("check state = %v", op["state"])
	}
	first := env.doOKForReachability(t, http.MethodGet, "/api/v1/nodes/nk_a/reachability")
	firstCheckedAt, _ := first["checked_at"].(string)

	// The measured exit IP moves: the stored result is still returned, marked
	// stale with the reason, so the panel can show it plus a re-check hint.
	env.store.mu.Lock()
	node := env.store.nodes["nk_a"]
	profile := domain.NodeProfile{ExitIP: "203.0.113.9", Country: "JP"}
	node.node.Profile = &profile
	env.store.mu.Unlock()

	stale := env.doOKForReachability(t, http.MethodGet, "/api/v1/nodes/nk_a/reachability")
	if stale["stale"] != true || stale["stale_reason"] != "exit_changed" {
		t.Fatalf("stale markers = %v/%v, want true/exit_changed", stale["stale"], stale["stale_reason"])
	}
	if stale["checked_at"] != firstCheckedAt || stale["status"] != "pass" {
		t.Fatalf("stale result lost its measured content: %v", stale)
	}
	if items, _ := stale["items"].([]any); len(items) != len(domain.DefaultReachabilityTargets()) {
		t.Fatalf("stale items = %v", stale["items"])
	}

	// A forced re-check after the cooldown replaces the stale record with a
	// current one.
	advanceTestClock(env.clock, 11*time.Second)
	resp, body = env.do(http.MethodPost, "/api/v1/nodes/nk_a/reachability-check", map[string]any{"force": true}, nil)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("forced re-check: %d %s", resp.StatusCode, body)
	}
	op = pollReachabilityOperation(t, env, resp.Header.Get("Location"))
	if op["state"] != "succeeded" {
		t.Fatalf("forced re-check state = %v (%v)", op["state"], op["error"])
	}
	current := env.doOKForReachability(t, http.MethodGet, "/api/v1/nodes/nk_a/reachability")
	if current["stale"] != false {
		t.Fatalf("re-checked result stale = %v, want false", current["stale"])
	}
	if reason, present := current["stale_reason"]; !present || reason != nil {
		t.Fatalf("re-checked stale_reason = %v (present=%v), want null", reason, present)
	}
	if current["checked_at"] == firstCheckedAt {
		t.Fatalf("re-check did not advance checked_at: %v", current["checked_at"])
	}
}

func TestNodeReachabilityUnavailableWithoutCapability(t *testing.T) {
	env := newTestEnv(t)
	env.store.seedNode(domain.Node{NodeBase: domain.NodeBase{
		Key: "nk_a", Name: "a", Protocol: "vless", Server: "a.example", Port: 443, Country: "JP", Revision: "nd1",
	}})

	resp, body := env.do(http.MethodGet, "/api/v1/nodes/nk_a/reachability", nil, nil)
	requireProblem(t, resp, body, http.StatusServiceUnavailable, "target_unavailable")

	resp, body = env.do(http.MethodPost, "/api/v1/nodes/nk_a/reachability-check", nil, nil)
	requireProblem(t, resp, body, http.StatusServiceUnavailable, "target_unavailable")
}

func TestReachabilityConvertNullAndPointerFields(t *testing.T) {
	code := 403
	latency := int64(250)
	rec := domain.NodeReachability{
		NodeKey: "nk_a",
		Status:  domain.ReachabilityWarn,
		Items: []domain.ReachabilityItem{
			{Target: "openai", Name: "OpenAI", Status: domain.ReachabilityFail, HTTPStatus: &code, LatencyMS: &latency, Message: "拒绝", CFRay: "ray-1"},
			{Target: "grok", Name: "Grok", Status: domain.ReachabilityUnknown, Message: "无响应"},
		},
	}
	out := reachabilityToGen(rec)
	if out.NodeKey != "nk_a" || out.Status != "warn" || len(out.Items) != 2 {
		t.Fatalf("converted = %+v", out)
	}
	if out.Items[0].HttpStatus == nil || *out.Items[0].HttpStatus != 403 {
		t.Fatalf("http_status = %v", out.Items[0].HttpStatus)
	}
	if out.Items[0].LatencyMs == nil || *out.Items[0].LatencyMs != 250 {
		t.Fatalf("latency_ms = %v", out.Items[0].LatencyMs)
	}
	if out.Items[0].CfRay == nil || *out.Items[0].CfRay != "ray-1" {
		t.Fatalf("cf_ray = %v", out.Items[0].CfRay)
	}
	if out.Items[1].HttpStatus != nil || out.Items[1].LatencyMs != nil || out.Items[1].CfRay != nil {
		t.Fatalf("nullable fields not nil: %+v", out.Items[1])
	}
	// The JSON encoding keeps explicit nulls for the nullable fields.
	raw, err := json.Marshal(out.Items[1])
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	for _, want := range []string{`"http_status":null`, `"latency_ms":null`, `"cf_ray":null`} {
		if !strings.Contains(string(raw), want) {
			t.Fatalf("item JSON %s does not contain %s", raw, want)
		}
	}
}

// TestReachabilityCheckDisabledNodeRefusedBeforeOperation: a disabled node is
// refused locally before an operation starts, even though the ready engine
// still lists its outbound (pending rebuild window). No target request runs
// and a previously stored result remains readable.
func TestReachabilityCheckDisabledNodeRefusedBeforeOperation(t *testing.T) {
	env, _, prober := newReachabilityHTTPEnv(t)
	// First measure while enabled so a stored result exists.
	resp, body := env.do(http.MethodPost, "/api/v1/nodes/nk_a/reachability-check", nil, nil)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("enabled check = %d %s", resp.StatusCode, body)
	}
	op := pollReachabilityOperation(t, env, resp.Header.Get("Location"))
	if op["state"] != "succeeded" {
		t.Fatalf("enabled check state = %v", op["state"])
	}
	callsBefore := prober.callCount()

	// Disable in the catalog while the old engine still carries the outbound.
	env.store.mu.Lock()
	rec := env.store.nodes["nk_a"]
	rec.node.Disabled = true
	rec.cfg.Disabled = true
	env.store.mu.Unlock()

	resp, body = env.do(http.MethodPost, "/api/v1/nodes/nk_a/reachability-check", map[string]any{"force": true}, nil)
	requireProblem(t, resp, body, http.StatusServiceUnavailable, "target_unavailable")
	if prober.callCount() != callsBefore {
		t.Fatalf("disabled check started %d target call(s), want 0", prober.callCount()-callsBefore)
	}
	// The previously persisted result is still readable.
	resp, body = env.do(http.MethodGet, "/api/v1/nodes/nk_a/reachability", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET stored reachability after disable = %d %s", resp.StatusCode, body)
	}
}

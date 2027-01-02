package httpapi

import (
	"context"
	"errors"
	"fmt"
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

// TestEntryCandidatesEndpoint pins the "which nodes does this port use right
// now" read model: only measured nodes inside the latency gate, with their
// latency, and an explicit flag that the engine was not consulted in this test
// environment (no runtime wired).
func TestEntryCandidatesEndpoint(t *testing.T) {
	env := newTestEnv(t)
	now := env.clock.Now()
	fast, slow := int64(120), int64(900)
	env.store.seedNode(domain.Node{
		NodeBase: domain.NodeBase{Key: "nk_fast", Name: "Fast 01", Protocol: "vless", Country: "JP"},
		Health:   domain.Health{LatencyMS: &fast, CheckedAt: &now},
	})
	env.store.seedNode(domain.Node{
		NodeBase: domain.NodeBase{Key: "nk_slow", Name: "Slow 01", Protocol: "ss", Country: "HK"},
		Health:   domain.Health{LatencyMS: &slow, CheckedAt: &now},
	})

	resp, body := env.do(http.MethodPost, "/api/v1/entries", map[string]any{
		"name":   "fast",
		"port":   21000,
		"filter": map[string]any{"max_latency_ms": 500},
	}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create entry status = %d, body=%s", resp.StatusCode, body)
	}
	entryID := int64(decodeMap(t, body)["id"].(float64))

	resp, body = env.do(http.MethodGet, pathEntryCandidates(entryID), nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("candidates status = %d, body=%s", resp.StatusCode, body)
	}
	got := decodeMap(t, body)
	items, _ := got["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("items = %v, want only the fast node", items)
	}
	row, _ := items[0].(map[string]any)
	if row["node_key"] != "nk_fast" || row["name"] != "Fast 01" || row["country"] != "JP" {
		t.Fatalf("candidate row = %v", row)
	}
	if latency, _ := row["latency_ms"].(float64); int64(latency) != 120 {
		t.Fatalf("latency_ms = %v, want 120", row["latency_ms"])
	}
	if row["health_state"] != "healthy" {
		t.Fatalf("health_state = %v", row["health_state"])
	}
	// The candidate view carries no entry mode anymore: the port no longer has
	// one, and its strategy is not part of the read model.
	if _, has := got["mode"]; has {
		t.Fatalf("candidates view still exposes mode: %v", got["mode"])
	}
	if checked, _ := got["engine_checked"].(bool); checked {
		t.Fatal("engine_checked = true although the test app has no runtime")
	}
	if missing, _ := got["missing_outbound"].([]any); len(missing) != 0 {
		t.Fatalf("missing_outbound = %v, want empty", missing)
	}

	resp, body = env.do(http.MethodGet, pathEntryCandidates(9999), nil, nil)
	requireProblem(t, resp, body, http.StatusNotFound, "not_found")
}

func pathEntryCandidates(id int64) string {
	return fmt.Sprintf("/api/v1/entries/%d/candidates", id)
}

// qualityReadFailStore wraps the HTTP fake store so the node-quality table read
// can be made to fail, the way a locked database would, while every other read
// keeps working.
type qualityReadFailStore struct {
	*fakeStore
	mu   sync.Mutex
	fail bool
}

func (s *qualityReadFailStore) setFail(fail bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fail = fail
}

func (s *qualityReadFailStore) ListNodeQualityStates(ctx context.Context) ([]domain.NodeQualityState, error) {
	s.mu.Lock()
	fail := s.fail
	s.mu.Unlock()
	if fail {
		return nil, errors.New("database is locked")
	}
	return s.fakeStore.ListNodeQualityStates(ctx)
}

// viewRuntime is a runtime that publishes a fixed routing view and counts the
// engine generations it applies, so a test can check that reading the role of
// the runtime never rebuilds anything.
type viewRuntime struct {
	mu        sync.Mutex
	view      app.RoutingView
	applies   int
	policySet int
	status    app.EngineStatus
}

func (r *viewRuntime) BuildSpec(app.EngineInput) (domain.EngineSpec, error) {
	return domain.EngineSpec{BuilderVersion: "test-builder", SingBoxVersion: "test-singbox"}, nil
}

func (r *viewRuntime) Apply(_ context.Context, spec domain.EngineSpec) (app.EngineStatus, error) {
	hash, err := domain.EngineHash(spec)
	if err != nil {
		return app.EngineStatus{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.applies++
	r.status = app.EngineStatus{Hash: hash, State: app.EngineStateReady, Generation: int64(r.applies)}
	return r.status, nil
}

func (r *viewRuntime) SetPolicy(domain.PolicySnapshot) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.policySet++
}

func (r *viewRuntime) SetHealth(domain.HealthIndex) {}

func (r *viewRuntime) Status() app.EngineStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.status
}

func (r *viewRuntime) Close() error { return nil }

func (r *viewRuntime) RoutingView() app.RoutingView { return r.view }

func (r *viewRuntime) applyCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.applies
}

// candidatesEnv builds an HTTP env around a caller-supplied store and runtime so
// the candidate endpoint can be exercised against a broken quality table and a
// runtime that publishes its own view.
func candidatesEnv(t *testing.T, st app.Store, engine app.EngineRuntime) (*testEnv, *qualityReadFailStore) {
	t.Helper()
	clock := &testClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	hub := app.NewHub(clock, st)
	a, err := app.New(app.Deps{Clock: clock, Store: st, Bus: hub, Engine: engine})
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	const token = "test-admin-token"
	srv, err := New(Deps{
		App:          a,
		Clock:        clock,
		AdminToken:   token,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		Version:      "test-v",
		Commit:       "abc123",
		GoVersion:    "go1.x",
		PingInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("httpapi.New: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	env := &testEnv{t: t, app: a, bus: hub, clock: clock, srv: srv, http: ts, url: ts.URL, token: token}
	t.Cleanup(func() {
		ts.Close()
		_ = a.Close(context.Background())
	})
	var wrapper *qualityReadFailStore
	if w, ok := st.(*qualityReadFailStore); ok {
		wrapper = w
	}
	return env, wrapper
}

// seedFastNode registers one healthy, measured node under the key the candidate
// tests use.
func seedFastNode(store *fakeStore) {
	fast := int64(120)
	at := httpapiTestNow
	store.seedNode(domain.Node{
		NodeBase: domain.NodeBase{Key: "nk_fast", Name: "Fast 01", Protocol: "vless", Country: "JP"},
		Health:   domain.Health{LatencyMS: &fast, CheckedAt: &at},
	})
}

// createCandidateEntry creates one random entry and returns its id.
func createCandidateEntry(t *testing.T, env *testEnv, filter map[string]any) int64 {
	t.Helper()
	body := map[string]any{
		"name": "port", "port": 21000,
	}
	if filter != nil {
		body["filter"] = filter
	}
	resp, raw := env.do(http.MethodPost, "/api/v1/entries", body, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create entry status = %d, body=%s", resp.StatusCode, raw)
	}
	return int64(decodeMap(t, raw)["id"].(float64))
}

// TestEntryCandidatesQualityGateUnavailable pins the contract row "update failed,
// no snapshot": an entry that requires a quality tier must fail with the
// documented 503 instead of reporting zero candidates or silently widening the
// gate. The wire code is quality_unavailable.
func TestEntryCandidatesQualityGateUnavailable(t *testing.T) {
	store := &qualityReadFailStore{fakeStore: newFakeStore()}
	seedFastNode(store.fakeStore)
	store.setFail(true)
	env, _ := candidatesEnv(t, store, nil)
	entryID := createCandidateEntry(t, env, map[string]any{
		"max_latency_ms": 500, "quality_tiers": []any{1},
	})

	resp, body := env.do(http.MethodGet, pathEntryCandidates(entryID), nil, nil)
	requireProblem(t, resp, body, http.StatusServiceUnavailable, "quality_unavailable")
	if !strings.Contains(string(body), "quality data is unavailable") {
		t.Fatalf("problem detail = %s, want the quality explanation", body)
	}
}

// TestEntryCandidatesDegradeWithoutQualityData pins the other half of that row:
// an entry with no quality condition still answers 200, leaves the tier column
// empty and reports the data as unavailable instead of hiding the problem.
func TestEntryCandidatesDegradeWithoutQualityData(t *testing.T) {
	store := &qualityReadFailStore{fakeStore: newFakeStore()}
	seedFastNode(store.fakeStore)
	store.setFail(true)
	env, _ := candidatesEnv(t, store, nil)
	entryID := createCandidateEntry(t, env, map[string]any{"max_latency_ms": 500})

	resp, body := env.do(http.MethodGet, pathEntryCandidates(entryID), nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("candidates status = %d, body=%s", resp.StatusCode, body)
	}
	got := decodeMap(t, body)
	if got["view_source"] != "store" {
		t.Fatalf("view_source = %v, want store", got["view_source"])
	}
	if got["quality_state"] != "unavailable" {
		t.Fatalf("quality_state = %v, want unavailable", got["quality_state"])
	}
	if got["quality_source"] != "none" {
		t.Fatalf("quality_source = %v, want none", got["quality_source"])
	}
	if got["quality_updated_at"] != nil {
		t.Fatalf("quality_updated_at = %v, want null without any successful read", got["quality_updated_at"])
	}
	items, _ := got["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("items = %v, want the healthy measured node", items)
	}
	if row, _ := items[0].(map[string]any); row["quality_tier"] != nil {
		t.Fatalf("quality_tier = %v, want absent while the table is unreadable", row["quality_tier"])
	}
}

// TestEntryCandidatesStaleQualityFromRuntime pins the "update failed, snapshot
// exists" row: the runtime keeps routing on its last published index, the view
// says stale and carries the time of the last successful read.
func TestEntryCandidatesStaleQualityFromRuntime(t *testing.T) {
	store := &qualityReadFailStore{fakeStore: newFakeStore()}
	seedFastNode(store.fakeStore)
	fast := int64(120)
	runtime := &viewRuntime{view: app.RoutingView{
		Loaded:    true,
		Nodes:     []domain.NodeRoute{{Key: "nk_fast", Protocol: "vless", Country: "JP"}},
		Health:    domain.HealthIndex{"nk_fast": {LatencyMS: &fast, CheckedAt: &httpapiTestNow}},
		Quality:   domain.QualityIndex{"nk_fast": domain.NodeTierHigh},
		Outbounds: map[domain.NodeKey]bool{"nk_fast": true},
	}}
	env, _ := candidatesEnv(t, store, runtime)
	entryID := createCandidateEntry(t, env, map[string]any{
		"max_latency_ms": 500, "quality_tiers": []any{1},
	})
	ctx := context.Background()

	// One successful quality read, then the table breaks. PushHealth reports
	// the failure to its caller (the probe entry points ignore it); the
	// catalog keeps the last snapshot and marks it stale.
	if err := env.app.Catalog.PushHealth(ctx); err != nil {
		t.Fatalf("PushHealth: %v", err)
	}
	store.setFail(true)
	if err := env.app.Catalog.PushHealth(ctx); err == nil {
		t.Fatal("PushHealth hid the quality-table failure")
	}
	appliesBefore := runtime.applyCount()

	resp, body := env.do(http.MethodGet, pathEntryCandidates(entryID), nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("candidates status = %d, body=%s", resp.StatusCode, body)
	}
	got := decodeMap(t, body)
	if got["view_source"] != "runtime" {
		t.Fatalf("view_source = %v, want runtime", got["view_source"])
	}
	if got["quality_state"] != "stale" {
		t.Fatalf("quality_state = %v, want stale", got["quality_state"])
	}
	if got["quality_source"] != "runtime" {
		t.Fatalf("quality_source = %v, want runtime", got["quality_source"])
	}
	if got["quality_updated_at"] != "2026-01-02T03:04:05Z" {
		t.Fatalf("quality_updated_at = %v, want the last successful read", got["quality_updated_at"])
	}
	items, _ := got["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("items = %v, want the T1 node from the last snapshot", items)
	}
	row, _ := items[0].(map[string]any)
	if tier, _ := row["quality_tier"].(float64); int(tier) != 1 {
		t.Fatalf("quality_tier = %v, want 1", row["quality_tier"])
	}
	if got, _ := row["name"].(string); got != "Fast 01" {
		t.Fatalf("name = %v, want the catalog name", row["name"])
	}
	// Reading the candidates never rebuilds the engine.
	if got := runtime.applyCount(); got != appliesBefore {
		t.Fatalf("engine applies after the candidate read = %d, want %d (the view never builds)", got, appliesBefore)
	}
}

// TestNodeEditSurvivesQualityReadFailure pins that a failing quality-table read
// cannot fail a catalog edit: the push is logged, the edit answers 200, and the
// engine still reconciles.
func TestNodeEditSurvivesQualityReadFailure(t *testing.T) {
	store := &qualityReadFailStore{fakeStore: newFakeStore()}
	seedFastNode(store.fakeStore)
	runtime := &viewRuntime{view: app.RoutingView{Loaded: true}}
	env, _ := candidatesEnv(t, store, runtime)
	store.setFail(true)

	resp, body := env.do(http.MethodPatch, "/api/v1/nodes/nk_fast",
		map[string]any{"disabled": true}, map[string]string{"If-Match": `"nd1"`})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("node patch must not fail for a read-only state push: %d %s", resp.StatusCode, body)
	}
	if runtime.applyCount() != 1 {
		t.Fatalf("engine applies = %d, want 1 (the catalog edit still reconciles)", runtime.applyCount())
	}
	logs, err := store.ListLogs(context.Background(), 0, 50, "warn")
	if err != nil {
		t.Fatalf("ListLogs: %v", err)
	}
	found := false
	for _, entry := range logs {
		if concern, _ := entry.Attrs["concern"].(string); concern == "quality" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("no quality warning was logged: %+v", logs)
	}
}

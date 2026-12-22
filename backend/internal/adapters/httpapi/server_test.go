package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	gen "github.com/guicaiyue/proxy-pool/backend/api/gen"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

type testEnv struct {
	t      *testing.T
	store  *fakeStore
	app    *app.App
	bus    *app.Hub
	clock  *testClock
	srv    *Server
	http   *httptest.Server
	url    string
	token  string
	logBuf *bytes.Buffer
}

type envOptions struct {
	deps        func(*Deps)
	bus         app.EventBus
	connections app.ConnectionRegistry
}

func newTestEnv(t *testing.T, opts ...func(*envOptions)) *testEnv {
	t.Helper()
	clock := &testClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	st := newFakeStore()
	hub := app.NewHub(clock, st)
	var o envOptions
	for _, fn := range opts {
		fn(&o)
	}
	var bus app.EventBus = hub
	if o.bus != nil {
		bus = o.bus
	}
	a, err := app.New(app.Deps{Clock: clock, Store: st, Bus: bus, Connections: o.connections})
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	token := "test-admin-token"
	logBuf := &bytes.Buffer{}
	logger := slog.New(slog.NewTextHandler(logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	deps := Deps{
		App:          a,
		Clock:        clock,
		AdminToken:   token,
		Logger:       logger,
		Version:      "test-v",
		Commit:       "abc123",
		GoVersion:    "go1.x",
		PingInterval: 20 * time.Millisecond,
	}
	if o.deps != nil {
		o.deps(&deps)
	}
	srv, err := New(deps)
	if err != nil {
		t.Fatalf("httpapi.New: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	env := &testEnv{t: t, store: st, app: a, bus: hub, clock: clock, srv: srv, http: ts, url: ts.URL, token: token, logBuf: logBuf}
	t.Cleanup(func() {
		ts.Close()
		_ = a.Close(context.Background())
	})
	return env
}

func (e *testEnv) do(method, path string, body any, headers map[string]string) (*http.Response, []byte) {
	e.t.Helper()
	var rdr io.Reader
	switch v := body.(type) {
	case nil:
	case string:
		rdr = strings.NewReader(v)
	case []byte:
		rdr = bytes.NewReader(v)
	default:
		b, err := json.Marshal(v)
		if err != nil {
			e.t.Fatalf("marshal body: %v", err)
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, e.url+path, rdr)
	if err != nil {
		e.t.Fatalf("new request: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Authorization", "Bearer "+e.token)
	for k, v := range headers {
		if v == "" {
			req.Header.Del(k)
		} else {
			req.Header.Set(k, v)
		}
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatalf("%s %s: %v", method, path, err)
	}
	data, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		e.t.Fatalf("read body: %v", err)
	}
	return resp, data
}

func decodeMap(t *testing.T, data []byte) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("decode json %q: %v", string(data), err)
	}
	return m
}

func requireProblem(t *testing.T, resp *http.Response, body []byte, status int, code string) gen.Problem {
	t.Helper()
	if resp.StatusCode != status {
		t.Fatalf("status = %d, want %d; body=%s", resp.StatusCode, status, body)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("Content-Type = %q, want application/problem+json", ct)
	}
	var p gen.Problem
	if err := json.Unmarshal(body, &p); err != nil {
		t.Fatalf("decode problem: %v; body=%s", err, body)
	}
	if p.Status != status {
		t.Fatalf("problem.status = %d, want %d", p.Status, status)
	}
	if string(p.Code) != code {
		t.Fatalf("problem.code = %q, want %q; body=%s", p.Code, code, body)
	}
	if p.Type != "about:blank" || p.Title == "" || p.Instance == "" || p.TraceId == "" {
		t.Fatalf("problem missing required fields: %+v", p)
	}
	return p
}

func TestHealthPublicAndAuthRejection(t *testing.T) {
	env := newTestEnv(t)

	resp, body := env.do(http.MethodGet, "/healthz", nil, map[string]string{"Authorization": ""})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/healthz status = %d body=%s", resp.StatusCode, body)
	}
	m := decodeMap(t, body)
	if m["ok"] != true || m["version"] != "test-v" {
		t.Fatalf("unexpected health payload: %v", m)
	}

	resp, body = env.do(http.MethodGet, "/readyz", nil, map[string]string{"Authorization": ""})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/readyz status = %d body=%s", resp.StatusCode, body)
	}
	ready := decodeMap(t, body)
	if ready["ready"] != true {
		t.Fatalf("readyz not ready: %v", ready)
	}

	resp, body = env.do(http.MethodGet, "/api/v1/status", nil, map[string]string{"Authorization": ""})
	if got := resp.Header.Get("WWW-Authenticate"); got != "Bearer" {
		t.Fatalf("WWW-Authenticate = %q, want Bearer", got)
	}
	p := requireProblem(t, resp, body, http.StatusUnauthorized, "unauthenticated")
	if resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("problem Cache-Control = %q", resp.Header.Get("Cache-Control"))
	}
	if p.Detail == "" {
		t.Fatal("problem detail is empty")
	}

	resp, body = env.do(http.MethodGet, "/api/v1/status", nil, map[string]string{"Authorization": "Bearer wrong-token"})
	requireProblem(t, resp, body, http.StatusUnauthorized, "unauthenticated")

	resp, body = env.do(http.MethodGet, "/api/v1/status", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/status status = %d body=%s", resp.StatusCode, body)
	}
	status := decodeMap(t, body)
	if status["ok"] != true || status["version"] != "test-v" || status["commit"] != "abc123" {
		t.Fatalf("unexpected status payload: %v", status)
	}
	if status["engine"].(map[string]any)["state"] != "empty" {
		t.Fatalf("unexpected engine status: %v", status["engine"])
	}

	resp, body = env.do(http.MethodGet, "/api/v1/auth/session", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/auth/session status = %d body=%s", resp.StatusCode, body)
	}
	session := decodeMap(t, body)
	if session["authenticated"] != true || session["kind"] != "bootstrap" {
		t.Fatalf("unexpected session: %v", session)
	}

	// Static paths are public; /api paths still require the token.
	resp, body = env.do(http.MethodGet, "/", nil, map[string]string{"Authorization": ""})
	if resp.StatusCode != http.StatusUnauthorized {
		// No static handler is configured in the default env, so GET / is a
		// 404 from the mux (not an auth failure).
		if resp.StatusCode != http.StatusNotFound && resp.StatusCode != http.StatusMethodNotAllowed {
			t.Fatalf("GET / status = %d body=%s", resp.StatusCode, body)
		}
	}
}

func TestStaticHandlerIsInjected(t *testing.T) {
	static := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte("<html>spa</html>"))
	})
	env := newTestEnv(t, func(o *envOptions) {
		o.deps = func(d *Deps) { d.Static = static }
	})
	resp, body := env.do(http.MethodGet, "/some/spa/route", nil, map[string]string{"Authorization": ""})
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "spa") {
		t.Fatalf("static GET = %d %s", resp.StatusCode, body)
	}
	resp, body = env.do(http.MethodGet, "/api/v1/status", nil, map[string]string{"Authorization": ""})
	requireProblem(t, resp, body, http.StatusUnauthorized, "unauthenticated")
}

func TestProblemMapping(t *testing.T) {
	env := newTestEnv(t)

	// Malformed JSON body.
	resp, body := env.do(http.MethodPost, "/api/v1/entries", "{not json", nil)
	requireProblem(t, resp, body, http.StatusBadRequest, "validation_failed")

	// Validation failure with field path.
	resp, body = env.do(http.MethodPost, "/api/v1/entries", map[string]any{
		"name": "bad", "port": 18080, "mode": "nonsense",
	}, nil)
	p := requireProblem(t, resp, body, http.StatusBadRequest, "validation_failed")
	if p.Errors == nil || len(*p.Errors) == 0 {
		t.Fatalf("validation problem missing errors: %+v", p)
	}

	// Not found.
	resp, body = env.do(http.MethodGet, "/api/v1/entries/999", nil, nil)
	requireProblem(t, resp, body, http.StatusNotFound, "not_found")

	// Port conflict (409).
	resp, body = env.do(http.MethodPost, "/api/v1/entries", map[string]any{
		"name": "e1", "port": 18080, "mode": "random",
	}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create entry: %d %s", resp.StatusCode, body)
	}
	resp, body = env.do(http.MethodPost, "/api/v1/entries", map[string]any{
		"name": "e2", "port": 18080, "mode": "random",
	}, nil)
	requireProblem(t, resp, body, http.StatusConflict, "port_in_use")

	// Unknown API path still requires auth.
	resp, body = env.do(http.MethodGet, "/api/v1/does-not-exist", nil, map[string]string{"Authorization": ""})
	requireProblem(t, resp, body, http.StatusUnauthorized, "unauthenticated")
}

func TestIfMatchPreconditionAndETag(t *testing.T) {
	env := newTestEnv(t)
	resp, body := env.do(http.MethodPost, "/api/v1/entries", map[string]any{
		"name": "entry", "port": 18081, "mode": "random",
	}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create entry: %d %s", resp.StatusCode, body)
	}
	created := decodeMap(t, body)
	rev, _ := created["revision"].(string)
	if rev == "" {
		t.Fatal("created entry has no revision")
	}
	if created["enabled"] != true {
		t.Fatalf("EntryCreate enabled default should be true: %v", created)
	}
	id := int64(created["id"].(float64))

	// Wrong If-Match -> 412 with current revision in body and ETag.
	resp, body = env.do(http.MethodPatch, "/api/v1/entries/1", map[string]any{"enabled": false}, map[string]string{
		"If-Match": `"` + "stale-rev" + `"`,
	})
	p := requireProblem(t, resp, body, http.StatusPreconditionFailed, "precondition_failed")
	if p.Revision == nil || *p.Revision != rev {
		t.Fatalf("problem revision = %v, want %q", p.Revision, rev)
	}
	if got := resp.Header.Get("ETag"); got != `"`+rev+`"` {
		t.Fatalf("ETag = %q, want quoted revision", got)
	}

	// Required If-Match missing -> binding 400.
	resp, body = env.do(http.MethodPatch, "/api/v1/entries/1", map[string]any{"enabled": false}, map[string]string{"If-Match": ""})
	requireProblem(t, resp, body, http.StatusBadRequest, "validation_failed")

	// Matching If-Match -> 200, new revision.
	resp, body = env.do(http.MethodPatch, "/api/v1/entries/1", map[string]any{"enabled": false}, map[string]string{
		"If-Match": `"` + rev + `"`,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("patch entry: %d %s", resp.StatusCode, body)
	}
	updated := decodeMap(t, body)
	if updated["enabled"] != false || updated["revision"] == rev {
		t.Fatalf("unexpected patched entry: %v", updated)
	}

	// Unquoted revision is also accepted.
	rev2 := updated["revision"].(string)
	resp, body = env.do(http.MethodPatch, "/api/v1/entries/1", map[string]any{"name": "renamed"}, map[string]string{"If-Match": rev2})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("patch entry unquoted If-Match: %d %s", resp.StatusCode, body)
	}

	// DELETE with stale If-Match -> 412; without If-Match -> 204.
	resp, body = env.do(http.MethodDelete, "/api/v1/entries/1", nil, map[string]string{"If-Match": `"nope"`})
	requireProblem(t, resp, body, http.StatusPreconditionFailed, "precondition_failed")
	resp, body = env.do(http.MethodDelete, "/api/v1/entries/1", nil, nil)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("delete entry: %d %s", resp.StatusCode, body)
	}
	if len(body) != 0 {
		t.Fatalf("204 response has body: %q", body)
	}
	_ = id

	// Settings If-Match: wrong -> 412 with ETag; correct -> 200.
	resp, body = env.do(http.MethodGet, "/api/v1/settings", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get settings: %d %s", resp.StatusCode, body)
	}
	settings := decodeMap(t, body)
	srev := settings["revision"].(string)
	resp, body = env.do(http.MethodPatch, "/api/v1/settings", map[string]any{"probe_interval_s": 120}, map[string]string{"If-Match": `"wrong"`})
	p = requireProblem(t, resp, body, http.StatusPreconditionFailed, "precondition_failed")
	if p.Revision == nil || *p.Revision != srev {
		t.Fatalf("settings problem revision = %v, want %q", p.Revision, srev)
	}
	resp, body = env.do(http.MethodPatch, "/api/v1/settings", map[string]any{"probe_interval_s": 120}, map[string]string{"If-Match": `"` + srev + `"`})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("patch settings: %d %s", resp.StatusCode, body)
	}
	patched := decodeMap(t, body)
	if int(patched["probe_interval_s"].(float64)) != 120 {
		t.Fatalf("settings not updated: %v", patched)
	}

	// Node PATCH with wrong revision -> 412.
	env.store.seedNode(domain.Node{NodeBase: domain.NodeBase{Key: "nk_a", Name: "a", Protocol: "socks", Server: "1.1.1.1", Port: 1080, Revision: "nd1"}})
	resp, body = env.do(http.MethodPatch, "/api/v1/nodes/nk_a", map[string]any{"disabled": true}, map[string]string{"If-Match": `"wrong"`})
	requireProblem(t, resp, body, http.StatusPreconditionFailed, "precondition_failed")
	resp, body = env.do(http.MethodPatch, "/api/v1/nodes/nk_a", map[string]any{"disabled": true}, map[string]string{"If-Match": `"nd1"`})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("patch node: %d %s", resp.StatusCode, body)
	}
}

func TestPagination(t *testing.T) {
	env := newTestEnv(t)
	for i := 1; i <= 3; i++ {
		env.store.mu.Lock()
		env.store.sources[int64(i)] = &fakeSource{
			src: domain.Source{ID: int64(i), Name: "s" + string(rune('0'+i)), URL: "https://example.com/" + string(rune('0'+i)), Kind: domain.SourceKindURL, Enabled: true, Schedule: domain.SourceSchedule{IntervalSeconds: 60}},
			rev: 1,
		}
		env.store.sourceSeq = int64(i)
		env.store.mu.Unlock()
	}
	resp, body := env.do(http.MethodGet, "/api/v1/sources?limit=2", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list sources: %d %s", resp.StatusCode, body)
	}
	page1 := decodeMap(t, body)
	items := page1["items"].([]any)
	if len(items) != 2 {
		t.Fatalf("page1 items = %d, want 2", len(items))
	}
	next, ok := page1["next_cursor"].(string)
	if !ok || next == "" {
		t.Fatalf("page1 next_cursor missing: %v", page1["next_cursor"])
	}
	resp, body = env.do(http.MethodGet, "/api/v1/sources?limit=2&cursor="+next, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list sources page2: %d %s", resp.StatusCode, body)
	}
	page2 := decodeMap(t, body)
	if len(page2["items"].([]any)) != 1 {
		t.Fatalf("page2 items = %v", page2["items"])
	}
	if page2["next_cursor"] != nil {
		t.Fatalf("page2 next_cursor = %v, want null", page2["next_cursor"])
	}

	resp, body = env.do(http.MethodGet, "/api/v1/sources?limit=201", nil, nil)
	requireProblem(t, resp, body, http.StatusBadRequest, "validation_failed")
	resp, body = env.do(http.MethodGet, "/api/v1/sources?cursor=not-a-cursor", nil, nil)
	requireProblem(t, resp, body, http.StatusBadRequest, "validation_failed")

	// Operation cursor pagination uses the app/store cursor unchanged.
	resp, body = env.do(http.MethodGet, "/api/v1/operations?limit=1", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list operations: %d %s", resp.StatusCode, body)
	}
	opPage := decodeMap(t, body)
	if _, ok := opPage["next_cursor"]; !ok {
		t.Fatalf("operation list missing next_cursor: %v", opPage)
	}
	resp, body = env.do(http.MethodGet, "/api/v1/operations?state=bogus", nil, nil)
	requireProblem(t, resp, body, http.StatusBadRequest, "validation_failed")
}

func TestOperationAcceptedLocationAndIdempotency(t *testing.T) {
	env := newTestEnv(t)
	headers := map[string]string{"Idempotency-Key": "zone-sync-key-1"}
	resp, body := env.do(http.MethodPost, "/api/v1/zones/sync", nil, headers)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("zones sync: %d %s", resp.StatusCode, body)
	}
	op := decodeMap(t, body)
	opID, _ := op["id"].(string)
	if !strings.HasPrefix(opID, "op_") {
		t.Fatalf("operation id = %q", opID)
	}
	if loc := resp.Header.Get("Location"); loc != "/api/v1/operations/"+opID {
		t.Fatalf("Location = %q, want /api/v1/operations/%s", loc, opID)
	}

	// Poll until terminal.
	deadline := time.Now().Add(2 * time.Second)
	var final map[string]any
	for time.Now().Before(deadline) {
		r, b := env.do(http.MethodGet, "/api/v1/operations/"+opID, nil, nil)
		if r.StatusCode != http.StatusOK {
			t.Fatalf("get operation: %d %s", r.StatusCode, b)
		}
		final = decodeMap(t, b)
		state, _ := final["state"].(string)
		if state == "succeeded" || state == "failed" || state == "canceled" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if final["state"] != "succeeded" {
		t.Fatalf("operation did not succeed: %v", final)
	}
	if final["kind"] != "zones.sync" {
		t.Fatalf("operation kind = %v", final["kind"])
	}
	result, ok := final["result"].(map[string]any)
	if !ok {
		t.Fatalf("operation result = %v", final["result"])
	}
	if _, ok := result["zones"]; !ok {
		t.Fatalf("operation result missing zones: %v", result)
	}

	// Same idempotency key returns the same operation.
	resp, body = env.do(http.MethodPost, "/api/v1/zones/sync", nil, headers)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("idempotent zones sync: %d %s", resp.StatusCode, body)
	}
	again := decodeMap(t, body)
	if again["id"] != opID {
		t.Fatalf("idempotent replay id = %v, want %s", again["id"], opID)
	}
	if loc := resp.Header.Get("Location"); loc != "/api/v1/operations/"+opID {
		t.Fatalf("idempotent Location = %q", loc)
	}

	// A probe on a missing node is rejected synchronously with 404.
	resp, body = env.do(http.MethodPost, "/api/v1/nodes/nk_missing/probe", nil, nil)
	requireProblem(t, resp, body, http.StatusNotFound, "not_found")

	// Probe on an existing node is accepted as an operation.
	env.store.seedNode(domain.Node{NodeBase: domain.NodeBase{Key: "nk_probe", Name: "p", Protocol: "socks", Server: "1.2.3.4", Port: 1080, Revision: "nd1"}})
	resp, body = env.do(http.MethodPost, "/api/v1/nodes/nk_probe/probe", nil, nil)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("node probe: %d %s", resp.StatusCode, body)
	}
	if !strings.HasPrefix(resp.Header.Get("Location"), "/api/v1/operations/") {
		t.Fatalf("node probe Location = %q", resp.Header.Get("Location"))
	}

	// Empty body batch probe (sweep) is accepted too.
	resp, body = env.do(http.MethodPost, "/api/v1/nodes/probe", "", nil)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("nodes probe: %d %s", resp.StatusCode, body)
	}

	resp, body = env.do(http.MethodGet, "/api/v1/operations/op_missing", nil, nil)
	requireProblem(t, resp, body, http.StatusNotFound, "not_found")
}

func TestCredentialsNoStoreAndReveal(t *testing.T) {
	env := newTestEnv(t)
	resp, body := env.do(http.MethodPost, "/api/v1/entries", map[string]any{
		"name": "cred-entry", "port": 18082, "mode": "random",
	}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create entry: %d %s", resp.StatusCode, body)
	}
	resp, body = env.do(http.MethodPost, "/api/v1/entries/1/accounts", map[string]any{"username": "alice"}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create account: %d %s", resp.StatusCode, body)
	}
	if strings.Contains(string(body), "password") {
		t.Fatalf("account create response must not contain password: %s", body)
	}
	acc := decodeMap(t, body)
	if acc["enabled"] != true || acc["username"] != "alice" {
		t.Fatalf("unexpected account: %v", acc)
	}

	resp, body = env.do(http.MethodGet, "/api/v1/entries/1/accounts", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list accounts: %d %s", resp.StatusCode, body)
	}
	if strings.Contains(string(body), "password") {
		t.Fatalf("account list must not contain password: %s", body)
	}

	resp, body = env.do(http.MethodGet, "/api/v1/entries/1/accounts/1", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get account: %d %s", resp.StatusCode, body)
	}
	if strings.Contains(string(body), "password") {
		t.Fatalf("account get must not contain password: %s", body)
	}

	resp, body = env.do(http.MethodPost, "/api/v1/entries/1/accounts/1/reveal", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("reveal: %d %s", resp.StatusCode, body)
	}
	if cc := resp.Header.Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("reveal Cache-Control = %q, want no-store", cc)
	}
	secret := decodeMap(t, body)
	password, _ := secret["password"].(string)
	if secret["username"] != "alice" || password == "" {
		t.Fatalf("unexpected reveal payload: %v", secret)
	}

	resp, body = env.do(http.MethodPost, "/api/v1/entries/1/accounts/1/rotate-password", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("rotate: %d %s", resp.StatusCode, body)
	}
	if cc := resp.Header.Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("rotate Cache-Control = %q, want no-store", cc)
	}
	rotated := decodeMap(t, body)
	newPassword, _ := rotated["password"].(string)
	if newPassword == "" || newPassword == password {
		t.Fatalf("rotate password did not change: %q -> %q", password, newPassword)
	}

	// Audit events exist and never contain the password material.
	resp, body = env.do(http.MethodGet, "/api/v1/events?after_seq=0&limit=200", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list events: %d %s", resp.StatusCode, body)
	}
	eventsJSON := string(body)
	if !strings.Contains(eventsJSON, "account.password_revealed") || !strings.Contains(eventsJSON, "account.password_rotated") {
		t.Fatalf("audit events missing: %s", eventsJSON)
	}
	if strings.Contains(eventsJSON, password) || strings.Contains(eventsJSON, newPassword) {
		t.Fatalf("events leaked credential material: %s", eventsJSON)
	}

	resp, body = env.do(http.MethodPost, "/api/v1/entries/1/accounts/99/reveal", nil, nil)
	requireProblem(t, resp, body, http.StatusNotFound, "not_found")

	// Request logs never contain the bearer token or the revealed password.
	logs := env.logBuf.String()
	if strings.Contains(logs, env.token) || strings.Contains(logs, password) || strings.Contains(logs, newPassword) {
		t.Fatalf("request logs leaked secret material: %s", logs)
	}
}

func TestSnapshotNodeStatusAndNodes(t *testing.T) {
	env := newTestEnv(t)
	now := env.clock.Now()
	env.store.seedNode(domain.Node{
		NodeBase: domain.NodeBase{
			Key: "nk_one", Name: "one", Protocol: "shadowsocks", Server: "example.com", Port: 443,
			Transport: domain.Transport{Type: "ws", Path: "/ws", Host: "cdn.example.com"},
			Security:  domain.Security{Type: "tls", SNI: "example.com"},
			Sources:   []domain.SourceRef{{SourceID: 1, Present: true}},
			Tags:      []string{"fast"}, FirstSeenAt: now, LastSeenAt: now, Revision: "nd1",
		},
		Health: domain.Health{State: domain.HealthHealthy, LatencyMS: ptrInt64(35), CheckedAt: &now, Source: "probe"},
	})
	env.store.mu.Lock()
	env.store.profiles["nk_one"] = domain.NodeProfile{
		ExitIP: "203.0.113.1", Country: "JP", City: "Tokyo", ASN: 64500, Org: "Example", UpdatedAt: now,
		Purity: domain.Purity{Score: 90, Label: "clean", RulesVersion: "purity-v1"},
	}
	env.store.entries[1] = &fakeEntry{entry: domain.Entry{ID: 1, Name: "e", ListenHost: "127.0.0.1", Port: 18090, Enabled: true, Mode: domain.EntryModeRandom, Strategy: domain.StrategyRotate, CreatedAt: now, UpdatedAt: now}, rev: 1}
	env.store.mu.Unlock()

	resp, body := env.do(http.MethodGet, "/api/v1/snapshot", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("snapshot: %d %s", resp.StatusCode, body)
	}
	etag := resp.Header.Get("ETag")
	if !strings.HasPrefix(etag, `W/"catalog-`) {
		t.Fatalf("snapshot ETag = %q", etag)
	}
	snap := decodeMap(t, body)
	if snap["revision"] == "" || len(snap["nodes"].([]any)) != 1 {
		t.Fatalf("unexpected snapshot: %v", snap)
	}
	nodeObj := snap["nodes"].([]any)[0].(map[string]any)
	if nodeObj["key"] != "nk_one" {
		t.Fatalf("snapshot node key = %v", nodeObj["key"])
	}
	if _, hasHealth := nodeObj["health"]; hasHealth {
		t.Fatalf("snapshot must not include health: %v", nodeObj)
	}
	if snap["counts"].(map[string]any)["nodes"].(float64) != 1 {
		t.Fatalf("snapshot counts = %v", snap["counts"])
	}
	if snap["counts"].(map[string]any)["entries"].(float64) != 1 {
		t.Fatalf("snapshot counts = %v", snap["counts"])
	}

	// Conditional GET.
	req, _ := http.NewRequest(http.MethodGet, env.url+"/api/v1/snapshot", nil)
	req.Header.Set("Authorization", "Bearer "+env.token)
	req.Header.Set("If-None-Match", etag)
	condResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("conditional snapshot: %v", err)
	}
	_, _ = io.Copy(io.Discard, condResp.Body)
	_ = condResp.Body.Close()
	if condResp.StatusCode != http.StatusNotModified {
		t.Fatalf("conditional snapshot status = %d, want 304", condResp.StatusCode)
	}

	resp, body = env.do(http.MethodGet, "/api/v1/node-status", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("node-status: %d %s", resp.StatusCode, body)
	}
	if !strings.HasPrefix(resp.Header.Get("ETag"), `W/"node-status-`) {
		t.Fatalf("node-status ETag = %q", resp.Header.Get("ETag"))
	}
	ns := decodeMap(t, body)
	item := ns["items"].([]any)[0].(map[string]any)
	if item["node_key"] != "nk_one" || item["health"].(map[string]any)["state"] != "healthy" {
		t.Fatalf("unexpected node-status item: %v", item)
	}
	if item["profile"].(map[string]any)["exit_ip"] != "203.0.113.1" {
		t.Fatalf("unexpected node-status profile: %v", item["profile"])
	}

	resp, body = env.do(http.MethodGet, "/api/v1/nodes", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list nodes: %d %s", resp.StatusCode, body)
	}
	nodes := decodeMap(t, body)
	node := nodes["items"].([]any)[0].(map[string]any)
	if node["health"].(map[string]any)["state"] != "healthy" {
		t.Fatalf("node list health missing: %v", node)
	}
	if node["profile"].(map[string]any)["exit_ip"] != "203.0.113.1" {
		t.Fatalf("node list profile missing: %v", node)
	}

	resp, body = env.do(http.MethodGet, "/api/v1/nodes?health=bogus", nil, nil)
	requireProblem(t, resp, body, http.StatusBadRequest, "validation_failed")

	resp, body = env.do(http.MethodGet, "/api/v1/nodes/nk_one/profile", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("node profile: %d %s", resp.StatusCode, body)
	}
	resp, body = env.do(http.MethodGet, "/api/v1/nodes/nk_missing/profile", nil, nil)
	requireProblem(t, resp, body, http.StatusNotFound, "not_found")

	// Bulk update.
	resp, body = env.do(http.MethodPost, "/api/v1/nodes/bulk", map[string]any{
		"keys":  []string{"nk_one"},
		"patch": map[string]any{"tags": []string{"z", "a"}},
	}, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("bulk: %d %s", resp.StatusCode, body)
	}
	bulk := decodeMap(t, body)
	if bulk["updated"].(float64) != 1 {
		t.Fatalf("bulk updated = %v", bulk["updated"])
	}

	// Diagnostics and openapi document.
	resp, body = env.do(http.MethodGet, "/api/v1/diagnostics", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("diagnostics: %d %s", resp.StatusCode, body)
	}
	diag := decodeMap(t, body)
	if diag["version"] != "test-v" {
		t.Fatalf("diagnostics version = %v", diag["version"])
	}
	if diag["health"].(map[string]any)["healthy"].(float64) != 1 {
		t.Fatalf("diagnostics health = %v", diag["health"])
	}

	resp, body = env.do(http.MethodGet, "/api/v1/openapi.yaml", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("openapi: %d %s", resp.StatusCode, body)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/yaml" {
		t.Fatalf("openapi Content-Type = %q", ct)
	}
	if !strings.Contains(string(body), "openapi: 3.0.3") {
		t.Fatalf("openapi body missing version: %.120s", body)
	}
	resp, body = env.do(http.MethodGet, "/api/v1/openapi.yaml", nil, map[string]string{"Authorization": ""})
	requireProblem(t, resp, body, http.StatusUnauthorized, "unauthenticated")
}

func TestLogsEndpoint(t *testing.T) {
	env := newTestEnv(t)
	env.bus.PublishLog(context.Background(), domain.LogEntry{Level: "info", Message: "one", Attrs: map[string]any{"a": 1}})
	env.bus.PublishLog(context.Background(), domain.LogEntry{Level: "warn", Message: "two"})
	resp, body := env.do(http.MethodGet, "/api/v1/logs?after=0&limit=50", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list logs: %d %s", resp.StatusCode, body)
	}
	logs := decodeMap(t, body)
	if len(logs["items"].([]any)) != 2 {
		t.Fatalf("logs = %v", logs)
	}
	if logs["latest"].(float64) != 2 {
		t.Fatalf("logs latest = %v", logs["latest"])
	}
	resp, body = env.do(http.MethodGet, "/api/v1/logs?level=warn", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("filtered logs: %d %s", resp.StatusCode, body)
	}
	filtered := decodeMap(t, body)
	if len(filtered["items"].([]any)) != 1 {
		t.Fatalf("filtered logs = %v", filtered)
	}
	resp, body = env.do(http.MethodGet, "/api/v1/logs?level=bogus", nil, nil)
	requireProblem(t, resp, body, http.StatusBadRequest, "validation_failed")
}

func TestCORSDisabledByDefault(t *testing.T) {
	env := newTestEnv(t)
	req, _ := http.NewRequest(http.MethodOptions, env.url+"/api/v1/status", nil)
	req.Header.Set("Origin", "http://localhost:5173")
	req.Header.Set("Access-Control-Request-Method", "GET")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("preflight: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("CORS should be disabled by default: %q", resp.Header.Get("Access-Control-Allow-Origin"))
	}
}

func TestCORSEnabled(t *testing.T) {
	env := newTestEnv(t, func(o *envOptions) {
		o.deps = func(d *Deps) { d.CORSOrigins = []string{"http://localhost:5173"} }
	})
	req, _ := http.NewRequest(http.MethodOptions, env.url+"/api/v1/status", nil)
	req.Header.Set("Origin", "http://localhost:5173")
	req.Header.Set("Access-Control-Request-Method", "GET")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("preflight: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("preflight status = %d", resp.StatusCode)
	}
	if got := resp.Header.Get("Access-Control-Allow-Origin"); got != "http://localhost:5173" {
		t.Fatalf("ACAO = %q", got)
	}
	if !strings.Contains(resp.Header.Get("Access-Control-Allow-Headers"), "If-Match") {
		t.Fatalf("ACAH = %q", resp.Header.Get("Access-Control-Allow-Headers"))
	}
}

func ptrInt64(v int64) *int64 { return &v }

func TestSourceAndChainCRUD(t *testing.T) {
	env := newTestEnv(t)

	// Create source with write-only secret headers.
	resp, body := env.do(http.MethodPost, "/api/v1/sources", map[string]any{
		"name":     "sub",
		"url":      "https://example.com/sub.yaml",
		"enabled":  true,
		"schedule": map[string]any{"interval_seconds": 120},
		"headers":  map[string]string{"Authorization": "Bearer secret-header-value"},
	}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create source: %d %s", resp.StatusCode, body)
	}
	if strings.Contains(string(body), "secret-header-value") {
		t.Fatalf("source response leaked header secret: %s", body)
	}
	src := decodeMap(t, body)
	if _, hasHeaders := src["headers"]; hasHeaders {
		t.Fatalf("source response must not include headers: %s", body)
	}
	opts := src["options"].(map[string]any)
	if opts["user_agent"] != "proxy-pool/1.0" {
		t.Fatalf("source options defaults missing: %v", opts)
	}
	names := opts["header_names"].([]any)
	if len(names) != 1 || names[0] != "Authorization" {
		t.Fatalf("header_names = %v", names)
	}
	rev := src["revision"].(string)
	if src["enabled"] != true || int(src["schedule"].(map[string]any)["interval_seconds"].(float64)) != 120 {
		t.Fatalf("unexpected source: %v", src)
	}

	resp, body = env.do(http.MethodGet, "/api/v1/sources/1", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get source: %d %s", resp.StatusCode, body)
	}
	if strings.Contains(string(body), "secret-header-value") {
		t.Fatalf("get source leaked header secret: %s", body)
	}

	resp, body = env.do(http.MethodPatch, "/api/v1/sources/1", map[string]any{"priority": 5}, map[string]string{"If-Match": `"stale"`})
	requireProblem(t, resp, body, http.StatusPreconditionFailed, "precondition_failed")
	resp, body = env.do(http.MethodPatch, "/api/v1/sources/1", map[string]any{"priority": 5}, map[string]string{"If-Match": `"` + rev + `"`})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("patch source: %d %s", resp.StatusCode, body)
	}
	patched := decodeMap(t, body)
	if int(patched["priority"].(float64)) != 5 {
		t.Fatalf("source priority not updated: %v", patched)
	}
	if strings.Contains(string(body), "secret-header-value") {
		t.Fatalf("patched source leaked header secret: %s", body)
	}

	// Chain CRUD over a seeded node (hops must exist and be enabled).
	env.store.seedNode(domain.Node{NodeBase: domain.NodeBase{Key: "nk_a", Name: "a", Protocol: "socks", Server: "1.1.1.1", Port: 1080, Revision: "nd1"}})
	resp, body = env.do(http.MethodPost, "/api/v1/chains", map[string]any{
		"name": "chain-one",
		"hops": []string{"nk_a"},
	}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create chain: %d %s", resp.StatusCode, body)
	}
	chain := decodeMap(t, body)
	if chain["enabled"] != true || len(chain["hops"].([]any)) != 1 {
		t.Fatalf("unexpected chain: %v", chain)
	}
	chainRev := chain["revision"].(string)
	resp, body = env.do(http.MethodPatch, "/api/v1/chains/1", map[string]any{"name": "renamed"}, map[string]string{"If-Match": `"` + chainRev + `"`})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("patch chain: %d %s", resp.StatusCode, body)
	}
	resp, body = env.do(http.MethodDelete, "/api/v1/chains/1", nil, nil)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("delete chain: %d %s", resp.StatusCode, body)
	}

	// Zone patch and list.
	resp, body = env.do(http.MethodPatch, "/api/v1/zones/jp", map[string]any{"zone": "asia"}, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("patch zone: %d %s", resp.StatusCode, body)
	}
	zone := decodeMap(t, body)
	if zone["country"] != "JP" || zone["zone"] != "asia" {
		t.Fatalf("unexpected zone: %v", zone)
	}
	resp, body = env.do(http.MethodGet, "/api/v1/zones", nil, nil)
	if resp.StatusCode != http.StatusOK || len(decodeMap(t, body)["items"].([]any)) != 1 {
		t.Fatalf("list zones: %d %s", resp.StatusCode, body)
	}

	// Delete source without If-Match.
	resp, body = env.do(http.MethodDelete, "/api/v1/sources/1", nil, nil)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("delete source: %d %s", resp.StatusCode, body)
	}
}

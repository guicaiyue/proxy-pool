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

type nodeAccessTestProber struct{}

func (nodeAccessTestProber) Probe(_ context.Context, target app.ProbeTarget, _ app.ProbeOptions) (app.ProbeOutcome, error) {
	return app.ProbeOutcome{Target: target, OK: true, LatencyMS: 42, At: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}, nil
}

func newNodeAccessEnv(t *testing.T) *testEnv {
	t.Helper()
	clock := &testClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	st := newFakeStore()
	hub := app.NewHub(clock, st)
	a, err := app.New(app.Deps{Clock: clock, Store: st, Bus: hub, Prober: nodeAccessTestProber{}})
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

// httpapiTestNow is the fixed clock time newTestEnv and newNodeAccessEnv use.
var httpapiTestNow = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

// seedHealthyNode registers a measured node outside any disabled_until window.
// The new health model derives "healthy" from latency/checked_at instead of
// storing a state label.
func seedHealthyNode(store *fakeStore, key, country string) {
	lat := int64(50)
	at := httpapiTestNow
	store.seedNode(domain.Node{
		NodeBase: domain.NodeBase{
			Key: domain.NodeKey(key), Name: key, Protocol: "vless", Server: key + ".example", Port: 443,
			Country: country, Revision: "nd1",
		},
		Health: domain.Health{LatencyMS: &lat, CheckedAt: &at},
	})
}

func pollNodeAccessOperation(t *testing.T, env *testEnv, loc string) map[string]any {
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

func TestNodeQualityFieldsInHTTPResponse(t *testing.T) {
	env := newNodeAccessEnv(t)
	tier := domain.NodeTierHigh
	score := 0.75
	updated := time.Date(2026, 1, 2, 1, 2, 3, 0, time.UTC)
	next := updated.Add(5 * time.Minute)
	env.store.seedNode(domain.Node{
		NodeBase:    domain.NodeBase{Key: "nk_q", Name: "q", Protocol: "vless", Server: "q.example", Port: 443, Revision: "nd1"},
		Health:      domain.Health{},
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
		Health:   domain.Health{},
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

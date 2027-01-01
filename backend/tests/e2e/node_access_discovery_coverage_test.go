//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestNodeAccessLocal300Coverage verifies threshold-gated optimization and
// budget-capped publication across 300 landings: only over-threshold landings
// outside the relay pool get materialized transit chains and scan ranks
// (296 landings), and the formal engine publication still caps relay landings
// at the configured outbound budget (NodeAccessMaxLandings override = 64).
func TestNodeAccessLocal300Coverage(t *testing.T) {
	fixture := "proxies:\n"
	for i := range 300 {
		fixture += fmt.Sprintf("- name: local-%03d\n  type: socks5\n  server: 127.0.0.1\n  port: %d\n", i, 23000+i)
	}
	sub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/clash.yaml" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/yaml")
		_, _ = w.Write([]byte(fixture))
	}))
	defer sub.Close()

	clock := newManualClock(time.Now().UTC().Add(time.Minute))
	stack := newNodeAccessStack(t, clock, nil, func(deps *app.Deps) { deps.NodeAccessMaxLandings = 64 })
	e := stack.env
	ctx := context.Background()

	settings := e.doOK(http.MethodGet, "/api/v1/settings", nil, nil, http.StatusOK)
	settingsRev := mustString(t, settings["revision"], "settings.revision")
	e.doOK(http.MethodPatch, "/api/v1/settings", map[string]any{
		"relay_pool_size":              4,
		"relay_max_latency_ms":         400,
		"relay_landing_min_latency_ms": 700,
		"relay_scan_interval_s":        14400,
	}, map[string]string{"If-Match": `"` + settingsRev + `"`}, http.StatusOK)

	src := e.doOK(http.MethodPost, "/api/v1/sources", map[string]any{
		"name":     "e2e-port-pool-node-access",
		"url":      sub.URL + "/clash.yaml",
		"enabled":  true,
		"schedule": map[string]any{"interval_seconds": 3600},
	}, nil, http.StatusCreated)
	srcID := int64(mustNumber(t, src["id"], "source.id"))
	resp, data := e.do(http.MethodPost, fmt.Sprintf("/api/v1/sources/%d/refresh", srcID), nil,
		map[string]string{"Idempotency-Key": "e2e-port-pool-na-refresh-1"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("source refresh = %d: %s", resp.StatusCode, data)
	}
	if op := e.waitOperation(resp.Header.Get("Location")); op["kind"] != "source.refresh" {
		t.Fatalf("source refresh kind = %v", op["kind"])
	}
	snap := e.doOK(http.MethodGet, "/api/v1/snapshot", nil, nil, http.StatusOK)
	rawNodes, _ := snap["nodes"].([]any)
	if len(rawNodes) != 300 {
		t.Fatalf("nodes = %d, want 300", len(rawNodes))
	}
	keys := map[string]domain.NodeKey{}
	for _, raw := range rawNodes {
		n := mustMap(t, raw, "node")
		keys[mustString(t, n["name"], "name")] = domain.NodeKey(mustString(t, n["key"], "key"))
	}
	poolKeys := map[domain.NodeKey]bool{}
	for i := range 4 {
		poolKeys[keys[fmt.Sprintf("local-%03d", i)]] = true
	}

	// Isolated probe factory: pool candidates have fast direct (15-18ms), the
	// remaining 296 nodes have slow direct (900ms > 700ms) and fast transit (100ms).
	factory := func(_ context.Context, input app.EngineInput) (app.Prober, func(), error) {
		allowed := map[string]bool{}
		for _, l := range input.Policy.NodeAccessLandings {
			for _, p := range l.Paths {
				allowed[p.Tag] = true
			}
		}
		return relayScanTestProber(func(_ context.Context, target app.ProbeTarget, _ app.ProbeOptions) (app.ProbeOutcome, error) {
			if !allowed[target.Tag] {
				return app.ProbeOutcome{}, fmt.Errorf("tag %s not in temporary batch", target.Tag)
			}
			if target.Tag == domain.NodeOutboundTag(target.NodeKey) {
				if poolKeys[target.NodeKey] {
					return app.ProbeOutcome{Target: target, At: clock.Now(), OK: true, LatencyMS: 15}, nil
				}
				return app.ProbeOutcome{Target: target, At: clock.Now(), OK: true, LatencyMS: 900}, nil
			}
			return app.ProbeOutcome{Target: target, At: clock.Now(), OK: true, LatencyMS: 100}, nil
		}), func() {}, nil
	}

	if _, err := stack.app.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	waitStableEngine := func() {
		t.Helper()
		for until := time.Now().Add(20 * time.Second); time.Now().Before(until); {
			st := stack.mgr.Status()
			if !st.Pending && st.State == "ready" {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("engine not ready: %+v", stack.mgr.Status())
	}
	waitStableEngine()
	stop := startE2ERelayScans(t, ctx, stack, factory)
	defer stop()

	deadline := time.Now().Add(45 * time.Second)
	const wantOptimized = 296 // 300 landings minus the 4 relay-pool members
	for {
		rows, err := stack.store.ListNodeAccessLandings(ctx)
		if err != nil {
			t.Fatal(err)
		}
		optimized := 0
		for _, row := range rows {
			if row.PathsUpdatedAt != nil {
				optimized++
			}
		}
		if optimized == wantOptimized {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("optimized landings = %d/%d at threshold 700ms", optimized, wantOptimized)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := stack.app.Catalog.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	waitStableEngine()

	all, err := stack.store.ListAllNodeAccessPaths(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 300 {
		t.Fatalf("managed landings paths = %d, want 300", len(all))
	}
	published := 0
	for key, paths := range all {
		view := stack.mgr.NodeAccessRuntimeView(key)
		live := false
		for _, path := range paths {
			if path.RelayNodeKey != "" && path.ScanRank > 0 {
				if path.Health.SuccessCount <= 0 {
					t.Fatalf("relay path without successful scan sample: %+v", path)
				}
				live = live || view.CandidateReady[path.Tag]
			}
			if poolKeys[key] && path.RelayNodeKey != "" {
				t.Fatalf("relay pool member %s got relay-optimized path %v", key, path.Hops)
			}
		}
		if poolKeys[key] {
			continue
		}
		if live {
			published++
		}
	}
	if published != 64 {
		t.Fatalf("live relay-published landings = %d, want budget cap 64", published)
	}
}

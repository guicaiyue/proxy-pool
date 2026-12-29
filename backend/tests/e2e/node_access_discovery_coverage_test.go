//go:build e2e

package e2e

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"

	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func TestNodeAccessLocal300Coverage(t *testing.T) {
	// One fresh-health run keeps the full e2e suite inside its 120s budget;
	// the fourth-review replay separately exercises both fresh modes.
	nodeAccessRunLocal300Coverage(t, true)
}

// nodeAccessRunLocal300Coverage is the formal regression for the first-review
// 300-landing coverage gap. With 300 real local SOCKS landings, no port,
// binding or traffic demand, and 300ms direct health, five 15-minute rounds
// must cover every landing through managed chains, measure every transit path,
// and publish engine generations. The old optimization-only retention stopped
// after the first 64 landings. The test lowers the managed-landing cap to 64
// so the rotation path stays covered: the production default is what the
// outbound budget holds (512), which fits all 300 landings in one pass.
func nodeAccessRunLocal300Coverage(t *testing.T, fresh bool) {
	var echoHits, latencyHits atomic.Int64
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/generate_204":
			latencyHits.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case "/ip":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ip":"198.51.100.7","country":"JP","city":"Test City"}`))
		default:
			echoHits.Add(1)
			_, _ = w.Write([]byte("echo-ok"))
		}
	}))
	defer target.Close()
	fixture := "proxies:\n"
	for i := 0; i < 300; i++ {
		up := newRewriteSOCKSServer(t, nil, 0)
		fixture += proxyYAML(fmt.Sprintf("local-%03d", i), up.addr)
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

	// Start the manual clock slightly ahead of the wall clock so health seeded
	// with time.Now is already in the past and counts as fresh.
	clock := newManualClock(time.Now().UTC().Add(time.Minute))
	stack := newNodeAccessStack(t, clock, nil, func(deps *app.Deps) { deps.NodeAccessMaxLandings = 64 })
	e := stack.env
	ctx := context.Background()

	settings := e.doOK(http.MethodGet, "/api/v1/settings", nil, nil, http.StatusOK)
	settingsRev := mustString(t, settings["revision"], "settings.revision")
	e.doOK(http.MethodPatch, "/api/v1/settings", map[string]any{
		"probe_latency_url": target.URL + "/generate_204",
		"probe_ip_url":      target.URL + "/ip",
		"probe_timeout_ms":  3000,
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
		t.Fatal(len(rawNodes))
	}
	for _, raw := range rawNodes {
		key := mustString(t, raw.(map[string]any)["key"], "key")
		seedFailoverNode(t, stack.store, key, "203.0.113.1", "jp", 300)
		if err := stack.store.SetNodeQualityState(ctx, domain.NodeQualityState{NodeKey: domain.NodeKey(key), Tier: domain.NodeTierNormal, QualityScore: 90, UpdatedAt: clock.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	if err := stack.app.Catalog.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	waitStable := func() {
		for until := time.Now().Add(10 * time.Second); time.Now().Before(until); {
			st := stack.mgr.Status()
			if !st.Pending && st.State == "ready" && st.Outbounds > 300 {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("pending %+v", stack.mgr.Status())
	}
	if _, err := stack.app.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	waitStable()
	entries, err := stack.store.ListEntries(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("enabled-or-disabled entries=%d", len(entries))
	start := time.Now()
	seen := map[domain.NodeKey]bool{}
	measured := map[domain.NodeKey]bool{}
	baseline := stack.mgr.Status().Generation
	for i := 0; i < 5; i++ {
		before := time.Now()
		res, err := stack.app.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		took := time.Since(before)
		waitStable()
		for tick := 0; tick < 20; tick++ {
			clock.Advance(45 * time.Second)
			if fresh {
				at := clock.Now()
				h := make(domain.HealthIndex)
				for k, v := range stack.mgr.Health() {
					v.CheckedAt = &at
					h[k] = v
				}
				stack.mgr.SetHealth(h)
			}
			if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2); err != nil {
				t.Fatal(err)
			}

			if tick%15 != 2 {
				continue
			}
			chains, err := stack.store.ListChains(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, c := range chains {
				if c.Managed {
					seen[c.LandingNodeKey] = true
				}
			}

			for _, c := range chains {
				if !c.Managed {
					continue
				}
				rows, err := stack.store.ListChainCandidates(ctx, c.ID)
				if errors.Is(err, domain.ErrNotFound) {
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				for _, v := range rows {
					if len(v.Hops) > 1 && v.Health.SuccessCount > 0 {
						measured[c.LandingNodeKey] = true
					}
				}
			}

		}
		if latencyHits.Load() == 0 {
			t.Fatalf("no real probes, engine=%+v", stack.mgr.Status())
		}
		view := stack.mgr.RoutingView()
		onehop, transit, stale := 0, 0, 0
		for k, ep := range view.Effective {
			if ep.Managed {
				if ep.Transit {
					transit++
				} else {
					onehop++
				}
				if !view.Direct[k].LatencyFresh {
					stale++
				}
			}
		}
		t.Logf("round=%d managedSingleHop=%d managedTransit=%d directNotFresh=%d", i+1, onehop, transit, stale)
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		t.Logf("LOAD round=%d eligible=%d active=%d created=%d removed=%d distinct_managed=%d transit_success=%d engine_delta=%d target_hits=%d heapMiB=%d reconcile_ms=%d elapsed=%s", i+1, res.Eligible, res.Managed, len(res.Created), len(res.Removed), len(seen), len(measured), stack.mgr.Status().Generation-baseline, latencyHits.Load(), mem.Alloc>>20, took.Milliseconds(), time.Since(start))

	}
	if len(seen) != 300 {
		t.Errorf("no port or traffic contention: only %d/300 landings managed in five rounds", len(seen))
	}
	if len(measured) != 300 {
		t.Errorf("transit exploration covered %d/300 landings", len(measured))
	}
	if delta := stack.mgr.Status().Generation - baseline; delta <= 0 {
		t.Errorf("engine generation delta=%d, want at least one published rotation", delta)
	}
}

//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"

	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func TestNodeAccessManualMeasureReusesFreshSample(t *testing.T) {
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
	for i := 0; i < 2; i++ {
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
	stack := newNodeAccessStack(t, clock, nil)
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

	if len(rawNodes) != 2 {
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
			if !st.Pending && st.State == "ready" && st.Outbounds > 2 {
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

	before, err := stack.store.ListChains(ctx)
	if err != nil {
		t.Fatal(err)
	}

	managed := map[domain.NodeKey]bool{}
	for _, c := range before {
		if c.Managed {
			managed[c.LandingNodeKey] = true
		}
	}
	if len(managed) != 2 {
		t.Fatal(len(managed))
	}
	var landing domain.NodeKey
	for _, v := range rawNodes {
		key := domain.NodeKey(mustString(t, v.(map[string]any)["key"], "key"))
		if managed[key] {
			landing = key
		}
	}
	probedCount, reusedCount := 0, 0
	lastSamples := 0
	for attempt := 1; attempt <= 20; attempt++ {
		baseline := latencyHits.Load()
		if attempt > 1 && attempt%2 == 1 {
			clock.Advance(6 * time.Second)
		}
		resp, body := e.do(http.MethodPost, fmt.Sprintf("/api/v1/nodes/%s/access/measure", landing), nil, nil)
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("status=%d body=%s", resp.StatusCode, body)
		}
		op := e.waitOperation(resp.Header.Get("Location"))
		result := mustMap(t, op["result"], "result")
		view := mustMap(t, result["view"], "view")
		t.Logf("enginePending=%v waiting=%v view.waiting=%v state=%v reason=%v", stack.mgr.Status().Pending, result["waiting_reason"], view["waiting_reason"], view["state"], view["reason_code"])
		if result["probed"] == false && result["waiting_reason"] == "measurement" && (view["waiting_reason"] == nil || view["waiting_reason"] == "") {
			t.Error("claims still waiting for measurement despite settled view")
		}
		if result["probed"] == true {
			probedCount++
			if attempt%2 == 0 {
				t.Errorf("attempt %d probed=true inside the reuse window", attempt)
			}
		} else {
			reusedCount++
			if attempt%2 == 1 {
				t.Errorf("attempt %d probed=false although the sample is stale or absent", attempt)
			}
			if waiting := result["waiting_reason"]; waiting != nil && waiting != "" {
				t.Errorf("attempt %d reused a valid sample but reported waiting_reason=%v", attempt, waiting)
			}
		}
		waitStable()
		after, err := stack.store.ListChains(ctx)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		samples := 0
		for _, c := range after {
			if c.Managed {
				n++
			}
			if c.Managed && c.LandingNodeKey == landing {
				h, err := stack.store.GetChainCandidateHealth(ctx, c.ID)
				if err != nil {
					t.Fatal(err)
				}
				for _, stat := range h {
					samples += int(stat.SampleCount)
				}
			}
		}
		t.Logf("attempt=%d created=%v managed=%v probed=%v chainCount=%d target_hits=%d samples=%d", attempt, result["created"], result["managed"], result["probed"], n, latencyHits.Load()-baseline, samples)
		if result["probed"] == true && samples == 0 {
			t.Error("reported probed=true but zero actual samples")
		}
		if attempt%2 == 1 {
			if samples <= lastSamples {
				t.Errorf("attempt %d fresh sample count=%d did not grow past %d", attempt, samples, lastSamples)
			}
			lastSamples = samples
		}
	}
	if probedCount != 10 || reusedCount != 10 {
		t.Fatalf("probed=%d reused=%d, want 10 fresh and 10 reused attempts", probedCount, reusedCount)
	}
}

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

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// Every landing exists at capacity, even before the first comparison.
func TestNodeAccessMeasureExistingAtCap(t *testing.T) {
	const capLandings = 1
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
	for i := 0; i < capLandings+1; i++ {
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
	stack := newNodeAccessStack(t, clock, nil, func(d *app.Deps) { d.NodeAccessMaxLandings = capLandings })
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

	if len(rawNodes) != capLandings+1 {
		t.Fatalf("imported nodes = %d, want %d (cap + 1 over-cap eligible landing)", len(rawNodes), capLandings+1)
	}
	keys := map[string]string{}
	for _, raw := range rawNodes {
		key := mustString(t, raw.(map[string]any)["key"], "key")
		name := mustString(t, raw.(map[string]any)["name"], "name")
		keys[name] = key
		country := "jp"
		if name == "local-000" {
			country = "kr"
		}
		seedFailoverNode(t, stack.store, key, "203.0.113.1", country, 300)
		if err := stack.store.SetNodeQualityState(ctx, domain.NodeQualityState{NodeKey: domain.NodeKey(key), Tier: domain.NodeTierNormal, QualityScore: 90, UpdatedAt: clock.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	if err := stack.app.Catalog.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	keyPinned := keys["local-000"]
	if keyPinned == "" {
		t.Fatalf("fixture node local-000 missing from %v", keys)
	}
	pinnedPort := freePort(t)
	pinnedEntry := e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{
		"name":   "e2e-at-cap-pinned",
		"port":   pinnedPort,
		"filter": map[string]any{"countries": []string{"kr"}},
	}, nil, http.StatusCreated)
	pinnedEntryID := int64(mustNumber(t, pinnedEntry["id"], "entry.id"))
	nodeAccessWaitEntryRunning(t, e, pinnedEntryID)
	e.waitEngineReady("")
	e.doOK(http.MethodPost, fmt.Sprintf("/api/v1/entries/%d/accounts", pinnedEntryID), map[string]any{
		"username": "pinned",
		"target":   map[string]any{"node_key": keyPinned},
	}, nil, http.StatusCreated)

	waitStable := func() {
		for until := time.Now().Add(10 * time.Second); time.Now().Before(until); {
			st := stack.mgr.Status()
			if !st.Pending && st.State == "ready" && st.Outbounds > capLandings {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("pending %+v", stack.mgr.Status())
	}
	sync, err := stack.app.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	waitStable()
	if sync.Eligible != capLandings+1 {
		t.Fatalf("Reconcile eligible = %d, want %d eligible landings", sync.Eligible, capLandings+1)
	}
	if sync.Managed != capLandings+1 {
		t.Fatalf("capacity limited discovery: %+v", sync)
	}

	before, err := stack.store.ListNodeAccessLandings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(before) != capLandings+1 {
		t.Fatalf("landings before measure = %d, want all", len(before))
	}
	beforeKeys := map[domain.NodeKey]bool{}
	for _, l := range before {
		beforeKeys[l.LandingNodeKey] = true
	}
	if !beforeKeys[domain.NodeKey(keyPinned)] {
		t.Fatalf("protected pinned landing %s missing at cap: %v", keyPinned, beforeKeys)
	}
	beforeLanding, err := stack.store.GetNodeAccessLanding(ctx, domain.NodeKey(keyPinned))
	if err != nil {
		t.Fatal(err)
	}
	beforePaths, err := stack.store.ListNodeAccessPaths(ctx, domain.NodeKey(keyPinned))
	if err != nil {
		t.Fatal(err)
	}
	if len(beforePaths) != 1 || beforePaths[0].Tag != domain.NodeOutboundTag(domain.NodeKey(keyPinned)) {
		t.Fatalf("protected landing paths before scan = %v, want only direct", beforePaths)
	}

	resp, body := e.do(http.MethodPost, fmt.Sprintf("/api/v1/nodes/%s/access/measure", keyPinned), nil, nil)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("measure at cap status=%d body=%s", resp.StatusCode, body)
	}
	op := e.waitOperation(resp.Header.Get("Location"))
	result := mustMap(t, op["result"], "result")
	if result["node_key"] != keyPinned {
		t.Fatalf("measure result node_key = %v, want %s", result["node_key"], keyPinned)
	}
	if result["managed"] != true {
		t.Fatalf("measure at cap result managed = %v, want true (existing landing)", result["managed"])
	}
	if result["created"] == true {
		t.Fatalf("measure at cap created a new landing: %v", result)
	}
	t.Logf("result=%v", op["result"])

	after, err := stack.store.ListNodeAccessLandings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != len(before) {
		t.Fatalf("measure changed landing count: %d -> %d", len(before), len(after))
	}
	afterKeys := map[domain.NodeKey]bool{}
	for _, l := range after {
		afterKeys[l.LandingNodeKey] = true
	}
	if !afterKeys[domain.NodeKey(keyPinned)] {
		t.Fatalf("manual measure at cap evicted the protected landing %s", keyPinned)
	}
	for key := range beforeKeys {
		if !afterKeys[key] {
			t.Fatalf("manual measure at cap evicted existing landing %s (before=%d after=%d)", key, len(before), len(after))
		}
	}
	afterLanding, err := stack.store.GetNodeAccessLanding(ctx, domain.NodeKey(keyPinned))
	if err != nil {
		t.Fatal(err)
	}
	if afterLanding.Revision != beforeLanding.Revision {
		t.Fatalf("manual measure changed landing revision: %q -> %q", beforeLanding.Revision, afterLanding.Revision)
	}
	afterPaths, err := stack.store.ListNodeAccessPaths(ctx, domain.NodeKey(keyPinned))
	if err != nil {
		t.Fatal(err)
	}
	if len(afterPaths) != len(beforePaths) {
		t.Fatalf("manual measure at cap changed protected landing paths: %d -> %d", len(beforePaths), len(afterPaths))
	}
	// Publish the pinned relay, then add a third, initially unknown landing.
	// Simulated samples make the winner deterministic; the engine, storage,
	// HTTP import and port decisions are real. The clock never advances.
	poolRelayKey := domain.NodeKey(keys["local-001"])
	// Slow the pinned landing's current direct path to 700ms so the comparison
	// threshold triggers relay optimization. The new relay pool is ordered by
	// measured latency only (no 400ms admission or bad-sample retirement).
	slow := int64(700)
	for i := 0; i < 2; i++ {
		if ok, err := stack.store.SetNodeAccessPathSample(ctx, domain.NodeKey(keyPinned), domain.NodeOutboundTag(domain.NodeKey(keyPinned)), &slow, clock.Now()); err != nil || !ok {
			t.Fatalf("slow pinned path sample: ok=%v err=%v", ok, err)
		}
		if _, err := stack.app.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		clock.Advance(2 * time.Minute)
	}
	if _, err := stack.app.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	factory := func(context.Context, app.EngineInput) (app.Prober, func(), error) {
		return relayScanTestProber(func(_ context.Context, target app.ProbeTarget, _ app.ProbeOptions) (app.ProbeOutcome, error) {
			ms := int64(700)
			if target.Tag == domain.NodeOutboundTag(poolRelayKey) {
				ms = 100 // one fast relay (<400ms) to seed and hold the pool
			} else if target.Tag != domain.NodeOutboundTag(target.NodeKey) {
				ms = 35
			}
			return app.ProbeOutcome{Target: target, At: clock.Now(), OK: true, LatencyMS: ms}, nil
		}), func() {}, nil
	}
	stop := startE2ERelayScans(t, ctx, stack, factory)
	defer stop()
	waitE2ERelayOptimized(t, ctx, stack, keyPinned)
	extra := newRewriteSOCKSServer(t, nil, 0)
	more := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("proxies:\n" + proxyYAML("additional", extra.addr)))
	}))
	defer more.Close()
	add := e.doOK(http.MethodPost, "/api/v1/sources", map[string]any{"name": "additional", "url": more.URL, "enabled": true, "schedule": map[string]any{"interval_seconds": 3600}}, nil, http.StatusCreated)
	refresh, _ := e.do(http.MethodPost, fmt.Sprintf("/api/v1/sources/%d/refresh", int64(mustNumber(t, add["id"], "source.id"))), nil, map[string]string{"Idempotency-Key": "cap-add"})
	e.waitOperation(refresh.Header.Get("Location"))
	var added domain.NodeKey
	configs, err := stack.store.ListNodeConfigs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, cfg := range configs {
		if cfg.Name == "additional" {
			added = cfg.Key
		}
	}
	if added == "" {
		t.Fatal("new landing missing")
	}
	if _, err := stack.app.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		v, err := stack.app.NodeAccess.View(ctx, added)
		// At capacity the comparison still runs (one winning transit candidate is
		// visible) but production publishes only the direct path: the view waits
		// on capacity instead of reporting the transit best as current.
		if err == nil && v.WaitingReason == app.NodeAccessWaitCapacity && v.PathsUpdatedAt != nil && v.Current != nil && v.Current.Direct && len(v.Candidates) == 1 && v.Candidates[0].LatencyMS != nil && *v.Candidates[0].LatencyMS == 35 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("new landing not measured at capacity: %+v err=%v", v, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	e.patchNode(string(added), map[string]any{"tags": []string{"extra"}})
	filtered := e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{"name": "extra-gate", "port": freePort(t), "filter": map[string]any{"tags": []string{"extra"}, "max_latency_ms": 100}}, nil, http.StatusCreated)
	id := int64(mustNumber(t, filtered["id"], "entry.id"))
	nodeAccessWaitEntryRunning(t, e, id)
	waitStable()
	if d, err := stack.mgr.Decide(id, ""); err == nil {
		t.Fatalf("unpublished relay admitted: %+v", d)
	}
	eff := stack.mgr.RoutingView().Effective
	// The pinned landing keeps its published relay path; the over-capacity
	// landing publishes only its direct path, whose effective latency comes
	// from a path sample only (none is committed for a capped landing).
	if !eff[domain.NodeKey(keyPinned)].Transit || eff[added].Transit || eff[added].LatencyMS != nil || eff[added].LatencyFresh {
		t.Fatalf("unexpected effective paths: %+v", eff)
	}
}

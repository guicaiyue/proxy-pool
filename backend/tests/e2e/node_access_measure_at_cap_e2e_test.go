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

// TestNodeAccessMeasureExistingAtCap exercises the landing cap for real: the
// stack is wired with Deps.NodeAccessMaxLandings = 64, the fixture imports 65
// eligible nodes, and one of them is pinned by a node-bound account so its
// landing is protected demand. Reconcile must materialize exactly 64 landings
// and report the 65th as capped, the protected landing must survive, and a
// manual measure of an existing landing at the cap must succeed without
// creating a 65th landing or evicting any existing one.
func TestNodeAccessMeasureExistingAtCap(t *testing.T) {
	const capLandings = 64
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
		seedFailoverNode(t, stack.store, key, "203.0.113.1", "jp", 300)
		if err := stack.store.SetNodeQualityState(ctx, domain.NodeQualityState{NodeKey: domain.NodeKey(key), Tier: domain.NodeTierNormal, QualityScore: 90, UpdatedAt: clock.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	if err := stack.app.Catalog.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	// Pin one landing with a node-bound account: its demand protects the
	// landing row from the cap's delete/evict path.
	keyPinned := keys["local-000"]
	if keyPinned == "" {
		t.Fatalf("fixture node local-000 missing from %v", keys)
	}
	pinnedPort := freePort(t)
	pinnedEntry := e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{
		"name": "e2e-at-cap-pinned",
		"port": pinnedPort,
	}, nil, http.StatusCreated)
	pinnedEntryID := int64(mustNumber(t, pinnedEntry["id"], "entry.id"))
	e.doOK(http.MethodPost, fmt.Sprintf("/api/v1/entries/%d/accounts", pinnedEntryID), map[string]any{
		"username": "pinned",
		"target":   map[string]any{"node_key": keyPinned},
	}, nil, http.StatusCreated)
	nodeAccessWaitEntryRunning(t, e, pinnedEntryID)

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
	if len(sync.Capped) != 1 {
		t.Fatalf("Reconcile capped = %v, want exactly one landing over the %d cap", sync.Capped, capLandings)
	}
	for _, capped := range sync.Capped {
		if capped == domain.NodeKey(keyPinned) {
			t.Fatalf("Reconcile capped the protected pinned landing %s: %v", keyPinned, sync.Capped)
		}
	}

	before, err := stack.store.ListNodeAccessLandings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(before) != capLandings {
		t.Fatalf("landings after Reconcile = %d, want cap %d", len(before), capLandings)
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
	if len(beforePaths) != domain.NodeAccessCandidateLimit {
		t.Fatalf("protected landing paths = %d, want %d", len(beforePaths), domain.NodeAccessCandidateLimit)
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
	if len(after) != capLandings {
		t.Fatalf("landings after measure at cap = %d, want cap %d", len(after), capLandings)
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
	t.Logf("before=%d after=%d requested=%s capped=%v response=%d", len(before), len(after), keyPinned, sync.Capped, resp.StatusCode)
}

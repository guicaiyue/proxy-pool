//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestPortPoolNodeAccessPathMeasurementKeepsBindingAndRoute enables the
// custom-port pool, account failover and node-access path optimization in one
// real stack (SQLite + source + sing-box runtime + HTTP API + real SOCKS
// upstreams). It reproduces the review's cross-feature failure mode:
//
//   - port-pool entry admits landings L (direct 300ms) and M (450ms).
//   - alice is bound to L; NodeAccess creates L's managed chain.
//   - until the managed candidate has its first sample, L's effective path
//     must reuse the fresh direct evidence: the route stays usable and the
//     failover allocator must not rebind alice to M.
//   - real tier probe scheduling measures A→L; the managed path then takes
//     over without interrupting traffic (both connections succeed) and the
//     account remains bound to L with no switch history.
func TestPortPoolNodeAccessPathMeasurementKeepsBindingAndRoute(t *testing.T) {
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
	targetPort := target.Listener.Addr().(*net.TCPAddr).Port

	// Landing L's direct listener is slow; transit A rewrites L's configured
	// address to L's fast listener. M is only a competing landing for the
	// failover pool, with a slower seeded health latency.
	upLDirect := newRewriteSOCKSServer(t, nil, 150*time.Millisecond)
	upLFast := newRewriteSOCKSServer(t, nil, 0)
	upM := newRewriteSOCKSServer(t, nil, 20*time.Millisecond)
	upA := newRewriteSOCKSServer(t, map[string]string{upLDirect.addr: upLFast.addr}, 0)

	fixture := "proxies:\n" +
		proxyYAML("e2e-pool-transit-a", upA.addr) +
		proxyYAML("e2e-pool-landing-l", upLDirect.addr) +
		proxyYAML("e2e-pool-landing-m", upM.addr)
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
		// L direct (~150ms) exceeds 100ms; pool size 1 holds faster relay A so
		// L stays outside the pool and gets relay-optimized through A.
		"relay_pool_size":              1,
		"relay_landing_min_latency_ms": 100,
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
	keys := map[string]string{}
	for _, raw := range rawNodes {
		n := mustMap(t, raw, "snapshot node")
		keys[mustString(t, n["name"], "node.name")] = mustString(t, n["key"], "node.key")
	}
	keyA := keys["e2e-pool-transit-a"]
	keyL := keys["e2e-pool-landing-l"]
	keyM := keys["e2e-pool-landing-m"]
	if keyA == "" || keyL == "" || keyM == "" {
		t.Fatalf("imported node keys = %v", keys)
	}

	seedFailoverNode(t, stack.store, keyL, "203.0.113.1", "jp", 300)
	seedFailoverNode(t, stack.store, keyM, "203.0.113.2", "jp", 450)
	seedFailoverNode(t, stack.store, keyA, "203.0.113.3", "sg", 100)
	now := time.Now().UTC()
	if err := stack.store.SetNodeQualityState(ctx, domain.NodeQualityState{
		NodeKey: domain.NodeKey(keyL), Tier: domain.NodeTierNormal, QualityScore: 90, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := stack.app.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Catalog.Refresh: %v", err)
	}
	e.waitEngineReady("")
	stack.app.Failover.RefreshServices(ctx)
	// The effective path latency comes from the path row sample only; seed
	// each managed landing's direct path with its seeded health latency.
	syncFailoverPathSamples(t, stack, keyA, keyL, keyM)

	entryPort := freePort(t)
	entry := e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{
		"name": "e2e-port-pool-node-access",
		"port": entryPort,
		"filter": map[string]any{
			"countries":      []string{"jp"},
			"max_latency_ms": 500,
		},
		"failover": map[string]any{"rank_by": "latency"},
	}, nil, http.StatusCreated)
	entryID := int64(mustNumber(t, entry["id"], "entry.id"))
	nodeAccessWaitEntryRunning(t, e, entryID)

	acc := e.doOK(http.MethodPost, fmt.Sprintf("/api/v1/entries/%d/accounts", entryID), map[string]any{
		"username": "alice", "enabled": true,
		"target": map[string]any{"node_key": keyL},
	}, nil, http.StatusCreated)
	accID := int64(mustNumber(t, acc["id"], "account.id"))
	_, pass := nodeAccessReveal(t, e, entryID, accID)
	if err := stack.app.Failover.Reconcile(ctx); err != nil {
		t.Fatalf("initial Failover.Reconcile: %v", err)
	}
	if got := accountTargetNode(t, listFailoverAccounts(t, e, entryID)[0]); got != keyL {
		t.Fatalf("initial account target = %q, want %s", got, keyL)
	}

	// Background discovery covers every eligible landing (L, M and transit A);
	// L is pinned by alice's binding and must have a managed chain.
	sync1, err := stack.app.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatalf("NodeAccess.Reconcile: %v", err)
	}
	if sync1.Eligible != 3 {
		t.Fatalf("NodeAccess.Reconcile eligible = %d, want all 3 enabled source-backed landings", sync1.Eligible)
	}
	if nodeAccessLandingByKey(t, nodeAccessListLandings(t, e), keyL) == nil {
		t.Fatalf("NodeAccess.Reconcile created = %v, want managed chain for %s", sync1.Created, keyL)
	}
	e.waitEngineReady("")

	// The landing keeps its direct path sample (300ms) so far; the managed
	// candidate comparison has not run yet. L is still the same direct path
	// alice already uses; its fresh 300ms path sample must keep both the route
	// and the binding alive (M at 450ms must not win).
	if err := stack.app.Failover.Reconcile(ctx); err != nil {
		t.Fatalf("Failover.Reconcile before measurement: %v", err)
	}
	view := stack.mgr.RoutingView()
	ep := view.Effective[domain.NodeKey(keyL)]
	if !ep.Usable || !ep.LatencyFresh || ep.LatencyMS == nil || *ep.LatencyMS != 300 {
		t.Fatalf("effective L before candidate comparison = %+v, want usable fresh 300ms direct path sample", ep)
	}
	decision, derr := stack.mgr.Decide(entryID, "alice")
	if derr != nil || decision.Node != domain.NodeKey(keyL) {
		t.Fatalf("decision before measurement = %+v err=%v, want %s", decision, derr, keyL)
	}
	if got := accountTargetNode(t, listFailoverAccounts(t, e, entryID)[0]); got != keyL {
		t.Fatalf("account target after failover reconcile before measurement = %q, want %s", got, keyL)
	}
	switches, err := stack.store.ListAccountFailoverSwitches(ctx, accID, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(switches) != 0 {
		t.Fatalf("unexpected failover switch before path measurement: %+v", switches)
	}

	// Traffic still works while the managed path has no sample yet.
	proxyAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(entryPort))
	echoBefore := echoHits.Load()
	if body := httpConnectGetBasicAuth(t, proxyAddr, "127.0.0.1", targetPort, "alice", pass); !strings.Contains(body, "echo-ok") {
		t.Fatalf("pre-measurement traffic through port pool failed: %q", body)
	}
	preConn := latestPoolConnection(t, e, entryID, "alice")
	preRoute := mustMap(t, preConn["route"], "pre route")
	if preRoute["node_key"] != keyL {
		t.Fatalf("pre-measurement route node_key = %v, want %s", preRoute["node_key"], keyL)
	}
	if echoHits.Load() != echoBefore+1 {
		t.Fatalf("pre-measurement echo hits = %d, want %d", echoHits.Load(), echoBefore+1)
	}

	stop := startE2ERelayScans(t, ctx, stack)
	waitE2ERelayOptimized(t, ctx, stack, keyL)
	stop()
	// The commit publishes the new tag before the serving generation swaps, so a
	// one-shot view right after the scan can report pending_engine. The invariant
	// is that the path becomes current once the engine serves it, so poll.
	var access map[string]any
	deadline := time.Now().Add(15 * time.Second)
	for {
		access = nodeAccessGet(t, e, keyL)
		if nodeAccessPathIs(access, keyA, keyL) {
			break
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			t.Fatalf("managed path A→L did not become current after scan: %v", access)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if latencyHits.Load() == 0 {
		t.Fatal("managed candidate probes never reached the local target")
	}
	t.Logf("managed path converged: hops=%v reason=%v latency_hits=%d", access["current"].(map[string]any)["hops"], access["reason_code"], latencyHits.Load())

	// The allocator evaluates again after measurement: same landing, same
	// direct path (now managed), so the account must stay on L.
	if err := stack.app.Failover.Reconcile(ctx); err != nil {
		t.Fatalf("Failover.Reconcile after measurement: %v", err)
	}
	accounts := listFailoverAccounts(t, e, entryID)
	if len(accounts) != 1 || accountTargetNode(t, accounts[0]) != keyL {
		t.Fatalf("account after measurement = %v, want alice on %s", accounts, keyL)
	}
	switches, err = stack.store.ListAccountFailoverSwitches(ctx, accID, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(switches) != 0 {
		t.Fatalf("failover switched account after path measurement: %+v", switches)
	}

	// Traffic after measurement goes through the managed path without a gap.
	if body := httpConnectGetBasicAuth(t, proxyAddr, "127.0.0.1", targetPort, "alice", pass); !strings.Contains(body, "echo-ok") {
		t.Fatalf("post-measurement traffic through managed path failed: %q", body)
	}
	postConn := latestPoolConnection(t, e, entryID, "alice")
	postRoute := mustMap(t, postConn["route"], "post route")
	if postRoute["node_key"] != keyL || postRoute["managed"] != true {
		t.Fatalf("post-measurement route = %v, want managed landing %s", postRoute, keyL)
	}
	if echoHits.Load() != echoBefore+2 {
		t.Fatalf("total echo hits = %d, want %d (both connections succeeded)", echoHits.Load(), echoBefore+2)
	}
	if got := accountTargetNode(t, listFailoverAccounts(t, e, entryID)[0]); got != keyL {
		t.Fatalf("account target after managed traffic = %q, want %s", got, keyL)
	}
	t.Logf("pre route managed=%v node=%v; post route managed=%v hops=%v tag=%v; account target=%s",
		preRoute["managed"], preRoute["node_key"], postRoute["managed"], postRoute["hops"], postRoute["tag"], keyL)
}

// latestPoolConnection returns the newest connection record for one entry and
// username, regardless of whether its route was direct or managed.
func latestPoolConnection(t *testing.T, e *env, entryID int64, username string) map[string]any {
	t.Helper()
	res := e.doOK(http.MethodGet, "/api/v1/connections", nil, nil, http.StatusOK)
	items := nodeAccessMapItems(t, res["items"], "connections.items")
	var match map[string]any
	var matchID uint64
	for _, item := range items {
		if int64(mustNumber(t, item["entry_id"], "connection.entry_id")) != entryID {
			continue
		}
		if user, _ := item["username"].(string); user != username {
			continue
		}
		id := uint64(mustNumber(t, item["id"], "connection.id"))
		if match == nil || id > matchID {
			match = item
			matchID = id
		}
	}
	if match == nil {
		t.Fatalf("no connection for entry %d username %q (items=%v)", entryID, username, items)
	}
	return match
}

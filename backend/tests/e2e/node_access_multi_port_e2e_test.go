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

// TestNodeAccessEnginePublishKeepsLooserPortDialable pins the multi-limit
// engine-publish path end to end. One landing has a 300ms direct path and a
// 120ms transit A→L path. A 200ms port must admit and actually dial it; a
// 100ms port on the same landing must still reject it, and the engine
// generation published after the managed path is measured must keep that
// distinction rather than losing the landing for the looser port.
func TestNodeAccessEnginePublishKeepsLooserPortDialable(t *testing.T) {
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

	upLDirect := newRewriteSOCKSServer(t, nil, 300*time.Millisecond)
	upLFast := newRewriteSOCKSServer(t, nil, 0)
	upM := newRewriteSOCKSServer(t, nil, 0)
	upA := newRewriteSOCKSServer(t, map[string]string{upLDirect.addr: upLFast.addr}, 120*time.Millisecond)

	fixture := "proxies:\n" +
		proxyYAML("e2e-mp-transit-a", upA.addr) +
		proxyYAML("e2e-mp-landing-l", upLDirect.addr) +
		proxyYAML("e2e-mp-landing-m", upM.addr)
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
	keys := map[string]string{}
	for _, raw := range rawNodes {
		n := mustMap(t, raw, "snapshot node")
		keys[mustString(t, n["name"], "node.name")] = mustString(t, n["key"], "node.key")
	}
	keyA := keys["e2e-mp-transit-a"]
	keyL := keys["e2e-mp-landing-l"]
	keyM := keys["e2e-mp-landing-m"]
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

	port200 := freePort(t)
	entry200 := e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{
		"name": "e2e-mp-200", "port": port200, "mode": "specify",
		"filter":   map[string]any{"countries": []string{"jp"}, "max_latency_ms": 200},
		"failover": map[string]any{"rank_by": "latency"},
	}, nil, http.StatusCreated)
	entry200ID := int64(mustNumber(t, entry200["id"], "entry200.id"))
	port100 := freePort(t)
	entry100 := e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{
		"name": "e2e-mp-100", "port": port100, "mode": "specify",
		"filter":   map[string]any{"countries": []string{"jp"}, "max_latency_ms": 100},
		"failover": map[string]any{"rank_by": "latency"},
	}, nil, http.StatusCreated)
	entry100ID := int64(mustNumber(t, entry100["id"], "entry100.id"))
	nodeAccessWaitEntryRunning(t, e, entry200ID)
	nodeAccessWaitEntryRunning(t, e, entry100ID)

	if _, err := stack.app.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatalf("NodeAccess.Reconcile: %v", err)
	}
	e.waitEngineReady("")
	// Run the real T2 tier probes until the managed A→L path is measured and
	// published as the landing's current path.
	t2Tick := domain.NodeChainTierTick(domain.NodeTierT2)
	ticksPerRound := int(domain.NodeChainTierInterval(domain.NodeTierT2) / t2Tick)
	if ticksPerRound < 1 {
		ticksPerRound = 1
	}
	var access map[string]any
	converged := false
	for round := 0; round < 12 && !converged; round++ {
		for tick := 0; tick < ticksPerRound; tick++ {
			clock.Advance(t2Tick)
			if err := stack.app.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierT2); err != nil {
				t.Fatalf("ProbeNodeChainsForTier(T2): %v", err)
			}
		}
		access = nodeAccessGet(t, e, keyL)
		cur, _ := access["current"].(map[string]any)
		hops, _ := cur["hops"].([]any)
		converged = len(hops) == 2 && hops[0] == keyA && hops[1] == keyL
	}
	if !converged {
		t.Fatalf("managed path A→L did not become current: %v", access)
	}
	if err := stack.app.Failover.Reconcile(ctx); err != nil {
		t.Fatalf("Failover.Reconcile after measurement: %v", err)
	}
	view := stack.mgr.RoutingView()
	ep := view.Effective[domain.NodeKey(keyL)]
	if !ep.Usable || !ep.LatencyFresh || ep.LatencyMS == nil {
		t.Fatalf("effective L after measurement = %+v", ep)
	}
	latency := *ep.LatencyMS
	if latency > 200 || latency <= 100 {
		t.Fatalf("effective L latency = %dms, want the 100-200ms band (200 port admits, 100 rejects)", latency)
	}

	// After the engine publishes the managed path, the 200ms port admits L
	// and the 100ms port still rejects it.
	cand200 := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/entries/%d/candidates", entry200ID), nil, nil, http.StatusOK)
	if !entryCandidatesHave(t, cand200, keyL) {
		t.Fatalf("200ms port candidates missing %s after engine publish: %v", keyL, cand200)
	}
	cand100 := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/entries/%d/candidates", entry100ID), nil, nil, http.StatusOK)
	if entryCandidatesHave(t, cand100, keyL) {
		t.Fatalf("100ms port candidates still include over-limit landing %s: %v", keyL, cand100)
	}
	acc200 := e.doOK(http.MethodPost, fmt.Sprintf("/api/v1/entries/%d/accounts", entry200ID), map[string]any{
		"username": "alice", "enabled": true,
		"target": map[string]any{"kind": "node", "node_key": keyL},
	}, nil, http.StatusCreated)
	acc200ID := int64(mustNumber(t, acc200["id"], "acc200.id"))
	_, pass200 := nodeAccessReveal(t, e, entry200ID, acc200ID)
	if err := stack.app.Failover.Reconcile(ctx); err != nil {
		t.Fatalf("Failover.Reconcile after account: %v", err)
	}
	// 200ms port: the account is admitted and the real listener dials L via A.
	proxy200 := net.JoinHostPort("127.0.0.1", strconv.Itoa(port200))
	if body := httpConnectGetBasicAuth(t, proxy200, "127.0.0.1", targetPort, "alice", pass200); !strings.Contains(body, "echo-ok") {
		t.Fatalf("200ms port dial failed: %q", body)
	}
	// 100ms port: binding the same landing is refused by the candidate pool,
	// so the over-limit landing cannot be dialed through this port at all.
	resp100, data100 := e.do(http.MethodPost, fmt.Sprintf("/api/v1/entries/%d/accounts", entry100ID), map[string]any{
		"username": "bob", "enabled": true,
		"target": map[string]any{"kind": "node", "node_key": keyL},
	}, nil)
	if resp100.StatusCode != http.StatusBadRequest {
		t.Fatalf("100ms port accepted over-limit landing target: status=%d body=%s", resp100.StatusCode, data100)
	}
	t.Logf("effective=%dms; 200ms candidates include L and real dial returned echo-ok; 100ms candidates exclude L and binding target L rejected 400", latency)
	if nodeAccessChainByLanding(t, nodeAccessListChains(t, e, true), keyL) == nil {
		t.Fatal("managed chain for the landing disappeared after engine publish")
	}
}

func entryCandidatesHave(t *testing.T, payload map[string]any, nodeKey string) bool {
	t.Helper()
	items := nodeAccessMapItems(t, payload["items"], "candidates.items")
	for _, item := range items {
		if key, _ := item["node_key"].(string); key == nodeKey {
			return true
		}
	}
	return false
}

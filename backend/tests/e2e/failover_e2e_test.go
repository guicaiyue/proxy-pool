//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/httpapi"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/probe"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/singbox"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/source"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/store"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
	"github.com/guicaiyue/proxy-pool/backend/internal/entry"
	"github.com/guicaiyue/proxy-pool/backend/internal/runtime"
)

// openFailoverStack composes the real adapters like cmd/poold on an explicit
// data dir, so a test can close the stack and reopen the same SQLite database
// to exercise restart behaviour.
func openFailoverStack(t *testing.T, clock app.Clock, dataDir string) (*e2eStack, func()) {
	t.Helper()
	if dataDir == "" {
		dataDir = t.TempDir()
	}
	st, err := store.Open(dataDir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	bus := app.NewHub(clock, st)
	mgr := runtime.NewManager(singbox.NewBuilder(), runtime.Options{})
	entryMgr := entry.NewManager(mgr, entryDial(mgr), entry.Options{})
	prober := &probe.Prober{Dialers: &probe.RuntimeDialers{Nodes: mgr, Tags: mgr}}
	a, err := app.New(app.Deps{
		Clock:     clock,
		Store:     st,
		Fetcher:   &source.Fetcher{AllowFiles: true},
		Converter: &source.Converter{},
		Engine:    mgr,
		Listeners: entryMgr,
		Prober:    prober,
		Bus:       bus,
	})
	if err != nil {
		_ = st.Close()
		t.Fatalf("app.New: %v", err)
	}
	token := "e2e-admin-token"
	apiSrv, err := httpapi.New(httpapi.Deps{App: a, Clock: clock, AdminToken: token, Version: "e2e"})
	if err != nil {
		_ = a.Close(context.Background())
		_ = st.Close()
		t.Fatalf("httpapi.New: %v", err)
	}
	httpSrv := httptest.NewServer(apiSrv.Handler())
	closeFn := func() {
		httpSrv.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = a.Close(ctx)
		_ = st.Close()
	}
	e := &env{t: t, baseURL: httpSrv.URL, token: token, http: &http.Client{Timeout: 20 * time.Second}}
	return &e2eStack{env: e, app: a, mgr: mgr, store: st}, closeFn
}

// importFailoverNodes imports one socks5 node per name from a local
// subscription. The fake SOCKS upstreams are never dialled unless a test
// explicitly forwards traffic; exit IPs and health are seeded through the
// store exactly where a geo probe / health probe would write them.
func importFailoverNodes(t *testing.T, e *env, names []string) map[string]string {
	t.Helper()
	var b strings.Builder
	b.WriteString("proxies:\n")
	for _, name := range names {
		up := newFakeSOCKSServer(t)
		b.WriteString(proxyYAML(name, up.addr))
	}
	fixture := b.String()
	sub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/clash.yaml" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/yaml")
		_, _ = w.Write([]byte(fixture))
	}))
	t.Cleanup(sub.Close)
	src := e.doOK(http.MethodPost, "/api/v1/sources", map[string]any{
		"name":     "e2e-failover-fixture",
		"url":      sub.URL + "/clash.yaml",
		"enabled":  true,
		"schedule": map[string]any{"interval_seconds": 3600},
	}, nil, http.StatusCreated)
	srcID := int64(mustNumber(t, src["id"], "source.id"))
	resp, data := e.do(http.MethodPost, fmt.Sprintf("/api/v1/sources/%d/refresh", srcID), nil,
		map[string]string{"Idempotency-Key": "e2e-failover-refresh-1"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("source refresh = %d: %s", resp.StatusCode, data)
	}
	if op := e.waitOperation(resp.Header.Get("Location")); op["kind"] != "source.refresh" {
		t.Fatalf("source refresh kind = %v", op["kind"])
	}
	snap := e.doOK(http.MethodGet, "/api/v1/snapshot", nil, nil, http.StatusOK)
	keys := map[string]string{}
	for _, raw := range snap["nodes"].([]any) {
		n := mustMap(t, raw, "snapshot node")
		keys[mustString(t, n["name"], "node.name")] = mustString(t, n["key"], "node.key")
	}
	for _, name := range names {
		if keys[name] == "" {
			t.Fatalf("imported node keys missing %s: %v", name, keys)
		}
	}
	return keys
}

func seedFailoverNode(t *testing.T, st *store.Store, key, exitIP, country string, latencyMS int64) {
	t.Helper()
	ctx := context.Background()
	now := time.Now().UTC()
	if err := st.PutNodeProfile(ctx, domain.NodeKey(key), domain.NodeProfile{
		ExitIP: exitIP, Country: country, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("PutNodeProfile(%s): %v", key, err)
	}
	if _, err := st.UpdateNodeHealth(ctx, domain.NodeKey(key), func(h *domain.Health) error {
		v := latencyMS
		h.LatencyMS = &v
		h.CheckedAt = &now
		h.FailStreak = 0
		h.DisabledUntil = nil
		return nil
	}); err != nil {
		t.Fatalf("UpdateNodeHealth(%s): %v", key, err)
	}
	if err := st.SetNodeQualityState(ctx, domain.NodeQualityState{
		NodeKey: domain.NodeKey(key), Tier: domain.NodeTierHigh, QualityScore: 90, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("SetNodeQualityState(%s): %v", key, err)
	}
}

// syncFailoverPathSamples copies each seeded node health latency onto the
// landing's direct path sample and republishes the policy. The simplified
// model carries the effective path latency on the path row only; node health
// latency no longer feeds a managed landing's effective path, so admission and
// failover decisions (which gate on the effective path sample) need it here.
func syncFailoverPathSamples(t *testing.T, stack *e2eStack, keys ...string) {
	t.Helper()
	ctx := context.Background()
	if _, err := stack.app.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatalf("NodeAccess.Reconcile for path samples: %v", err)
	}
	health, err := stack.store.GetHealthIndex(ctx)
	if err != nil {
		t.Fatalf("GetHealthIndex: %v", err)
	}
	now := time.Now().UTC()
	for _, key := range keys {
		k := domain.NodeKey(key)
		h, ok := health[k]
		if !ok || h.LatencyMS == nil {
			continue
		}
		sampled, err := stack.store.SetNodeAccessPathSample(ctx, k, domain.NodeOutboundTag(k), h.LatencyMS, now)
		if err != nil {
			t.Fatalf("SetNodeAccessPathSample(%s): %v", key, err)
		}
		if !sampled {
			t.Fatalf("landing %s has no direct path row for its sample", key)
		}
	}
	if err := stack.app.Catalog.PublishPolicy(ctx); err != nil {
		t.Fatalf("Catalog.PublishPolicy after path samples: %v", err)
	}
	stack.env.waitEngineReady("")
}

// setFailoverNodeLatency rewrites one node's health latency and republishes
// the catalog and service index, so admission and failover decisions observe
// the change. Tests create a qualified binding first and then degrade its
// target instead of creating an account directly on an over-limit node.
func setFailoverNodeLatency(t *testing.T, stack *e2eStack, key, exitIP, country string, latencyMS int64) {
	t.Helper()
	seedFailoverNode(t, stack.store, key, exitIP, country, latencyMS)
	syncFailoverPathSamples(t, stack, key)
	if err := stack.app.Catalog.Refresh(context.Background()); err != nil {
		t.Fatalf("Catalog.Refresh after latency change: %v", err)
	}
	stack.env.waitEngineReady("")
	stack.app.Failover.RefreshServices(context.Background())
}

func putFailoverReachability(t *testing.T, st *store.Store, key, exitIP, exitCountry string, at time.Time, pass ...string) {
	t.Helper()
	items := make([]domain.ReachabilityItem, 0, len(domain.BuiltinServiceKeys))
	passed := map[string]bool{}
	for _, p := range pass {
		passed[strings.ToLower(p)] = true
	}
	for _, svc := range domain.BuiltinServiceKeys {
		status := domain.ReachabilityFail
		if passed[svc] {
			status = domain.ReachabilityPass
		}
		items = append(items, domain.ReachabilityItem{Target: svc, Name: svc, Status: status})
	}
	status := domain.ReachabilityFail
	if len(pass) == len(domain.BuiltinServiceKeys) {
		status = domain.ReachabilityPass
	}
	if err := st.PutNodeReachability(context.Background(), domain.NodeReachability{
		NodeKey: domain.NodeKey(key), CheckedAt: at, Status: status, Items: items,
		ExitIP: exitIP, ExitCountry: exitCountry,
	}); err != nil {
		t.Fatalf("PutNodeReachability(%s): %v", key, err)
	}
}

func createFailoverEntry(t *testing.T, e *env, name string, filter map[string]any, failover map[string]any) int64 {
	t.Helper()
	resp := e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{
		"name":     name,
		"port":     freePort(t),
		"filter":   filter,
		"failover": failover,
	}, nil, http.StatusCreated)
	id := int64(mustNumber(t, resp["id"], "entry.id"))
	nodeAccessWaitEntryRunning(t, e, id)
	return id
}

func createFailoverAccount(t *testing.T, e *env, entryID int64, username, nodeKey string) int64 {
	t.Helper()
	acc := e.doOK(http.MethodPost, fmt.Sprintf("/api/v1/entries/%d/accounts", entryID), map[string]any{
		"username": username,
		"enabled":  true,
		"target":   map[string]any{"node_key": nodeKey},
	}, nil, http.StatusCreated)
	return int64(mustNumber(t, acc["id"], "account.id"))
}

func listFailoverAccounts(t *testing.T, e *env, entryID int64) []map[string]any {
	t.Helper()
	out := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/entries/%d/accounts", entryID), nil, nil, http.StatusOK)
	raw, _ := out["items"].([]any)
	items := make([]map[string]any, 0, len(raw))
	for _, r := range raw {
		items = append(items, mustMap(t, r, "account"))
	}
	return items
}

func accountTargetNode(t *testing.T, acc map[string]any) string {
	t.Helper()
	target, ok := acc["target"].(map[string]any)
	if !ok {
		return ""
	}
	s, _ := target["node_key"].(string)
	return s
}

// waitFailoverTargets polls the accounts API until every account is bound to a
// node satisfying pred. Reconciliation triggered by a write runs asynchronously,
// so assertions must wait for its outcome instead of racing it.
func waitFailoverTargets(t *testing.T, e *env, entryID int64, pred func(target string) bool) []map[string]any {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var accounts []map[string]any
	for {
		accounts = listFailoverAccounts(t, e, entryID)
		ok := len(accounts) > 0
		for _, a := range accounts {
			if !pred(accountTargetNode(t, a)) {
				ok = false
				break
			}
		}
		if ok {
			return accounts
		}
		if time.Now().After(deadline) {
			t.Fatalf("accounts did not reach expected targets: %v", accounts)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestFailoverE2EServiceGateAndReconcile drives the real store, runtime and
// HTTP API: a port pool gated by the openai service only lists and switches
// to nodes with a fresh passing reachability result; an expired result stops
// the switch and marks the account waiting; the original node's recovery does
// not drag a healthy account back.
func TestFailoverE2EServiceGateAndReconcile(t *testing.T) {
	stack, closeFn := openFailoverStack(t, wallClock{}, "")
	defer closeFn()
	e := stack.env
	ctx := context.Background()

	keys := importFailoverNodes(t, e, []string{"fa-bad", "fa-good", "fa-alt"})
	bad, good, alt := keys["fa-bad"], keys["fa-good"], keys["fa-alt"]
	// Bind first while the node is admissible, then make it slow below.
	seedFailoverNode(t, stack.store, bad, "203.0.113.1", "jp", 120)
	seedFailoverNode(t, stack.store, good, "203.0.113.2", "jp", 120)
	seedFailoverNode(t, stack.store, alt, "203.0.113.3", "sg", 200)
	now := time.Now().UTC()
	putFailoverReachability(t, stack.store, good, "203.0.113.2", "jp", now, "openai")
	// The current node must also carry a fresh result for the required service:
	// a missing service result on the current binding is waiting_data, not a
	// licence to switch. With it present, the latency trigger drives the switch.
	putFailoverReachability(t, stack.store, bad, "203.0.113.1", "jp", now, "openai")
	if err := stack.app.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Catalog.Refresh: %v", err)
	}
	e.waitEngineReady("")
	stack.app.Failover.RefreshServices(ctx)
	syncFailoverPathSamples(t, stack, bad, good, alt)

	entryID := createFailoverEntry(t, e, "e2e-failover-svc",
		map[string]any{"max_latency_ms": 300, "required_services": []string{"openai"}},
		map[string]any{"rank_by": "latency", "minimize_reuse": true})
	u1 := createFailoverAccount(t, e, entryID, "u1", bad)
	createFailoverAccount(t, e, entryID, "u2", good)
	setFailoverNodeLatency(t, stack, bad, "203.0.113.1", "jp", 700)
	if err := stack.app.Failover.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile after degrading bad: %v", err)
	}

	accounts := waitFailoverTargets(t, e, entryID, func(target string) bool { return target == good })
	if got := accountTargetNode(t, accounts[0]); got != good || accountTargetNode(t, accounts[1]) != good {
		t.Fatalf("targets = %v, want both on %s", accounts, good)
	}
	view := mustMap(t, accounts[0]["failover"], "account.failover")
	if view["status"] != "keep" {
		t.Fatalf("u1 failover status = %v, want keep", view["status"])
	}
	lastSwitch := mustMap(t, view["last_switch"], "last_switch")
	if lastSwitch["old_node_key"] != bad || lastSwitch["new_node_key"] != good || lastSwitch["reason"] != "latency_exceeded" {
		t.Fatalf("u1 last_switch = %v", lastSwitch)
	}
	if view["exit_ip"] != "203.0.113.2" {
		t.Fatalf("u1 exit_ip = %v, want 203.0.113.2", view["exit_ip"])
	}

	// The preview reflects the committed state and only lists the service-
	// passing node; alt lacks reachability evidence and is excluded.
	cands := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/entries/%d/candidates", entryID), nil, nil, http.StatusOK)
	// bad is the current binding at 700ms: it is over the 300ms admission
	// line, so it is excluded from the replacement pool even though its own
	// service result is present. alt has no result and is excluded as well.
	if cands["candidate_count"].(float64) != 1 || cands["known_exit_count"].(float64) != 1 {
		t.Fatalf("candidate counts = %v/%v, want 1/1 (good only)", cands["candidate_count"], cands["known_exit_count"])
	}
	items, _ := cands["items"].([]any)
	if len(items) != 1 || mustString(t, mustMap(t, items[0], "item")["node_key"], "node_key") != good {
		t.Fatalf("candidates = %v, want only %s", items, good)
	}
	prev := mustMap(t, cands["failover_preview"], "preview")
	if prev["switch_accounts"].(float64) != 0 || prev["keep_accounts"].(float64) != 2 {
		t.Fatalf("preview = %v, want 0 switch / 2 keep", prev)
	}

	// Expire the service result: no evidence means waiting_data, never a switch.
	putFailoverReachability(t, stack.store, good, "203.0.113.2", "jp", now.Add(-20*time.Minute), "openai")
	putFailoverReachability(t, stack.store, bad, "203.0.113.1", "jp", now.Add(-20*time.Minute), "openai")
	stack.app.Failover.RefreshServices(ctx)
	if err := stack.app.Failover.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile after expiry: %v", err)
	}
	accounts = listFailoverAccounts(t, e, entryID)
	if accountTargetNode(t, accounts[0]) != good || accountTargetNode(t, accounts[1]) != good {
		t.Fatalf("expired evidence switched accounts: %v", accounts)
	}
	view = mustMap(t, accounts[0]["failover"], "account.failover")
	if view["status"] != "waiting_data" || view["needs_retest"] != true {
		t.Fatalf("u1 view after expiry = %v, want waiting_data + needs_retest", view)
	}
	cands = e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/entries/%d/candidates", entryID), nil, nil, http.StatusOK)
	if cands["candidate_count"].(float64) != 0 {
		t.Fatalf("candidates after expiry = %v, want none", cands["candidate_count"])
	}

	// Restore evidence plus a much faster original node: a healthy account on
	// good must stay on good (< 2L), not flap back to the recovered node.
	now = time.Now().UTC()
	putFailoverReachability(t, stack.store, good, "203.0.113.2", "jp", now, "openai")
	putFailoverReachability(t, stack.store, bad, "203.0.113.1", "jp", now, "openai")
	putFailoverReachability(t, stack.store, alt, "203.0.113.3", "sg", now, "openai")
	if _, err := stack.store.UpdateNodeHealth(ctx, domain.NodeKey(bad), func(h *domain.Health) error {
		v := int64(80)
		h.LatencyMS = &v
		h.CheckedAt = &now
		h.FailStreak = 0
		h.DisabledUntil = nil
		return nil
	}); err != nil {
		t.Fatalf("UpdateNodeHealth bad: %v", err)
	}
	if err := stack.app.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Catalog.Refresh: %v", err)
	}
	e.waitEngineReady("")
	stack.app.Failover.RefreshServices(ctx)
	if err := stack.app.Failover.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile after recovery: %v", err)
	}
	accounts = listFailoverAccounts(t, e, entryID)
	if accountTargetNode(t, accounts[0]) != good || accountTargetNode(t, accounts[1]) != good {
		t.Fatalf("recovered original node dragged accounts back: %v", accounts)
	}
	switches, err := stack.store.ListAccountFailoverSwitches(ctx, u1, 10)
	if err != nil {
		t.Fatalf("ListAccountFailoverSwitches: %v", err)
	}
	if len(switches) != 1 {
		t.Fatalf("u1 switch history = %d, want exactly 1 (no flap on recovery)", len(switches))
	}
}

func countByExitGroup(t *testing.T, accounts []map[string]any, exitByNode map[string]string) map[string]int {
	t.Helper()
	out := map[string]int{}
	for _, a := range accounts {
		key := accountTargetNode(t, a)
		exit := exitByNode[key]
		if exit == "" {
			exit = "node:" + key
		}
		out[exit]++
	}
	return out
}

// TestFailoverE2ESpreadRankingAndIsolation covers the 12-account spread over
// two keys sharing one exit IP plus two independent exits (empty-pool 4/4/4),
// strict ranking when reuse minimization is off, cross-port isolation, a
// single candidate, and the unknown-IP column.
func TestFailoverE2ESpreadRankingAndIsolation(t *testing.T) {
	stack, closeFn := openFailoverStack(t, wallClock{}, "")
	defer closeFn()
	e := stack.env
	ctx := context.Background()

	names := []string{"fs-bad", "fs-c1", "fs-c2", "fs-c3", "fs-c4"}
	keys := importFailoverNodes(t, e, names)
	bad, c1, c2, c3, c4 := keys["fs-bad"], keys["fs-c1"], keys["fs-c2"], keys["fs-c3"], keys["fs-c4"]
	// c1 and c2 are different node keys behind the same exit IP: one exit group.
	seedFailoverNode(t, stack.store, bad, "203.0.113.9", "jp", 120)
	seedFailoverNode(t, stack.store, c1, "203.0.113.10", "jp", 120)
	seedFailoverNode(t, stack.store, c2, "203.0.113.10", "jp", 120)
	seedFailoverNode(t, stack.store, c3, "203.0.113.11", "jp", 120)
	seedFailoverNode(t, stack.store, c4, "203.0.113.12", "jp", 120)
	if err := stack.app.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Catalog.Refresh: %v", err)
	}
	e.waitEngineReady("")
	stack.app.Failover.RefreshServices(ctx)
	syncFailoverPathSamples(t, stack, bad, c1, c2, c3, c4)
	exitByNode := map[string]string{bad: "203.0.113.9", c1: "203.0.113.10", c2: "203.0.113.10", c3: "203.0.113.11", c4: "203.0.113.12"}

	spreadID := createFailoverEntry(t, e, "e2e-failover-spread",
		map[string]any{"max_latency_ms": 300},
		map[string]any{"rank_by": "latency", "minimize_reuse": true})
	for i := 0; i < 12; i++ {
		createFailoverAccount(t, e, spreadID, fmt.Sprintf("spread-%02d", i+1), bad)
	}
	setFailoverNodeLatency(t, stack, bad, "203.0.113.9", "jp", 700)
	if err := stack.app.Failover.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile after degrading bad: %v", err)
	}
	spreadAccounts := waitFailoverTargets(t, e, spreadID, func(target string) bool { return target != bad })
	counts := countByExitGroup(t, spreadAccounts, exitByNode)
	if len(counts) != 3 {
		t.Fatalf("spread groups = %v, want 3", counts)
	}
	for exit, n := range counts {
		if n != 4 {
			t.Fatalf("spread distribution = %v, want 4/4/4 over the three exit groups", counts)
		}
		if exit == "203.0.113.9" {
			t.Fatalf("bad exit still occupied: %v", counts)
		}
	}
	spreadTargets := map[int64]string{}
	for _, a := range spreadAccounts {
		spreadTargets[int64(mustNumber(t, a["id"], "account.id"))] = accountTargetNode(t, a)
	}

	strictID := createFailoverEntry(t, e, "e2e-failover-strict",
		map[string]any{"max_latency_ms": 300},
		map[string]any{"rank_by": "latency", "minimize_reuse": false})
	setFailoverNodeLatency(t, stack, bad, "203.0.113.9", "jp", 120)
	for i := 0; i < 4; i++ {
		createFailoverAccount(t, e, strictID, fmt.Sprintf("strict-%02d", i+1), bad)
	}
	setFailoverNodeLatency(t, stack, bad, "203.0.113.9", "jp", 700)
	if err := stack.app.Failover.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile after degrading bad for strict entry: %v", err)
	}
	strictAccounts := waitFailoverTargets(t, e, strictID, func(target string) bool { return target != bad })
	firstStrict := accountTargetNode(t, strictAccounts[0])
	for _, a := range strictAccounts {
		if got := accountTargetNode(t, a); got != firstStrict {
			t.Fatalf("strict ranking spread accounts: %v", strictAccounts)
		}
	}
	// Cross-port isolation: the second entry's reconciliation must not move
	// any account of the first entry.
	for _, a := range listFailoverAccounts(t, e, spreadID) {
		id := int64(mustNumber(t, a["id"], "account.id"))
		if got := accountTargetNode(t, a); got != spreadTargets[id] {
			t.Fatalf("entry %d account %d moved from %s to %s by another entry's reconcile", spreadID, id, spreadTargets[id], got)
		}
	}

	// A filter that admits exactly one replacement: every account lands on it.
	oneID := createFailoverEntry(t, e, "e2e-failover-one",
		map[string]any{"max_latency_ms": 300, "tags": []string{"only-c4"}},
		map[string]any{"rank_by": "latency"})
	// The tags filter needs the tag on c4; patch it through the API so the
	// catalog revision path is exercised. bad carries the tag too while it is
	// still the qualified binding, then becomes slow and leaves c4 as the only
	// admitted replacement.
	e.patchNode(c4, map[string]any{"tags": []string{"only-c4"}})
	e.patchNode(bad, map[string]any{"tags": []string{"only-c4"}})
	setFailoverNodeLatency(t, stack, bad, "203.0.113.9", "jp", 120)
	createFailoverAccount(t, e, oneID, "one-1", bad)
	createFailoverAccount(t, e, oneID, "one-2", bad)
	setFailoverNodeLatency(t, stack, bad, "203.0.113.9", "jp", 700)
	if err := stack.app.Failover.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile after degrading bad for single-candidate entry: %v", err)
	}
	oneAccounts := waitFailoverTargets(t, e, oneID, func(target string) bool { return target == c4 })
	if len(oneAccounts) != 2 {
		t.Fatalf("single-candidate accounts = %d, want 2", len(oneAccounts))
	}
	cands := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/entries/%d/candidates", oneID), nil, nil, http.StatusOK)
	if cands["candidate_count"].(float64) != 1 || cands["known_exit_count"].(float64) != 1 {
		t.Fatalf("single-candidate counts = %v/%v, want 1/1", cands["candidate_count"], cands["known_exit_count"])
	}

	// Unknown exit IP: c1 loses its profile. The pool reports it separately,
	// orders it after known exits under minimize_reuse, and keeps counting the
	// other candidates as known.
	if err := stack.store.PutNodeProfile(ctx, domain.NodeKey(c1), domain.NodeProfile{ExitIP: "", Country: "jp", UpdatedAt: time.Now().UTC()}); err != nil {
		t.Fatalf("PutNodeProfile c1: %v", err)
	}
	if err := stack.app.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Catalog.Refresh after unknown IP: %v", err)
	}
	e.waitEngineReady("")
	spreadCands := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/entries/%d/candidates", spreadID), nil, nil, http.StatusOK)
	if spreadCands["unknown_exit_count"].(float64) != 1 {
		t.Fatalf("unknown_exit_count = %v, want 1", spreadCands["unknown_exit_count"])
	}
	items, _ := spreadCands["items"].([]any)
	if len(items) < 2 {
		t.Fatalf("candidates = %v", items)
	}
	// The candidates view now returns the port's node pool ordered by latency
	// (unmeasured last), not the failover pool ranking; the unknown exit is
	// reported through unknown_exit_count and still carries an empty exit_ip.
	var unknown map[string]any
	for _, raw := range items {
		item := mustMap(t, raw, "candidate item")
		if item["node_key"] == c1 {
			unknown = item
		}
	}
	if unknown == nil {
		t.Fatalf("unknown-IP candidate %s missing from items: %v", c1, items)
	}
	if ip, _ := unknown["exit_ip"].(string); ip != "" {
		t.Fatalf("unknown-IP candidate exit_ip = %q, want empty: %v", ip, unknown)
	}
}

// TestFailoverE2ERankingsAndCountryOrder pins the three ranking modes at the
// landing (latency, quality score, country priority + reserved country order)
// and that the configured country order round-trips through the entry API.
func TestFailoverE2ERankingsAndCountryOrder(t *testing.T) {
	stack, closeFn := openFailoverStack(t, wallClock{}, "")
	defer closeFn()
	e := stack.env
	ctx := context.Background()

	keys := importFailoverNodes(t, e, []string{"fr-bad", "fr-jp", "fr-tw", "fr-us"})
	bad, jp, tw, us := keys["fr-bad"], keys["fr-jp"], keys["fr-tw"], keys["fr-us"]
	// Configured countries drive the entry country/quality filters.
	for key, country := range map[string]string{bad: "jp", jp: "jp", tw: "tw", us: "us"} {
		e.patchNode(key, map[string]any{"country": country})
	}
	seedFailoverNode(t, stack.store, bad, "203.0.113.1", "jp", 120)
	seedFailoverNode(t, stack.store, jp, "203.0.113.2", "jp", 120)
	seedFailoverNode(t, stack.store, tw, "203.0.113.3", "tw", 100)
	seedFailoverNode(t, stack.store, us, "203.0.113.4", "us", 150)
	now := time.Now().UTC()
	_ = stack.store.SetNodeQualityState(ctx, domain.NodeQualityState{NodeKey: domain.NodeKey(jp), Tier: domain.NodeTierNormal, QualityScore: 80, UpdatedAt: now})
	_ = stack.store.SetNodeQualityState(ctx, domain.NodeQualityState{NodeKey: domain.NodeKey(tw), Tier: domain.NodeTierNormal, QualityScore: 85, UpdatedAt: now})
	_ = stack.store.SetNodeQualityState(ctx, domain.NodeQualityState{NodeKey: domain.NodeKey(us), Tier: domain.NodeTierHigh, QualityScore: 98, UpdatedAt: now})
	if err := stack.app.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Catalog.Refresh: %v", err)
	}
	e.waitEngineReady("")
	stack.app.Failover.RefreshServices(ctx)
	syncFailoverPathSamples(t, stack, bad, jp, tw, us)

	// country: same current country first (jp), then country_order (tw, us).
	countryID := createFailoverEntry(t, e, "e2e-failover-country",
		map[string]any{"max_latency_ms": 300, "countries": []string{"jp", "tw", "us"}},
		map[string]any{"rank_by": "country", "country_order": []string{"tw", "us"}})
	entryView := e.doOK(http.MethodGet, fmt.Sprintf("/api/v1/entries/%d", countryID), nil, nil, http.StatusOK)
	fo := mustMap(t, entryView["failover"], "entry.failover")
	rawOrder, _ := fo["country_order"].([]any)
	order := make([]string, 0, len(rawOrder))
	for _, v := range rawOrder {
		order = append(order, mustString(t, v, "country_order entry"))
	}
	if len(order) != 2 || order[0] != "tw" || order[1] != "us" {
		t.Fatalf("country_order = %v, want [tw us]", order)
	}
	createFailoverAccount(t, e, countryID, "country-1", bad)
	setFailoverNodeLatency(t, stack, bad, "203.0.113.1", "jp", 700)
	if err := stack.app.Failover.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile after degrading bad for country entry: %v", err)
	}
	countryAcc := waitFailoverTargets(t, e, countryID, func(target string) bool { return target != bad })
	if got := accountTargetNode(t, countryAcc[0]); got != jp {
		t.Fatalf("country rank target = %s, want %s (same country first)", got, jp)
	}

	qualityID := createFailoverEntry(t, e, "e2e-failover-quality",
		map[string]any{"max_latency_ms": 300},
		map[string]any{"rank_by": "quality"})
	setFailoverNodeLatency(t, stack, bad, "203.0.113.1", "jp", 120)
	createFailoverAccount(t, e, qualityID, "quality-1", bad)
	setFailoverNodeLatency(t, stack, bad, "203.0.113.1", "jp", 700)
	if err := stack.app.Failover.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile after degrading bad for quality entry: %v", err)
	}
	qualityAcc := waitFailoverTargets(t, e, qualityID, func(target string) bool { return target != bad })
	if got := accountTargetNode(t, qualityAcc[0]); got != us {
		t.Fatalf("quality rank target = %s, want %s (highest score)", got, us)
	}

	latencyID := createFailoverEntry(t, e, "e2e-failover-latency",
		map[string]any{"max_latency_ms": 300},
		map[string]any{"rank_by": "latency"})
	setFailoverNodeLatency(t, stack, bad, "203.0.113.1", "jp", 120)
	createFailoverAccount(t, e, latencyID, "latency-1", bad)
	setFailoverNodeLatency(t, stack, bad, "203.0.113.1", "jp", 700)
	if err := stack.app.Failover.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile after degrading bad for latency entry: %v", err)
	}
	latencyAcc := waitFailoverTargets(t, e, latencyID, func(target string) bool { return target != bad })
	if got := accountTargetNode(t, latencyAcc[0]); got != tw {
		t.Fatalf("latency rank target = %s, want %s (fastest)", got, tw)
	}
}

// TestFailoverE2ERestartKeepsBinding switches one account, closes the whole
// stack, reopens the same SQLite data dir and reconciles again: the committed
// binding survives the restart and no second switch is written.
func TestFailoverE2ERestartKeepsBinding(t *testing.T) {
	dir := t.TempDir()
	stack, closeFn := openFailoverStack(t, wallClock{}, dir)
	e := stack.env
	ctx := context.Background()

	keys := importFailoverNodes(t, e, []string{"rs-bad", "rs-good"})
	bad, good := keys["rs-bad"], keys["rs-good"]
	seedFailoverNode(t, stack.store, bad, "203.0.113.1", "jp", 120)
	seedFailoverNode(t, stack.store, good, "203.0.113.2", "jp", 120)
	if err := stack.app.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Catalog.Refresh: %v", err)
	}
	e.waitEngineReady("")
	stack.app.Failover.RefreshServices(ctx)
	syncFailoverPathSamples(t, stack, bad, good)

	entryID := createFailoverEntry(t, e, "e2e-failover-restart",
		map[string]any{"max_latency_ms": 300},
		map[string]any{"rank_by": "latency", "minimize_reuse": true})
	accID := createFailoverAccount(t, e, entryID, "restart-1", bad)
	setFailoverNodeLatency(t, stack, bad, "203.0.113.1", "jp", 700)
	if err := stack.app.Failover.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile after degrading bad: %v", err)
	}
	accounts := waitFailoverTargets(t, e, entryID, func(target string) bool { return target == good })
	if accountTargetNode(t, accounts[0]) != good {
		t.Fatalf("target before restart = %v", accounts)
	}
	closeFn()

	stack2, closeFn2 := openFailoverStack(t, wallClock{}, dir)
	defer closeFn2()
	e2 := stack2.env
	after := listFailoverAccounts(t, e2, entryID)
	if got := accountTargetNode(t, after[0]); got != good {
		t.Fatalf("target after restart = %s, want %s", got, good)
	}
	if err := stack2.app.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Catalog.Refresh after restart: %v", err)
	}
	e2.waitEngineReady("")
	stack2.app.Failover.RefreshServices(ctx)
	if err := stack2.app.Failover.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile after restart: %v", err)
	}
	after = listFailoverAccounts(t, e2, entryID)
	if got := accountTargetNode(t, after[0]); got != good {
		t.Fatalf("target drifted after restart reconcile = %s", got)
	}
	switches, err := stack2.store.ListAccountFailoverSwitches(ctx, accID, 20)
	if err != nil {
		t.Fatalf("ListAccountFailoverSwitches: %v", err)
	}
	if len(switches) != 1 {
		t.Fatalf("switch history after restart = %d, want 1", len(switches))
	}
}

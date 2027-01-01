//go:build e2e

package e2e

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/store"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
	"github.com/guicaiyue/proxy-pool/backend/internal/runtime"
)

type relayScanTestProber func(context.Context, app.ProbeTarget, app.ProbeOptions) (app.ProbeOutcome, error)

func (p relayScanTestProber) Probe(ctx context.Context, target app.ProbeTarget, opts app.ProbeOptions) (app.ProbeOutcome, error) {
	return p(ctx, target, opts)
}

func TestNewLandingRelayScanAdmitsToLatencyFilteredPort(t *testing.T) {
	const (
		limit         = 100
		directLatency = 700
		winnerLatency = 35
		landingName   = "scan-landing"
	)
	clock := newManualClock(time.Now().UTC().Add(time.Minute))
	var landing domain.NodeKey
	var winnerTag, failedTag, backupTag string
	pathLatency := map[string]int64{}
	var mu sync.Mutex
	probed := map[string]int{}
	factory := func(_ context.Context, input app.EngineInput) (app.Prober, func(), error) {
		available := map[domain.NodeKey]map[string]bool{}
		for _, l := range input.Policy.NodeAccessLandings {
			available[l.LandingNodeKey] = map[string]bool{}
			for _, p := range l.Paths {
				available[l.LandingNodeKey][p.Tag] = p.Active
			}
		}
		return relayScanTestProber(func(_ context.Context, target app.ProbeTarget, _ app.ProbeOptions) (app.ProbeOutcome, error) {
			if target.Kind != app.ProbeTargetNodeAccessPath || !available[target.NodeKey][target.Tag] {
				return app.ProbeOutcome{}, fmt.Errorf("probe target not in batch: %+v", target)
			}
			out := app.ProbeOutcome{Target: target, At: clock.Now(), OK: true, LatencyMS: directLatency}
			if target.NodeKey == landing {
				mu.Lock()
				probed[target.Tag]++
				if target.Tag == failedTag {
					out.OK, out.LatencyMS, out.Error = false, 0, "simulated relay failure"
				} else if ms, ok := pathLatency[target.Tag]; ok {
					out.LatencyMS = ms
				}
				mu.Unlock()
			}
			return out, nil
		}), func() {}, nil
	}
	stack := newNodeAccessStack(t, clock, nil)
	e := stack.env
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	settings := e.doOK(http.MethodGet, "/api/v1/settings", nil, nil, http.StatusOK)
	for _, legacy := range []string{"node_access_tolerance_ms", "node_access_probe_interval_s"} {
		if _, exists := settings[legacy]; exists {
			t.Fatalf("GET /settings exposed obsolete %s", legacy)
		}
		resp, body := e.do(http.MethodPatch, "/api/v1/settings", map[string]any{legacy: 60},
			map[string]string{"If-Match": `"` + mustString(t, settings["revision"], "settings.revision") + `"`})
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("PATCH obsolete %s: status=%d body=%s", legacy, resp.StatusCode, body)
		}
	}

	// Give each endpoint a distinct address so import keeps all the nodes.
	// The actual runtime builds the outbounds; only scan latency is simulated.
	var yaml strings.Builder
	yaml.WriteString("proxies:\n")
	yaml.WriteString(proxyYAML(landingName, "127.0.0.1:21000"))
	for i := range 14 {
		yaml.WriteString(proxyYAML(fmt.Sprintf("scan-relay-%02d", i), fmt.Sprintf("127.0.0.1:%d", 21001+i)))
	}
	sub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(yaml.String()))
	}))
	defer sub.Close()
	src := e.doOK(http.MethodPost, "/api/v1/sources", map[string]any{
		"name": "relay-scan-e2e", "url": sub.URL, "enabled": true,
		"schedule": map[string]any{"interval_seconds": 3600},
	}, nil, http.StatusCreated)
	srcID := int64(mustNumber(t, src["id"], "source.id"))
	resp, body := e.do(http.MethodPost, fmt.Sprintf("/api/v1/sources/%d/refresh", srcID), nil,
		map[string]string{"Idempotency-Key": "relay-scan-fixture"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("source refresh = %d: %s", resp.StatusCode, body)
	}
	e.waitOperation(resp.Header.Get("Location"))

	snap := e.doOK(http.MethodGet, "/api/v1/snapshot", nil, nil, http.StatusOK)
	keys := map[string]string{}
	for _, raw := range snap["nodes"].([]any) {
		n := mustMap(t, raw, "snapshot node")
		keys[mustString(t, n["name"], "node.name")] = mustString(t, n["key"], "node.key")
	}
	if len(keys) != 15 || keys[landingName] == "" {
		t.Fatalf("unexpected imported fixture nodes: %v", keys)
	}
	landing = domain.NodeKey(keys[landingName])
	directTag := domain.PathTerminalTag([]domain.NodeKey{landing})
	seedFailoverNode(t, stack.store, string(landing), "203.0.113.1", "jp", directLatency)
	wantProbed := map[string]int{directTag: 1}
	wantRanks := map[string]int{directTag: 4}
	// Nine faster-prior relays and one of two 399ms relays fit in the default
	// top ten. A 400ms, explicitly stale, and down node must not be tried.
	boundaryA, boundaryB := keys["scan-relay-09"], keys["scan-relay-10"]
	for i := range 14 {
		key := keys[fmt.Sprintf("scan-relay-%02d", i)]
		latency := int64(20 + i)
		switch i {
		case 9, 10:
			latency = 399
		case 11:
			latency = 400
		case 12, 13:
			latency = 1
		}
		seedFailoverNode(t, stack.store, key, fmt.Sprintf("203.0.113.%d", i+2), "us", latency)
		if i >= 12 {
			if _, err := stack.store.UpdateNodeHealth(ctx, domain.NodeKey(key), func(h *domain.Health) error {
				if i == 12 {
					h.Stale = true
				} else {
					h.State = domain.HealthDown
				}
				return nil
			}); err != nil {
				t.Fatalf("seed ineligible health: %v", err)
			}
		}
		tag := domain.PathTerminalTag([]domain.NodeKey{domain.NodeKey(key), landing})
		pathLatency[tag] = int64(200 - i)
		if i < 9 || key == min(boundaryA, boundaryB) {
			wantProbed[tag] = 1
		}
		if i == 0 {
			failedTag = tag
		}
		if i == 8 {
			winnerTag = tag
			pathLatency[tag] = winnerLatency
		}
		if i == 8 {
			wantRanks[tag] = 1
		} else if key == min(boundaryA, boundaryB) {
			backupTag, wantRanks[tag] = tag, 2
		} else if i == 7 {
			wantRanks[tag] = 3
		}
	}
	if err := stack.app.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Catalog.Refresh: %v", err)
	}
	e.waitEngineReady("")
	entry := e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{
		"name": "relay-scan-latency-gate", "port": freePort(t),
		"filter": map[string]any{"countries": []string{"jp"}, "max_latency_ms": limit},
	}, nil, http.StatusCreated)
	entryID := int64(mustNumber(t, entry["id"], "entry.id"))
	nodeAccessWaitEntryRunning(t, e, entryID)
	before := stack.mgr.RoutingView().Effective[landing]
	if !before.Usable || !before.LatencyFresh || before.LatencyMS == nil || *before.LatencyMS != directLatency {
		t.Fatalf("effective latency before scan = %+v, want fresh %dms", before, directLatency)
	}
	if d, err := stack.mgr.Decide(entryID, ""); !errors.Is(err, runtime.ErrNoAvailableNode) {
		t.Fatalf("filtered port before scan: decision=%+v err=%v, want no available node", d, err)
	}

	// Do not advance the manual clock: the first scan must not wait for the
	// default four-hour rescan interval. No tier-probe worker is running.
	if _, err := stack.app.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatalf("NodeAccess.Reconcile: %v", err)
	}
	initialPaths, err := stack.store.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(initialPaths) != 1 || initialPaths[0].Tag != directTag || initialPaths[0].ScanRank != 0 {
		t.Fatalf("before scan paths=%+v err=%v, want only unranked direct", initialPaths, err)
	}
	stop := startE2ERelayScans(t, ctx, stack, factory)
	defer stop()
	deadline := time.Now().Add(10 * time.Second)
	for {
		d, err := stack.mgr.Decide(entryID, "")
		if err == nil && d.Node == landing && d.Tag == winnerTag && d.Managed {
			break
		}
		if time.Now().After(deadline) {
			mu.Lock()
			gotProbed := maps.Clone(probed)
			mu.Unlock()
			paths, pathErr := stack.store.ListNodeAccessPaths(ctx, landing)
			effective := stack.mgr.RoutingView().Effective[landing]
			t.Fatalf("filtered port after scan: decision=%+v err=%v, want managed %s; effective=%+v paths=%+v pathsError=%v probes=%v", d, err, winnerTag, effective, paths, pathErr, gotProbed)
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	gotProbed := maps.Clone(probed)
	mu.Unlock()
	if !maps.Equal(gotProbed, wantProbed) {
		t.Fatalf("probed paths = %v, want exactly %v", gotProbed, wantProbed)
	}
	paths, err := stack.store.ListNodeAccessPaths(ctx, landing)
	if err != nil {
		t.Fatalf("ListNodeAccessPaths: %v", err)
	}
	active := map[string]int{}
	for _, p := range paths {
		if p.Active {
			active[p.Tag] = p.ScanRank
		}
	}
	if !maps.Equal(active, wantRanks) {
		t.Fatalf("active scan ranks = %v, want %v (including direct)", active, wantRanks)
	}
	for _, p := range e.listAccessCandidates(string(landing)) {
		tag := mustString(t, p["tag"], "candidate.tag")
		if want, ok := wantRanks[tag]; !ok || mustNumber(t, p["scan_rank"], "candidate.scan_rank") != float64(want) {
			t.Fatalf("access API candidate rank differs from stored scan: %v, want %v", p, wantRanks)
		}
	}
	after := stack.mgr.RoutingView().Effective[landing]
	if !after.LatencyFresh || after.LatencyMS == nil || *after.LatencyMS != winnerLatency {
		t.Fatalf("effective latency after scan = %+v, want fresh %dms", after, winnerLatency)
	}

	// Publish later health observations through the normal catalog bridge. Only
	// health changes here: the scan timestamp and persisted rank remain fixed.
	unfiltered := e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{
		"name": "relay-scan-unfiltered", "port": freePort(t), "filter": map[string]any{"countries": []string{"jp"}},
	}, nil, http.StatusCreated)
	unfilteredID := int64(mustNumber(t, unfiltered["id"], "entry.id"))
	nodeAccessWaitEntryRunning(t, e, unfilteredID)
	assertTag := func(id int64, want string) {
		t.Helper()
		d, err := stack.mgr.Decide(id, "")
		if err != nil || d.Node != landing || d.Tag != want || !d.Managed {
			idx := stack.mgr.PathHealth()
			t.Fatalf("entry %d decision=%+v err=%v, want managed %s; winner=%s (%v at %v), backup=%s (%v at %v), now=%v", id, d, err, want, winnerTag, idx[winnerTag].State, idx[winnerTag].CheckedAt, backupTag, idx[backupTag].State, idx[backupTag].CheckedAt, clock.Now())
		}
	}
	updateHealth := func(winner, backup int64, down bool) {
		t.Helper()
		h, err := stack.store.GetNodeAccessPathHealth(ctx, landing)
		if err != nil {
			t.Fatal(err)
		}
		for tag, latency := range map[string]int64{winnerTag: winner, backupTag: backup} {
			v := h[tag]
			at := clock.Now()
			v.CheckedAt, v.LatencyMS, v.EWMAms = &at, &latency, float64(latency)
			v.State = domain.HealthHealthy
			if tag == winnerTag && down {
				v.State = domain.HealthDown
			}
			h[tag] = v
		}
		if err := stack.store.SetNodeAccessPathHealthBatch(ctx, landing, h); err != nil {
			t.Fatal(err)
		}
		if err := stack.app.Catalog.PushNodeAccessPathHealth(ctx, landing); err != nil {
			t.Fatal(err)
		}
	}
	clock.Advance(time.Second)
	updateHealth(60, 20, false)
	assertTag(unfilteredID, winnerTag)
	assertTag(entryID, winnerTag)
	clock.Advance(time.Second)
	updateHealth(60, 20, true)
	assertTag(unfilteredID, backupTag)
	// Recovery alone does not replace the healthy selected backup.
	clock.Advance(time.Second)
	updateHealth(15, 20, false)
	assertTag(unfilteredID, backupTag)

	// Simulate four hours of uninterrupted first-hop sweeps, not a four-hour
	// outage. A pending wake can run as soon as the clock advances: publish
	// the whole next sweep first so it never observes a partially expired pool.
	interval := time.Duration(domain.DefaultSettings().RelayScanIntervalS) * time.Second
	at := clock.Now().Add(interval)
	if err := stack.store.Tx(ctx, func(tx *store.Store) error {
		for _, key := range keys {
			if _, err := tx.UpdateNodeHealth(ctx, domain.NodeKey(key), func(h *domain.Health) error {
				h.CheckedAt = &at
				return nil
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	clock.Advance(interval)
	if err := stack.app.Catalog.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := stack.app.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(10 * time.Second)
	for {
		l, err := stack.store.GetNodeAccessLanding(ctx, landing)
		if err == nil && l.PathsUpdatedAt != nil && l.PathsUpdatedAt.Equal(clock.Now()) && stack.mgr.NodeAccessRuntimeView(landing).CurrentTag == winnerTag {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("rescan did not reset selection to %s: landing=%+v err=%v runtime=%+v", winnerTag, l, err, stack.mgr.NodeAccessRuntimeView(landing))
		}
		time.Sleep(10 * time.Millisecond)
	}
	assertTag(entryID, winnerTag)
	clock.Advance(time.Second)
	updateHealth(120, 20, false)
	assertTag(entryID, backupTag)
}

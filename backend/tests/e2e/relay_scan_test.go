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
	directProbeMS := map[domain.NodeKey]int64{}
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
			if ms, ok := directProbeMS[target.NodeKey]; ok && target.Tag == domain.NodeOutboundTag(target.NodeKey) {
				out.LatencyMS = ms
			}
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
	for _, legacy := range []string{"node_access_tolerance_ms", "node_access_probe_interval_s", "probe_interval_s"} {
		if _, exists := settings[legacy]; exists {
			t.Fatalf("GET /settings exposed obsolete %s", legacy)
		}
		resp, body := e.do(http.MethodPatch, "/api/v1/settings", map[string]any{legacy: 60},
			map[string]string{"If-Match": `"` + mustString(t, settings["revision"], "settings.revision") + `"`})
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("PATCH obsolete %s: status=%d body=%s", legacy, resp.StatusCode, body)
		}
	}
	// Threshold setting remains live and tunable.
	settings = e.doOK(http.MethodGet, "/api/v1/settings", nil, nil, http.StatusOK)
	settings = e.doOK(http.MethodPatch, "/api/v1/settings", map[string]any{"relay_landing_min_latency_ms": 600},
		map[string]string{"If-Match": `"` + mustString(t, settings["revision"], "settings.revision") + `"`}, http.StatusOK)
	if mustNumber(t, settings["relay_landing_min_latency_ms"], "relay_landing_min_latency_ms") != 600 {
		t.Fatalf("relay_landing_min_latency_ms did not persist: %v", settings)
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
	// Relay pool order is by measured latency only: the 14 relays sort as
	// relay-00..08 (20..28ms), then 399ms relay-09/10, then 450ms
	// relay-11..13; the default pool size 10 keeps relay-00..09, so the top 3
	// non-self relays for the landing are relay-00, 01, 02.
	// The comparison reuses Phase 1's direct result, so direct is dialed once
	// (Phase 1) and each of the three top relay chains once (Phase 2).
	wantProbed := map[string]int{directTag: 1}
	wantActive := map[string]bool{} // single-path model: the winning path only
	for i := range 14 {
		key := keys[fmt.Sprintf("scan-relay-%02d", i)]
		latency := int64(20 + i)
		switch i {
		case 9, 10:
			latency = 399
		case 11, 12, 13:
			latency = 450 // excluded from pool by measured direct latency
		}
		directProbeMS[domain.NodeKey(key)] = latency
		seedFailoverNode(t, stack.store, key, fmt.Sprintf("203.0.113.%d", i+2), "us", latency)
		tag := domain.PathTerminalTag([]domain.NodeKey{domain.NodeKey(key), landing})
		switch i {
		case 0:
			failedTag = tag
			wantProbed[tag] = 1 // top-3 relay #0 measured once and fails.
		case 1:
			winnerTag = tag
			pathLatency[tag] = winnerLatency
			wantProbed[tag] = 1
			wantActive[tag] = true
		case 2:
			// A slower chain than the winner, measured in the same comparison
			// but not materialized (only the single fastest path is written).
			backupTag = tag
			pathLatency[tag] = 40
			wantProbed[tag] = 1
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
	// The landing exists after discovery with its single direct path. The
	// simplified model carries the direct latency on that path's own sample
	// (node health latency no longer feeds the managed effective path).
	if _, err := stack.app.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatalf("NodeAccess.Reconcile: %v", err)
	}
	if ok, err := stack.store.SetNodeAccessPathSample(ctx, landing, directTag, &[]int64{directLatency}[0], clock.Now()); err != nil || !ok {
		t.Fatalf("seed direct path sample: ok=%v err=%v", ok, err)
	}
	if err := stack.app.Catalog.PublishPolicy(ctx); err != nil {
		t.Fatalf("PublishPolicy: %v", err)
	}
	before := stack.mgr.RoutingView().Effective[landing]
	if !before.Usable || !before.LatencyFresh || before.LatencyMS == nil || *before.LatencyMS != directLatency {
		t.Fatalf("effective latency before scan = %+v, want fresh %dms from the direct path sample", before, directLatency)
	}
	if d, err := stack.mgr.Decide(entryID, ""); !errors.Is(err, runtime.ErrNoAvailableNode) {
		t.Fatalf("filtered port before scan: decision=%+v err=%v, want no available node", d, err)
	}

	// Do not advance the manual clock: the first scan must not wait for the
	// default four-hour rescan interval. No tier-probe worker is running.
	initialPaths, err := stack.store.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(initialPaths) != 1 || initialPaths[0].Tag != directTag {
		t.Fatalf("before scan paths=%+v err=%v, want only direct", initialPaths, err)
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
	active := map[string]bool{}
	for _, p := range paths {
		if p.Active {
			active[p.Tag] = true
		}
	}
	if !maps.Equal(active, wantActive) {
		t.Fatalf("active materialized paths = %v, want %v (including direct)", active, wantActive)
	}
	rankKey := "scan" + "_" + "rank"
	for _, p := range e.listAccessCandidates(string(landing)) {
		tag := mustString(t, p["tag"], "candidate.tag")
		if _, ok := wantActive[tag]; !ok {
			t.Fatalf("unexpected access API candidate: %v, want tags %v", p, wantActive)
		}
		if _, has := p[rankKey]; has {
			t.Fatalf("access API candidate still exposes retired rank: %v", p)
		}
	}
	after := stack.mgr.RoutingView().Effective[landing]
	if !after.LatencyFresh || after.LatencyMS == nil || *after.LatencyMS != winnerLatency {
		t.Fatalf("effective latency after scan = %+v, want fresh %dms", after, winnerLatency)
	}

	// Publish later path-sample observations through the normal catalog bridge.
	// The scan timestamp remains fixed; the single current path sample carries
	// the latest measured latency.
	unfiltered := e.doOK(http.MethodPost, "/api/v1/entries", map[string]any{
		"name": "relay-scan-unfiltered", "port": freePort(t), "filter": map[string]any{"countries": []string{"jp"}},
	}, nil, http.StatusCreated)
	unfilteredID := int64(mustNumber(t, unfiltered["id"], "entry.id"))
	nodeAccessWaitEntryRunning(t, e, unfilteredID)
	assertTag := func(id int64, want string) {
		t.Helper()
		d, err := stack.mgr.Decide(id, "")
		if err != nil || d.Node != landing || d.Tag != want || !d.Managed {
			t.Fatalf("entry %d decision=%+v err=%v, want managed %s; now=%v", id, d, err, want, clock.Now())
		}
	}
	assertNoCandidate := func(id int64) {
		t.Helper()
		if d, err := stack.mgr.Decide(id, ""); err == nil {
			t.Fatalf("entry %d decision=%+v, want no candidate over the port latency limit", id, d)
		}
	}
	updateCurrent := func(latency int64) {
		t.Helper()
		at := clock.Now()
		ok, err := stack.store.SetNodeAccessPathSample(ctx, landing, winnerTag, &latency, at)
		if err != nil || !ok {
			t.Fatalf("SetNodeAccessPathSample(%dms): ok=%v err=%v", latency, ok, err)
		}
		if err := stack.app.Catalog.PublishPolicy(ctx); err != nil {
			t.Fatalf("PublishPolicy: %v", err)
		}
	}
	// The single current transit path stays selected; its sample latency drives
	// the effective observation and the port max_latency gate.
	clock.Advance(time.Second)
	updateCurrent(60)
	assertTag(unfilteredID, winnerTag)
	assertTag(entryID, winnerTag)
	if ep := stack.mgr.RoutingView().Effective[landing]; !ep.LatencyFresh || ep.LatencyMS == nil || *ep.LatencyMS != 60 {
		t.Fatalf("effective after sample refresh = %+v, want fresh 60ms", ep)
	}
	clock.Advance(time.Second)
	updateCurrent(150)
	// Over the filtered port's 100ms limit: no candidate for the filtered port,
	// while the unfiltered port keeps routing the single measured path.
	assertNoCandidate(entryID)
	assertTag(unfilteredID, winnerTag)
	clock.Advance(time.Second)
	updateCurrent(15)
	assertTag(entryID, winnerTag)
	assertTag(unfilteredID, winnerTag)

	// After 4h, every landing re-measures its current best path. Winner is
	// still 35ms (<= threshold and port limit), so only that current transit
	// path is dialed and neither direct nor paths_updated_at changes.
	interval := time.Duration(domain.DefaultSettings().RelayScanIntervalS) * time.Second
	curTag := stack.mgr.NodeAccessRuntimeView(landing).CurrentTag
	otherTag := winnerTag
	if curTag == winnerTag {
		otherTag = backupTag
	}
	if curTag == "" || curTag == domain.NodeOutboundTag(landing) {
		t.Fatalf("expected a transit current best path, got %q", curTag)
	}
	mu.Lock()
	curBefore := probed[curTag]
	directBefore := probed[directTag]
	mu.Unlock()
	lBefore, err := stack.store.GetNodeAccessLanding(ctx, landing)
	if err != nil || lBefore.PathsUpdatedAt == nil {
		t.Fatalf("landing stamp before rescan: %+v %v", lBefore, err)
	}
	stampBefore := *lBefore.PathsUpdatedAt
	clock.Advance(interval)
	if _, err := stack.app.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile at 4h: %v", err)
	}
	deadline = time.Now().Add(10 * time.Second)
	for {
		mu.Lock()
		winsNow := probed[curTag]
		mu.Unlock()
		pathsNow, _ := stack.store.ListNodeAccessPaths(ctx, landing)
		if winsNow > curBefore && len(pathsNow) == 1 && pathsNow[0].CheckedAt != nil && pathsNow[0].CheckedAt.After(stampBefore) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("4h cycle did not re-measure current best path %s: probed=%d (was %d)", curTag, winsNow, curBefore)
		}
		time.Sleep(10 * time.Millisecond)
	}
	lAfterKeep, _ := stack.store.GetNodeAccessLanding(ctx, landing)
	if lAfterKeep.PathsUpdatedAt == nil || !lAfterKeep.PathsUpdatedAt.Equal(stampBefore) {
		t.Fatalf("acceptable current path must not re-run relay optimization: stamp=%v want %v", lAfterKeep.PathsUpdatedAt, stampBefore)
	}
	mu.Lock()
	directAfterKeep := probed[directTag]
	mu.Unlock()
	if directAfterKeep != directBefore {
		t.Fatalf("keep round re-probed direct baseline: before=%d after=%d", directBefore, directAfterKeep)
	}
	assertTag(entryID, curTag)

	// Next 4h cycle: current best path degraded above the 600ms threshold ->
	// re-optimize using top-3 pool relays and switch to the fastest chain.
	mu.Lock()
	pathLatency[curTag] = 850
	mu.Unlock()
	clock.Advance(interval)
	if _, err := stack.app.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile degraded 4h: %v", err)
	}
	deadline = time.Now().Add(10 * time.Second)
	for {
		if stack.mgr.NodeAccessRuntimeView(landing).CurrentTag == otherTag {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("degraded current path %s did not re-optimize to %s: runtime=%+v", curTag, otherTag, stack.mgr.NodeAccessRuntimeView(landing))
		}
		time.Sleep(10 * time.Millisecond)
	}
	assertTag(entryID, otherTag)
}

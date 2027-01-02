package runtime

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// These tests pin the pairing rule of plan §5 4A: the coordination round keeps
// re-reading the catalog, but the policy snapshot and the node configs the
// engine spec is compiled from come out of that one build. Handing the first
// refresh snapshot to applySpec instead fails every interleaving below with
// policy=new / active=old / outbounds[new]=false.
//
// Division of labor (plan §P3): the runtime file owns what only the real
// Manager can show — the paired outbound across the four interleavings, DNS
// precedence and EngineHash, and quality degradation. The node-config read
// count and the catalog-read/policy-build error propagation of the same paired
// read are injected once, at the app boundary, in
// internal/app/catalog_pairing_test.go (TestReconcileReadsNodeConfigsOncePerRound,
// TestRefreshReportsNodeConfigReadFailure, TestRefreshReportsPolicyBuildFailure);
// this file does not repeat those two failures.

// pairingClock is the minimal app.Clock.
type pairingClock struct{}

func (pairingClock) Now() time.Time { return time.Now() }

// pairingBus discards events and logs: these tests assert runtime state, not
// payloads. The embedded interface is nil, so an unexpected call panics.
type pairingBus struct{ app.EventBus }

func (pairingBus) Publish(context.Context, domain.Event) error { return nil }
func (pairingBus) PublishLog(context.Context, domain.LogEntry) {}

// pauseHealthKey marks the context whose health read blocks, so a test can hold
// one refresh between its first policy publish and its reconcile.
type pauseHealthKey struct{}

// pairingStore is the catalog store double. It returns exactly one node whose
// key the test can swap, and can pause (once) the health read of a marked
// refresh. The embedded app.Store stays nil on purpose: an unexpected read
// panics instead of silently passing.
type pairingStore struct {
	app.Store

	mu         sync.Mutex
	node       domain.NodeKey
	nodeDNS    []string
	settings   domain.Settings
	quality    []domain.NodeQualityState
	health     domain.HealthIndex
	qualityErr error

	blocked     chan struct{}
	release     chan struct{}
	blockOnce   sync.Once
	releaseOnce sync.Once
}

func newPairingStore(node domain.NodeKey) *pairingStore {
	return &pairingStore{
		node:     node,
		settings: domain.DefaultSettings(),
		blocked:  make(chan struct{}),
		release:  make(chan struct{}),
	}
}

func (s *pairingStore) setNode(key domain.NodeKey) {
	s.mu.Lock()
	s.node = key
	s.mu.Unlock()
}

func (s *pairingStore) setNodeDNS(servers ...string) {
	s.mu.Lock()
	s.nodeDNS = append([]string(nil), servers...)
	s.mu.Unlock()
}

func (s *pairingStore) setSettings(mutate func(*domain.Settings)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := s.settings
	mutate(&cp)
	s.settings = cp
}

func (s *pairingStore) setQuality(states ...domain.NodeQualityState) {
	s.mu.Lock()
	s.quality = append([]domain.NodeQualityState(nil), states...)
	s.mu.Unlock()
}

func (s *pairingStore) setQualityErr(err error) {
	s.mu.Lock()
	s.qualityErr = err
	s.mu.Unlock()
}

// setHealthIndex replaces the health index the next read returns, so a test can
// tell a fresh push from a skipped one.
func (s *pairingStore) setHealthIndex(index domain.HealthIndex) {
	s.mu.Lock()
	s.health = index
	s.mu.Unlock()
}

// releaseHealth lets a paused refresh continue. Safe to call more than once.
func (s *pairingStore) releaseHealth() {
	s.releaseOnce.Do(func() { close(s.release) })
}

func (s *pairingStore) ListEntries(context.Context) ([]domain.Entry, error) {
	return nil, nil
}

func (s *pairingStore) ListZones(context.Context) ([]domain.Zone, error) { return nil, nil }

func (s *pairingStore) ListNodeAccessLandings(context.Context) ([]domain.NodeAccessLanding, error) {
	return nil, nil
}

func (s *pairingStore) ListAllNodeAccessPaths(context.Context) (map[domain.NodeKey][]domain.NodeAccessPath, error) {
	return map[domain.NodeKey][]domain.NodeAccessPath{}, nil
}

func (s *pairingStore) ListNodeConfigs(context.Context) ([]domain.NodeConfig, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cfg := testNode(s.node, "socks", string(s.node)+".example", 1080)
	cfg.DNSServers = append([]string(nil), s.nodeDNS...)
	return []domain.NodeConfig{cfg}, nil
}

func (s *pairingStore) GetSettings(context.Context) (domain.Settings, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.settings, nil
}

func (s *pairingStore) ListNodeQualityStates(context.Context) ([]domain.NodeQualityState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.qualityErr != nil {
		return nil, s.qualityErr
	}
	return append([]domain.NodeQualityState(nil), s.quality...), nil
}

func (s *pairingStore) GetHealthIndex(ctx context.Context) (domain.HealthIndex, error) {
	if ctx.Value(pauseHealthKey{}) != nil {
		s.blockOnce.Do(func() { close(s.blocked) })
		<-s.release
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return cloneHealthIndex(s.health), nil
}

// newPairingFixture wires the real Manager behind the app. async selects the
// debounced RequestReconcile path; otherwise the wrapper hides every optional
// capability so the app falls back to the synchronous Apply, exactly as a
// runtime without RequestReconciler behaves.
func newPairingFixture(t *testing.T, async bool, store *pairingStore) (*app.App, *Manager, *fakeBuilder) {
	t.Helper()
	builder := newFakeBuilder()
	m := NewManager(builder, Options{Debounce: time.Millisecond})
	t.Cleanup(func() { _ = m.Close() })
	var engine app.EngineRuntime = m
	if !async {
		engine = struct{ app.EngineRuntime }{m}
	}
	a, err := app.New(app.Deps{Clock: pairingClock{}, Store: store, Engine: engine, Bus: pairingBus{}})
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	return a, m, builder
}

func pairingRouteKeys(routes []domain.NodeRoute) []domain.NodeKey {
	out := make([]domain.NodeKey, 0, len(routes))
	for _, r := range routes {
		out = append(out, r.Key)
	}
	return out
}

func pairingOutboundTags(spec domain.EngineSpec) []string {
	out := make([]string, 0, len(spec.Outbounds))
	for _, ob := range spec.Outbounds {
		out = append(out, ob.Tag)
	}
	return out
}

// pairingAssertRoute waits for the debounced worker to settle and then checks
// all three observable consequences of one applied round: the published policy
// routes to want, the active generation carries want's outbound, and
// NodeOutbounds (the panel's runtime-consistency view) reports it as present.
func pairingAssertRoute(t *testing.T, m *Manager, want domain.NodeKey) {
	t.Helper()
	if !waitFor(t, 5*time.Second, func() bool {
		return !m.reconcilePending.Load() && !m.building.Load()
	}) {
		t.Fatalf("engine did not settle (pending=%v building=%v)",
			m.reconcilePending.Load(), m.building.Load())
	}
	policy := m.Policy()
	if got := pairingRouteKeys(policy.Nodes); len(got) != 1 || got[0] != want {
		t.Fatalf("policy routes = %v, want exactly [%s]", got, want)
	}
	h := m.ActiveHandle()
	if h == nil {
		t.Fatal("no active engine generation")
	}
	spec := h.Spec()
	if got := pairingOutboundTags(spec); len(got) != 1 || got[0] != NodeTag(want) {
		t.Fatalf("active outbounds = %v, want exactly [%s]", got, NodeTag(want))
	}
	outbounds, err := m.NodeOutbounds()
	if err != nil {
		t.Fatalf("NodeOutbounds: %v", err)
	}
	if !outbounds[want] {
		t.Fatalf("NodeOutbounds[%s] = false, want true (map=%v)", want, outbounds)
	}
}

// TestCatalogRefreshPairsPolicyAndNodeConfigs covers the four interleavings of
// plan §5 4A: the synchronous Apply and the debounced RequestReconcile, each
// crossed with a second Refresh and with a standalone Reconcile that runs while
// refresh A is paused inside its health read. Every combination runs three
// times; the pause is a channel, never a sleep.
func TestCatalogRefreshPairsPolicyAndNodeConfigs(t *testing.T) {
	for _, mode := range []string{"sync", "async"} {
		for _, second := range []string{"refresh", "reconcile"} {
			t.Run(mode+"-"+second, func(t *testing.T) {
				for run := 1; run <= 3; run++ {
					t.Run(fmt.Sprintf("run%d", run), func(t *testing.T) {
						store := newPairingStore("nk_old")
						a, m, builder := newPairingFixture(t, mode == "async", store)
						ctx := context.Background()
						done := make(chan error, 1)
						go func() {
							done <- a.Catalog.Refresh(context.WithValue(ctx, pauseHealthKey{}, true))
						}()
						var waitOnce sync.Once
						finishA := func() {
							waitOnce.Do(func() {
								store.releaseHealth()
								if err := <-done; err != nil {
									t.Errorf("refresh A returned %v", err)
								}
							})
						}
						// Release and collect A even when an assertion below fails,
						// so a failed run never leaves a goroutine parked.
						defer finishA()

						select {
						case <-store.blocked:
						case <-time.After(5 * time.Second):
							t.Fatal("refresh A never reached the paused health read")
						}
						// A has published its first snapshot and is paused before
						// its reconcile.
						if got := pairingRouteKeys(m.Policy().Nodes); len(got) != 1 || got[0] != "nk_old" {
							t.Fatalf("policy before the second round = %v, want [nk_old]", got)
						}

						// The catalog moves on while A is still paused.
						store.setNode("nk_new")
						var err error
						if second == "refresh" {
							err = a.Catalog.Refresh(ctx)
						} else {
							_, err = a.EngineService.Reconcile(ctx)
						}
						if err != nil {
							t.Fatalf("%s B: %v", second, err)
						}
						pairingAssertRoute(t, m, "nk_new")
						if got := builder.buildCount(); got != 1 {
							t.Fatalf("engine builds after round B = %d, want 1", got)
						}

						// A now runs its own reconcile. It must pair a fresh policy
						// with the configs of that same build, so the new route
						// survives; the same hash must not trigger a rebuild.
						finishA()
						pairingAssertRoute(t, m, "nk_new")
						if got := builder.buildCount(); got != 1 {
							t.Fatalf("engine builds after A resumed = %d, want 1 (same-hash reconcile must not rebuild)", got)
						}
					})
				}
			})
		}
	}
}

// The two catalog-read failures of the paired read (an unreadable node table
// and an unreadable policy input) are injected once, in
// internal/app/catalog_pairing_test.go: TestRefreshReportsNodeConfigReadFailure
// and TestRefreshReportsPolicyBuildFailure pin that the store error is
// returned, the last published snapshot and the runtime hand-off stay
// untouched, and the failed round reads the node table at most once. Nothing is
// handed to the Manager on that path, so repeating the injection here would
// duplicate the same fault semantics without adding a runtime-observable
// consequence.

// TestCatalogRefreshKeepsQualityOnReadFailure is the one place the quality-read
// fault is injected (plan §P3). The quality table is read-only state, so its
// failure neither fails the refresh nor clears what the runtime already routes
// on. Two distinct assertions stay here:
//
//  1. the same refresh still pushes health to the runtime (the health push is
//     independent of the quality read), and
//  2. the old tier stays usable — Manager.Quality() keeps the last published
//     index and the routing snapshot/active generation are untouched.
//
// The app file does not re-inject this fault: quality_push_test.go already pins
// that a quality failure lets every other refresh step run, and only the real
// Manager can show the tier, routing and build count together.
func TestCatalogRefreshKeepsQualityOnReadFailure(t *testing.T) {
	store := newPairingStore("nk_old")
	store.setQuality(domain.NodeQualityState{NodeKey: "nk_old", Tier: domain.NodeTierHigh})
	now := time.Now().UTC()
	stamp := now
	lat := int64(90)
	store.setHealthIndex(domain.HealthIndex{"nk_old": {LatencyMS: &lat, CheckedAt: &stamp}})
	a, m, builder := newPairingFixture(t, true, store)
	ctx := context.Background()
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("baseline refresh: %v", err)
	}
	pairingAssertRoute(t, m, "nk_old")
	if got := m.Quality().Tier("nk_old"); got != domain.NodeTierHigh {
		t.Fatalf("published quality tier = %v, want %v", got, domain.NodeTierHigh)
	}
	if got := m.Health()["nk_old"].StateAt(now); got != domain.HealthHealthy {
		t.Fatalf("published health state after the baseline = %v, want %v", got, domain.HealthHealthy)
	}
	builds := builder.buildCount()

	// Move health on while the quality read is about to fail: a refresh that
	// skipped its health push on that failure would leave the baseline value.
	store.setHealthIndex(domain.HealthIndex{"nk_old": {FailStreak: 1, CheckedAt: &stamp}})
	store.setQualityErr(errors.New("quality table unavailable"))
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("refresh failed for a read-only quality table: %v", err)
	}
	read := a.Catalog.QualityRead()
	if read.State != domain.QualityStateStale || read.Error == "" {
		t.Fatalf("quality read state = %+v, want stale with the read error", read)
	}
	// Assertion 1: a failed quality read still pushes health.
	if got := m.Health()["nk_old"].StateAt(now); got != domain.HealthDegraded {
		t.Fatalf("health state after the failed quality read = %v, want %v (the refresh must still push health)", got, domain.HealthDegraded)
	}
	// Assertion 2: the old tier stays usable.
	if got := m.Quality().Tier("nk_old"); got != domain.NodeTierHigh {
		t.Fatalf("published quality tier after the failed read = %v, want the last snapshot %v", got, domain.NodeTierHigh)
	}
	pairingAssertRoute(t, m, "nk_old")
	if got := builder.buildCount(); got != builds {
		t.Fatalf("engine builds after the quality-failed refresh = %d, want %d (same hash)", got, builds)
	}
}

// TestCatalogRefreshDNSChangesEngineHash pins the DNS precedence the paired
// configs feed into the spec: node > first global server > local. Each change
// must reach the compiled spec and change EngineHash, so the engine rebuilds
// even though the policy revision (settings are not part of it) does not move.
func TestCatalogRefreshDNSChangesEngineHash(t *testing.T) {
	const (
		nodeServer   = "udp://223.5.5.5"
		globalServer = "https://dns.alidns.com/dns-query"
		otherGlobal  = "https://cloudflare-dns.com/dns-query"
	)
	store := newPairingStore("nk_old")
	store.setNodeDNS(nodeServer)
	store.setSettings(func(s *domain.Settings) { s.DNSServers = []string{globalServer} })
	a, m, builder := newPairingFixture(t, false, store)
	ctx := context.Background()

	nodeTag := func(raw string) string {
		t.Helper()
		parsed, err := domain.NormalizeDNSServers([]string{raw})
		if err != nil {
			t.Fatalf("NormalizeDNSServers(%q): %v", raw, err)
		}
		return parsed[0].Tag
	}
	globalTag := func(raw string) string { return nodeTag(raw) }
	resolverOf := func() string {
		t.Helper()
		spec := m.ActiveHandle().Spec()
		if len(spec.Outbounds) != 1 {
			t.Fatalf("active outbounds = %v, want one node outbound", pairingOutboundTags(spec))
		}
		dr, ok := spec.Outbounds[0].Options["domain_resolver"].(map[string]any)
		if !ok {
			t.Fatalf("node outbound has no domain_resolver: %#v", spec.Outbounds[0].Options)
		}
		server, _ := dr["server"].(string)
		return server
	}
	hasServer := func(tag string) bool {
		for _, s := range m.ActiveHandle().Spec().DNS.Servers {
			if s.Tag == tag {
				return true
			}
		}
		return false
	}
	refresh := func() string {
		t.Helper()
		if err := a.Catalog.Refresh(ctx); err != nil {
			t.Fatalf("refresh: %v", err)
		}
		pairingAssertRoute(t, m, "nk_old")
		return m.Status().Hash
	}

	// 1. The node's own server wins over the global one.
	h1 := refresh()
	if got := resolverOf(); got != nodeTag(nodeServer) {
		t.Fatalf("node resolver = %q, want the node override %q", got, nodeTag(nodeServer))
	}
	if !hasServer(nodeTag(nodeServer)) || !hasServer(globalTag(globalServer)) || !hasServer(domain.LocalDNSTag) {
		t.Fatalf("spec DNS servers = %+v, want node, global and local", m.ActiveHandle().Spec().DNS.Servers)
	}

	// 2. A different global server changes the hash (the node override still wins).
	store.setSettings(func(s *domain.Settings) { s.DNSServers = []string{otherGlobal} })
	h2 := refresh()
	if h2 == h1 {
		t.Fatalf("EngineHash did not change with the global DNS server (%s)", h1)
	}
	if got := resolverOf(); got != nodeTag(nodeServer) {
		t.Fatalf("node resolver after the global change = %q, want the node override %q", got, nodeTag(nodeServer))
	}
	if !hasServer(globalTag(otherGlobal)) {
		t.Fatalf("spec DNS servers = %+v, want the new global server", m.ActiveHandle().Spec().DNS.Servers)
	}

	// 3. Dropping the node override falls back to the global server and changes
	//    the hash again.
	store.setNodeDNS()
	h3 := refresh()
	if h3 == h2 {
		t.Fatalf("EngineHash did not change when the node DNS override was removed (%s)", h2)
	}
	if got := resolverOf(); got != globalTag(otherGlobal) {
		t.Fatalf("node resolver without an override = %q, want the global server %q", got, globalTag(otherGlobal))
	}

	// 4. Dropping the global server falls back to local and changes the hash.
	store.setSettings(func(s *domain.Settings) { s.DNSServers = nil })
	h4 := refresh()
	if h4 == h3 {
		t.Fatalf("EngineHash did not change when the global DNS server was removed (%s)", h3)
	}
	if got := resolverOf(); got != domain.LocalDNSTag {
		t.Fatalf("node resolver without any DNS server = %q, want %q", got, domain.LocalDNSTag)
	}

	if got := builder.buildCount(); got != 4 {
		t.Fatalf("engine builds = %d, want 4 (one per DNS change)", got)
	}
}

package app

import (
	"context"
	"errors"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// qualityPushEngine is a fakeEngine that also accepts the optional quality
// index capability, so the test can observe what PushHealth publishes.
type qualityPushEngine struct {
	*fakeEngine
	quality domain.QualityIndex
	pushes  int
}

func (e *qualityPushEngine) SetQuality(index domain.QualityIndex) {
	e.quality = index
	e.pushes++
}

// statePushEngine records every cheap runtime-state push (health, quality, path
// health, tolerance) plus the node-access selection evaluations, so a test can
// assert which concerns actually reached the runtime when one of them fails.
type statePushEngine struct {
	*fakeEngine
	mu               sync.Mutex
	quality          domain.QualityIndex
	qualityPushes    int
	pathHealth       domain.PathHealthIndex
	pathPushes       int
	tolerance        int
	tolerancePushes  int
	chainEvaluations int
	policyPushes     int
}

func (e *statePushEngine) SetPolicy(snapshot domain.PolicySnapshot) {
	e.fakeEngine.SetPolicy(snapshot)
	e.mu.Lock()
	defer e.mu.Unlock()
	e.policyPushes++
}

func (e *statePushEngine) SetQuality(index domain.QualityIndex) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.quality = index
	e.qualityPushes++
}

func (e *statePushEngine) qualityPushed() (domain.QualityIndex, int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.quality, e.qualityPushes
}

func (e *statePushEngine) SetPathHealth(index domain.PathHealthIndex) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.pathHealth = index
	e.pathPushes++
}

func (e *statePushEngine) pathPushed() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.pathPushes
}

func (e *statePushEngine) SetNodeAccessTolerance(toleranceMS int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.tolerance = toleranceMS
	e.tolerancePushes++
}

func (e *statePushEngine) tolerancePushed() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.tolerancePushes
}

func (e *statePushEngine) EvaluateNodeAccessSelection(domain.NodeKey) (NodeAccessSelectionTransition, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.chainEvaluations++
	return NodeAccessSelectionTransition{}, false
}

func (e *statePushEngine) chainEvaluationCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.chainEvaluations
}

// qualityFailStore wraps the probe test store so the quality-table read can be
// made to fail the way a locked or broken database would, while every other
// read keeps working.
type qualityFailStore struct {
	*tierTestStore
	mu       sync.Mutex
	failRead error
}

func (s *qualityFailStore) setFailRead(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failRead = err
}

func (s *qualityFailStore) ListNodeQualityStates(ctx context.Context) ([]domain.NodeQualityState, error) {
	s.mu.Lock()
	err := s.failRead
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return s.tierTestStore.ListNodeQualityStates(ctx)
}

// qualityFailMemStore is the same injection point on the full in-memory store,
// for the flows that need the whole catalog (Refresh, Reconcile).
type qualityFailMemStore struct {
	*memStore
	mu       sync.Mutex
	failRead error
}

func (s *qualityFailMemStore) setFailRead(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failRead = err
}

func (s *qualityFailMemStore) ListNodeQualityStates(ctx context.Context) ([]domain.NodeQualityState, error) {
	s.mu.Lock()
	err := s.failRead
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return s.memStore.ListNodeQualityStates(ctx)
}

// concernLogEntries returns the durable log entries recorded for one runtime
// state concern, in order.
func concernLogEntries(st *tierTestStore, concern string) []domain.LogEntry {
	st.mu.Lock()
	defer st.mu.Unlock()
	out := make([]domain.LogEntry, 0, len(st.logs))
	for _, entry := range st.logs {
		if got, ok := entry.Attrs["concern"]; ok && got == concern {
			out = append(out, entry)
		}
	}
	return out
}

// memConcernLogEntries is the memStore counterpart.
func memConcernLogEntries(st *memStore, concern string) []domain.LogEntry {
	st.mu.Lock()
	defer st.mu.Unlock()
	out := make([]domain.LogEntry, 0, len(st.logs))
	for _, entry := range st.logs {
		if got, ok := entry.Attrs["concern"]; ok && got == concern {
			out = append(out, entry)
		}
	}
	return out
}

// TestPushHealthPublishesQualityIndex pins the wiring of the quality-tier
// gate: a probe round updates the tier, and PushHealth hands the current tiers
// to the runtime so the T1 port routes on the fresh evaluation without waiting
// for a policy rebuild.
func TestPushHealthPublishesQualityIndex(t *testing.T) {
	start := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newTierTestStore()
	store.addNode("nk_a", false)
	store.setProfile("nk_a", 100)
	engine := &qualityPushEngine{fakeEngine: &fakeEngine{}}
	a, err := New(Deps{Clock: clock, Store: store, Prober: newScriptedNodeProber(), Engine: engine})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := a.Catalog.PushHealth(context.Background()); err != nil {
		t.Fatalf("PushHealth: %v", err)
	}
	if engine.pushes == 0 {
		t.Fatal("PushHealth did not publish the quality index")
	}
	if len(engine.quality) != 0 {
		t.Fatalf("quality index before any evaluation = %v, want empty", engine.quality)
	}

	// A probe evaluates the node (T2 initial) and pushes the index again.
	if _, err := a.Probes.ProbeNode(context.Background(), "nk_a"); err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	q, ok := store.qualityOf("nk_a")
	if !ok || !q.Tier.Valid() {
		t.Fatalf("node quality after probe = %+v ok=%v", q, ok)
	}
	if got := engine.quality.Tier("nk_a"); got != q.Tier {
		t.Fatalf("pushed quality tier = %v, want %v", got, q.Tier)
	}
}

// TestQualityReadFailureKeepsOtherRuntimeStatePushes pins the fault isolation of
// a runtime-state push: a failing quality-table read must not skip the health
// push, the path-health push, the auto-chain tolerance update or the node-chain
// selection evaluation. It also pins the warning/recovery logging: one warning
// on the first failure, at most one per interval while it persists, and one
// recovery entry when the read succeeds again.
func TestQualityReadFailureKeepsOtherRuntimeStatePushes(t *testing.T) {
	start := time.Date(2026, 12, 24, 1, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	base := newTierTestStore()
	base.addNode("nk_a", false)
	base.setHealth("nk_a", domain.Health{State: domain.HealthHealthy, LatencyMS: latencyPtr(120)})
	base.setQuality(domain.NodeQualityState{NodeKey: "nk_a", Tier: domain.NodeTierHigh, UpdatedAt: start})
	store := &qualityFailStore{tierTestStore: base}
	store.setFailRead(errors.New("database is locked"))
	engine := &statePushEngine{fakeEngine: &fakeEngine{}}
	a, err := New(Deps{Clock: clock, Store: store, Prober: newScriptedNodeProber(), Engine: engine})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()

	if err := a.Catalog.PushHealth(ctx); err == nil {
		t.Fatal("PushHealth hid the quality-table failure")
	}
	// Health, path health and tolerance still reached the runtime.
	if engine.setHealth == 0 {
		t.Fatal("quality failure skipped the health push")
	}
	if engine.pathPushed() != 1 {
		t.Fatalf("path health pushes = %d, want 1", engine.pathPushed())
	}
	if engine.tolerancePushed() != 1 {
		t.Fatalf("tolerance pushes = %d, want 1", engine.tolerancePushed())
	}
	// Nothing was published, so the runtime keeps whatever it had.
	if _, pushes := engine.qualityPushed(); pushes != 0 {
		t.Fatalf("a failed read published %d quality indexes, want 0", pushes)
	}
	// No read ever succeeded, so the data is unavailable and has no timestamp.
	read := a.Catalog.QualityRead()
	if read.State != domain.QualityStateUnavailable {
		t.Fatalf("quality state after a first failed read = %q, want unavailable", read.State)
	}
	if read.UpdatedAt != nil {
		t.Fatalf("quality updated_at = %v, want nil", read.UpdatedAt)
	}
	warns := concernLogEntries(base, concernQuality)
	if len(warns) != 1 {
		t.Fatalf("quality warnings = %d (%+v), want 1", len(warns), warns)
	}
	if warns[0].Level != "warn" {
		t.Fatalf("quality warning level = %q, want warn", warns[0].Level)
	}
	if warns[0].Attrs["error"] != "database is locked" {
		t.Fatalf("quality warning attrs = %+v", warns[0].Attrs)
	}

	// Still failing inside the interval: no second warning.
	clock.Advance(time.Minute)
	if err := a.Catalog.PushHealth(ctx); err == nil {
		t.Fatal("PushHealth hid the repeated quality-table failure")
	}
	if got := len(concernLogEntries(base, concernQuality)); got != 1 {
		t.Fatalf("quality warnings inside the interval = %d, want 1 (rate limited)", got)
	}

	// Still failing after the interval: the warning repeats and reports how many
	// it suppressed.
	clock.Advance(concernWarnInterval)
	if err := a.Catalog.PushHealth(ctx); err == nil {
		t.Fatal("PushHealth hid the still-failing quality-table read")
	}
	warns = concernLogEntries(base, concernQuality)
	if len(warns) != 2 {
		t.Fatalf("quality warnings after the interval = %d, want 2", len(warns))
	}
	if got := warns[1].Attrs["suppressed"]; got != 1 {
		t.Fatalf("suppressed count = %v, want 1", got)
	}

	// Recovery: one entry, and the current tiers are published again.
	store.setFailRead(nil)
	if err := a.Catalog.PushHealth(ctx); err != nil {
		t.Fatalf("PushHealth after recovery: %v", err)
	}
	quality, pushes := engine.qualityPushed()
	if pushes != 1 {
		t.Fatalf("quality pushes after recovery = %d, want 1", pushes)
	}
	if got := quality.Tier("nk_a"); got != domain.NodeTierHigh {
		t.Fatalf("published tier after recovery = %v, want T1", got)
	}
	entries := concernLogEntries(base, concernQuality)
	if len(entries) != 3 {
		t.Fatalf("quality log entries = %d (%+v), want 3", len(entries), entries)
	}
	if entries[2].Level != "info" || entries[2].Message != "runtime state push recovered" {
		t.Fatalf("recovery entry = %+v", entries[2])
	}
	read = a.Catalog.QualityRead()
	if read.State != domain.QualityStateOK {
		t.Fatalf("quality state after recovery = %q, want ok", read.State)
	}
	if read.UpdatedAt == nil || !read.UpdatedAt.Equal(clock.Now()) {
		t.Fatalf("quality updated_at after recovery = %v, want %v", read.UpdatedAt, clock.Now())
	}
}

// TestQualitySnapshotSurvivesReadFailure pins the stale case: once a read has
// succeeded, a later failure keeps the last published tiers in the runtime and
// reports "stale" with the time of that last success, instead of dropping the
// quality gate.
func TestQualitySnapshotSurvivesReadFailure(t *testing.T) {
	start := time.Date(2026, 12, 24, 2, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	base := newTierTestStore()
	base.addNode("nk_a", false)
	base.setQuality(domain.NodeQualityState{NodeKey: "nk_a", Tier: domain.NodeTierHigh, UpdatedAt: start})
	store := &qualityFailStore{tierTestStore: base}
	engine := &statePushEngine{fakeEngine: &fakeEngine{}}
	a, err := New(Deps{Clock: clock, Store: store, Prober: newScriptedNodeProber(), Engine: engine})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()

	if err := a.Catalog.PushHealth(ctx); err != nil {
		t.Fatalf("PushHealth: %v", err)
	}
	if _, pushes := engine.qualityPushed(); pushes != 1 {
		t.Fatalf("quality pushes = %d, want 1", pushes)
	}
	if read := a.Catalog.QualityRead(); read.State != domain.QualityStateOK || read.UpdatedAt == nil || !read.UpdatedAt.Equal(start) {
		t.Fatalf("quality read after success = %+v", read)
	}

	clock.Advance(5 * time.Minute)
	store.setFailRead(errors.New("database is locked"))
	if err := a.Catalog.PushHealth(ctx); err == nil {
		t.Fatal("PushHealth hid the quality-table failure")
	}
	read := a.Catalog.QualityRead()
	if read.State != domain.QualityStateStale {
		t.Fatalf("quality state after a failure with a snapshot = %q, want stale", read.State)
	}
	if read.UpdatedAt == nil || !read.UpdatedAt.Equal(start) {
		t.Fatalf("quality updated_at = %v, want the last successful read %v", read.UpdatedAt, start)
	}
	if read.Error == "" {
		t.Fatal("stale quality data does not carry the read error")
	}
	// The runtime keeps routing on the last snapshot it was handed.
	if _, pushes := engine.qualityPushed(); pushes != 1 {
		t.Fatalf("quality pushes after the failed read = %d, want 1 (no republish)", pushes)
	}
	quality, _ := engine.qualityPushed()
	if got := quality.Tier("nk_a"); got != domain.NodeTierHigh {
		t.Fatalf("published tier after the failed read = %v, want the last snapshot T1", got)
	}

	// A successful read of an empty table is a valid empty snapshot: it clears
	// the published tiers.
	store.setFailRead(nil)
	base.mu.Lock()
	base.quality = map[domain.NodeKey]domain.NodeQualityState{}
	base.mu.Unlock()
	if err := a.Catalog.PushHealth(ctx); err != nil {
		t.Fatalf("PushHealth: %v", err)
	}
	quality, pushes := engine.qualityPushed()
	if pushes != 2 {
		t.Fatalf("quality pushes after an empty successful read = %d, want 2", pushes)
	}
	if got := quality.Tier("nk_a"); got != 0 {
		t.Fatalf("published tier after an empty successful read = %v, want 0 (cleared)", got)
	}
}

// TestProbeNodeKeepsPathHealthWhenQualityFails pins the single-node probe entry
// point: the probe still applies health and the runtime-state push still updates
// path health, so a broken quality table cannot silently freeze node-access routing.
func TestProbeNodeKeepsPathHealthWhenQualityFails(t *testing.T) {
	start := time.Date(2026, 12, 24, 3, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	base := newTierTestStore()
	base.addNode("nk_a", false)
	store := &qualityFailStore{tierTestStore: base}
	store.setFailRead(errors.New("database is locked"))
	prober := newScriptedNodeProber()
	prober.setOK("nk_a", 90)
	engine := &statePushEngine{fakeEngine: &fakeEngine{}}
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: engine})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	health, err := a.Probes.ProbeNode(context.Background(), "nk_a")
	if err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	if health.State != domain.HealthHealthy {
		t.Fatalf("health after probe = %+v, want healthy", health)
	}
	if engine.pathPushed() == 0 {
		t.Fatal("quality failure skipped the path health push of a single-node probe")
	}
	if got := len(concernLogEntries(base, concernQuality)); got != 1 {
		t.Fatalf("quality warnings after one probe = %d, want 1", got)
	}
	// A second probe inside the interval adds no warning.
	if _, err := a.Probes.ProbeNode(context.Background(), "nk_a"); err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	if got := len(concernLogEntries(base, concernQuality)); got != 1 {
		t.Fatalf("quality warnings after two probes in the interval = %d, want 1", got)
	}
}

// TestSweepKeepsPathHealthWhenQualityFails pins the batch probe entry point.
func TestSweepKeepsPathHealthWhenQualityFails(t *testing.T) {
	start := time.Date(2026, 12, 24, 4, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	base := newTierTestStore()
	for _, key := range []domain.NodeKey{"nk_a", "nk_b"} {
		base.addNode(key, false)
	}
	store := &qualityFailStore{tierTestStore: base}
	store.setFailRead(errors.New("database is locked"))
	prober := newScriptedNodeProber()
	prober.setOK("nk_a", 100)
	prober.setOK("nk_b", 200)
	engine := &statePushEngine{fakeEngine: &fakeEngine{}}
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: engine})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	result, err := a.Probes.Sweep(context.Background())
	if err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	if !result.Applied {
		t.Fatalf("sweep result = %+v, want applied", result)
	}
	for _, key := range []domain.NodeKey{"nk_a", "nk_b"} {
		if h := base.health[key]; h.State != domain.HealthHealthy {
			t.Fatalf("node %s health after sweep = %+v, want healthy", key, h)
		}
	}
	if engine.pathPushed() == 0 {
		t.Fatal("quality failure skipped the path health push of a sweep")
	}
	if engine.tolerancePushed() == 0 {
		t.Fatal("quality failure skipped the tolerance update of a sweep")
	}
	if got := len(concernLogEntries(base, concernQuality)); got != 1 {
		t.Fatalf("quality warnings after one sweep = %d, want 1", got)
	}
}

// TestRefreshRunsEveryStepWhenQualityFails pins the catalog refresh entry point:
// a quality-table failure does not fail the refresh (it is only a read-only
// snapshot; routing keeps the last one), but path health, the tolerance update
// and the node-access selection evaluation still run, the engine is still
// reconciled, and the failure is recorded in the durable log.
func TestRefreshRunsEveryStepWhenQualityFails(t *testing.T) {
	start := time.Date(2026, 12, 24, 5, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	base := newMemStore()
	base.configs = []domain.NodeConfig{{Key: "nk_a", Name: "A", Protocol: "ss", Server: "a.example", Port: 443}}
	base.health = domain.HealthIndex{"nk_a": {State: domain.HealthHealthy, LatencyMS: latencyPtr(100)}}
	base.quality = map[domain.NodeKey]domain.NodeQualityState{
		"nk_a": {NodeKey: "nk_a", Tier: domain.NodeTierHigh, UpdatedAt: start},
	}
	// An existing landing row (with no paths, so no candidate refresh work)
	// makes the selection evaluation observable.
	base.landings = []domain.NodeAccessLanding{{LandingNodeKey: "nk_a", Revision: "1"}}
	store := &qualityFailMemStore{memStore: base}
	store.setFailRead(errors.New("database is locked"))
	engine := &statePushEngine{fakeEngine: &fakeEngine{}}
	a, err := New(Deps{Clock: clock, Store: store, Engine: engine})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if err := a.Catalog.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh failed for a read-only state push: %v", err)
	}
	if engine.setHealth == 0 {
		t.Fatal("quality failure skipped the health push of a refresh")
	}
	if engine.pathPushed() != 1 {
		t.Fatalf("path health pushes during refresh = %d, want 1", engine.pathPushed())
	}
	if engine.tolerancePushed() != 1 {
		t.Fatalf("tolerance pushes during refresh = %d, want 1", engine.tolerancePushed())
	}
	if engine.chainEvaluationCount() != 1 {
		t.Fatalf("node-access evaluations during refresh = %d, want 1", engine.chainEvaluationCount())
	}
	if engine.applyCalls != 1 {
		t.Fatalf("engine applies during refresh = %d, want 1", engine.applyCalls)
	}
	if got := len(memConcernLogEntries(base, concernQuality)); got != 1 {
		t.Fatalf("quality warnings after one refresh = %d, want 1", got)
	}
}

// TestReconcileBuildsDespiteQualityFailure pins the engine reconcile entry
// point: the engine is built and applied, the quality failure is logged, and it
// does not turn into a reconcile error (the runtime keeps the last snapshot).
func TestReconcileBuildsDespiteQualityFailure(t *testing.T) {
	start := time.Date(2026, 12, 24, 6, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	base := newMemStore()
	base.configs = []domain.NodeConfig{{Key: "nk_a", Name: "A", Protocol: "ss", Server: "a.example", Port: 443}}
	store := &qualityFailMemStore{memStore: base}
	store.setFailRead(errors.New("database is locked"))
	engine := &statePushEngine{fakeEngine: &fakeEngine{}}
	a, err := New(Deps{Clock: clock, Store: store, Engine: engine})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	status, err := a.EngineService.Reconcile(context.Background())
	if err != nil {
		t.Fatalf("Reconcile failed for a read-only state push: %v", err)
	}
	if status.State != EngineStateReady {
		t.Fatalf("engine state = %q, want ready (the build must not be skipped)", status.State)
	}
	if engine.applyCalls != 1 {
		t.Fatalf("engine applies = %d, want 1", engine.applyCalls)
	}
	if engine.setHealth == 0 {
		t.Fatal("quality failure skipped the health push of a reconcile")
	}
	if got := len(memConcernLogEntries(base, concernQuality)); got != 1 {
		t.Fatalf("quality warnings after one reconcile = %d, want 1", got)
	}
}

// publishFailMemStore fails the catalog reads BuildPolicy depends on, so a
// policy publish can be made to fail while every other read keeps working.
type publishFailMemStore struct {
	*memStore
	mu       sync.Mutex
	failList error
}

func (s *publishFailMemStore) setFailList(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failList = err
}

func (s *publishFailMemStore) ListEntries(ctx context.Context) ([]domain.Entry, error) {
	s.mu.Lock()
	err := s.failList
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return s.memStore.ListEntries(ctx)
}

// setPolicyCount is the number of policy snapshots the runtime was handed.
func (e *statePushEngine) setPolicyCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.policyPushes
}

// TestPublishPolicyForExitChangeOnlyOnChange pins the exit-profile trigger: the
// policy is republished only when the exit IP or the country routing uses
// changed, never for an unchanged profile, and the country routing uses is the
// configured one when present (the measured exit country only fills in).
func TestPublishPolicyForExitChangeOnlyOnChange(t *testing.T) {
	start := time.Date(2026, 12, 24, 7, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	base := newMemStore()
	base.configs = []domain.NodeConfig{
		{Key: "nk_a", Name: "A", Protocol: "ss", Server: "a.example", Port: 443, Country: "JP"},
		{Key: "nk_b", Name: "B", Protocol: "ss", Server: "b.example", Port: 443, ExitIP: "198.51.100.2", ExitCountry: "us"},
	}
	engine := &statePushEngine{fakeEngine: &fakeEngine{}}
	a, err := New(Deps{Clock: clock, Store: base, Engine: engine})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()

	// First profile for nk_a: no snapshot yet, so the policy is published once.
	if err := a.Catalog.PublishPolicyForExitChange(ctx, "nk_a"); err != nil {
		t.Fatalf("PublishPolicyForExitChange: %v", err)
	}
	if got := engine.setPolicyCount(); got != 1 {
		t.Fatalf("policy publishes after the first exit profile = %d, want 1", got)
	}

	// The same profile again: nothing routing can see changed.
	if err := a.Catalog.PublishPolicyForExitChange(ctx, "nk_a"); err != nil {
		t.Fatalf("PublishPolicyForExitChange: %v", err)
	}
	if got := engine.setPolicyCount(); got != 1 {
		t.Fatalf("policy publishes for an unchanged exit profile = %d, want 1", got)
	}

	// A measured exit IP appears: routing now sees an IPv4 exit.
	base.mu.Lock()
	base.configs[0].ExitIP = "203.0.113.7"
	base.mu.Unlock()
	if err := a.Catalog.PublishPolicyForExitChange(ctx, "nk_a"); err != nil {
		t.Fatalf("PublishPolicyForExitChange: %v", err)
	}
	if got := engine.setPolicyCount(); got != 2 {
		t.Fatalf("policy publishes after the exit IP changed = %d, want 2", got)
	}

	// IPv4 to IPv6: the ip_families filter reads the exit IP, so this publishes.
	base.mu.Lock()
	base.configs[0].ExitIP = "2001:db8::7"
	base.mu.Unlock()
	if err := a.Catalog.PublishPolicyForExitChange(ctx, "nk_a"); err != nil {
		t.Fatalf("PublishPolicyForExitChange: %v", err)
	}
	if got := engine.setPolicyCount(); got != 3 {
		t.Fatalf("policy publishes after the exit IP family changed = %d, want 3", got)
	}

	// A measured exit country does not change routing when a country is
	// configured: the country filter uses the configured country.
	base.mu.Lock()
	base.configs[0].ExitCountry = "us"
	base.mu.Unlock()
	if err := a.Catalog.PublishPolicyForExitChange(ctx, "nk_a"); err != nil {
		t.Fatalf("PublishPolicyForExitChange: %v", err)
	}
	if got := engine.setPolicyCount(); got != 3 {
		t.Fatalf("policy publishes for a masked exit-country change = %d, want 3", got)
	}

	// nk_b has no configured country: its measured exit country is the country
	// routing uses, so a change there does publish.
	base.mu.Lock()
	base.configs[1].ExitCountry = "sg"
	base.mu.Unlock()
	if err := a.Catalog.PublishPolicyForExitChange(ctx, "nk_b"); err != nil {
		t.Fatalf("PublishPolicyForExitChange: %v", err)
	}
	if got := engine.setPolicyCount(); got != 4 {
		t.Fatalf("policy publishes after nk_b's measured exit country changed = %d, want 4", got)
	}
	// The unchanged measured country does not publish again.
	if err := a.Catalog.PublishPolicyForExitChange(ctx, "nk_b"); err != nil {
		t.Fatalf("PublishPolicyForExitChange: %v", err)
	}
	if got := engine.setPolicyCount(); got != 4 {
		t.Fatalf("policy publishes for nk_b's unchanged exit country = %d, want 4", got)
	}

	// A batch call publishes at most once for several changed nodes.
	base.mu.Lock()
	base.configs[0].Country = "DE"
	base.configs[1].ExitIP = "203.0.113.99"
	base.mu.Unlock()
	if err := a.Catalog.PublishPolicyForExitChange(ctx, "nk_a", "nk_b"); err != nil {
		t.Fatalf("PublishPolicyForExitChange: %v", err)
	}
	if got := engine.setPolicyCount(); got != 5 {
		t.Fatalf("policy publishes for one batch with two changed nodes = %d, want 5", got)
	}
}

// TestPublishPolicyForExitChangeRetriesAfterFailure pins the retry rule: a
// failed publish keeps the keys pending, so the next round publishes them even
// though the exit profile is already stored and the caller reports nothing new.
func TestPublishPolicyForExitChangeRetriesAfterFailure(t *testing.T) {
	start := time.Date(2026, 12, 24, 8, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	base := newMemStore()
	base.configs = []domain.NodeConfig{
		{Key: "nk_a", Name: "A", Protocol: "ss", Server: "a.example", Port: 443, Country: "JP"},
	}
	store := &publishFailMemStore{memStore: base}
	engine := &statePushEngine{fakeEngine: &fakeEngine{}}
	a, err := New(Deps{Clock: clock, Store: store, Engine: engine})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()

	if err := a.Catalog.PublishPolicyForExitChange(ctx, "nk_a"); err != nil {
		t.Fatalf("PublishPolicyForExitChange: %v", err)
	}
	if got := engine.setPolicyCount(); got != 1 {
		t.Fatalf("policy publishes after the first exit profile = %d, want 1", got)
	}

	// The profile is stored, but the publish that would have carried it fails.
	base.mu.Lock()
	base.configs[0].ExitIP = "203.0.113.7"
	base.mu.Unlock()
	store.setFailList(errors.New("database is locked"))
	if err := a.Catalog.PublishPolicyForExitChange(ctx, "nk_a"); err == nil {
		t.Fatal("a failed publish was reported as success")
	}
	if got := engine.setPolicyCount(); got != 1 {
		t.Fatalf("policy publishes after a failed publish = %d, want 1", got)
	}
	if got := len(memConcernLogEntries(base, concernExit)); got != 1 {
		t.Fatalf("exit-profile warnings = %d, want 1", got)
	}

	// Next round: the profile is already persisted and the caller has nothing
	// new to report, yet the pending key is retried and published.
	store.setFailList(nil)
	if err := a.Catalog.PublishPolicyForExitChange(ctx); err != nil {
		t.Fatalf("PublishPolicyForExitChange retry: %v", err)
	}
	if got := engine.setPolicyCount(); got != 2 {
		t.Fatalf("policy publishes after the retry = %d, want 2", got)
	}
	entries := memConcernLogEntries(base, concernExit)
	if len(entries) != 2 || entries[1].Level != "info" {
		t.Fatalf("exit-profile log entries = %+v, want a warning then a recovery", entries)
	}

	// Once settled, another round publishes nothing.
	if err := a.Catalog.PublishPolicyForExitChange(ctx); err != nil {
		t.Fatalf("PublishPolicyForExitChange: %v", err)
	}
	if got := engine.setPolicyCount(); got != 2 {
		t.Fatalf("policy publishes after the retry settled = %d, want 2", got)
	}
}

// probePublishStore adds the catalog reads BuildPolicy needs to the probe test
// store, so a probe can drive PublishPolicyForExitChange. Like the real adapter
// it merges the stored exit profile into the node config, which is exactly what
// the exit-profile signature reads.
type probePublishStore struct {
	*tierTestStore
	// failMu guards failList only; s.mu is the embedded store's mutex, which
	// guards nodes/profiles/health.
	failMu   sync.Mutex
	failList error
}

func (s *probePublishStore) setFailList(err error) {
	s.failMu.Lock()
	defer s.failMu.Unlock()
	s.failList = err
}

func (s *probePublishStore) listErr() error {
	s.failMu.Lock()
	defer s.failMu.Unlock()
	return s.failList
}

func (s *probePublishStore) ListEntries(context.Context) ([]domain.Entry, error) {
	if err := s.listErr(); err != nil {
		return nil, err
	}
	return nil, nil
}

func (s *probePublishStore) ListAccounts(context.Context, int64) ([]domain.Account, error) {
	return nil, nil
}

func (s *probePublishStore) ListNodeAccessPaths(context.Context, domain.NodeKey) ([]domain.NodeAccessPath, error) {
	return nil, nil
}
func (s *probePublishStore) ListAllNodeAccessPaths(context.Context) (map[domain.NodeKey][]domain.NodeAccessPath, error) {
	return map[domain.NodeKey][]domain.NodeAccessPath{}, nil
}

func (s *probePublishStore) ListZones(context.Context) ([]domain.Zone, error) {
	return nil, nil
}

func (s *probePublishStore) ListNodeConfigs(context.Context) ([]domain.NodeConfig, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]domain.NodeConfig, 0, len(s.nodes))
	for key := range s.nodes {
		cfg, _ := s.configLocked(key)
		out = append(out, cfg)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

func (s *probePublishStore) GetNodeConfig(_ context.Context, key domain.NodeKey) (domain.NodeConfig, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cfg, ok := s.configLocked(key)
	if !ok {
		return domain.NodeConfig{}, domain.ErrNotFound
	}
	return cfg, nil
}

// configLocked mirrors the store adapter: the measured exit profile fills in
// ExitIP/ExitCountry of the node config.
func (s *probePublishStore) configLocked(key domain.NodeKey) (domain.NodeConfig, bool) {
	n, ok := s.nodes[key]
	if !ok {
		return domain.NodeConfig{}, false
	}
	cfg := domain.NodeConfig{
		Key: key, Name: n.Name, Protocol: n.Protocol, Server: n.Server, Port: n.Port,
		Country: n.Country, Disabled: n.Disabled,
	}
	if p, ok := s.profiles[key]; ok {
		cfg.ExitIP = p.ExitIP
		cfg.ExitCountry = p.Country
	}
	return cfg, true
}

// exitProfileOutcome is a successful probe that also refreshed the profile.
func exitProfileOutcome(ip, country string) ProbeOutcome {
	return ProbeOutcome{
		OK: true, LatencyMS: 90,
		ExitProfile: &domain.ExitProfile{
			ExitIP: ip, Country: country, NetworkType: domain.NetworkTypeUnknown,
		},
	}
}

// setOutcome overrides the scripted prober outcome for one node.
func (p *scriptedNodeProber) setOutcome(key domain.NodeKey, out ProbeOutcome) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.outcomes[key] = out
}

// policyExitIP returns the exit IP the published policy carries for one node,
// which is what the ip_families filter and the candidates view read.
func policyExitIP(policy domain.PolicySnapshot, key domain.NodeKey) (string, bool) {
	for _, route := range policy.Nodes {
		if route.Key == key {
			return route.ExitIP, true
		}
	}
	return "", false
}

// TestProbeNodePublishesPolicyOnExitChange pins the single-node probe trigger: a
// fresh exit profile republishes the policy snapshot so the new exit IP joins
// routing immediately, and republishing never rebuilds the engine (same hash and
// generation) nor applies a new spec.
func TestProbeNodePublishesPolicyOnExitChange(t *testing.T) {
	start := time.Date(2026, 12, 24, 9, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := &probePublishStore{tierTestStore: newTierTestStore()}
	store.addNode("nk_a", false)
	prober := newScriptedNodeProber()
	prober.setOutcome("nk_a", exitProfileOutcome("203.0.113.7", "JP"))
	engine := &fakeEngine{}
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: engine})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()

	// Baseline: the policy is published once for the empty profile.
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	before := a.EngineService.Status()
	if before.Hash == "" || engine.applyCalls != 1 {
		t.Fatalf("baseline engine = %+v applies=%d", before, engine.applyCalls)
	}
	if beforeIP, _ := policyExitIP(engine.lastPolicy, "nk_a"); beforeIP != "" {
		t.Fatalf("baseline exit IP = %q, want empty before the first profile", beforeIP)
	}
	baseline := engine.setPolicy

	if _, err := a.Probes.ProbeNode(ctx, "nk_a"); err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	if got := engine.setPolicy; got != baseline+1 {
		t.Fatalf("policy publishes after the exit profile appeared = %d, want %d", got, baseline+1)
	}
	if ip, _ := policyExitIP(engine.lastPolicy, "nk_a"); ip != "203.0.113.7" {
		t.Fatalf("published exit IP = %q, want the measured 203.0.113.7", ip)
	}
	after := a.EngineService.Status()
	if after.Hash != before.Hash || after.Generation != before.Generation {
		t.Fatalf("exit-profile publish changed the engine: before=%+v after=%+v", before, after)
	}
	if engine.applyCalls != 1 {
		t.Fatalf("engine applies after the exit-profile publish = %d, want 1 (no rebuild)", engine.applyCalls)
	}

	// The same profile again: nothing routing can see changed.
	if _, err := a.Probes.ProbeNode(ctx, "nk_a"); err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	if got := engine.setPolicy; got != baseline+1 {
		t.Fatalf("policy publishes for an unchanged profile = %d, want %d", got, baseline+1)
	}
}

// TestSweepPublishesPolicyOncePerRound pins the batch trigger: one round with
// several profile changes publishes the policy exactly once, and a round that
// changes nothing publishes nothing.
func TestSweepPublishesPolicyOncePerRound(t *testing.T) {
	start := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := &probePublishStore{tierTestStore: newTierTestStore()}
	store.addNode("nk_a", false)
	store.addNode("nk_b", false)
	prober := newScriptedNodeProber()
	prober.setOutcome("nk_a", exitProfileOutcome("203.0.113.7", "JP"))
	prober.setOutcome("nk_b", exitProfileOutcome("198.51.100.9", "SG"))
	engine := &fakeEngine{}
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: engine})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()

	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	before := a.EngineService.Status()
	baseline := engine.setPolicy

	if _, err := a.Probes.Sweep(ctx); err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	// Two changed nodes, one publish for the round.
	if got := engine.setPolicy; got != baseline+1 {
		t.Fatalf("policy publishes for one round with two changed nodes = %d, want %d", got, baseline+1)
	}
	for _, key := range []domain.NodeKey{"nk_a", "nk_b"} {
		if ip, ok := policyExitIP(engine.lastPolicy, key); !ok || ip == "" {
			t.Fatalf("published policy is missing the exit IP of %s: %q ok=%v", key, ip, ok)
		}
	}
	if after := a.EngineService.Status(); after.Hash != before.Hash || after.Generation != before.Generation {
		t.Fatalf("sweep exit-profile publish changed the engine: before=%+v after=%+v", before, after)
	}
	if engine.applyCalls != 1 {
		t.Fatalf("engine applies after the sweep = %d, want 1 (no rebuild)", engine.applyCalls)
	}

	// The profiles are fresh now, so the next round fetches none and publishes
	// nothing.
	clock.Advance(time.Minute)
	if _, err := a.Probes.Sweep(ctx); err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	if got := engine.setPolicy; got != baseline+1 {
		t.Fatalf("policy publishes for a round without profile changes = %d, want %d", got, baseline+1)
	}
}

// TestProbeNodeRetriesFailedExitPublish pins the retry rule at the probe entry
// point: a publish that fails (the catalog could not be rebuilt) is logged and
// kept pending, and the next round republishes even though the profile itself
// did not change again.
func TestProbeNodeRetriesFailedExitPublish(t *testing.T) {
	start := time.Date(2026, 12, 24, 11, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	base := newTierTestStore()
	base.addNode("nk_a", false)
	store := &probePublishStore{tierTestStore: base}
	prober := newScriptedNodeProber()
	prober.setOutcome("nk_a", exitProfileOutcome("203.0.113.7", "JP"))
	engine := &fakeEngine{}
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: engine})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()

	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	baseline := engine.setPolicy

	// The publish fails: the probe itself must still succeed and record health
	// and profile.
	store.setFailList(errors.New("database is locked"))
	health, err := a.Probes.ProbeNode(ctx, "nk_a")
	if err != nil {
		t.Fatalf("ProbeNode must not fail for a policy publish error: %v", err)
	}
	if health.State != domain.HealthHealthy {
		t.Fatalf("health after the probe = %+v, want healthy", health)
	}
	if got := engine.setPolicy; got != baseline {
		t.Fatalf("policy publishes after the failed publish = %d, want %d (unchanged)", got, baseline)
	}
	if got := len(concernLogEntries(base, concernExit)); got != 1 {
		t.Fatalf("exit-profile warnings = %d, want 1", got)
	}

	// Next round: the profile is already stored, but the pending key is
	// retried and the policy finally carries the new exit IP.
	store.setFailList(nil)
	if _, err := a.Probes.ProbeNode(ctx, "nk_a"); err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	if got := engine.setPolicy; got != baseline+1 {
		t.Fatalf("policy publishes after the retry = %d, want %d", got, baseline+1)
	}
	if ip, _ := policyExitIP(engine.lastPolicy, "nk_a"); ip != "203.0.113.7" {
		t.Fatalf("published exit IP after the retry = %q, want 203.0.113.7", ip)
	}
	entries := concernLogEntries(base, concernExit)
	if len(entries) != 2 || entries[1].Level != "info" {
		t.Fatalf("exit-profile log entries = %+v, want a warning then a recovery", entries)
	}
}

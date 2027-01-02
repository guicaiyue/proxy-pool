package app

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// --- minimal account/entry writes used by the budget regression test ------
// memStore intentionally embeds Store and implements only what earlier tests
// exercised; these additions keep the test self-contained and in-memory.

func (s *memStore) CreateEntry(ctx context.Context, e domain.Entry) (domain.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var maxID int64
	for _, row := range s.entries {
		if row.ID > maxID {
			maxID = row.ID
		}
	}
	e.ID = maxID + 1
	e.Revision = "1"
	s.entries = append(s.entries, e)
	return e, nil
}

func (s *memStore) UpdateEntry(ctx context.Context, id int64, expectRevision string, mutate func(*domain.Entry) error) (domain.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.entries {
		if s.entries[i].ID != id {
			continue
		}
		if expectRevision != "" && expectRevision != s.entries[i].Revision {
			return domain.Entry{}, &domain.PreconditionError{Revision: s.entries[i].Revision}
		}
		e := s.entries[i]
		if err := mutate(&e); err != nil {
			return domain.Entry{}, err
		}
		if err := e.Validate(); err != nil {
			return domain.Entry{}, err
		}
		s.entries[i] = e
		return e, nil
	}
	return domain.Entry{}, domain.ErrNotFound
}

func (s *memStore) GetAccount(ctx context.Context, entryID, id int64) (domain.Account, error) {
	for _, a := range s.accounts[entryID] {
		if a.ID == id {
			return a, nil
		}
	}
	return domain.Account{}, domain.ErrNotFound
}

func (s *memStore) CreateAccount(ctx context.Context, a domain.Account, password string) (domain.Account, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	list := s.accounts[a.EntryID]
	var maxID int64
	for _, row := range list {
		if row.ID > maxID {
			maxID = row.ID
		}
	}
	a.ID = maxID + 1
	a.Revision = "1"
	s.accounts[a.EntryID] = append(list, a)
	return a, nil
}

func (s *memStore) UpdateAccount(ctx context.Context, entryID, id int64, expectRevision string, mutate func(*domain.Account) error) (domain.Account, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	list := s.accounts[entryID]
	for i := range list {
		if list[i].ID != id {
			continue
		}
		if expectRevision != "" && expectRevision != list[i].Revision {
			return domain.Account{}, &domain.PreconditionError{Revision: list[i].Revision}
		}
		a := list[i]
		if err := mutate(&a); err != nil {
			return domain.Account{}, err
		}
		if err := a.Validate(); err != nil {
			return domain.Account{}, err
		}
		list[i] = a
		s.accounts[entryID] = list
		return a, nil
	}
	return domain.Account{}, domain.ErrNotFound
}

// TestNodeAccessViewTransitMetricsAndNoGain pins the simplified node-access
// view: the selected path's own latency is the only transit metric, gain is
// never synthesized, and sample age alone never marks a path stale.
func TestNodeAccessViewTransitMetricsAndNoGain(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	now := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	store.health["nk_l"] = domain.Health{LatencyMS: int64Ptr(100), CheckedAt: &now}
	store.health["nk_a"] = domain.Health{LatencyMS: int64Ptr(50), CheckedAt: &now}
	store.health["nk_b"] = domain.Health{LatencyMS: int64Ptr(60), CheckedAt: &now}
	store.health["nk_c"] = domain.Health{LatencyMS: int64Ptr(70), CheckedAt: &now}
	store.entries = []domain.Entry{{ID: 1, Name: "spec", Enabled: true, Failover: &domain.EntryFailover{}}}
	store.accounts[1] = []domain.Account{{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: "nk_l"}}}
	seedAccessLanding(t, store, "nk_l", now)
	a, viewClock := newNodeProbeApp(t, store, newNodeFakeProber(), &fakeEngine{})
	viewClock.now = now

	// A direct current path with a measured latency reports direct_faster.
	direct := memSamplePath(testPath("nk_l", "nk_l"), 280, now)
	replaceProbeLandingPaths(t, store, "nk_l", []domain.NodeAccessPath{direct}, &now)
	view, err := a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.State != NodeAccessStateDirect || view.ReasonCode != NodeAccessReasonDirectFaster {
		t.Fatalf("direct state/reason = %s/%s", view.State, view.ReasonCode)
	}
	if view.GainMS != nil || view.GainPercent != nil || view.TransitBestMS != nil || view.TransitMeasured != 0 {
		t.Fatalf("direct metrics = gain %v/%v transit %v/%d, want null/null null/0", view.GainMS, view.GainPercent, view.TransitBestMS, view.TransitMeasured)
	}

	// An unmeasured direct path reports direct_unmeasured.
	replaceProbeLandingPaths(t, store, "nk_l", []domain.NodeAccessPath{testPath("nk_l", "nk_l")}, &now)
	view, err = a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.State != NodeAccessStateDirect || view.ReasonCode != NodeAccessReasonDirectUnmeasured {
		t.Fatalf("unmeasured direct state/reason = %s/%s", view.State, view.ReasonCode)
	}

	// A transit current path reports optimized/primary_retained with its own
	// measured latency; gain and a direct baseline are not synthesized.
	transit := memSamplePath(testPath("nk_l", "nk_a", "nk_l"), 40, now)
	replaceProbeLandingPaths(t, store, "nk_l", []domain.NodeAccessPath{transit}, &now)
	view, err = a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.State != NodeAccessStateOptimized || view.ReasonCode != NodeAccessReasonPrimaryRetained {
		t.Fatalf("transit state/reason = %s/%s", view.State, view.ReasonCode)
	}
	if view.GainMS != nil || view.GainPercent != nil {
		t.Fatalf("transit gain = %v/%v, want null", view.GainMS, view.GainPercent)
	}
	if view.TransitBestMS == nil || *view.TransitBestMS != 40 || view.TransitMeasured != 1 {
		t.Fatalf("transit metrics = %v/%d, want 40/1", view.TransitBestMS, view.TransitMeasured)
	}
	if view.Direct != nil {
		t.Fatalf("transit direct baseline = %+v, want nil", view.Direct)
	}

	// Samples never expire by age: a 7-day-old sample is still the current
	// measurement, is not marked stale, and keeps the transit view optimized.
	old := now.Add(-7 * 24 * time.Hour)
	aged := memSamplePath(testPath("nk_l", "nk_a", "nk_l"), 40, old)
	replaceProbeLandingPaths(t, store, "nk_l", []domain.NodeAccessPath{aged}, &now)
	view, err = a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.State != NodeAccessStateOptimized || view.ReasonCode != NodeAccessReasonPrimaryRetained {
		t.Fatalf("aged sample state/reason = %s/%s, want optimized/primary_retained", view.State, view.ReasonCode)
	}
	if view.Stale {
		t.Fatal("7-day-old sample marked stale by age")
	}
	if view.MeasuredAt == nil || !view.MeasuredAt.Equal(old) {
		t.Fatalf("measured_at = %v, want the stored sample time %v", view.MeasuredAt, old)
	}
	if view.TransitBestMS == nil || *view.TransitBestMS != 40 || view.TransitMeasured != 1 {
		t.Fatalf("aged transit metrics = %v/%d, want 40/1", view.TransitBestMS, view.TransitMeasured)
	}
	for _, c := range view.Candidates {
		if c.CheckedAt == nil || !c.CheckedAt.Equal(old) {
			t.Fatalf("candidate checked_at = %v, want %v", c.CheckedAt, old)
		}
	}
}

// TestNodeAccessManagedCountAndLandingKeyUniqueness: managed rows are keyed by
// landing_node_key, so creating a row for an already managed landing conflicts
// instead of producing a duplicate, and Reconcile reports the landing rows that
// actually exist after pruning.
func TestNodeAccessManagedCountAndLandingKeyUniqueness(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	for i := range store.configs {
		if store.configs[i].Key != "nk_l" {
			store.configs[i].SourceIDs = nil
		}
	}
	store.health["nk_l"] = domain.Health{}
	store.entries = []domain.Entry{{ID: 1, Name: "spec", Enabled: true, Failover: &domain.EntryFailover{}}}
	store.accounts[1] = []domain.Account{{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: "nk_l"}}}
	a := newTestApp(t, store, &fakeEngine{})

	res, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Created) != 1 || res.Created[0] != "nk_l" || res.Managed != 1 {
		t.Fatalf("first reconcile = %+v, want created nk_l and managed=1", res)
	}
	view, err := a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if !view.Managed {
		t.Fatalf("view managed=%v, want managed row", view.Managed)
	}
	// The view carries no chain identity: the landed node key is the only
	// identity exposed, and chain_id/chain_enabled are gone from the contract.
	rawView, err := json.Marshal(view)
	if err != nil {
		t.Fatalf("marshal view: %v", err)
	}
	for _, forbidden := range []string{"chain_id", "chain_enabled"} {
		if strings.Contains(string(rawView), `"`+forbidden+`"`) {
			t.Fatalf("node access view must not expose %s: %s", forbidden, rawView)
		}
	}
	landingsList, err := store.ListNodeAccessLandings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	foundManaged := false
	for _, l := range landingsList {
		if l.LandingNodeKey == "nk_l" {
			foundManaged = true
		}
	}
	if !foundManaged {
		t.Fatal("expected stored managed landing row for nk_l")
	}
	// The landing key is the primary key: a second row for the same landing
	// conflicts instead of duplicating it.
	if _, err := store.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: "nk_l"}); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("duplicate landing create error = %v, want ErrConflict", err)
	}
	managed, err := store.GetNodeAccessLanding(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if managed.LandingNodeKey != "nk_l" {
		t.Fatalf("managed row = %+v, want landing nk_l", managed)
	}

	// A second reconcile keeps the managed landing and counts it once.
	res, err = a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.Managed != 1 || len(res.Created) != 0 || len(res.Failed) != 0 {
		t.Fatalf("second reconcile = %+v, want stable managed=1", res)
	}

	// Disabling the landing prunes the managed row; Managed counts actual rows
	// after pruning (0).
	for i := range store.configs {
		if store.configs[i].Key == "nk_l" {
			store.configs[i].Disabled = true
		}
	}
	res, err = a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.Managed != 0 {
		t.Fatalf("reconcile after landing disabled managed=%d, want 0 actual managed rows", res.Managed)
	}
	if _, err := store.GetNodeAccessLanding(ctx, "nk_l"); err == nil {
		t.Fatalf("managed landing row was not pruned after landing disabled")
	}
}

// TestNodeAccessTierProbeCapPrioritizesOldestMeasured: when real referenced
// demand in one tick exceeds nodeAccessMaxDuePerTick, the oldest measured (or
// never-measured) landings are processed first, so repeated ticks cannot starve
// one landing behind fresher ones.
func TestNodeAccessTierProbeCapPrioritizesOldestMeasured(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	tier := domain.NodeTierNormal
	interval := domain.NodeAccessTierInterval(tier)
	tick := domain.NodeAccessTierTick(tier)
	keys := nodeLandingKeysSameSlot(t, interval, tick, nodeAccessMaxDuePerTick+5)
	for _, key := range keys {
		createNodeProbeLanding(t, store, clock, key)
	}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: &lockedMemStore{memStore: store}, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseFailoverWake(a)
	pauseNodeAccessWake(a)
	advanceFixedClockToNodeAccessDue(clock, keys[0], interval, tick, time.Time{})
	oldTimes := make(map[domain.NodeKey]time.Time, len(keys))
	lat := int64(80)
	for i, key := range keys {
		old := clock.now.Add(-time.Duration(600+i*10) * time.Second)
		if ok, err := store.SetNodeAccessPathSample(ctx, key, "n:"+string(key), &lat, old); err != nil || !ok {
			t.Fatalf("seed path sample for %s = %v, %v", key, ok, err)
		}
		oldTimes[key] = old
	}
	if err := a.Probes.ProbeNodeAccessForTier(ctx, tier); err != nil {
		t.Fatal(err)
	}
	// The 32 oldest are indices 5..36 (i=36 is 960s old, i=0 is 600s old).
	expectedProbed := make(map[domain.NodeKey]bool, nodeAccessMaxDuePerTick)
	for i := len(keys) - nodeAccessMaxDuePerTick; i < len(keys); i++ {
		expectedProbed[keys[i]] = true
	}
	probed := 0
	for i, key := range keys {
		paths := mustListNodeAccessPaths(t, store, key)
		if len(paths) != 1 || paths[0].CheckedAt == nil {
			t.Fatalf("landing %s has no current path sample: %+v", key, paths)
		}
		if expectedProbed[key] {
			probed++
			if !paths[0].CheckedAt.After(oldTimes[key]) {
				t.Fatalf("oldest landing %s was not probed: checked_at=%v old=%v", key, paths[0].CheckedAt, oldTimes[key])
			}
		} else if !paths[0].CheckedAt.Equal(oldTimes[key]) {
			t.Fatalf("newer landing %s was probed ahead of an older one (i=%d checked_at=%v old=%v)", key, i, paths[0].CheckedAt, oldTimes[key])
		}
	}
	if probed != nodeAccessMaxDuePerTick {
		t.Fatalf("probed landings = %d, want %d", probed, nodeAccessMaxDuePerTick)
	}
	if got := prober.callCount(); got != nodeAccessMaxDuePerTick {
		t.Fatalf("prober calls = %d, want %d (one current path per landing)", got, nodeAccessMaxDuePerTick)
	}
}

// TestNodeAccessTierProbeExcludesDisabledLandingBeforeCap: landings whose config
// is disabled must not occupy per-tick probe slots. They are filtered before the
// 32-landing cap, so a crowded slot still serves the one probeable landing.
func TestNodeAccessTierProbeExcludesDisabledLandingBeforeCap(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_a"] = domain.Health{LatencyMS: int64Ptr(50)}
	prober := newNodeFakeProber()
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	a, err := New(Deps{Clock: clock, Store: &lockedMemStore{memStore: store}, Prober: prober, Engine: &fakeEngine{}})
	if err != nil {
		t.Fatal(err)
	}
	pauseFailoverWake(a)
	pauseNodeAccessWake(a)
	tier := domain.NodeTierT2
	interval := domain.NodeAccessTierInterval(tier)
	tick := domain.NodeAccessTierTick(tier)
	keys := nodeLandingKeysSameSlot(t, interval, tick, nodeAccessMaxDuePerTick+1)
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	target := keys[len(keys)-1]
	for _, key := range keys {
		createNodeProbeLanding(t, store, clock, key)
	}
	for _, key := range keys[:len(keys)-1] {
		disableProbeNodeConfig(store, key)
	}
	advanceFixedClockToNodeAccessDue(clock, target, interval, tick, time.Time{})
	if err := a.Probes.ProbeNodeAccessForTier(ctx, tier); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 1 {
		t.Fatalf("prober calls = %d, want 1 (disabled landings filtered before the cap)", got)
	}
	if got := tagsOf(prober.snapshotCalls()); !reflectStrings(got, []string{"n:" + string(target)}) {
		t.Fatalf("probed tags = %v, want only the probeable landing %s", got, target)
	}
	paths := mustListNodeAccessPaths(t, store, target)
	if len(paths) != 1 || paths[0].CheckedAt == nil || !paths[0].CheckedAt.Equal(clock.now) {
		t.Fatalf("target path sample = %+v, want a fresh probe at %v", paths, clock.now)
	}
	view, err := a.NodeAccess.View(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	if view.State != NodeAccessStateDirect || view.ReasonCode != NodeAccessReasonDirectFaster {
		t.Fatalf("target view state/reason = %s/%s, want direct/direct_faster", view.State, view.ReasonCode)
	}
}

func disableProbeNodeConfig(store *memStore, key domain.NodeKey) {
	for i := range store.configs {
		if store.configs[i].Key == key {
			store.configs[i].Disabled = true
		}
	}
}

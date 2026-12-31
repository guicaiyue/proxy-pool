package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

// TestNodeAccessGainRequiresFreshSuccessfulSides covers the node-detail gain:
// only two recent successful samples from the same validity rule are
// comparable. A failed direct probe (even with an old EWMA), an explicitly
// stale direct sample, an aged direct sample and an aged transit sample all
// produce null gain, while a fresh direct vs fresh transit produces the
// expected difference. Stale/aged reasons explain why the gain is absent.
func TestNodeAccessGainRequiresFreshSuccessfulSides(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	store.health["nk_a"] = domain.Health{State: domain.HealthHealthy}
	store.health["nk_b"] = domain.Health{State: domain.HealthHealthy}
	store.health["nk_c"] = domain.Health{State: domain.HealthHealthy}
	store.entries = []domain.Entry{{ID: 1, Name: "spec", Enabled: true, Failover: &domain.EntryFailover{}}}
	store.accounts[1] = []domain.Account{{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: "nk_l"}}}
	clock := &fixedClock{now: time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)}
	_, cands := nodeAccessSeedManagedChain(t, store, "nk_l", clock.now)
	directTag, transits := nodeAccessCandidateKeys(cands, "nk_l")
	if directTag == "" || len(transits) == 0 {
		t.Fatalf("candidate shape missing direct/transit: direct=%q transit=%v", directTag, transits)
	}
	transitTag := transits[0]
	a, _ := newNodeProbeApp(t, store, newNodeFakeProber(), &fakeEngine{})
	_ = clock
	// newNodeProbeApp uses its own fixed clock (2026-12-19 02:00 UTC).
	appClock := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	now := appClock
	policy := domain.DefaultProbePolicy()

	successAt := func(at time.Time) domain.NodeAccessPathHealth {
		return applyNodeAccessPathProbe(domain.NodeAccessPathHealth{}, ProbeOutcome{OK: true, LatencyMS: 280}, at, policy)
	}
	failed := applyNodeAccessPathProbe(successAt(now.Add(-time.Hour)), ProbeOutcome{OK: false, Error: "timeout"}, now, policy)
	if failed.State != domain.HealthDegraded || failed.EWMAms == 0 {
		t.Fatalf("failed fixture state=%s EWMA=%v, want degraded with old EWMA", failed.State, failed.EWMAms)
	}
	stale := successAt(now.Add(-time.Hour))
	stale = markNodeCandidateStale(stale, now, 5*time.Minute)
	if !stale.Stale {
		t.Fatal("stale fixture not marked stale")
	}
	old := now.Add(-7 * 24 * time.Hour)
	aged := domain.NodeAccessPathHealth{
		State: domain.HealthHealthy, LatencyMS: func() *int64 { v := int64(280); return &v }(),
		EWMAms: 280, P95ms: 280, SampleCount: 2, SuccessCount: 2, CheckedAt: &old, UpdatedAt: old,
	}
	freshTransit := nodeAccessHealth(40, now)

	cases := []struct {
		name       string
		direct     domain.NodeAccessPathHealth
		transit    domain.NodeAccessPathHealth
		wantGain   *float64
		wantReason string
		wantDetail string
		wantStale  string
	}{
		{"fresh both", successAt(now), freshTransit, floatPtr(240), NodeAccessReasonTransitFaster, "", ""},
		{"failed direct", failed, freshTransit, nil, NodeAccessReasonDirectUnavailable, "直连不可用", ""},
		{"stale direct", stale, freshTransit, nil, NodeAccessReasonDirectUnmeasured, "过期", "direct"},
		{"aged direct", aged, freshTransit, nil, NodeAccessReasonDirectUnmeasured, "过期", "direct"},
		{"aged transit", successAt(now), aged, nil, NodeAccessReasonDirectFaster, "", "transit"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store.pathHealth["nk_l"] = domain.PathHealthIndex{directTag: tc.direct, transitTag: tc.transit}
			view, err := a.NodeAccess.View(ctx, "nk_l")
			if err != nil {
				t.Fatal(err)
			}
			if tc.wantGain == nil {
				if view.GainMS != nil || view.GainPercent != nil {
					t.Fatalf("gain = %v/%v, want null/null", view.GainMS, view.GainPercent)
				}
			} else if view.GainMS == nil || *view.GainMS != *tc.wantGain {
				t.Fatalf("gain = %v, want %v", view.GainMS, *tc.wantGain)
			}
			if view.ReasonCode != tc.wantReason {
				t.Fatalf("reason = %s, want %s", view.ReasonCode, tc.wantReason)
			}
			if tc.wantDetail != "" && !strings.Contains(view.Detail, tc.wantDetail) {
				t.Fatalf("detail = %q, want substring %q", view.Detail, tc.wantDetail)
			}
			if tc.wantStale == "direct" {
				if view.Direct == nil || !view.Direct.Stale {
					t.Fatalf("direct stale flag = %+v, want stale", view.Direct)
				}
			}
			if tc.wantStale == "transit" {
				found := false
				for _, c := range view.Candidates {
					if c.Tag == transitTag {
						found = true
						if !c.Health.Stale {
							t.Fatalf("transit candidate not marked stale: %+v", c)
						}
					}
				}
				if !found {
					t.Fatalf("transit candidate missing from view: %+v", view.Candidates)
				}
			}
		})
	}
}

func floatPtr(v float64) *float64 { return &v }

// TestNodeAccessViewRejectsAgedTransitPathWhenLandingDown: the view shares the
// sample freshness window. An aged transit sample (not flagged stale) cannot
// keep or prove a down landing reachable, including when the runtime reports it
// as the current path key.
func TestNodeAccessViewRejectsAgedTransitPathWhenLandingDown(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthDown}
	store.health["nk_a"] = domain.Health{State: domain.HealthHealthy}
	store.entries = []domain.Entry{{ID: 1, Name: "spec", Enabled: true, Failover: &domain.EntryFailover{}}}
	store.accounts[1] = []domain.Account{{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: "nk_l"}}}
	clock := &fixedClock{now: time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)}
	_, cands := nodeAccessSeedManagedChain(t, store, "nk_l", clock.now)
	directTag, transits := nodeAccessCandidateKeys(cands, "nk_l")
	if directTag == "" || len(transits) == 0 {
		t.Fatalf("candidate shape missing direct/transit")
	}
	transitTag := transits[0]
	rtEngine := &nodeAccessViewEngine{fakeEngine: &fakeEngine{}, landing: "nk_l", currentTag: transitTag, ready: map[string]bool{directTag: true, transitTag: true}}
	a, _ := newNodeProbeApp(t, store, newNodeFakeProber(), rtEngine)
	now := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	old := now.Add(-7 * 24 * time.Hour)
	aged := nodeAccessHealth(40, old)
	aged.Stale = false
	store.pathHealth["nk_l"] = domain.PathHealthIndex{
		directTag:  {State: domain.HealthDown, FailureCount: 3, ConsecutiveFailures: 3},
		transitTag: aged,
	}
	view, err := a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.Current != nil || view.State != NodeAccessStateUnavailable {
		t.Fatalf("aged transit current=%+v state=%s, want unavailable", view.Current, view.State)
	}
	if len(view.Candidates) == 0 {
		t.Fatal("candidates missing")
	}
	for _, c := range view.Candidates {
		if c.Tag == transitTag && !c.Health.Stale {
			t.Fatalf("aged transit candidate not shown stale: %+v", c)
		}
	}
	// A fresh successful transit sample restores the path (control).
	store.pathHealth["nk_l"] = domain.PathHealthIndex{
		directTag:  {State: domain.HealthDown, FailureCount: 3, ConsecutiveFailures: 3},
		transitTag: nodeAccessHealth(40, now),
	}
	view, err = a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.Current == nil || view.Current.Tag != transitTag || view.State != NodeAccessStateOptimized {
		t.Fatalf("fresh transit current=%+v state=%s, want optimized transit", view.Current, view.State)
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
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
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
		t.Fatalf("view managed=%v, want managed chain", view.Managed)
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

	// Disabling the landing prunes the managed chain; Managed counts actual
	// rows after pruning (0).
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
		t.Fatalf("reconcile after landing disabled managed=%d, want 0 actual managed chains", res.Managed)
	}
	if _, err := store.GetNodeAccessLanding(ctx, "nk_l"); err == nil {
		t.Fatalf("managed landing row was not pruned after landing disabled")
	}
}

// TestNodeAccessViewSampleTTLFollowsLandingTier: the detail view uses the
// tier-derived candidate lifetime (T1 180s, T2 900s) rather than the global
// settings probe interval. A 200s-old transit sample is expired for a T1
// landing but still fresh for a T2 landing; a down landing is rejected in the
// first case and recovered in the second.
func TestNodeAccessViewSampleTTLFollowsLandingTier(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthDown}
	store.health["nk_a"] = domain.Health{State: domain.HealthHealthy}
	store.entries = []domain.Entry{{ID: 1, Name: "spec", Enabled: true, Failover: &domain.EntryFailover{}}}
	store.accounts[1] = []domain.Account{{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: "nk_l"}}}
	// newNodeProbeApp uses this fixed clock; seed and sample times follow it.
	appNow := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	_, cands := nodeAccessSeedManagedChain(t, store, "nk_l", appNow)
	directTag, transits := nodeAccessCandidateKeys(cands, "nk_l")
	if directTag == "" || len(transits) == 0 {
		t.Fatalf("candidate shape missing direct/transit")
	}
	// Sample is 200s old: inside T2's 900s window, outside T1's 180s window.
	checked := appNow.Add(-200 * time.Second)
	lat := int64(30)
	transit := domain.NodeAccessPathHealth{State: domain.HealthHealthy, SuccessCount: 2, SampleCount: 2, EWMAms: 30, LatencyMS: &lat, CheckedAt: &checked, UpdatedAt: checked}
	directDown := domain.NodeAccessPathHealth{State: domain.HealthDown, FailureCount: 3, ConsecutiveFailures: 3, CheckedAt: &appNow, UpdatedAt: appNow}
	store.pathHealth["nk_l"] = domain.PathHealthIndex{directTag: directDown, transits[0]: transit}
	a, _ := newNodeProbeApp(t, store, newNodeFakeProber(), &fakeEngine{})
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierHigh}
	view, err := a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.Current != nil || view.State != NodeAccessStateUnavailable {
		t.Fatalf("T1 200s-old sample current=%+v state=%s, want unavailable (TTL 180s)", view.Current, view.State)
	}
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	view, err = a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.Current == nil || view.Current.Tag != transits[0] || view.State != NodeAccessStateOptimized {
		t.Fatalf("T2 200s-old sample current=%+v state=%s, want optimized transit (TTL 900s)", view.Current, view.State)
	}
}

// TestNodeAccessProbeRecoveryFollowsTierSchedule runs continuous production
// tier probes (short and default probe interval settings) for T1, T2 and a
// managed T3 landing scheduled at T2. The down landing stays recovered through
// every scheduled round, and after scheduling stops beyond the tier sample TTL
// the old success evidence is rejected again.
func TestNodeAccessProbeRecoveryFollowsTierSchedule(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	cases := []struct {
		name     string
		tier     domain.NodeTier
		sched    domain.NodeTier
		probeSec int
		ttl      time.Duration
	}{
		{"T1 short", domain.NodeTierHigh, domain.NodeTierHigh, 60, 180 * time.Second},
		{"T2 short", domain.NodeTierNormal, domain.NodeTierNormal, 60, 900 * time.Second},
		{"managed T3 short", domain.NodeTierBad, domain.NodeTierNormal, 60, 900 * time.Second},
		{"T1 default", domain.NodeTierHigh, domain.NodeTierHigh, 300, 180 * time.Second},
		{"T2 default", domain.NodeTierNormal, domain.NodeTierNormal, 300, 900 * time.Second},
		{"managed T3 default", domain.NodeTierBad, domain.NodeTierNormal, 300, 900 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newMemStore()
			store.settings.ProbeIntervalS = tc.probeSec
			store.settings.NodeAccessProbeIntervalS = 0
			store.configs = nodeTestConfigs()
			store.health["nk_l"] = domain.Health{State: domain.HealthDown}
			store.health["nk_a"] = domain.Health{State: domain.HealthHealthy}
			store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: tc.tier}
			prober := newNodeFakeProber()
			_, cands := nodeAccessSeedManagedChain(t, store, "nk_l", nodeChainTestRefreshAt)
			var direct domain.NodeAccessPath
			transitCount := 0
			for _, c := range cands {
				if len(c.Hops) == 1 {
					direct = c
				} else {
					transitCount++
				}
			}
			if direct.Tag == "" || transitCount == 0 {
				t.Fatalf("candidate shape missing direct/transit: %+v", cands)
			}
			directTag := domain.PathTerminalTag(direct.Hops)
			a, clock := newNodeProbeApp(t, store, prober, &fakeEngine{})
			pauseNodeAccessWake(a)
			if a.Probes == nil {
				t.Fatal("ProbeService missing")
			}
			clock.now = base
			interval := domain.NodeAccessTierInterval(tc.sched)
			tick := domain.NodeAccessTierTick(tc.sched)
			stepsPerRound := int(interval / tick)
			if stepsPerRound < 1 {
				stepsPerRound = 1
			}
			for round := 0; round < 3; round++ {
				for i := 0; i < stepsPerRound; i++ {
					clock.now = clock.now.Add(tick)
					prober.outcomes[directTag] = ProbeOutcome{OK: false, Error: "timeout", At: clock.now}
					for _, c := range cands {
						if len(c.Hops) > 1 {
							prober.outcomes[domain.PathTerminalTag(c.Hops)] = ProbeOutcome{OK: true, LatencyMS: 40, At: clock.now}
						}
					}
					if err := a.Probes.ProbeNodeChainsForTier(ctx, tc.sched); err != nil {
						t.Fatalf("round %d tick %d: %v", round, i, err)
					}
				}
				view, err := a.NodeAccess.View(ctx, "nk_l")
				if err != nil {
					t.Fatal(err)
				}
				if view.State != NodeAccessStateOptimized || view.Current == nil {
					t.Fatalf("round %d view = %s current=%+v, want optimized transit", round, view.State, view.Current)
				}
			}
			// Confirm scheduling actually refreshed successful transit samples
			// across multiple rounds (the probes rotate among the transit
			// candidates).
			health, err := store.GetNodeAccessPathHealth(ctx, "nk_l")
			if err != nil {
				t.Fatal(err)
			}
			totalSuccess := 0
			var latest time.Time
			for _, c := range cands {
				if len(c.Hops) == 1 {
					continue
				}
				h := health[c.Tag]
				totalSuccess += h.SuccessCount
				if h.CheckedAt != nil && h.CheckedAt.After(latest) {
					latest = *h.CheckedAt
				}
			}
			if totalSuccess < 3 || latest.IsZero() {
				t.Fatalf("continuous probes did not refresh transit samples: successes=%d latest=%v", totalSuccess, latest)
			}
			// Stop scheduling: once every transit sample is older than the
			// tier TTL the down landing must no longer be recovered by old
			// success evidence.
			clock.now = latest.Add(tc.ttl + 10*time.Second)
			view, err := a.NodeAccess.View(ctx, "nk_l")
			if err != nil {
				t.Fatal(err)
			}
			if view.Current != nil || view.State != NodeAccessStateUnavailable {
				t.Fatalf("after scheduling stopped view current=%+v state=%s, want unavailable", view.Current, view.State)
			}
		})
	}
}

// TestNodeChainTierProbeCapPrioritizesOldestMeasured: when real referenced
// demand in one tick exceeds nodeChainMaxDuePerTick, the oldest measured (or
// never-measured) landings are processed first, so repeated ticks cannot starve
// one landing behind fresher ones.
func TestNodeChainTierProbeCapPrioritizesOldestMeasured(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	tier := domain.NodeTierNormal
	interval := domain.NodeAccessTierInterval(tier)
	tick := domain.NodeAccessTierTick(tier)
	keys := nodeLandingKeysSameSlot(t, interval, tick, nodeChainMaxDuePerTick+5)
	for _, key := range keys {
		createNodeProbeLanding(t, store, clock, key)
	}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: &lockedMemStore{memStore: store}, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseFailoverWake(a)
	advanceFixedClockToNodeAccessDue(clock, keys[0], interval, tick, time.Time{})
	oldTimes := make(map[domain.NodeKey]time.Time, len(keys))
	for i, key := range keys {
		old := clock.now.Add(-time.Duration(600+i*10) * time.Second)
		if err := store.SetNodeAccessLandingHealth(ctx, key, domain.Health{State: domain.HealthHealthy, CheckedAt: &old}); err != nil {
			t.Fatal(err)
		}
		oldTimes[key] = old
	}
	if err := a.Probes.ProbeNodeChainsForTier(ctx, tier); err != nil {
		t.Fatal(err)
	}
	// The 32 oldest are indices 5..36 (i=36 is 960s old, i=0 is 600s old).
	expectedProbed := make(map[domain.NodeKey]bool, nodeChainMaxDuePerTick)
	for i := len(keys) - nodeChainMaxDuePerTick; i < len(keys); i++ {
		expectedProbed[keys[i]] = true
	}
	probed := 0
	for i, key := range keys {
		stored, err := store.GetNodeAccessLanding(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		if stored.Health.CheckedAt == nil {
			t.Fatalf("landing %s has no checked_at", key)
		}
		if expectedProbed[key] {
			probed++
			if !stored.Health.CheckedAt.After(oldTimes[key]) {
				t.Fatalf("oldest landing %s was not probed: checked_at=%v old=%v", key, stored.Health.CheckedAt, oldTimes[key])
			}
		} else {
			if !stored.Health.CheckedAt.Equal(oldTimes[key]) {
				t.Fatalf("newer landing %s was probed ahead of an older one (i=%d checked_at=%v old=%v)", key, i, stored.Health.CheckedAt, oldTimes[key])
			}
		}
	}
	if probed != nodeChainMaxDuePerTick {
		t.Fatalf("probed landings = %d, want %d", probed, nodeChainMaxDuePerTick)
	}
	if got := prober.callCount(); got != nodeChainMaxDuePerTick*2 {
		t.Fatalf("prober calls = %d, want %d", got, nodeChainMaxDuePerTick*2)
	}
}

// TestNodeChainTierProbeExcludesDisabledLandingBeforeCap: disabled landings
// must not occupy per-tick probe slots. Those landings are filtered (using the
// round snapshot and the same landing gate as the in-lock check) before the
// 32-landing cap, so a crowded slot still serves the managed landing whose
// direct probe is down and is probeable through transit.
func TestNodeChainTierProbeExcludesDisabledLandingBeforeCap(t *testing.T) {
	for _, n := range []int{31, 32} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			ctx := context.Background()
			store := newMemStore()
			store.configs = nodeTestConfigs()
			store.health["nk_a"] = domain.Health{State: domain.HealthHealthy}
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
			keys := nodeLandingKeysSameSlot(t, interval, tick, 33)
			// Sort so the target landing is lexicographically largest: under
			// the oldest-first tie-break it is the last due landing, so it is
			// only served when disabled landings are filtered before the cap.
			sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
			target := keys[len(keys)-1]
			idle := keys[:len(keys)-1]
			for i := 0; i < n; i++ {
				createNodeProbeLanding(t, store, clock, idle[i])
			}
			store.health[target] = domain.Health{State: domain.HealthDown}
			store.quality[target] = domain.NodeQualityState{NodeKey: target, Tier: domain.NodeTierT3}
			store.entries = append(store.entries, domain.Entry{ID: 100, Enabled: true, Failover: &domain.EntryFailover{}})
			store.accounts[100] = []domain.Account{{ID: 1, EntryID: 100, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: target}}}
			createNodeProbeLanding(t, store, clock, target)
			cands, err := store.ListNodeAccessPaths(ctx, target)
			if err != nil {
				t.Fatal(err)
			}
			for _, c := range cands {
				if len(c.Hops) == 1 {
					prober.outcomes[c.Tag] = ProbeOutcome{OK: false, Error: "timeout"}
				}
			}
			advanceFixedClockToNodeAccessDue(clock, target, interval, tick, time.Time{})
			for i := 0; i <= 120; i++ {
				if i == 2 {
					for _, key := range idle[:n] {
						disableProbeNodeConfig(store, key)
					}
				}
				if err := a.Probes.ProbeNodeChainsForTier(ctx, tier); err != nil {
					t.Fatal(err)
				}
				view, err := a.NodeAccess.View(ctx, target)
				if err != nil {
					t.Fatal(err)
				}
				if (i == 60 || i == 96 || i == 120) && view.State != NodeAccessStateOptimized {
					t.Fatalf("disabled landings starved managed transit at %ds: state=%s", 10*i, view.State)
				}
				clock.now = clock.now.Add(tick)
			}
		})
	}
}

func disableProbeNodeConfig(store *memStore, key domain.NodeKey) {
	for i := range store.configs {
		if store.configs[i].Key == key {
			store.configs[i].Disabled = true
		}
	}
}

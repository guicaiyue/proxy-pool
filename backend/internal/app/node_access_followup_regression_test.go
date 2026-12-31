package app

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// followupHookStore runs a callback whenever Reconcile re-reads a landing row
// for deletion. Tests use it to publish a protection fact between plan
// generation and the delete commit without changing the review fixtures.
type followupHookStore struct {
	*memStore
	beforeGetLanding func(domain.NodeKey)
}

func (s *followupHookStore) GetNodeAccessLanding(ctx context.Context, landing domain.NodeKey) (domain.NodeAccessLanding, error) {
	l, err := s.memStore.GetNodeAccessLanding(ctx, landing)
	if err == nil && s.beforeGetLanding != nil {
		s.beforeGetLanding(landing)
	}
	return l, err
}

// followupCreateFailStore fails one managed-landing creation for a chosen
// landing, letting a test observe that a failed allocation does not advance the
// port cursor or count as coverage.
type followupCreateFailStore struct {
	*memStore
	failLanding domain.NodeKey
	failLeft    int
}

func (s *followupCreateFailStore) CreateNodeAccessLandingWithPaths(ctx context.Context, l domain.NodeAccessLanding, now time.Time, build func(domain.NodeAccessLanding) []domain.NodeAccessPath) (domain.NodeAccessLanding, error) {
	if s.failLeft > 0 && l.LandingNodeKey == s.failLanding {
		s.failLeft--
		return domain.NodeAccessLanding{}, errors.New("followup injected create failure")
	}
	return s.memStore.CreateNodeAccessLandingWithPaths(ctx, l, now, build)
}

// followupReadbackStore can fail selected ListNodeAccessLandings reads and
// simulate a concurrent landing creation (the store commits the row but reports
// conflict to the creator).
type followupReadbackStore struct {
	*memStore
	listCalls     int
	failListCalls map[int]bool
	conflict      bool
}

func (s *followupReadbackStore) ListNodeAccessLandings(ctx context.Context) ([]domain.NodeAccessLanding, error) {
	s.listCalls++
	if s.failListCalls[s.listCalls] {
		return nil, errors.New("followup injected list failure")
	}
	return s.memStore.ListNodeAccessLandings(ctx)
}

func (s *followupReadbackStore) CreateNodeAccessLandingWithPaths(ctx context.Context, l domain.NodeAccessLanding, now time.Time, build func(domain.NodeAccessLanding) []domain.NodeAccessPath) (domain.NodeAccessLanding, error) {
	created, err := s.memStore.CreateNodeAccessLandingWithPaths(ctx, l, now, build)
	if err != nil {
		return created, err
	}
	if s.conflict {
		s.conflict = false
		return domain.NodeAccessLanding{}, domain.ErrConflict
	}
	return created, nil
}

func followupRefreshPool(t *testing.T, st *memStore, rt *nodeAccessRoutingEngine, now time.Time, transit map[domain.NodeKey]int64, improved map[domain.NodeKey]bool) {
	t.Helper()
	for k, h := range st.health {
		h.CheckedAt = &now
		st.health[k] = h
		rt.view.Effective[k] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: h.LatencyMS, CheckedAt: &now}
	}
	setDiscoveryTransitSamples(t, st, rt, now, transit, improved)
}

// TestNodeAccessEmptyPoolCoversUntriedPendingLanding is the formal regression
// for the repeated-already-tested counterexample. With 64 JP + 1 SG and
// 65 JP + 1 SG, the only SG landing must be explored even while it is pending
// service evidence, and the actual probe must reach it (not merely a Created
// count). Both the 16-minute long interval and the 10-second short tick are
// exercised.
func TestNodeAccessEmptyPoolCoversUntriedPendingLanding(t *testing.T) {
	for _, tc := range []struct {
		name   string
		jp     int
		step   time.Duration
		rounds int
	}{
		{name: "long_64jp", jp: 64, step: 16 * time.Minute, rounds: 12},
		{name: "long_65jp", jp: 65, step: 16 * time.Minute, rounds: 12},
		{name: "tick_64jp", jp: 64, step: 10 * time.Second, rounds: 181},
		{name: "tick_65jp", jp: 65, step: 10 * time.Second, rounds: 181},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			st, rt, a, clock := mixedPriorityDiscoveryFixture(t, tc.jp+1, tc.jp+1)
			st.entries[0].Failover = &domain.EntryFailover{}
			st.entries[0].Filter.Countries = []string{"JP", "SG"}
			st.entries[0].Filter.RequiredServices = []string{"anthropic"}
			st.entries = append(st.entries, domain.Entry{ID: 2, Name: "JP-only", Enabled: true, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(400), RequiredServices: []string{"anthropic"}}})
			appendDiscoverySystemPorts(st, 100)
			configureDiscoveryJPNodes(st, rt)
			target := st.configs[tc.jp].Key
			st.configs[tc.jp].Country = "SG"
			st.configs[tc.jp].ExitCountry = "SG"
			rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
			rt.view.Services = domain.ServiceIndex{}
			rs := newReachabilityTestStore()
			keys := make([]domain.NodeKey, 0, len(st.configs))
			for _, c := range st.configs {
				keys = append(keys, c.Key)
				seedReachabilityNode(rs, c.Key, false)
			}
			p := newReachabilityTestProber()
			reach := newReachabilityTestApp(t, rs, p, newReachabilityTestEngine(keys...), clock)
			a.Failover.SetReachability(reach.Reachability)
			for round := 1; round <= tc.rounds; round++ {
				now := clock.now
				via := map[domain.NodeKey]int64{}
				improved := map[domain.NodeKey]bool{}
				for k, h := range st.health {
					h.CheckedAt = &now
					st.health[k] = h
					rt.view.Effective[k] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: h.LatencyMS, CheckedAt: &now}
					via[k] = 180
					if k == target {
						via[k] = 70
					}
					improved[k] = true
				}
				setDiscoveryTransitSamples(t, st, rt, now, via, improved)
				if err := a.Failover.RetestOnce(ctx); err != nil {
					t.Fatal(err)
				}
				for _, c := range st.configs {
					if rec, ok := rs.record(c.Key); ok && rec.CheckedAt.Equal(now) && rec.Status == domain.ReachabilityPass {
						schedulerSetService(rt, c, now, map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityPass})
					}
				}
				pool, err := a.Entries.Candidates(ctx, 1)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
					t.Fatal(err)
				}
				if len(pool.Items) > 0 {
					if p.nodeCalls(target) == 0 {
						t.Fatalf("round=%d pool served without probing target %s", round, target)
					}
					return
				}
				clock.now = now.Add(tc.step)
			}
			t.Fatalf("empty pool after %d rounds despite explorable %s (targetCalls=%d)", tc.rounds, target, p.nodeCalls(target))
		})
	}
}

// followupSharedScenario mirrors the shared-port counterexample with
// configurable port placement and input order. It returns the cursor after the
// first round and whether the SG target entered the candidate pool within 12
// rounds.
func followupSharedScenario(t *testing.T, sharedAtHead, reverseInput bool) (int64, bool) {
	t.Helper()
	ctx := context.Background()
	st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 66, 66)
	// Port 2 is the SG port that must get its own primary opportunity.
	st.entries = append(st.entries, domain.Entry{ID: 2, Name: "SG", Failover: &domain.EntryFailover{}, Enabled: true, Filter: domain.Filter{Countries: []string{"SG"}, MaxLatencyMS: int64Ptr(100)}})
	if sharedAtHead {
		st.entries = append(st.entries, domain.Entry{ID: 1, Name: "JP-fast", Enabled: true, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(90)}})
		st.entries = append(st.entries, domain.Entry{ID: 3, Name: "JP", Enabled: true, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100)}})
	} else {
		st.entries = append(st.entries, domain.Entry{ID: 1, Name: "JP", Enabled: true, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100)}})
		st.entries = append(st.entries, domain.Entry{ID: 3, Name: "JP-fast", Enabled: true, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(90)}})
	}
	st.entries = append(st.entries, domain.Entry{ID: 4, Name: "pinned", Failover: &domain.EntryFailover{}, Enabled: true})
	for i := 0; i < 63; i++ {
		k := st.configs[i].Key
		st.configs[i].Country = "US"
		st.accounts[4] = append(st.accounts[4], domain.Account{ID: int64(i + 1), EntryID: 4, Enabled: true, Username: string(k), Target: &domain.AccountTarget{NodeKey: k}})
	}
	appendDiscoverySystemPorts(st, 100)
	target := st.configs[65].Key
	st.configs[65].Country = "SG"
	rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
	if reverseInput {
		for i, j := 0, len(st.entries)-1; i < j; i, j = i+1, j-1 {
			st.entries[i], st.entries[j] = st.entries[j], st.entries[i]
		}
		for i, j := 0, len(st.accounts[4])-1; i < j; i, j = i+1, j-1 {
			st.accounts[4][i], st.accounts[4][j] = st.accounts[4][j], st.accounts[4][i]
		}
	}
	var firstCursor int64
	served := false
	for round := 1; round <= 12; round++ {
		now := clock.now
		via := map[domain.NodeKey]int64{}
		improved := map[domain.NodeKey]bool{}
		for k, h := range st.health {
			h.CheckedAt = &now
			st.health[k] = h
			rt.view.Effective[k] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: h.LatencyMS, CheckedAt: &now}
			via[k] = 180
			if k == target {
				via[k] = 70
			}
			improved[k] = true
		}
		setDiscoveryTransitSamples(t, st, rt, now, via, improved)
		pool, err := a.Entries.Candidates(ctx, 2)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		if round == 1 {
			firstCursor = a.NodeAccess.portCursor
		}
		if len(pool.Items) > 0 {
			served = true
			break
		}
		clock.now = now.Add(16 * time.Minute)
	}
	return firstCursor, served
}

// TestNodeAccessSharedLandingCursorPrimaryNominator verifies that a shared
// landing has one primary nominator and its beneficiaries do not advance the
// cursor. It covers the shared port at the head/tail of the port queue,
// reversed input order, a shared manual target and a failed create.
func TestNodeAccessSharedLandingCursorPrimaryNominator(t *testing.T) {
	t.Run("shared_tail", func(t *testing.T) {
		cursor, served := followupSharedScenario(t, false, false)
		if cursor != 1 {
			t.Fatalf("cursor=%d want 1 (primary port only)", cursor)
		}
		if !served {
			t.Fatal("SG never allocated across successful grants")
		}
	})
	t.Run("shared_head", func(t *testing.T) {
		cursor, served := followupSharedScenario(t, true, false)
		if cursor != 1 {
			t.Fatalf("cursor=%d want 1 (primary port only)", cursor)
		}
		if !served {
			t.Fatal("SG never allocated across successful grants")
		}
	})
	t.Run("reversed_input", func(t *testing.T) {
		cursor, served := followupSharedScenario(t, false, true)
		if cursor != 1 {
			t.Fatalf("cursor=%d want 1 (primary port only)", cursor)
		}
		if !served {
			t.Fatal("SG never allocated across successful grants")
		}
	})

	t.Run("manual_target_shared", func(t *testing.T) {
		ctx := context.Background()
		st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 65, 65)
		st.configs[64].Country = "SG"
		st.configs[64].ExitCountry = "SG"
		rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
		st.entries = []domain.Entry{
			{ID: 4, Name: "pinned", Failover: &domain.EntryFailover{}, Enabled: true},
			{ID: 2, Name: "SG", Failover: &domain.EntryFailover{}, Enabled: true, Filter: domain.Filter{Countries: []string{"SG"}, MaxLatencyMS: int64Ptr(100)}},
		}
		for i := 0; i < 63; i++ {
			key := st.configs[i].Key
			st.accounts[4] = append(st.accounts[4], domain.Account{ID: int64(i + 1), EntryID: 4, Enabled: true, Username: string(key), Target: &domain.AccountTarget{NodeKey: key}})
		}
		key := st.configs[64].Key
		st.accounts[4] = append(st.accounts[4], domain.Account{ID: 64, EntryID: 4, Enabled: true, Username: string(key), Target: &domain.AccountTarget{NodeKey: key}})
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		if a.NodeAccess.portCursor != 0 {
			t.Fatalf("cursor=%d want 0: a manual target has no port primary nominator", a.NodeAccess.portCursor)
		}
		if schedulerChainCount(t, st, "nk_064") != 1 {
			t.Fatal("pinned target chain missing")
		}
		clock.now = clock.now.Add(16 * time.Minute)
		now := clock.now
		via := map[domain.NodeKey]int64{"nk_064": 70}
		improved := map[domain.NodeKey]bool{"nk_064": true}
		followupRefreshPool(t, st, rt, now, via, improved)
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		pool, err := a.Entries.Candidates(ctx, 2)
		if err != nil {
			t.Fatal(err)
		}
		if len(pool.Items) == 0 {
			t.Fatal("shared manual target did not serve the SG port")
		}
	})

	t.Run("create_failure", func(t *testing.T) {
		ctx := context.Background()
		st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 66, 66)
		for i := 0; i < 63; i++ {
			st.configs[i].Country = "US"
		}
		st.configs[65].Country = "SG"
		st.configs[65].ExitCountry = "SG"
		st.configs[63].Country = "JP"
		st.configs[63].ExitCountry = "JP"
		rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
		st.entries = []domain.Entry{
			{ID: 1, Name: "JP", Failover: &domain.EntryFailover{}, Enabled: true, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100)}},
			{ID: 2, Name: "SG", Failover: &domain.EntryFailover{}, Enabled: true, Filter: domain.Filter{Countries: []string{"SG"}, MaxLatencyMS: int64Ptr(100)}},
			{ID: 4, Name: "pinned", Failover: &domain.EntryFailover{}, Enabled: true},
		}
		for i := 0; i < 63; i++ {
			key := st.configs[i].Key
			st.accounts[4] = append(st.accounts[4], domain.Account{ID: int64(i + 1), EntryID: 4, Enabled: true, Username: string(key), Target: &domain.AccountTarget{NodeKey: key}})
		}
		store := &followupCreateFailStore{memStore: st, failLanding: "nk_063", failLeft: 1}
		a.NodeAccess.store = store
		now := clock.now
		via := map[domain.NodeKey]int64{"nk_063": 180, "nk_065": 70}
		improved := map[domain.NodeKey]bool{"nk_063": true, "nk_065": true}
		followupRefreshPool(t, st, rt, now, via, improved)
		if _, err := a.NodeAccess.Reconcile(ctx); err == nil {
			t.Fatal("expected injected create failure")
		}
		if a.NodeAccess.portCursor != 0 {
			t.Fatalf("failed create advanced cursor to %d", a.NodeAccess.portCursor)
		}
		if schedulerChainCount(t, st, "nk_063") != 0 {
			t.Fatal("failed create left a chain")
		}
		clock.now = now.Add(16 * time.Minute)
		followupRefreshPool(t, st, rt, clock.now, via, improved)
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		if schedulerChainCount(t, st, "nk_063") != 1 {
			t.Fatal("landing was not retried after create failure")
		}
		if a.NodeAccess.portCursor != 1 {
			t.Fatalf("cursor=%d want 1 after successful primary create", a.NodeAccess.portCursor)
		}
	})
}

// TestNodeAccessWaitingPortsTurnWithinPortCount pins the fairness bound for
// one usable slot: with P persistently waiting ports, each one must receive a
// primary opportunity within P effective opportunities. Pinned hard landings
// hold 63 slots and system ports make the unpinned chain an optimization donor,
// so each round grants exactly one waiting port and advances the cursor.
func TestNodeAccessWaitingPortsTurnWithinPortCount(t *testing.T) {
	ctx := context.Background()
	st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 66, 66)
	for i := 0; i < 63; i++ {
		st.configs[i].Country = "US"
	}
	st.configs[63].Country = "SG"
	st.configs[63].ExitCountry = "SG"
	st.configs[64].Country = "JP"
	st.configs[64].ExitCountry = "JP"
	st.configs[65].Country = "US"
	st.configs[65].ExitCountry = "US"
	rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
	st.entries = []domain.Entry{
		{ID: 1, Name: "SG", Failover: &domain.EntryFailover{}, Enabled: true, Filter: domain.Filter{Countries: []string{"SG"}, MaxLatencyMS: int64Ptr(100)}},
		{ID: 2, Name: "JP", Failover: &domain.EntryFailover{}, Enabled: true, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100)}},
		{ID: 3, Name: "US-free", Failover: &domain.EntryFailover{}, Enabled: true, Filter: domain.Filter{Countries: []string{"US"}, MaxLatencyMS: int64Ptr(100)}},
		{ID: 4, Name: "pinned", Failover: &domain.EntryFailover{}, Enabled: true},
	}
	for i := 0; i < 63; i++ {
		key := st.configs[i].Key
		st.accounts[4] = append(st.accounts[4], domain.Account{ID: int64(i + 1), EntryID: 4, Enabled: true, Username: string(key), Target: &domain.AccountTarget{NodeKey: key}})
	}
	appendDiscoverySystemPorts(st, 100)
	wantCursor := []int64{1, 2, 3, 1}
	wantCreated := []domain.NodeKey{"nk_063", "nk_064", "nk_065", "nk_063"}
	for round := 1; round <= len(wantCursor); round++ {
		now := clock.now
		via := map[domain.NodeKey]int64{}
		improved := map[domain.NodeKey]bool{}
		for _, cfg := range st.configs {
			key := cfg.Key
			h := st.health[key]
			h.CheckedAt = &now
			st.health[key] = h
			rt.view.Effective[key] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: h.LatencyMS, CheckedAt: &now}
			via[key] = 180
			improved[key] = true
		}
		setDiscoveryTransitSamples(t, st, rt, now, via, improved)
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if a.NodeAccess.portCursor != wantCursor[round-1] {
			t.Fatalf("round=%d cursor=%d want %d (created=%v)", round, a.NodeAccess.portCursor, wantCursor[round-1], res.Created)
		}
		if !discoveryKeySetHas(res.Created, wantCreated[round-1]) {
			t.Fatalf("round=%d created=%v want %s", round, res.Created, wantCreated[round-1])
		}
		clock.now = now.Add(16 * time.Minute)
	}
}

// TestNodeAccessPreDeleteRevalidationCancelsLateProtection covers the
// plan-vs-commit race. The destructive hook publishes a fact only when
// Reconcile reads the chain inside the execute phase, after the planner has
// already chosen the delete list.
func TestNodeAccessPreDeleteRevalidationCancelsLateProtection(t *testing.T) {
	ctx := context.Background()

	t.Run("service_pass_late", func(t *testing.T) {
		st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 65, 65)
		s := &followupHookStore{memStore: st}
		a.NodeAccess.store = s
		st.entries[0].Filter.RequiredServices = []string{"anthropic"}
		configureDiscoveryJPNodes(st, rt)
		rt.view.Services = domain.ServiceIndex{}
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		refresh := func() {
			now := clock.now
			via := map[domain.NodeKey]int64{}
			improved := map[domain.NodeKey]bool{}
			for key, h := range st.health {
				h.CheckedAt = &now
				st.health[key] = h
				rt.view.Effective[key] = schedulerObs(300, now, false, "")
				via[key] = 80
				improved[key] = true
			}
			setDiscoveryTransitSamples(t, st, rt, now, via, improved)
			for _, cfg := range st.configs {
				status := domain.ReachabilityChallenge
				if cfg.Key == "nk_064" {
					status = domain.ReachabilityPass
				}
				schedulerSetService(rt, cfg, now, map[string]domain.ReachabilityStatus{"anthropic": status})
			}
		}
		clock.now = clock.now.Add(16 * time.Minute)
		refresh()
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		clock.now = clock.now.Add(61 * time.Second)
		refresh()
		target := domain.NodeKey("nk_000")
		pre := -1
		s.beforeGetLanding = func(key domain.NodeKey) {
			if key != target || pre != -1 {
				return
			}
			schedulerSetService(rt, st.configs[0], clock.now, map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityPass})
			pool, err := a.Entries.Candidates(ctx, 1)
			if err != nil {
				t.Fatal(err)
			}
			pre = len(pool.Items)
		}
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if pre != 1 {
			t.Fatalf("precondition got=%d want sole eligible landing", pre)
		}
		if discoveryKeySetHas(res.Removed, target) {
			t.Fatalf("late service PASS still deleted %s", target)
		}
		if schedulerChainCount(t, st, target) != 1 {
			t.Fatalf("late protection left no chain for %s", target)
		}
		pool, err := a.Entries.Candidates(ctx, 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(pool.Items) != 1 {
			t.Fatalf("post pool=%d want 1 after canceled delete", len(pool.Items))
		}
	})

	t.Run("traffic_late", func(t *testing.T) {
		st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 65, 65)
		engine := &discoveryDemandRoutingEngine{nodeAccessRoutingEngine: rt}
		a.NodeAccess.engine = engine
		s := &followupHookStore{memStore: st}
		a.NodeAccess.store = s
		appendDiscoverySystemPorts(st, 100)
		first, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		clock.now = clock.now.Add(16 * time.Minute)
		now := clock.now
		via := map[domain.NodeKey]int64{}
		improved := map[domain.NodeKey]bool{}
		for key, h := range st.health {
			h.CheckedAt = &now
			st.health[key] = h
			rt.view.Effective[key] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: h.LatencyMS, CheckedAt: &now}
			via[key] = 180
			improved[key] = true
		}
		setDiscoveryTransitSamples(t, st, rt, now, via, improved)
		target := first.Created[0]
		injected := false
		s.beforeGetLanding = func(key domain.NodeKey) {
			if key == target && !injected {
				injected = true
				engine.demand = []LandingDemand{{Key: target, LastUsed: now}}
			}
		}
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !injected {
			t.Fatal("late demand hook did not run")
		}
		if discoveryKeySetHas(res.Removed, target) {
			t.Fatalf("late traffic still deleted %s", target)
		}
		if schedulerChainCount(t, st, target) != 1 {
			t.Fatalf("late traffic left no chain for %s", target)
		}
	})

	t.Run("no_change_deletes", func(t *testing.T) {
		st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 65, 65)
		s := &followupHookStore{memStore: st}
		a.NodeAccess.store = s
		st.entries[0].Filter.RequiredServices = []string{"anthropic"}
		configureDiscoveryJPNodes(st, rt)
		rt.view.Services = domain.ServiceIndex{}
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		refresh := func() {
			now := clock.now
			via := map[domain.NodeKey]int64{}
			improved := map[domain.NodeKey]bool{}
			for key, h := range st.health {
				h.CheckedAt = &now
				st.health[key] = h
				rt.view.Effective[key] = schedulerObs(300, now, false, "")
				via[key] = 80
				improved[key] = true
			}
			setDiscoveryTransitSamples(t, st, rt, now, via, improved)
			for _, cfg := range st.configs {
				status := domain.ReachabilityChallenge
				if cfg.Key == "nk_064" {
					status = domain.ReachabilityPass
				}
				schedulerSetService(rt, cfg, now, map[string]domain.ReachabilityStatus{"anthropic": status})
			}
		}
		clock.now = clock.now.Add(16 * time.Minute)
		refresh()
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		clock.now = clock.now.Add(61 * time.Second)
		refresh()
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !discoveryKeySetHas(res.Removed, "nk_000") {
			t.Fatalf("no-change plan did not remove expected donor: removed=%v", res.Removed)
		}
		if !discoveryKeySetHas(res.Created, "nk_064") {
			t.Fatalf("no-change plan did not create replacement: created=%v", res.Created)
		}
	})

	t.Run("protection_revoked_before_delete", func(t *testing.T) {
		st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 65, 65)
		s := &followupHookStore{memStore: st}
		a.NodeAccess.store = s
		st.entries[0].Filter.RequiredServices = []string{"anthropic"}
		configureDiscoveryJPNodes(st, rt)
		rt.view.Services = domain.ServiceIndex{}
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		refresh := func() {
			now := clock.now
			via := map[domain.NodeKey]int64{}
			improved := map[domain.NodeKey]bool{}
			for key, h := range st.health {
				h.CheckedAt = &now
				st.health[key] = h
				rt.view.Effective[key] = schedulerObs(300, now, false, "")
				via[key] = 80
				improved[key] = true
			}
			setDiscoveryTransitSamples(t, st, rt, now, via, improved)
			for _, cfg := range st.configs {
				status := domain.ReachabilityChallenge
				if cfg.Key == "nk_064" {
					status = domain.ReachabilityPass
				}
				schedulerSetService(rt, cfg, now, map[string]domain.ReachabilityStatus{"anthropic": status})
			}
		}
		clock.now = clock.now.Add(16 * time.Minute)
		refresh()
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		clock.now = clock.now.Add(61 * time.Second)
		refresh()
		s.beforeGetLanding = func(key domain.NodeKey) {
			if key != "nk_000" {
				return
			}
			// A PASS is published and then explicitly revoked before the
			// delete commits; the fresh check must see the current FAIL.
			schedulerSetService(rt, st.configs[0], clock.now, map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityPass})
			schedulerSetService(rt, st.configs[0], clock.now, map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityFail})
		}
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !discoveryKeySetHas(res.Removed, "nk_000") {
			t.Fatalf("revoked protection still blocked the delete: removed=%v", res.Removed)
		}
	})
}

// TestNodeAccessPendingWindowUnionProtectsLanding covers the mixed pending
// window case: one port's expired pending window must not release a landing
// while another enabled port is still inside its verification window, and a
// repeated challenge does not extend that window.
func TestNodeAccessPendingWindowUnionProtectsLanding(t *testing.T) {
	ctx := context.Background()
	st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 65, 65)
	st.entries[0].Filter.RequiredServices = []string{"anthropic"}
	st.entries = append(st.entries, domain.Entry{ID: 2, Name: "openai", Enabled: false, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100), RequiredServices: []string{"openai"}}})
	appendDiscoverySystemPorts(st, 100)
	configureDiscoveryJPNodes(st, rt)
	var since time.Time
	for round := 1; round <= 5; round++ {
		if round == 3 {
			st.entries[1].Enabled = true
		}
		now := clock.now
		via := map[domain.NodeKey]int64{}
		improved := map[domain.NodeKey]bool{}
		for k, h := range st.health {
			h.CheckedAt = &now
			st.health[k] = h
			rt.view.Effective[k] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: h.LatencyMS, CheckedAt: &now}
			via[k] = 70
			improved[k] = true
		}
		setDiscoveryTransitSamples(t, st, rt, now, via, improved)
		for i, c := range st.configs {
			statuses := map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityChallenge, "openai": domain.ReachabilityFail}
			if i == 0 {
				statuses["openai"] = domain.ReachabilityChallenge
				if round == 5 {
					statuses["openai"] = domain.ReachabilityPass
				}
			}
			if i == 64 && round >= 2 {
				statuses["anthropic"] = domain.ReachabilityPass
			}
			schedulerSetService(rt, c, now, statuses)
		}
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if round == 3 {
			if discoveryKeySetHas(res.Removed, "nk_000") {
				t.Fatal("evicted the only active pending pair despite expired donors")
			}
			pair := nodeAccessPair{EntryID: 2, Landing: "nk_000"}
			rec, ok := a.NodeAccess.pending[pair]
			if !ok || rec.Since.IsZero() {
				t.Fatalf("pending window not recorded for %v: %+v", pair, rec)
			}
			since = rec.Since
		}
		if round == 4 && !since.IsZero() {
			// The repeated challenge at +1m must not reset the window. The
			// pair may already be eligible for donor selection; if it still has
			// a pending record its Since must be the original start.
			if rec, ok := a.NodeAccess.pending[nodeAccessPair{EntryID: 2, Landing: "nk_000"}]; ok && !rec.Since.Equal(since) {
				t.Fatalf("repeated challenge extended pending window: before=%v after=%v", since, rec.Since)
			}
		}
		if round == 5 {
			pool, err := a.Entries.Candidates(ctx, 2)
			if err != nil {
				t.Fatal(err)
			}
			if len(pool.Items) == 0 {
				t.Fatal("OpenAI candidate lost when service turned PASS")
			}
		}
		if round == 1 {
			clock.now = now.Add(16 * time.Minute)
		} else {
			clock.now = now.Add(time.Minute)
		}
	}
}

// TestNodeAccessPairHistoryReclaimedOnPortChanges verifies that pair coverage
// is pruned to current valid pairs (delete, disable, filter mismatch) and that
// a same-id reconfigure starts fresh instead of letting old attempts suppress
// the new demand.
func TestNodeAccessPairHistoryReclaimedOnPortChanges(t *testing.T) {
	ctx := context.Background()
	t.Run("deleted_and_disabled", func(t *testing.T) {
		st, _, a, _ := mixedPriorityDiscoveryFixture(t, 64, 64)
		st.entries = append(st.entries, domain.Entry{ID: 2, Name: "jp2", Enabled: true, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100)}})
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		st.entries[1].Enabled = false
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		for pair := range a.NodeAccess.pairSeen {
			if pair.EntryID == 2 {
				t.Fatalf("retained pair for disabled port: %v", pair)
			}
		}
		for pair := range a.NodeAccess.pairAttempt {
			if pair.EntryID == 2 {
				t.Fatalf("retained attempt for disabled port: %v", pair)
			}
		}
		// Delete the remaining port by reusing its old id for another landing:
		// the old id's pairs must not survive as current coverage.
		st.entries[0].ID = 3
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		for pair := range a.NodeAccess.pairSeen {
			if pair.EntryID != 3 {
				t.Fatalf("retained pair for deleted port: %v", pair)
			}
		}
		for pair := range a.NodeAccess.pairAttempt {
			if pair.EntryID != 3 {
				t.Fatalf("retained attempt for deleted port: %v", pair)
			}
		}
	})

	t.Run("filter_mismatch_and_reconfigure", func(t *testing.T) {
		st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 2, 2)
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		if len(a.NodeAccess.pairAttempt) != 2 {
			t.Fatalf("initial pair attempts=%d want 2", len(a.NodeAccess.pairAttempt))
		}
		st.configs[1].Country = "SG"
		st.configs[1].ExitCountry = "SG"
		rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
		st.entries[0].Filter.Countries = []string{"SG"}
		clock.now = clock.now.Add(16 * time.Minute)
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		for pair := range a.NodeAccess.pairAttempt {
			if pair.EntryID != 1 || pair.Landing != "nk_001" {
				t.Fatalf("stale pair attempt survived reconfigure/filter change: %v", pair)
			}
		}
		if nodeAccessPortSignature(nodeAccessPort{EntryID: 1, Filter: domain.Filter{Countries: []string{"SG"}}}) ==
			nodeAccessPortSignature(nodeAccessPort{EntryID: 1, Filter: domain.Filter{Countries: []string{"JP"}}}) {
			t.Fatal("filter change did not change the port signature")
		}
	})

	t.Run("history_bounded_across_recreated_ids", func(t *testing.T) {
		st, _, a, _ := mixedPriorityDiscoveryFixture(t, 64, 64)
		for i := 1; i <= 40; i++ {
			st.entries[0].ID = int64(i)
			if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
				t.Fatal(err)
			}
		}
		if len(a.NodeAccess.pairSeen) > 64 || len(a.NodeAccess.pairAttempt) > 64 {
			t.Fatalf("pair history kept deleted ports: seen=%d attempt=%d", len(a.NodeAccess.pairSeen), len(a.NodeAccess.pairAttempt))
		}
	})
}

// TestNodeAccessEvidenceExpiryAndRecovery covers the "evidence expires, then
// recovers" case: the landing's managed path stays, but the service result
// becomes stale, then a fresh PASS restores admission without re-creating the
// chain.
func TestNodeAccessEvidenceExpiryAndRecovery(t *testing.T) {
	ctx := context.Background()
	st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 64, 64)
	configureDiscoveryJPNodes(st, rt)
	st.entries[0].Filter.RequiredServices = []string{"anthropic"}
	rt.view.Services = domain.ServiceIndex{}
	now := clock.now
	via := map[domain.NodeKey]int64{}
	improved := map[domain.NodeKey]bool{}
	for k, h := range st.health {
		h.CheckedAt = &now
		st.health[k] = h
		via[k] = 70
		improved[k] = true
	}
	followupRefreshPool(t, st, rt, now, via, improved)
	for _, c := range st.configs {
		schedulerSetService(rt, c, now, map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityPass})
	}
	if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	// The first pass created the managed chains; refresh the transit samples
	// now that candidate rows exist so the managed path is effective.
	setDiscoveryTransitSamples(t, st, rt, now, via, improved)
	pool, err := a.Entries.Candidates(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(pool.Items) == 0 {
		t.Fatalf("no candidate with fresh service PASS landings=%d services=%d effective=%+v", len(mustDiscoveryLandings(t, st)), len(rt.view.Services), rt.view.Effective["nk_000"])
	}
	// Move past the reachability TTL while refreshing path samples only: the
	// service evidence is now stale and must stop counting as PASS.
	clock.now = clock.now.Add(domain.ReachabilityResultTTL + time.Minute)
	now = clock.now
	via = map[domain.NodeKey]int64{}
	improved = map[domain.NodeKey]bool{}
	for k, h := range st.health {
		h.CheckedAt = &now
		st.health[k] = h
		via[k] = 70
		improved[k] = true
	}
	followupRefreshPool(t, st, rt, now, via, improved)
	pool, err = a.Entries.Candidates(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(pool.Items) != 0 {
		t.Fatal("stale service evidence still admitted candidates")
	}
	if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	for _, c := range st.configs {
		schedulerSetService(rt, c, now, map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityPass})
	}
	pool, err = a.Entries.Candidates(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(pool.Items) == 0 {
		t.Fatal("fresh service PASS did not recover candidates")
	}
}

// TestNodeAccessReadbackFailureKeepsConfirmedRows covers the final-read
// failure case. The fallback rows must include confirmed creates and adopted
// conflict rows; an untrustworthy fallback must not overwrite lastSync. The
// following pass converges to the real rows with a stable cursor and budget.
func TestNodeAccessReadbackFailureKeepsConfirmedRows(t *testing.T) {
	ctx := context.Background()

	t.Run("created_rows_fallback_then_converge", func(t *testing.T) {
		st, _, a, _ := mixedPriorityDiscoveryFixture(t, 64, 64)
		store := &followupReadbackStore{memStore: st, failListCalls: map[int]bool{3: true}}
		a.NodeAccess.store = store
		res, err := a.NodeAccess.Reconcile(ctx)
		if err == nil {
			t.Fatal("expected final read failure error")
		}
		actual := len(mustDiscoveryLandings(t, st))
		if len(res.Created) != 64 || actual != 64 {
			t.Fatalf("created=%d actual=%d", len(res.Created), actual)
		}
		if res.Managed != actual || res.Queued != 0 {
			t.Fatalf("fallback reported managed=%d queued=%d, actual=%d", res.Managed, res.Queued, actual)
		}
		last := a.NodeAccess.lastSyncSnapshot()
		if last.Managed != actual || last.Queued != 0 {
			t.Fatalf("lastSync published inconsistent counts: %+v", last)
		}
		cursor := a.NodeAccess.portCursor
		res, err = a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Created) != 0 || res.Managed != actual || res.Queued != 0 {
			t.Fatalf("did not converge after read recovery: created=%v managed=%d queued=%d", res.Created, res.Managed, res.Queued)
		}
		if a.NodeAccess.portCursor != cursor {
			t.Fatalf("cursor changed across recovery: %d -> %d", cursor, a.NodeAccess.portCursor)
		}
		cost := 0
		for _, l := range mustDiscoveryLandings(t, st) {
			if l.LandingNodeKey != "" {
				cost += nodeAccessOutboundCost()
			}
		}
		if cost > NodeAccessOutboundBudget {
			t.Fatalf("cost=%d exceeds budget=%d", cost, NodeAccessOutboundBudget)
		}
	})

	t.Run("adopted_conflict_rows_fallback", func(t *testing.T) {
		st, _, a, _ := mixedPriorityDiscoveryFixture(t, 64, 64)
		// Calls: 1 initial, 2 post-delete remaining, 3 final (the conflict
		// path re-reads the adopted landing with GetNodeAccessLanding).
		store := &followupReadbackStore{memStore: st, conflict: true, failListCalls: map[int]bool{3: true}}
		a.NodeAccess.store = store
		res, err := a.NodeAccess.Reconcile(ctx)
		if err == nil {
			t.Fatal("expected final read failure error")
		}
		actual := len(mustDiscoveryLandings(t, st))
		if res.Managed != actual || res.Queued != 0 {
			t.Fatalf("adopted row fallback managed=%d queued=%d actual=%d", res.Managed, res.Queued, actual)
		}
	})

	t.Run("insufficient_evidence_does_not_publish", func(t *testing.T) {
		st, _, a, _ := mixedPriorityDiscoveryFixture(t, 64, 64)
		a.NodeAccess.lastSync = NodeAccessSyncResult{Managed: 7}
		a.NodeAccess.haveSync = true
		// Calls: 1 initial, 2 post-delete remaining (fail), 3 final (fail).
		store := &followupReadbackStore{memStore: st, failListCalls: map[int]bool{2: true, 3: true}}
		a.NodeAccess.store = store
		if _, err := a.NodeAccess.Reconcile(ctx); err == nil {
			t.Fatal("expected read failure error")
		}
		last := a.NodeAccess.lastSyncSnapshot()
		if last.Managed != 7 {
			t.Fatalf("untrusted fallback overwrote lastSync: %+v", last)
		}
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		actual := len(mustDiscoveryLandings(t, st))
		if res.Managed != actual {
			t.Fatalf("next pass did not converge: managed=%d actual=%d", res.Managed, actual)
		}
	})
}

// recheckFailingProber forces one landing's reachability result to FAIL while
// delegating every other probe to the fixture prober.
type recheckFailingProber struct {
	*reachabilityTestProber
	fail domain.NodeKey
}

func (p recheckFailingProber) ProbeReachabilityTarget(ctx context.Context, key domain.NodeKey, target domain.ReachabilityTarget) (domain.ReachabilityItem, error) {
	item, err := p.reachabilityTestProber.ProbeReachabilityTarget(ctx, key, target)
	if key == p.fail {
		item.Status = domain.ReachabilityFail
	}
	return item, err
}

// TestNodeAccessBlockedFailureCoverageRound is the formal regression for an
// explicit FAIL blocking the coverage sweep. The failed JP pair must not count
// as an outstanding exploration: the SG landing still gets its first grant,
// then a second grant and an actual service probe within the bounded rounds.
// The control without the failed landing must keep the same behavior.
func TestNodeAccessBlockedFailureCoverageRound(t *testing.T) {
	for _, blocked := range []bool{false, true} {
		name := "control"
		if blocked {
			name = "blocked"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			jp := 65
			extra := 0
			if blocked {
				extra = 1
			}
			st, rt, a, clock := mixedPriorityDiscoveryFixture(t, jp+1+extra, jp+1+extra)
			st.entries[0].Failover = &domain.EntryFailover{}
			st.entries[0].Filter.Countries = []string{"JP", "SG"}
			st.entries[0].Filter.RequiredServices = []string{"anthropic"}
			st.entries = append(st.entries, domain.Entry{ID: 2, Name: "JP-only", Enabled: true, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(400), RequiredServices: []string{"anthropic"}}})
			appendDiscoverySystemPorts(st, 100)
			configureDiscoveryJPNodes(st, rt)
			target := st.configs[jp].Key
			st.configs[jp].Country = "SG"
			st.configs[jp].ExitCountry = "SG"
			rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
			rt.view.Services = domain.ServiceIndex{}
			rs := newReachabilityTestStore()
			keys := []domain.NodeKey{}
			for _, c := range st.configs {
				keys = append(keys, c.Key)
				seedReachabilityNode(rs, c.Key, false)
			}
			p := newReachabilityTestProber()
			wrapped := recheckFailingProber{reachabilityTestProber: p}
			if blocked {
				wrapped.fail = st.configs[jp+1].Key
			}
			reach, err := New(Deps{Clock: clock, Store: rs, Prober: wrapped, Engine: newReachabilityTestEngine(keys...)})
			if err != nil {
				t.Fatal(err)
			}
			pauseFailoverWake(reach)
			a.Failover.SetReachability(reach.Reachability)
			targetGrants := 0
			seen := map[domain.NodeKey]bool{}
			for round := 1; round <= 12; round++ {
				now := clock.now
				via := map[domain.NodeKey]int64{}
				improved := map[domain.NodeKey]bool{}
				for k, h := range st.health {
					h.CheckedAt = &now
					st.health[k] = h
					rt.view.Effective[k] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: h.LatencyMS, CheckedAt: &now}
					via[k] = 180
					if k == target {
						via[k] = 70
					}
					improved[k] = true
					if k == target && round < 5 {
						via[k] = 500
						improved[k] = false
					}
				}
				setDiscoveryTransitSamples(t, st, rt, now, via, improved)
				if err := a.Failover.RetestOnce(ctx); err != nil {
					t.Fatal(err)
				}
				for _, c := range st.configs {
					if rec, ok := rs.record(c.Key); ok && rec.CheckedAt.Equal(now) {
						schedulerSetService(rt, c, now, map[string]domain.ReachabilityStatus{"anthropic": rec.Status})
					}
				}
				pool, err := a.Entries.Candidates(ctx, 1)
				if err != nil {
					t.Fatal(err)
				}
				res, err := a.NodeAccess.Reconcile(ctx)
				if err != nil {
					t.Fatal(err)
				}
				for _, k := range res.Created {
					seen[k] = true
					if k == target {
						targetGrants++
					}
				}
				if len(pool.Items) > 0 {
					if targetGrants < 2 {
						t.Fatalf("pool served with target grants=%d; want the second SG grant", targetGrants)
					}
					if p.nodeCalls(target) == 0 {
						t.Fatalf("pool served without a real probe of %s", target)
					}
					return
				}
				clock.now = now.Add(16 * time.Minute)
			}
			t.Fatalf("empty pool after 12 rounds; SG grants=%d distinct=%d failedCalls=%d", targetGrants, len(seen), p.nodeCalls(wrapped.fail))
		})
	}
}

// TestNodeAccessCoverageActions is the narrow contract behind the sweep:
// explicit FAIL, service-retest-only and already-ready pairs do not keep a
// coverage round open, while an unknown path does.
func TestNodeAccessCoverageActions(t *testing.T) {
	for _, tc := range []struct {
		name string
		a    nodeAccessAssessment
		want bool
	}{
		{name: "explore", a: nodeAccessAssessment{Matched: true, Next: nodeAccessActionExplorePath}, want: true},
		{name: "ready", a: nodeAccessAssessment{Matched: true, Next: nodeAccessActionReady}, want: false},
		{name: "service_retest", a: nodeAccessAssessment{Matched: true, Next: nodeAccessActionRetestService}, want: false},
		{name: "blocked", a: nodeAccessAssessment{Matched: true, Next: nodeAccessActionBlocked}, want: false},
		{name: "unmatched", a: nodeAccessAssessment{Matched: false, Next: nodeAccessActionExplorePath}, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := nodeAccessPairNeedsExploration(tc.a); got != tc.want {
				t.Fatalf("needsExploration=%v want %v", got, tc.want)
			}
		})
	}
}

// TestNodeAccessFreshQualityAndCountryRevalidation covers the two stale-field
// counterexamples: a tier promoted after the plan, and an exit country changed
// after the plan. Both must protect the sole admitted landing using the same
// fresh effective-view read, not the snapshot's old route/tier.
func TestNodeAccessFreshQualityAndCountryRevalidation(t *testing.T) {
	ctx := context.Background()
	t.Run("quality_promoted", func(t *testing.T) {
		st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 65, 65)
		s := &followupHookStore{memStore: st}
		a.NodeAccess.store = s
		configureDiscoveryJPNodes(st, rt)
		rt.view.Quality = domain.QualityIndex{}
		for k := range st.health {
			rt.view.Quality[k] = domain.NodeTierT2
		}
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		st.entries[0].Filter.QualityTiers = []domain.NodeTier{domain.NodeTierT1}
		rt.view.Quality["nk_064"] = domain.NodeTierT1
		clock.now = clock.now.Add(16 * time.Minute)
		now := clock.now
		via := map[domain.NodeKey]int64{}
		improved := map[domain.NodeKey]bool{}
		for key, h := range st.health {
			h.CheckedAt = &now
			st.health[key] = h
			rt.view.Effective[key] = schedulerObs(300, now, false, "")
			via[key] = 80
			improved[key] = true
		}
		setDiscoveryTransitSamples(t, st, rt, now, via, improved)
		target := domain.NodeKey("nk_063")
		pre := -1
		s.beforeGetLanding = func(key domain.NodeKey) {
			if key != target || pre != -1 {
				return
			}
			q := rt.view.Quality.Clone()
			q[target] = domain.NodeTierT1
			rt.view.Quality = q
			pool, err := a.Entries.Candidates(ctx, 1)
			if err != nil {
				t.Fatal(err)
			}
			pre = len(pool.Items)
		}
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if pre != 1 {
			t.Fatalf("precondition pool=%d want sole T1 landing", pre)
		}
		if discoveryKeySetHas(res.Removed, target) || schedulerChainCount(t, st, target) != 1 {
			t.Fatalf("late tier promotion still evicted %s: removed=%v chains=%d", target, res.Removed, schedulerChainCount(t, st, target))
		}
	})

	t.Run("country_changed", func(t *testing.T) {
		st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 65, 65)
		s := &followupHookStore{memStore: st}
		a.NodeAccess.store = s
		configureDiscoveryJPNodes(st, rt)
		for i := range st.configs {
			st.configs[i].Country = ""
		}
		rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
		rt.view.Quality = domain.QualityIndex{}
		for k := range st.health {
			rt.view.Quality[k] = domain.NodeTierT2
		}
		if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		st.entries[0].Filter.Countries = []string{"SG"}
		st.configs[64].ExitCountry = "SG"
		rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
		clock.now = clock.now.Add(16 * time.Minute)
		now := clock.now
		via := map[domain.NodeKey]int64{}
		improved := map[domain.NodeKey]bool{}
		for key, h := range st.health {
			h.CheckedAt = &now
			st.health[key] = h
			rt.view.Effective[key] = schedulerObs(300, now, false, "")
			via[key] = 80
			improved[key] = true
		}
		setDiscoveryTransitSamples(t, st, rt, now, via, improved)
		target := domain.NodeKey("nk_063")
		pre := -1
		s.beforeGetLanding = func(key domain.NodeKey) {
			if key != target || pre != -1 {
				return
			}
			st.configs[63].ExitCountry = "SG"
			rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
			pool, err := a.Entries.Candidates(ctx, 1)
			if err != nil {
				t.Fatal(err)
			}
			pre = len(pool.Items)
		}
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if pre != 1 {
			t.Fatalf("precondition pool=%d want sole SG landing", pre)
		}
		if discoveryKeySetHas(res.Removed, target) || schedulerChainCount(t, st, target) != 1 {
			t.Fatalf("late country change still evicted %s: removed=%v chains=%d", target, res.Removed, schedulerChainCount(t, st, target))
		}
	})
}

// TestNodeAccessFutureObservationDoesNotProtect guards the other side of the
// fresh-read contract: a future CheckedAt is not fresh evidence and must not
// revive a donor that the plan legitimately deletes.
func TestNodeAccessFutureObservationDoesNotProtect(t *testing.T) {
	ctx := context.Background()
	st, rt, a, clock := mixedPriorityDiscoveryFixture(t, 65, 65)
	s := &followupHookStore{memStore: st}
	a.NodeAccess.store = s
	st.entries[0].Filter.RequiredServices = []string{"anthropic"}
	configureDiscoveryJPNodes(st, rt)
	rt.view.Services = domain.ServiceIndex{}
	if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	refresh := func() {
		now := clock.now
		via := map[domain.NodeKey]int64{}
		improved := map[domain.NodeKey]bool{}
		for key, h := range st.health {
			h.CheckedAt = &now
			st.health[key] = h
			rt.view.Effective[key] = schedulerObs(300, now, false, "")
			via[key] = 80
			improved[key] = true
		}
		setDiscoveryTransitSamples(t, st, rt, now, via, improved)
		for _, cfg := range st.configs {
			status := domain.ReachabilityChallenge
			if cfg.Key == "nk_064" {
				status = domain.ReachabilityPass
			}
			schedulerSetService(rt, cfg, now, map[string]domain.ReachabilityStatus{"anthropic": status})
		}
	}
	clock.now = clock.now.Add(16 * time.Minute)
	refresh()
	if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	clock.now = clock.now.Add(61 * time.Second)
	refresh()
	target := domain.NodeKey("nk_000")
	s.beforeGetLanding = func(key domain.NodeKey) {
		if key != target {
			return
		}
		schedulerSetService(rt, st.configs[0], clock.now.Add(time.Hour), map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityPass})
	}
	res, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !discoveryKeySetHas(res.Removed, target) {
		t.Fatalf("future observation wrongly protected %s: removed=%v", target, res.Removed)
	}
}

// TestNodeAccessFailedPairRejoinsExploration checks the transition that keeps
// a failed pair out of the coverage set until evidence changes: FAIL is
// blocked and not explorable, while an unknown or freshly recovered service
// puts the path back into the exploration set without special-casing rounds.
func TestNodeAccessFailedPairRejoinsExploration(t *testing.T) {
	now := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	limit := int64(100)
	cfg := domain.NodeConfig{Key: "nk_recover", Name: "recover", Protocol: "vless", Server: "recover.example", Port: 443, Country: "JP", ExitCountry: "JP", ExitIP: "203.0.113.10"}
	port := nodeAccessPort{EntryID: 1, Filter: domain.Filter{Countries: []string{"JP"}, RequiredServices: []string{"anthropic"}, MaxLatencyMS: &limit}}
	landing := func(entry domain.ServiceIndexEntry) *nodeAccessLanding {
		ep := schedulerObs(300, now, false, "")
		fallback := schedulerObs(300, now, false, "")
		return &nodeAccessLanding{
			Key:           cfg.Key,
			Route:         domain.NodeRoute{Key: cfg.Key, Country: "JP", ExitCountry: "JP", ExitIP: cfg.ExitIP},
			ServiceEntry:  &entry,
			Effective:     ep,
			Fallback:      fallback,
			Now:           now,
			QualityKnown:  true,
			OutboundKnown: true,
			Outbound:      true,
			HasLimit:      true,
			MinLimitMS:    limit,
			PortMatched:   true,
		}
	}
	assess := func(statuses map[string]domain.ReachabilityStatus) nodeAccessAssessment {
		return nodeAccessAssess(port, landing(schedulerServiceEntry(cfg, now, statuses)), now)
	}

	failed := assess(map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityFail})
	if failed.Next != nodeAccessActionBlocked {
		t.Fatalf("failed action=%v want blocked", failed.Next)
	}
	if nodeAccessPairNeedsExploration(failed) {
		t.Fatal("explicit FAIL stayed in the exploration coverage set")
	}

	unknown := assess(nil)
	if unknown.Next != nodeAccessActionExplorePath || !nodeAccessPairNeedsExploration(unknown) {
		t.Fatalf("unknown action=%v needs=%v; want explorable", unknown.Next, nodeAccessPairNeedsExploration(unknown))
	}

	recovered := assess(map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityPass})
	if recovered.Next != nodeAccessActionExplorePath || !nodeAccessPairNeedsExploration(recovered) {
		t.Fatalf("recovered action=%v needs=%v; want explorable", recovered.Next, nodeAccessPairNeedsExploration(recovered))
	}
}

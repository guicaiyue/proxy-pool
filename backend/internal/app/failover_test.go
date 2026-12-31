package app

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// failoverTestStore is an in-memory Store subset for allocation tests: entries,
// accounts with revisions, configs/health/quality, reachability rows and the
// atomic account-switch capability.
type failoverTestStore struct {
	*candidateStore
	mu           sync.Mutex
	accounts     []domain.Account
	switchSeq    int64
	switches     []domain.AccountFailoverSwitch
	applyCalls   int
	failApply    int
	qualityState []domain.NodeQualityState
	settings     domain.Settings
}

func newFailoverStore() *failoverTestStore {
	return &failoverTestStore{candidateStore: candidateFixture()}
}

func (s *failoverTestStore) ListAccounts(_ context.Context, entryID int64) ([]domain.Account, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]domain.Account, 0)
	for _, a := range s.accounts {
		if a.EntryID == entryID {
			out = append(out, a)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (s *failoverTestStore) GetAccount(_ context.Context, entryID, id int64) (domain.Account, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, a := range s.accounts {
		if a.EntryID == entryID && a.ID == id {
			return a, nil
		}
	}
	return domain.Account{}, domain.ErrNotFound
}

func (s *failoverTestStore) CreateAccount(_ context.Context, account domain.Account, _ string) (domain.Account, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	account.ID = int64(len(s.accounts) + 1)
	account.Revision = "1"
	s.accounts = append(s.accounts, account)
	return account, nil
}

func (s *failoverTestStore) UpdateAccount(_ context.Context, entryID, id int64, expectRevision string, mutate func(*domain.Account) error) (domain.Account, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.accounts {
		if s.accounts[i].EntryID != entryID || s.accounts[i].ID != id {
			continue
		}
		if s.accounts[i].Revision != expectRevision {
			return domain.Account{}, &domain.PreconditionError{Revision: s.accounts[i].Revision}
		}
		cur := s.accounts[i]
		if err := mutate(&cur); err != nil {
			return domain.Account{}, err
		}
		cur.Revision = fmt.Sprintf("%d", mustAtoi(cur.Revision)+1)
		s.accounts[i] = cur
		return cur, nil
	}
	return domain.Account{}, domain.ErrNotFound
}

func mustAtoi(s string) int {
	n := 0
	for _, c := range s {
		if c < '0' || c > '9' {
			return 0
		}
		n = n*10 + int(c-'0')
	}
	return n
}

func (s *failoverTestStore) ApplyAccountFailoverSwitches(_ context.Context, batch domain.FailoverBatch) (domain.FailoverBatchResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.applyCalls++
	if s.failApply > 0 {
		s.failApply--
		return domain.FailoverBatchResult{}, fmt.Errorf("%w: injected conflict", domain.ErrConflict)
	}
	entry, err := s.GetEntry(context.Background(), batch.EntryID)
	if err != nil {
		return domain.FailoverBatchResult{}, err
	}
	if entry.Revision != batch.ExpectEntryRevision {
		return domain.FailoverBatchResult{}, &domain.PreconditionError{Revision: entry.Revision}
	}
	seen := map[int64]bool{}
	for _, sw := range batch.Switches {
		if seen[sw.AccountID] {
			return domain.FailoverBatchResult{}, fmt.Errorf("%w: duplicate account", domain.ErrInvalid)
		}
		seen[sw.AccountID] = true
		found := -1
		for i := range s.accounts {
			if s.accounts[i].EntryID == batch.EntryID && s.accounts[i].ID == sw.AccountID {
				found = i
				break
			}
		}
		if found < 0 {
			return domain.FailoverBatchResult{}, fmt.Errorf("%w: account not found", domain.ErrConflict)
		}
		a := s.accounts[found]
		if a.Revision != sw.ExpectRevision {
			return domain.FailoverBatchResult{}, fmt.Errorf("%w: account %d revision changed", domain.ErrConflict, a.ID)
		}
		if !a.Enabled || a.Target == nil || a.Target.NodeKey != sw.OldNodeKey {
			return domain.FailoverBatchResult{}, fmt.Errorf("%w: account %d target changed", domain.ErrConflict, a.ID)
		}
	}
	result := domain.FailoverBatchResult{EntryRevision: entry.Revision}
	at := batch.At
	if at.IsZero() {
		at = time.Now().UTC()
	}
	for _, sw := range batch.Switches {
		for i := range s.accounts {
			if s.accounts[i].EntryID != batch.EntryID || s.accounts[i].ID != sw.AccountID {
				continue
			}
			s.accounts[i].Target = &domain.AccountTarget{NodeKey: sw.NewNodeKey}
			s.accounts[i].Revision = fmt.Sprintf("%d", mustAtoi(s.accounts[i].Revision)+1)
			s.switchSeq++
			rec := domain.AccountFailoverSwitch{
				ID:         s.switchSeq,
				EntryID:    batch.EntryID,
				AccountID:  sw.AccountID,
				OldNodeKey: sw.OldNodeKey,
				NewNodeKey: sw.NewNodeKey,
				Reason:     sw.Reason,
				Basis:      sw.Basis,
				CreatedAt:  at,
			}
			s.switches = append(s.switches, rec)
			result.Applied = append(result.Applied, rec)
			result.Accounts = append(result.Accounts, s.accounts[i])
			break
		}
	}
	return result, nil
}

func (s *failoverTestStore) LatestAccountFailoverSwitches(_ context.Context, entryID int64) (map[int64]domain.AccountFailoverSwitch, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[int64]domain.AccountFailoverSwitch{}
	for _, sw := range s.switches {
		if sw.EntryID == entryID {
			out[sw.AccountID] = sw
		}
	}
	return out, nil
}

func (s *failoverTestStore) ListAccountFailoverSwitches(_ context.Context, accountID int64, _ int) ([]domain.AccountFailoverSwitch, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []domain.AccountFailoverSwitch{}
	for i := len(s.switches) - 1; i >= 0; i-- {
		if s.switches[i].AccountID == accountID {
			out = append(out, s.switches[i])
		}
	}
	return out, nil
}

func (s *failoverTestStore) ListNodeQualityStates(ctx context.Context) ([]domain.NodeQualityState, error) {
	if s.qualityState != nil {
		return append([]domain.NodeQualityState(nil), s.qualityState...), nil
	}
	return s.candidateStore.ListNodeQualityStates(ctx)
}

func (s *failoverTestStore) ListNodeAccessLandings(context.Context) ([]domain.NodeAccessLanding, error) {
	return nil, nil
}
func (s *failoverTestStore) ListZones(context.Context) ([]domain.Zone, error) { return nil, nil }
func (s *failoverTestStore) GetSettings(context.Context) (domain.Settings, error) {
	return s.settings, nil
}
func (s *failoverTestStore) ListNodeAccessPaths(context.Context, domain.NodeKey) ([]domain.NodeAccessPath, error) {
	return nil, nil
}
func (s *failoverTestStore) ListAllNodeAccessPaths(context.Context) (map[domain.NodeKey][]domain.NodeAccessPath, error) {
	return map[domain.NodeKey][]domain.NodeAccessPath{}, nil
}
func (s *failoverTestStore) GetNodeAccessPathHealth(context.Context, domain.NodeKey) (domain.PathHealthIndex, error) {
	return domain.PathHealthIndex{}, nil
}

type failoverBus struct {
	mu     sync.Mutex
	events []domain.Event
}

func (b *failoverBus) Publish(_ context.Context, event domain.Event) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.events = append(b.events, event)
	return nil
}
func (b *failoverBus) PublishLog(context.Context, domain.LogEntry) {}
func (b *failoverBus) Subscribe([]string, int64) (<-chan StreamMessage, func()) {
	return nil, func() {}
}
func (b *failoverBus) LatestSeq() int64 { return 0 }

func (b *failoverBus) count(typ string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, e := range b.events {
		if e.Type == typ {
			n++
		}
	}
	return n
}

type failoverEngine struct {
	noopEngine
	mu       sync.Mutex
	view     RoutingView
	gates    map[domain.AccountGateKey]domain.AccountGate
	services domain.ServiceIndex
	policy   domain.PolicySnapshot
	gen      uint64
}

func (e *failoverEngine) RoutingView() RoutingView {
	e.mu.Lock()
	defer e.mu.Unlock()
	v := e.view
	v.Generation = e.gen
	return v
}
func (e *failoverEngine) SetPolicy(p domain.PolicySnapshot) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.policy = p
	e.gen++
}
func (e *failoverEngine) SetHealth(domain.HealthIndex) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.gen++
}
func (e *failoverEngine) SetQuality(domain.QualityIndex) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.gen++
}
func (e *failoverEngine) SetAccountGates(g map[domain.AccountGateKey]domain.AccountGate) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.gates = make(map[domain.AccountGateKey]domain.AccountGate, len(g))
	for k, v := range g {
		e.gates[k] = v
	}
	e.gen++
}
func (e *failoverEngine) SetServices(s domain.ServiceIndex) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.services = s
	e.gen++
}
func (e *failoverEngine) ObservationGeneration() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.gen
}
func (e *failoverEngine) gate(entryID int64, username string) domain.AccountGate {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.gates[domain.AccountGateKey{EntryID: entryID, Username: username}]
}

type failoverFixture struct {
	clock  *fixedClock
	store  *failoverTestStore
	engine *failoverEngine
	bus    *failoverBus
	svc    *FailoverService
	entry  domain.Entry
	cat    *CatalogService
}

func newFailoverFixture(t *testing.T, entry domain.Entry, accounts []domain.Account, configure func(*RoutingView, *failoverTestStore)) *failoverFixture {
	t.Helper()
	at := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	clock := &fixedClock{now: at}
	store := newFailoverStore()
	store.accounts = append([]domain.Account(nil), accounts...)
	entry.ID = 1
	entry.Revision = "1"
	entry.Enabled = true
	entry.Filter = entry.Filter.Normalize()
	store.entries = []domain.Entry{entry}

	nodes := []domain.NodeRoute{
		{Key: "nk_a", Protocol: "vless", Country: "JP", ExitIP: "203.0.113.1", ExitCountry: "JP", SourceIDs: []int64{1}},
		{Key: "nk_b", Protocol: "vless", Country: "JP", ExitIP: "203.0.113.2", ExitCountry: "JP", SourceIDs: []int64{1}},
		{Key: "nk_c", Protocol: "vless", Country: "SG", ExitIP: "203.0.113.3", ExitCountry: "SG", SourceIDs: []int64{1}},
	}
	store.configs = []domain.NodeConfig{
		{Key: "nk_a", Protocol: "vless", Country: "JP", ExitIP: "203.0.113.1", ExitCountry: "JP", SourceIDs: []int64{1}},
		{Key: "nk_b", Protocol: "vless", Country: "JP", ExitIP: "203.0.113.2", ExitCountry: "JP", SourceIDs: []int64{1}},
		{Key: "nk_c", Protocol: "vless", Country: "SG", ExitIP: "203.0.113.3", ExitCountry: "SG", SourceIDs: []int64{1}},
	}
	health := domain.HealthIndex{
		"nk_a": {State: domain.HealthHealthy, LatencyMS: int64Ptr(700), CheckedAt: &at},
		"nk_b": {State: domain.HealthHealthy, LatencyMS: int64Ptr(120), CheckedAt: &at},
		"nk_c": {State: domain.HealthHealthy, LatencyMS: int64Ptr(200), CheckedAt: &at},
	}
	store.health = health
	store.quality = domain.QualityIndex{
		"nk_a": domain.NodeTierHigh,
		"nk_b": domain.NodeTierHigh,
		"nk_c": domain.NodeTierNormal,
	}
	effective := map[domain.NodeKey]domain.EffectivePathObservation{
		"nk_a": {Known: true, Usable: true, LatencyMS: int64Ptr(700), LatencyFresh: true, CheckedAt: &at},
		"nk_b": {Known: true, Usable: true, LatencyMS: int64Ptr(120), LatencyFresh: true, CheckedAt: &at},
		"nk_c": {Known: true, Usable: true, LatencyMS: int64Ptr(200), LatencyFresh: true, CheckedAt: &at},
	}
	view := RoutingView{
		Loaded:    true,
		Nodes:     nodes,
		Health:    health,
		Quality:   store.quality,
		Outbounds: map[domain.NodeKey]bool{"nk_a": true, "nk_b": true, "nk_c": true},
		Effective: effective,
		Services:  domain.ServiceIndex{},
	}
	if configure != nil {
		configure(&view, store)
	}
	engine := &failoverEngine{view: view, gates: map[domain.AccountGateKey]domain.AccountGate{}}
	cat := &CatalogService{clock: clock, store: store, engine: engine}
	bus := &failoverBus{}
	svc := newFailoverService(clock, store, bus, cat, engine)
	svc.SetNodeProber(nil)
	return &failoverFixture{clock: clock, store: store, engine: engine, bus: bus, svc: svc, entry: entry, cat: cat}
}

func failoverAccount(id int64, username string, node domain.NodeKey) domain.Account {
	return domain.Account{
		ID: id, EntryID: 1, Username: username, Enabled: true, Revision: "1",
		Target: &domain.AccountTarget{NodeKey: node},
	}
}

func failoverEntryWithLimit(limit int64) domain.Entry {
	return domain.Entry{
		Name: "pool", ListenHost: "127.0.0.1", Port: 21000,
		Strategy: domain.StrategyRotate,
		Filter:   domain.Filter{MaxLatencyMS: &limit},
		Failover: &domain.EntryFailover{
			RankBy: domain.FailoverRankLatency,
		},
	}
}

func TestFailoverReconcileSwitchesAndPublishes(t *testing.T) {
	fx := newFailoverFixture(t, failoverEntryWithLimit(300), []domain.Account{
		failoverAccount(1, "u1", "nk_a"),
		failoverAccount(2, "u2", "nk_b"),
	}, nil)
	ctx := context.Background()
	if err := fx.svc.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if fx.store.applyCalls != 1 {
		t.Fatalf("apply calls = %d, want 1", fx.store.applyCalls)
	}
	u1, _ := fx.store.GetAccount(ctx, 1, 1)
	if u1.Target == nil || u1.Target.NodeKey != "nk_b" || u1.Revision != "2" {
		t.Fatalf("u1 after reconcile = %+v", u1)
	}
	if len(fx.store.switches) != 1 || fx.store.switches[0].Reason != domain.FailoverReasonLatencyExceeded {
		t.Fatalf("switches = %+v", fx.store.switches)
	}
	if fx.bus.count(domain.EventAccountFailoverSwitched) != 1 {
		t.Fatalf("events = %+v", fx.bus.events)
	}
	if g := fx.engine.gate(1, "u1"); g.Status != domain.AccountGateAllow {
		t.Fatalf("u1 gate = %+v, want allow", g)
	}
	if g := fx.engine.gate(1, "u2"); g.Status != domain.AccountGateAllow {
		t.Fatalf("u2 gate = %+v, want allow", g)
	}
	if fx.engine.policy.Revision == "" {
		t.Fatal("policy was not published")
	}
	// A second pass must be a no-op: u1 now sits on the fastest node and u2
	// stays on it too (occupancy is only a tie-break when minimize_reuse is set).
	if err := fx.svc.Reconcile(ctx); err != nil {
		t.Fatalf("second Reconcile: %v", err)
	}
	if fx.store.applyCalls != 1 || len(fx.store.switches) != 1 {
		t.Fatalf("second pass committed again: calls=%d switches=%d", fx.store.applyCalls, len(fx.store.switches))
	}
}

func TestFailoverMinimizeReuseSpreadsAcrossCandidates(t *testing.T) {
	entry := failoverEntryWithLimit(300)
	entry.Failover = &domain.EntryFailover{RankBy: domain.FailoverRankLatency, MinimizeReuse: true}
	fx := newFailoverFixture(t, entry, []domain.Account{
		failoverAccount(1, "u1", "nk_a"),
		failoverAccount(2, "u2", "nk_a"),
	}, nil)
	if err := fx.svc.Reconcile(context.Background()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	u1, _ := fx.store.GetAccount(context.Background(), 1, 1)
	u2, _ := fx.store.GetAccount(context.Background(), 1, 2)
	if u1.Target.NodeKey != "nk_b" || u2.Target.NodeKey != "nk_c" {
		t.Fatalf("replacements = %s, %s; want nk_b then nk_c (occupancy simulated in account order)", u1.Target.NodeKey, u2.Target.NodeKey)
	}
	if len(fx.store.switches) != 2 {
		t.Fatalf("switches = %d, want one atomic batch of 2", len(fx.store.switches))
	}
}

func TestFailoverPreviewDoesNotCommit(t *testing.T) {
	fx := newFailoverFixture(t, failoverEntryWithLimit(300), []domain.Account{
		failoverAccount(1, "u1", "nk_a"),
		failoverAccount(2, "u2", "nk_b"),
	}, nil)
	pool, err := fx.svc.previewEntry(context.Background(), fx.entry, fx.store.configs, RoutingViewToCandidate(fx.engine))
	if err != nil {
		t.Fatalf("previewEntry: %v", err)
	}
	if pool.CandidateCount != 2 || pool.KnownExitCount != 2 {
		t.Fatalf("candidate counts = %d/%d, want 2/2", pool.CandidateCount, pool.KnownExitCount)
	}
	if pool.Items[0].NodeKey != "nk_b" || pool.Items[0].Occupancy != 1 || pool.Items[0].ExitIP != "203.0.113.2" {
		t.Fatalf("first row = %+v, want nk_b with occupancy 1", pool.Items[0])
	}
	if pool.FailoverPreview == nil || !pool.FailoverPreview.Enabled || pool.FailoverPreview.SwitchAccounts != 1 {
		t.Fatalf("preview = %+v", pool.FailoverPreview)
	}
	if pool.FailoverPreview.Accounts[0].Status != domain.FailoverStatusSwitch || pool.FailoverPreview.Accounts[0].ReplacementNodeKey != "nk_b" {
		t.Fatalf("preview account = %+v", pool.FailoverPreview.Accounts[0])
	}
	u1, _ := fx.store.GetAccount(context.Background(), 1, 1)
	if u1.Target.NodeKey != "nk_a" || fx.store.applyCalls != 0 {
		t.Fatalf("preview committed: target=%s calls=%d", u1.Target.NodeKey, fx.store.applyCalls)
	}
}

// RoutingViewToCandidate reads the view the fixture engine publishes and
// derives the same candidateView the production reader would build.
func RoutingViewToCandidate(engine *failoverEngine) candidateView {
	v := engine.RoutingView()
	return candidateView{
		source:           domain.ViewSourceRuntime,
		routes:           v.Nodes,
		health:           v.Health,
		quality:          v.Quality,
		qualitySource:    domain.QualitySourceRuntime,
		qualityState:     domain.QualityStateOK,
		outbounds:        v.Outbounds,
		outboundsChecked: true,
		reachable:        v.Reachable,
		services:         v.Services,
		effective:        v.Effective,
		generation:       v.Generation,
	}
}

func TestFailoverWaitingDataGateAndNoSwitch(t *testing.T) {
	entry := failoverEntryWithLimit(300)
	entry.Failover = &domain.EntryFailover{RankBy: domain.FailoverRankLatency, MinimizeReuse: true}
	fx := newFailoverFixture(t, entry, []domain.Account{
		failoverAccount(1, "u1", "nk_a"),
	}, func(view *RoutingView, _ *failoverTestStore) {
		// nk_a has no usable path and no outbound evidence for the pool: the
		// engine cannot confirm any path, so every node is waiting_data.
		view.Outbounds = map[domain.NodeKey]bool{}
		for k, ep := range view.Effective {
			ep.Known = false
			ep.Usable = false
			ep.LatencyMS = nil
			ep.LatencyFresh = false
			view.Effective[k] = ep
		}
	})
	if err := fx.svc.Reconcile(context.Background()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if len(fx.store.switches) != 0 {
		t.Fatalf("waiting data must not switch: %+v", fx.store.switches)
	}
	u1, _ := fx.store.GetAccount(context.Background(), 1, 1)
	if u1.Target.NodeKey != "nk_a" {
		t.Fatalf("target changed while waiting for evidence: %s", u1.Target.NodeKey)
	}
	if g := fx.engine.gate(1, "u1"); g.Status != domain.AccountGateWait {
		t.Fatalf("gate = %+v, want wait", g)
	}
	accounts, _ := fx.store.ListAccounts(context.Background(), 1)
	fx.svc.DecorateAccounts(context.Background(), fx.entry, accounts)
	if accounts[0].Failover == nil || accounts[0].Failover.Status != domain.FailoverStatusWaiting || !accounts[0].Failover.NeedsRetest {
		t.Fatalf("account failover view = %+v", accounts[0].Failover)
	}
}

func TestFailoverUnavailableGateDeniesWithoutReplacement(t *testing.T) {
	entry := failoverEntryWithLimit(300)
	fx := newFailoverFixture(t, entry, []domain.Account{
		failoverAccount(1, "u1", "nk_a"),
	}, func(view *RoutingView, store *failoverTestStore) {
		// Only nk_a is admitted by the country filter, and its path is unusable.
		store.entries[0].Filter.Countries = []string{"JP"}
		for i := range view.Nodes {
			if view.Nodes[i].Key != "nk_a" {
				view.Nodes[i].Country = "US"
				view.Nodes[i].ExitCountry = "US"
			}
		}
		ep := view.Effective["nk_a"]
		ep.Usable = false
		view.Effective["nk_a"] = ep
		view.Outbounds["nk_b"] = true
	})
	// The filter change above applies to a copy; set it on the fixture entry
	// directly before reconciling.
	fx.entry.Filter.Countries = []string{"JP"}
	fx.store.entries[0].Filter.Countries = []string{"JP"}
	if err := fx.svc.Reconcile(context.Background()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if len(fx.store.switches) != 0 {
		t.Fatalf("unexpected switches: %+v", fx.store.switches)
	}
	if g := fx.engine.gate(1, "u1"); g.Status != domain.AccountGateDeny {
		t.Fatalf("gate = %+v, want deny", g)
	}
}

func TestFailoverNotifyAccountUnavailableSwitchesAndReturnsTrue(t *testing.T) {
	fx := newFailoverFixture(t, failoverEntryWithLimit(300), []domain.Account{
		failoverAccount(1, "u1", "nk_a"),
	}, nil)
	if !fx.svc.NotifyAccountUnavailable(1, "u1") {
		t.Fatal("NotifyAccountUnavailable = false, want true after a committed switch")
	}
	u1, _ := fx.store.GetAccount(context.Background(), 1, 1)
	if u1.Target.NodeKey != "nk_b" {
		t.Fatalf("u1 target = %s, want nk_b", u1.Target.NodeKey)
	}
	if fx.svc.NotifyAccountUnavailable(1, "u1") {
		t.Fatal("NotifyAccountUnavailable = true although nothing changed")
	}
	if len(fx.store.switches) != 1 {
		t.Fatalf("switches = %d, want 1", len(fx.store.switches))
	}
}

func TestFailoverApplyConflictRetriesFromNewState(t *testing.T) {
	fx := newFailoverFixture(t, failoverEntryWithLimit(300), []domain.Account{
		failoverAccount(1, "u1", "nk_a"),
	}, nil)
	fx.store.failApply = 1
	if err := fx.svc.Reconcile(context.Background()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if fx.store.applyCalls != 2 {
		t.Fatalf("apply calls = %d, want 2 (conflict then retry)", fx.store.applyCalls)
	}
	u1, _ := fx.store.GetAccount(context.Background(), 1, 1)
	if u1.Target.NodeKey != "nk_b" {
		t.Fatalf("u1 target = %s, want nk_b", u1.Target.NodeKey)
	}
}

func TestFailoverAutoPickTargetUsesOccupancyWhenMinimizingReuse(t *testing.T) {
	entry := failoverEntryWithLimit(300)
	entry.Failover = &domain.EntryFailover{RankBy: domain.FailoverRankLatency, MinimizeReuse: true}
	accounts := []domain.Account{failoverAccount(1, "u1", "nk_b")}
	fx := newFailoverFixture(t, entry, accounts, nil)
	key, err := fx.svc.AutoPickTarget(context.Background(), fx.entry.ID, 0)
	if err != nil {
		t.Fatalf("AutoPickTarget: %v", err)
	}
	if key != "nk_c" {
		t.Fatalf("AutoPickTarget = %s, want nk_c (nk_b occupied, nk_a over latency)", key)
	}
	// Excluding the account itself frees nk_b again, making it the fastest
	// admitted candidate.
	key, err = fx.svc.AutoPickTarget(context.Background(), fx.entry.ID, 1)
	if err != nil {
		t.Fatalf("AutoPickTarget exclude: %v", err)
	}
	if key != "nk_b" {
		t.Fatalf("AutoPickTarget exclude = %s, want nk_b", key)
	}
}

func TestFailoverAutoPickTargetWithoutCandidates(t *testing.T) {
	entry := failoverEntryWithLimit(50)
	entry.Failover = nil
	fx := newFailoverFixture(t, entry, nil, func(view *RoutingView, _ *failoverTestStore) {
		for k, ep := range view.Effective {
			ep.LatencyMS = int64Ptr(200)
			view.Effective[k] = ep
		}
	})
	_, err := fx.svc.AutoPickTarget(context.Background(), fx.entry.ID, 0)
	var coded *Error
	if !errors.As(err, &coded) || coded.Code != CodeNoAvailableNode {
		t.Fatalf("AutoPickTarget error = %v, want no_available_node", err)
	}
}

func TestFailoverDecorateAccountsFixedWhenDisabled(t *testing.T) {
	entry := failoverEntryWithLimit(300)
	entry.Failover = nil
	fx := newFailoverFixture(t, entry, []domain.Account{
		failoverAccount(1, "u1", "nk_a"),
	}, nil)
	accounts, _ := fx.store.ListAccounts(context.Background(), 1)
	fx.svc.DecorateAccounts(context.Background(), fx.entry, accounts)
	v := accounts[0].Failover
	if v == nil || v.Enabled || v.Status != domain.FailoverStatusFixed || v.EffectiveLatencyMS == nil || *v.EffectiveLatencyMS != 700 {
		t.Fatalf("fixed view = %+v", v)
	}
	if v.Occupancy != 0 {
		t.Fatalf("occupancy = %d, want 0 for the only account", v.Occupancy)
	}
	if v.AdmissionLatencyMS == nil || *v.AdmissionLatencyMS != 300 || v.TriggerLatencyMS == nil || *v.TriggerLatencyMS != 600 {
		t.Fatalf("latency gates = %v/%v", v.AdmissionLatencyMS, v.TriggerLatencyMS)
	}
	if len(v.Services) != len(domain.BuiltinServiceKeys) {
		t.Fatalf("services = %+v", v.Services)
	}
}

func TestFailoverDecorateAccountsShowsLastSwitchAndOtherOccupancy(t *testing.T) {
	fx := newFailoverFixture(t, failoverEntryWithLimit(300), []domain.Account{
		failoverAccount(1, "u1", "nk_a"),
		failoverAccount(2, "u2", "nk_b"),
		failoverAccount(3, "u3", "nk_b"),
	}, nil)
	if err := fx.svc.Reconcile(context.Background()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	accounts, _ := fx.store.ListAccounts(context.Background(), 1)
	fx.svc.DecorateAccounts(context.Background(), fx.entry, accounts)
	if accounts[0].Failover == nil || accounts[0].Failover.LastSwitch == nil || accounts[0].Failover.LastSwitch.NewNodeKey != "nk_b" {
		t.Fatalf("u1 view = %+v", accounts[0].Failover)
	}
	// u1 moved onto nk_b too, so each of u2/u3 sees the other two accounts on
	// the same exit group.
	if accounts[1].Failover == nil || accounts[1].Failover.Occupancy != 2 {
		t.Fatalf("u2 view = %+v, want occupancy 2 (u1 and u3)", accounts[1].Failover)
	}
	if accounts[2].Failover == nil || accounts[2].Failover.Occupancy != 2 {
		t.Fatalf("u3 view = %+v, want occupancy 2 (u1 and u2)", accounts[2].Failover)
	}
}

func TestFailoverReconcileClearsGatesForDisabledEntry(t *testing.T) {
	fx := newFailoverFixture(t, failoverEntryWithLimit(300), []domain.Account{
		failoverAccount(1, "u1", "nk_a"),
	}, nil)
	if err := fx.svc.Reconcile(context.Background()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if g := fx.engine.gate(1, "u1"); g.Status != domain.AccountGateAllow {
		t.Fatalf("gate = %+v", g)
	}
	fx.store.entries[0].Failover = nil
	if err := fx.svc.Reconcile(context.Background()); err != nil {
		t.Fatalf("second Reconcile: %v", err)
	}
	if g := fx.engine.gate(1, "u1"); g.Status != "" {
		t.Fatalf("gate after disabling failover = %+v, want removed", g)
	}
}

func TestFailoverSpecifyCandidatesPreviewThroughEntryService(t *testing.T) {
	fx := newFailoverFixture(t, failoverEntryWithLimit(300), []domain.Account{
		failoverAccount(1, "u1", "nk_a"),
	}, nil)
	svc := &EntryService{clock: fx.clock, store: fx.store, engine: fx.engine, failover: fx.svc}
	got, err := svc.Candidates(context.Background(), 1)
	if err != nil {
		t.Fatalf("Candidates: %v", err)
	}
	if got.CandidateCount != 2 || got.KnownExitCount != 2 || got.UnknownExitCount != 0 {
		t.Fatalf("counts = %d/%d/%d", got.CandidateCount, got.KnownExitCount, got.UnknownExitCount)
	}
	if len(got.Items) != 2 || got.Items[0].NodeKey != "nk_b" || got.Items[0].Occupancy != 0 {
		t.Fatalf("items = %+v", got.Items)
	}
	if got.FailoverPreview == nil || got.FailoverPreview.SwitchAccounts != 1 || got.FailoverPreview.TotalAccounts != 1 {
		t.Fatalf("preview = %+v", got.FailoverPreview)
	}
	if got.Items[0].Services == nil || len(got.Items[0].Services) != len(domain.BuiltinServiceKeys) {
		t.Fatalf("services = %+v", got.Items[0].Services)
	}
}

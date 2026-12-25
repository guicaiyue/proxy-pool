package app

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// revisionStore wraps memStore and bumps the settings revision on every save so
// PATCH revision semantics can be exercised without a real database.
type revisionStore struct {
	*memStore
	rev int
}

func (s *revisionStore) revision() string { return "rev_test_" + itoa(s.rev) }

func (s *revisionStore) GetSettings(ctx context.Context) (domain.Settings, error) {
	st := s.settings
	st.Revision = s.revision()
	return st, nil
}

func (s *revisionStore) UpdateSettings(ctx context.Context, expectRevision string, mutate func(*domain.Settings) error) (domain.Settings, error) {
	cur, err := s.GetSettings(ctx)
	if err != nil {
		return domain.Settings{}, err
	}
	if expectRevision != cur.Revision {
		return domain.Settings{}, &domain.PreconditionError{Revision: cur.Revision}
	}
	next := s.settings
	if err := mutate(&next); err != nil {
		return domain.Settings{}, err
	}
	s.settings = next
	s.rev++
	next.Revision = s.revision()
	return next, nil
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

func newProbeURLTestApp(t *testing.T, st Store) *App {
	t.Helper()
	return newProbeURLAppWithProber(t, st, nil)
}

func newProbeURLAppWithProber(t *testing.T, st Store, prober Prober) *App {
	t.Helper()
	clock := &fixedClock{now: time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)}
	a, err := New(Deps{Clock: clock, Store: st, Engine: &fakeEngine{}, Prober: prober})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return a
}

func newProbeURLStore(t *testing.T) *revisionStore {
	t.Helper()
	st := &revisionStore{memStore: newMemStore()}
	st.settings = domain.DefaultSettings()
	return st
}

func validationProblem(t *testing.T, err error) *Error {
	t.Helper()
	var appErr *Error
	if !errors.As(err, &appErr) {
		t.Fatalf("err = %v, want *app.Error", err)
	}
	if appErr.Code != CodeValidationFailed {
		t.Fatalf("code = %q, want %q (%v)", appErr.Code, CodeValidationFailed, err)
	}
	return appErr
}

func TestSettingsPatchProbeURLListReplacesGroupAndMirrorsFirstItem(t *testing.T) {
	ctx := context.Background()
	store := newProbeURLStore(t)
	a := newProbeURLTestApp(t, store)
	cur, err := a.Settings.Get(ctx)
	if err != nil {
		t.Fatal(err)
	}
	updated, err := a.Settings.Patch(ctx, cur.Revision, map[string]any{
		"probe_latency_urls": []string{" https://hb1.example/204 ", "https://hb2.example/204", "https://hb1.example/204"},
		"probe_ip_urls":      []string{"https://ip1.example/json", "https://ip2.example/json"},
	})
	if err != nil {
		t.Fatalf("Patch: %v", err)
	}
	wantLatency := []string{"https://hb1.example/204", "https://hb2.example/204"}
	if !reflect.DeepEqual(updated.ProbeLatencyURLs, wantLatency) {
		t.Fatalf("latency urls = %#v, want %#v (trim + order-preserving dedupe)", updated.ProbeLatencyURLs, wantLatency)
	}
	if updated.ProbeLatencyURL != wantLatency[0] {
		t.Fatalf("latency mirror = %q, want %q", updated.ProbeLatencyURL, wantLatency[0])
	}
	if !reflect.DeepEqual(updated.ProbeIPURLs, []string{"https://ip1.example/json", "https://ip2.example/json"}) {
		t.Fatalf("ip urls = %#v", updated.ProbeIPURLs)
	}
	if updated.ProbeIPURL != "https://ip1.example/json" {
		t.Fatalf("ip mirror = %q", updated.ProbeIPURL)
	}
	if updated.Revision == cur.Revision {
		t.Fatalf("revision did not change: %q", updated.Revision)
	}
}

func TestSettingsPatchProbeURLSingleValueClearsBackups(t *testing.T) {
	ctx := context.Background()
	store := newProbeURLStore(t)
	a := newProbeURLTestApp(t, store)
	cur, err := a.Settings.Get(ctx)
	if err != nil {
		t.Fatal(err)
	}
	seeded, err := a.Settings.Patch(ctx, cur.Revision, map[string]any{
		"probe_latency_urls": []string{"https://hb1.example/204", "https://hb2.example/204"},
		"probe_ip_urls":      []string{"https://ip1.example/json", "https://ip2.example/json"},
	})
	if err != nil {
		t.Fatalf("seed Patch: %v", err)
	}
	// A legacy client only sends the single value: the whole group collapses to
	// that one target.
	updated, err := a.Settings.Patch(ctx, seeded.Revision, map[string]any{"probe_latency_url": "https://solo.example/204"})
	if err != nil {
		t.Fatalf("Patch single: %v", err)
	}
	if !reflect.DeepEqual(updated.ProbeLatencyURLs, []string{"https://solo.example/204"}) {
		t.Fatalf("latency urls = %#v, want the single value only", updated.ProbeLatencyURLs)
	}
	if updated.ProbeLatencyURL != "https://solo.example/204" {
		t.Fatalf("latency mirror = %q", updated.ProbeLatencyURL)
	}
	if !reflect.DeepEqual(updated.ProbeIPURLs, []string{"https://ip1.example/json", "https://ip2.example/json"}) {
		t.Fatalf("ip group must be untouched: %#v", updated.ProbeIPURLs)
	}
}

func TestSettingsPatchProbeURLUnrelatedSettingKeepsLists(t *testing.T) {
	ctx := context.Background()
	store := newProbeURLStore(t)
	a := newProbeURLTestApp(t, store)
	cur, err := a.Settings.Get(ctx)
	if err != nil {
		t.Fatal(err)
	}
	seeded, err := a.Settings.Patch(ctx, cur.Revision, map[string]any{
		"probe_latency_urls": []string{"https://hb1.example/204", "https://hb2.example/204"},
		"probe_ip_urls":      []string{"https://ip1.example/json", "https://ip2.example/json"},
	})
	if err != nil {
		t.Fatalf("seed Patch: %v", err)
	}
	updated, err := a.Settings.Patch(ctx, seeded.Revision, map[string]any{"probe_down_after": 5, "log_level": "debug"})
	if err != nil {
		t.Fatalf("Patch unrelated: %v", err)
	}
	if !reflect.DeepEqual(updated.ProbeLatencyURLs, seeded.ProbeLatencyURLs) ||
		!reflect.DeepEqual(updated.ProbeIPURLs, seeded.ProbeIPURLs) ||
		updated.ProbeLatencyURL != seeded.ProbeLatencyURL || updated.ProbeIPURL != seeded.ProbeIPURL {
		t.Fatalf("probe groups changed by an unrelated patch: %+v", updated)
	}
	if updated.ProbeDownAfter != 5 || updated.LogLevel != "debug" {
		t.Fatalf("unrelated settings not applied: %+v", updated)
	}
}

func TestSettingsPatchProbeURLListAndMirrorConflict(t *testing.T) {
	cases := []struct {
		name  string
		patch map[string]any
		path  string
	}{
		{
			name: "latency",
			patch: map[string]any{
				"probe_latency_url":  "https://a.example/204",
				"probe_latency_urls": []string{"https://b.example/204"},
			},
			path: "probe_latency_urls",
		},
		{
			name: "ip",
			patch: map[string]any{
				"probe_ip_url":  "https://a.example/json",
				"probe_ip_urls": []string{"https://b.example/json"},
			},
			path: "probe_ip_urls",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := newProbeURLStore(t)
			a := newProbeURLTestApp(t, store)
			cur, err := a.Settings.Get(ctx)
			if err != nil {
				t.Fatal(err)
			}
			_, err = a.Settings.Patch(ctx, cur.Revision, tc.patch)
			appErr := validationProblem(t, err)
			if len(appErr.Fields) == 0 || appErr.Fields[0].Path != tc.path {
				t.Fatalf("fields = %+v, want path %q", appErr.Fields, tc.path)
			}
			after, err := a.Settings.Get(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if after.Revision != cur.Revision {
				t.Fatalf("rejected patch changed the settings revision: %q -> %q", cur.Revision, after.Revision)
			}
			if !reflect.DeepEqual(after.ProbeLatencyURLs, cur.ProbeLatencyURLs) ||
				!reflect.DeepEqual(after.ProbeIPURLs, cur.ProbeIPURLs) {
				t.Fatalf("rejected patch changed the groups: %+v", after)
			}
		})
	}
}

func TestSettingsPatchProbeURLValidation(t *testing.T) {
	tooMany := make([]string, 0, domain.MaxProbeURLs+1)
	for i := 0; i <= domain.MaxProbeURLs; i++ {
		tooMany = append(tooMany, "https://hb.example/"+itoa(i))
	}
	cases := []struct {
		name  string
		patch map[string]any
	}{
		{name: "empty list", patch: map[string]any{"probe_latency_urls": []string{}}},
		{name: "blank entries", patch: map[string]any{"probe_ip_urls": []string{" ", "\t"}}},
		{name: "too many", patch: map[string]any{"probe_latency_urls": tooMany}},
		{name: "bad scheme", patch: map[string]any{"probe_latency_urls": []string{"ftp://hb.example/204"}}},
		{name: "missing host", patch: map[string]any{"probe_ip_urls": []string{"https:///json"}}},
		{name: "not strings", patch: map[string]any{"probe_latency_urls": []any{"https://hb.example/204", 1}}},
		{name: "not an array", patch: map[string]any{"probe_ip_urls": "https://ip.example/json"}},
		{name: "single blank", patch: map[string]any{"probe_latency_url": "  "}},
		{name: "single bad scheme", patch: map[string]any{"probe_ip_url": "gopher://ip.example/json"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := newProbeURLStore(t)
			a := newProbeURLTestApp(t, store)
			cur, err := a.Settings.Get(ctx)
			if err != nil {
				t.Fatal(err)
			}
			_, err = a.Settings.Patch(ctx, cur.Revision, tc.patch)
			_ = validationProblem(t, err)
			after, err := a.Settings.Get(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if after.Revision != cur.Revision {
				t.Fatalf("invalid patch changed the revision")
			}
		})
	}
}

func TestSettingsPatchProbeURLPrecondition(t *testing.T) {
	ctx := context.Background()
	store := newProbeURLStore(t)
	a := newProbeURLTestApp(t, store)
	cur, err := a.Settings.Get(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = a.Settings.Patch(ctx, "stale", map[string]any{"probe_latency_urls": []string{"https://hb.example/204"}})
	var appErr *Error
	if !errors.As(err, &appErr) || appErr.Code != CodePreconditionFailed || appErr.Revision != cur.Revision {
		t.Fatalf("precondition err = %#v", err)
	}
}

func TestProbeOptionsCarryOrderedGroups(t *testing.T) {
	settings := domain.DefaultSettings()
	settings.ProbeLatencyURLs = []string{"https://hb1.example/204", "https://hb2.example/204"}
	settings.ProbeLatencyURL = "https://hb1.example/204"
	settings.ProbeIPURLs = []string{"https://ip1.example/json", "https://ip2.example/json"}
	settings.ProbeIPURL = "https://ip1.example/json"
	s := &ProbeService{}
	opts := s.probeOptions(settings)
	if !reflect.DeepEqual(opts.LatencyURLs, settings.ProbeLatencyURLs) {
		t.Fatalf("latency targets = %#v, want ordered list %#v", opts.LatencyURLs, settings.ProbeLatencyURLs)
	}
	if !reflect.DeepEqual(opts.IPURLs, settings.ProbeIPURLs) {
		t.Fatalf("profile targets = %#v, want ordered list %#v", opts.IPURLs, settings.ProbeIPURLs)
	}

	// A settings object that only carries the legacy single value still yields a
	// one-element list instead of the default list.
	legacy := domain.DefaultSettings()
	legacy.ProbeLatencyURLs = nil
	legacy.ProbeLatencyURL = "https://custom.example/204"
	legacy.ProbeIPURLs = nil
	legacy.ProbeIPURL = "https://custom-ip.example/json"
	opts = s.probeOptions(legacy)
	if !reflect.DeepEqual(opts.LatencyURLs, []string{"https://custom.example/204"}) ||
		!reflect.DeepEqual(opts.IPURLs, []string{"https://custom-ip.example/json"}) {
		t.Fatalf("legacy opts = %+v", opts)
	}

	// Skipping the profile clears only the profile group.
	skipped := withoutProfile(opts)
	if skipped.IPURLs != nil {
		t.Fatalf("withoutProfile = %+v", skipped)
	}
	if !reflect.DeepEqual(skipped.LatencyURLs, []string{"https://custom.example/204"}) {
		t.Fatalf("withoutProfile changed the heartbeat group: %#v", skipped.LatencyURLs)
	}
}

func TestChainCandidateProbeOptionsUseChainTargetOnly(t *testing.T) {
	settings := domain.DefaultSettings()
	settings.ProbeLatencyURLs = []string{"https://global1.example/204", "https://global2.example/204"}
	settings.ProbeLatencyURL = "https://global1.example/204"
	settings.ProbeIPURLs = []string{"https://ip1.example/json", "https://ip2.example/json"}
	settings.ProbeIPURL = "https://ip1.example/json"
	s := &ProbeService{}

	// A chain probe_url wins and is the only candidate, so every candidate in a
	// round is measured against one target and the global backups are ignored.
	opts := s.chainCandidateProbeOptions(settings, domain.Chain{ID: 1, ProbeURL: "https://chain.example/204"})
	if !reflect.DeepEqual(opts.LatencyURLs, []string{"https://chain.example/204"}) {
		t.Fatalf("chain override opts = %+v", opts)
	}
	// With no chain probe_url only the first global target is used, never the
	// whole global fallback list.
	first := s.chainCandidateProbeOptions(settings, domain.Chain{ID: 1})
	if !reflect.DeepEqual(first.LatencyURLs, []string{"https://global1.example/204"}) {
		t.Fatalf("global first opts = %+v", first)
	}
	// Candidate measurements never fetch an exit profile.
	if first.IPURLs != nil {
		t.Fatalf("candidate opts kept a profile target: %+v", first)
	}
	// The override is an independent one-element list: writing to it must not
	// overwrite the shared settings slice or another round's options.
	opts.LatencyURLs[0] = "https://mutated.example/204"
	if !reflect.DeepEqual(settings.ProbeLatencyURLs, []string{"https://global1.example/204", "https://global2.example/204"}) {
		t.Fatalf("chain override mutated the settings slice: %#v", settings.ProbeLatencyURLs)
	}
	if !reflect.DeepEqual(first.LatencyURLs, []string{"https://global1.example/204"}) {
		t.Fatalf("chain override mutated another round's options: %#v", first.LatencyURLs)
	}
}

// singleTargetOptions pins the "fixed chain and entry keep the existing
// single-target probe" rule: one-element heartbeat and profile lists holding the
// highest-priority target only.
func TestSingleTargetOptionsKeepOnlyFirstTargets(t *testing.T) {
	settings := domain.DefaultSettings()
	settings.ProbeLatencyURLs = []string{"https://hb1.example/204", "https://hb2.example/204"}
	settings.ProbeLatencyURL = "https://hb1.example/204"
	settings.ProbeIPURLs = []string{"https://ip1.example/json", "https://ip2.example/json"}
	settings.ProbeIPURL = "https://ip1.example/json"
	s := &ProbeService{}
	full := s.probeOptions(settings)
	opts := singleTargetOptions(full)
	if !reflect.DeepEqual(opts.LatencyURLs, []string{"https://hb1.example/204"}) {
		t.Fatalf("latency targets = %#v, want only the first candidate", opts.LatencyURLs)
	}
	if !reflect.DeepEqual(opts.IPURLs, []string{"https://ip1.example/json"}) {
		t.Fatalf("profile targets = %#v, want only the first candidate", opts.IPURLs)
	}
	// Shortening a copy must not write into the shared fallback lists.
	if !reflect.DeepEqual(full.LatencyURLs, settings.ProbeLatencyURLs) ||
		!reflect.DeepEqual(full.IPURLs, settings.ProbeIPURLs) {
		t.Fatalf("singleTargetOptions mutated the input options: %#v / %#v", full.LatencyURLs, full.IPURLs)
	}

	// An unconfigured group stays unconfigured: no default is invented, while
	// the other non-empty group is still shortened.
	noProfile := full
	noProfile.IPURLs = nil
	opts = singleTargetOptions(noProfile)
	if opts.IPURLs != nil || !reflect.DeepEqual(opts.LatencyURLs, []string{"https://hb1.example/204"}) {
		t.Fatalf("mixed groups became %#v / %#v", opts.LatencyURLs, opts.IPURLs)
	}

	// An unconfigured heartbeat group also stays empty.
	empty := full
	empty.IPURLs = nil
	empty.LatencyURLs = nil
	opts = singleTargetOptions(empty)
	if opts.LatencyURLs != nil || opts.IPURLs != nil {
		t.Fatalf("empty groups became %#v / %#v", opts.LatencyURLs, opts.IPURLs)
	}
}

// fixedChainEntryStore adds the entry read ProbeEntry needs to memStore.
type fixedChainEntryStore struct {
	*memStore
}

func (s *fixedChainEntryStore) GetEntry(_ context.Context, id int64) (domain.Entry, error) {
	for _, e := range s.entries {
		if e.ID == id {
			return e, nil
		}
	}
	return domain.Entry{}, domain.ErrNotFound
}

// targetRecordingProber records the options and targets of every probe call.
type targetRecordingProber struct {
	mu      sync.Mutex
	opts    []ProbeOptions
	targets []ProbeTarget
}

func (p *targetRecordingProber) Probe(_ context.Context, target ProbeTarget, opts ProbeOptions) (ProbeOutcome, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.opts = append(p.opts, opts)
	p.targets = append(p.targets, target)
	return ProbeOutcome{Target: target, OK: true, LatencyMS: 12}, nil
}

// TestFixedChainAndEntryProbeUseSingleTarget proves that a fixed chain probe and
// an entry probe hand the adapter exactly one heartbeat target and one profile
// target (the first of each group) even when several candidates are configured, so
// they issue one request per group instead of walking the fallback lists. Node
// heartbeats keep the lists.
func TestFixedChainAndEntryProbeUseSingleTarget(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.settings = domain.DefaultSettings()
	base.settings.ProbeLatencyURLs = []string{"https://hb1.example/204", "https://hb2.example/204"}
	base.settings.ProbeLatencyURL = "https://hb1.example/204"
	base.settings.ProbeIPURLs = []string{"https://ip1.example/json", "https://ip2.example/json"}
	base.settings.ProbeIPURL = "https://ip1.example/json"
	base.chains = []domain.Chain{{ID: 7, Name: "fixed", Mode: domain.ChainModeFixed, Hops: []domain.NodeKey{"nk_a"}}}
	base.entries = []domain.Entry{{ID: 3, Name: "p", ListenHost: "127.0.0.1", Port: 18080}}
	store := &fixedChainEntryStore{memStore: base}
	prober := &targetRecordingProber{}
	a := newProbeURLAppWithProber(t, store, prober)

	if _, err := a.Probes.ProbeChain(ctx, 7); err != nil {
		t.Fatalf("ProbeChain: %v", err)
	}
	if _, err := a.Probes.ProbeEntry(ctx, 3); err != nil {
		t.Fatalf("ProbeEntry: %v", err)
	}

	prober.mu.Lock()
	calls := append([]ProbeOptions(nil), prober.opts...)
	targets := append([]ProbeTarget(nil), prober.targets...)
	prober.mu.Unlock()
	if len(calls) != 2 {
		t.Fatalf("probe calls = %d, want exactly one per probe", len(calls))
	}
	if targets[0].Kind != ProbeTargetChain || targets[1].Kind != ProbeTargetEntry {
		t.Fatalf("probe targets = %+v", targets)
	}
	for i, opts := range calls {
		if !reflect.DeepEqual(opts.LatencyURLs, []string{"https://hb1.example/204"}) {
			t.Fatalf("call %d latency targets = %#v, want only the first candidate", i, opts.LatencyURLs)
		}
		if !reflect.DeepEqual(opts.IPURLs, []string{"https://ip1.example/json"}) {
			t.Fatalf("call %d profile targets = %#v, want only the first candidate", i, opts.IPURLs)
		}
	}
}

// A heartbeat that succeeds while every profile target fails must keep the
// previously stored profile (and its timestamp) and must not fail the node.
func TestProbeNodeProfileFailureKeepsStoredProfileAndHeartbeatSuccess(t *testing.T) {
	start := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	store := newTierTestStore()
	store.settings.ProbeLatencyURLs = []string{"https://hb1.example/204", "https://hb2.example/204"}
	store.settings.ProbeLatencyURL = "https://hb1.example/204"
	store.settings.ProbeIPURLs = []string{"https://ip1.example/json", "https://ip2.example/json"}
	store.settings.ProbeIPURL = "https://ip1.example/json"
	store.addNode("nk_a", false)
	old := completeSweepProfile(start.Add(-30 * time.Minute))
	setSweepProfile(store, "nk_a", old)
	prober := newOptsRecordingProber()
	prober.setOutcome("nk_a", ProbeOutcome{
		OK: true, LatencyMS: 42,
		FailedStage: ProbeStageProfile, ProfileExhausted: 1, ProfileAttempts: 2,
	})
	a := newProbeURLAppWithProber(t, store, prober)
	health, err := a.Probes.ProbeNode(context.Background(), "nk_a")
	if err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	opts, ok := prober.optionsFor("nk_a")
	if !ok {
		t.Fatal("node was not probed")
	}
	if !reflect.DeepEqual(opts.LatencyURLs, store.settings.ProbeLatencyURLs) {
		t.Fatalf("node heartbeat targets = %#v, want the ordered fallback list %#v", opts.LatencyURLs, store.settings.ProbeLatencyURLs)
	}
	if !reflect.DeepEqual(opts.IPURLs, store.settings.ProbeIPURLs) {
		t.Fatalf("node profile targets = %#v, want the ordered fallback list %#v", opts.IPURLs, store.settings.ProbeIPURLs)
	}
	if health.State != domain.HealthHealthy || health.LatencyMS == nil || *health.LatencyMS != 42 {
		t.Fatalf("health after profile failure = %+v", health)
	}
	store.mu.Lock()
	got := store.profiles["nk_a"]
	store.mu.Unlock()
	if got.ExitIP != old.ExitIP || !got.UpdatedAt.Equal(old.UpdatedAt) {
		t.Fatalf("stored profile changed after a failed profile lookup: %+v", got)
	}
	if ev := sweepEvents(store, domain.EventNodeProfileUpdated); len(ev) != 0 {
		t.Fatalf("profile_updated events = %d, want 0", len(ev))
	}
}

package app

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// logCapture records process debug logger output in tests.
type logCapture struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (c *logCapture) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.Write(p)
}

func (c *logCapture) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.String()
}

func (c *logCapture) Contains(substr string) bool {
	return strings.Contains(c.String(), substr)
}

func newDebugLogCapture() (*slog.Logger, *logCapture) {
	cap := &logCapture{}
	return slog.New(slog.NewTextHandler(cap, &slog.HandlerOptions{Level: slog.LevelDebug})), cap
}

// optsRecordingProber records the ProbeOptions used for each node key.
type optsRecordingProber struct {
	mu       sync.Mutex
	outcomes map[domain.NodeKey]ProbeOutcome
	opts     map[domain.NodeKey]ProbeOptions
	calls    int
}

func newOptsRecordingProber() *optsRecordingProber {
	return &optsRecordingProber{
		outcomes: map[domain.NodeKey]ProbeOutcome{},
		opts:     map[domain.NodeKey]ProbeOptions{},
	}
}

func (p *optsRecordingProber) setOutcome(key domain.NodeKey, out ProbeOutcome) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.outcomes[key] = out
}

func (p *optsRecordingProber) Probe(_ context.Context, target ProbeTarget, opts ProbeOptions) (ProbeOutcome, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	p.opts[target.NodeKey] = opts
	if out, ok := p.outcomes[target.NodeKey]; ok {
		out.Target = target
		return out, nil
	}
	return ProbeOutcome{Target: target, OK: true, LatencyMS: 100}, nil
}

func (p *optsRecordingProber) optionsFor(key domain.NodeKey) (ProbeOptions, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	opts, ok := p.opts[key]
	return opts, ok
}

type countingGeoResolver struct {
	mu    sync.Mutex
	calls int
	ips   []string
}

func (g *countingGeoResolver) Resolve(_ context.Context, ips []string, _ GeoOptions) map[string]domain.ExitProfile {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.calls++
	g.ips = append(g.ips, ips...)
	return map[string]domain.ExitProfile{}
}

func (g *countingGeoResolver) callCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.calls
}

func setSweepProfile(store *tierTestStore, key domain.NodeKey, profile domain.NodeProfile) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.profiles[key] = profile
}

func completeSweepProfile(at time.Time) domain.NodeProfile {
	return domain.NodeProfile{
		ExitIP:      "198.51.100.20",
		Country:     "JP",
		City:        "Tokyo",
		ASN:         64512,
		Org:         "Example",
		NetworkType: domain.NetworkTypeDatacenter,
		GeoSource:   "test",
		UpdatedAt:   at,
	}
}

func sweepEvents(store *tierTestStore, eventType string) []domain.Event {
	store.mu.Lock()
	defer store.mu.Unlock()
	out := make([]domain.Event, 0)
	for _, evt := range store.events {
		if evt.Type == eventType {
			out = append(out, evt)
		}
	}
	return out
}

func requireSweepLog(t *testing.T, store *tierTestStore) domain.LogEntry {
	t.Helper()
	store.mu.Lock()
	defer store.mu.Unlock()
	for i := len(store.logs) - 1; i >= 0; i-- {
		if store.logs[i].Message == "node probe sweep finished" {
			return store.logs[i]
		}
	}
	t.Fatal("node probe sweep finished log missing")
	return domain.LogEntry{}
}

func requireSweepStageFields(t *testing.T, attrs map[string]any) {
	t.Helper()
	for _, key := range []string{"setup_ms", "probe_ms", "geo_ms", "apply_ms", "health_ms", "auto_ms", "total_ms"} {
		v, ok := attrs[key]
		if !ok {
			t.Fatalf("sweep log missing %s: %#v", key, attrs)
		}
		if _, ok := v.(int64); !ok {
			t.Fatalf("sweep log %s = %#v, want int64", key, v)
		}
	}
	for _, key := range []string{
		"total", "succeeded", "failed", "profile_fetched", "profile_fetched_succeeded",
		"profile_fetched_failed", "profile_skipped", "profile_skipped_fresh",
		"profile_skipped_incomplete", "profile_skipped_expired", "profile_skipped_invalid_time",
		"profile_skipped_recovery", "recovery_probes", "recovery_full_timeout", "recovery_short_timeout",
		"probe_timeout_ms", "probe_concurrency", "profile_max_age_ms",
	} {
		if _, ok := attrs[key]; !ok {
			t.Fatalf("sweep log missing %s: %#v", key, attrs)
		}
	}
	if _, ok := attrs["suspect"].(bool); !ok {
		t.Fatalf("sweep log suspect = %#v, want bool", attrs["suspect"])
	}
	if _, ok := attrs["applied"].(bool); !ok {
		t.Fatalf("sweep log applied = %#v, want bool", attrs["applied"])
	}
}

// TestSweepSkipsFreshCompleteProfile verifies that a node with a fresh,
// complete profile only probes latency: IPURLs is cleared, geo is not queried,
// the existing profile is preserved, and no node.profile_updated is emitted.
// Health and tier still update.
func TestSweepSkipsFreshCompleteProfile(t *testing.T) {
	start := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	clock := newManualClock(start)
	store := newTierTestStore()
	store.settings.ProbeLatencyURLs = []string{"https://hb1.example/204", "https://hb2.example/204"}
	store.settings.ProbeLatencyURL = "https://hb1.example/204"
	store.addNode("nk_a", false)
	oldProfile := completeSweepProfile(start.Add(-30 * time.Minute))
	setSweepProfile(store, "nk_a", oldProfile)
	store.setHealth("nk_a", domain.Health{FailStreak: 3})
	store.setQuality(domain.NodeQualityState{
		NodeKey: "nk_a", Tier: domain.NodeTierT3, QualityScore: 10,
		LastTierChangeAt: &start, Reason: "health_down", UpdatedAt: start,
	})
	prober := newOptsRecordingProber()
	prober.setOutcome("nk_a", ProbeOutcome{
		OK: true, LatencyMS: 55,
		// Even if a prober returned a profile despite IPURLs being empty, the sweep
		// must drop it for profile-skipped nodes.
		ExitProfile: &domain.ExitProfile{ExitIP: "203.0.113.99", NetworkType: domain.NetworkTypeDatacenter},
	})
	geo := &countingGeoResolver{}
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Geo: geo, Engine: &fakeEngine{}})
	if err != nil {
		t.Fatal(err)
	}
	result, err := a.Probes.Sweep(context.Background())
	if err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	if !result.Applied || result.Total != 1 || result.Succeeded != 1 {
		t.Fatalf("sweep result = %+v", result)
	}
	opts, ok := prober.optionsFor("nk_a")
	if !ok {
		t.Fatal("node was not probed")
	}
	if opts.IPURLs != nil {
		t.Fatalf("profile-skipped node IPURLs = %#v, want nil", opts.IPURLs)
	}
	if !reflect.DeepEqual(opts.LatencyURLs, store.settings.ProbeLatencyURLs) || opts.TimeoutMS != nodeSweepRecoveryTimeoutMS {
		t.Fatalf("profile-skipped recovery node opts = %+v, want ordered heartbeat targets %#v and recovery timeout %d", opts, store.settings.ProbeLatencyURLs, nodeSweepRecoveryTimeoutMS)
	}
	if geo.callCount() != 0 {
		t.Fatalf("geo resolver called %d times for profile-skipped node", geo.callCount())
	}
	store.mu.Lock()
	gotProfile := store.profiles["nk_a"]
	store.mu.Unlock()
	if gotProfile.ExitIP != oldProfile.ExitIP || !gotProfile.UpdatedAt.Equal(oldProfile.UpdatedAt) {
		t.Fatalf("profile was overwritten: %+v", gotProfile)
	}
	if ev := sweepEvents(store, domain.EventNodeProfileUpdated); len(ev) != 0 {
		t.Fatalf("profile_updated events = %d, want 0", len(ev))
	}
	if ev := sweepEvents(store, domain.EventNodeHealthChanged); len(ev) != 1 {
		t.Fatalf("health_changed events = %d, want 1", len(ev))
	}
	if h := store.health["nk_a"]; h.StateAt(clock.Now()) != domain.HealthHealthy || h.FailStreak != 0 {
		t.Fatalf("health after skipped-profile sweep = %+v", h)
	}
	q, ok := store.qualityOf("nk_a")
	if !ok || q.Tier != domain.NodeTierT2 || q.Reason != "recovered" {
		t.Fatalf("quality after skipped-profile sweep = %+v ok=%v", q, ok)
	}
	logEntry := requireSweepLog(t, store)
	requireSweepStageFields(t, logEntry.Attrs)
	if logEntry.Attrs["profile_fetched"] != 0 || logEntry.Attrs["profile_skipped"] != 1 ||
		logEntry.Attrs["profile_skipped_recovery"] != 1 || logEntry.Attrs["profile_skipped_fresh"] != 0 {
		t.Fatalf("profile skip counters = %#v", logEntry.Attrs)
	}
	if logEntry.Attrs["recovery_probes"] != 1 || logEntry.Attrs["recovery_short_timeout"] != 1 ||
		logEntry.Attrs["recovery_full_timeout"] != 0 {
		t.Fatalf("recovery counters = %#v", logEntry.Attrs)
	}
	if logEntry.Attrs["profile_max_age_ms"] != int64(nodeSweepProfileMaxAge/time.Millisecond) {
		t.Fatalf("profile_max_age_ms = %#v", logEntry.Attrs["profile_max_age_ms"])
	}
}

// TestSweepFetchesProfileWhenMissingIncompleteExpiredOrInvalid covers every
// reason a profile must be fetched with the full probe options.
func TestSweepFetchesProfileWhenMissingIncompleteExpiredOrInvalid(t *testing.T) {
	start := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	fresh := completeSweepProfile(start.Add(-30 * time.Minute))
	noGeo := fresh
	noGeo.Country = ""
	noGeo.ASN = 0
	noGeo.Latitude = nil
	unknownNet := fresh
	unknownNet.NetworkType = domain.NetworkTypeUnknown
	exitIPOnly := domain.NodeProfile{ExitIP: "198.51.100.20", UpdatedAt: start.Add(-time.Minute)}
	expired := fresh
	expired.UpdatedAt = start.Add(-2 * time.Hour)
	future := fresh
	future.UpdatedAt = start.Add(time.Hour)
	zeroTime := fresh
	zeroTime.UpdatedAt = time.Time{}
	freshTTLZero := fresh

	cases := []struct {
		name       string
		profile    *domain.NodeProfile
		geoTTLS    int
		wantReason string
	}{
		{name: "missing", profile: nil, wantReason: "incomplete"},
		{name: "exit_ip_only", profile: &exitIPOnly, wantReason: "incomplete"},
		{name: "network_unknown", profile: &unknownNet, wantReason: "incomplete"},
		{name: "no_geo_identifier", profile: &noGeo, wantReason: "incomplete"},
		{name: "expired", profile: &expired, wantReason: "expired"},
		{name: "future_updated_at", profile: &future, wantReason: "invalid_time"},
		{name: "zero_updated_at", profile: &zeroTime, wantReason: "invalid_time"},
		{name: "ttl_zero", profile: &freshTTLZero, geoTTLS: 0, wantReason: "expired"},
		{name: "ttl_negative", profile: &freshTTLZero, geoTTLS: -1, wantReason: "expired"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clock := newManualClock(start)
			store := newTierTestStore()
			store.settings.ProbeLatencyURLs = []string{"https://hb1.example/204", "https://hb2.example/204"}
			store.settings.ProbeLatencyURL = "https://hb1.example/204"
			store.settings.ProbeIPURLs = []string{"https://ip1.example/json", "https://ip2.example/json"}
			store.settings.ProbeIPURL = "https://ip1.example/json"
			store.addNode("nk_a", false)
			if tc.geoTTLS != 0 {
				store.settings.ProbeGeoTTLS = tc.geoTTLS
			}
			if tc.name == "ttl_zero" || tc.name == "ttl_negative" {
				store.settings.ProbeGeoTTLS = tc.geoTTLS
			}
			if tc.profile != nil {
				setSweepProfile(store, "nk_a", *tc.profile)
			}
			prober := newOptsRecordingProber()
			prober.setOutcome("nk_a", ProbeOutcome{
				OK: true, LatencyMS: 42,
				ExitProfile: &domain.ExitProfile{
					ExitIP: "203.0.113.77", Country: "JP", ASN: 64512,
					NetworkType: domain.NetworkTypeDatacenter,
				},
			})
			geo := &countingGeoResolver{}
			a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Geo: geo, Engine: &fakeEngine{}})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := a.Probes.Sweep(context.Background()); err != nil {
				t.Fatalf("Sweep: %v", err)
			}
			opts, ok := prober.optionsFor("nk_a")
			if !ok {
				t.Fatal("node was not probed")
			}
			if !reflect.DeepEqual(opts.IPURLs, store.settings.ProbeIPURLs) {
				t.Fatalf("full profile probe IPURLs = %#v, want %#v", opts.IPURLs, store.settings.ProbeIPURLs)
			}
			if !reflect.DeepEqual(opts.LatencyURLs, store.settings.ProbeLatencyURLs) {
				t.Fatalf("full profile probe LatencyURLs = %#v, want %#v", opts.LatencyURLs, store.settings.ProbeLatencyURLs)
			}
			store.mu.Lock()
			gotProfile := store.profiles["nk_a"]
			store.mu.Unlock()
			if gotProfile.ExitIP != "203.0.113.77" {
				t.Fatalf("profile not refreshed: %+v", gotProfile)
			}
			if ev := sweepEvents(store, domain.EventNodeProfileUpdated); len(ev) != 1 {
				t.Fatalf("profile_updated events = %d, want 1", len(ev))
			}
			logEntry := requireSweepLog(t, store)
			requireSweepStageFields(t, logEntry.Attrs)
			if logEntry.Attrs["profile_fetched"] != 1 || logEntry.Attrs["profile_skipped"] != 0 {
				t.Fatalf("profile counters = %#v", logEntry.Attrs)
			}
			reasonKey := "profile_skipped_" + tc.wantReason
			if logEntry.Attrs[reasonKey] != 1 {
				t.Fatalf("%s = %#v, want 1 (attrs %#v)", reasonKey, logEntry.Attrs[reasonKey], logEntry.Attrs)
			}
			if logEntry.Attrs["profile_fetched_succeeded"] != 1 || logEntry.Attrs["profile_fetched_failed"] != 0 {
				t.Fatalf("profile fetch success counters = %#v", logEntry.Attrs)
			}
		})
	}
}

// TestSweepProfileFreshnessUsesMinOfTTLAndHourCap verifies the reuse window
// is min(probe_geo_ttl_s, 1h) and the exact boundary refreshes.
func TestSweepProfileFreshnessUsesMinOfTTLAndHourCap(t *testing.T) {
	start := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name       string
		ttl        int
		age        time.Duration
		wantSkip   bool
		wantReason string
	}{
		{name: "ttl_short_fresh", ttl: 60, age: 30 * time.Second, wantSkip: true, wantReason: "fresh"},
		{name: "ttl_short_boundary", ttl: 60, age: 60 * time.Second, wantSkip: false, wantReason: "expired"},
		{name: "hour_cap_fresh", ttl: 2592000, age: 59 * time.Minute, wantSkip: true, wantReason: "fresh"},
		{name: "hour_cap_expired", ttl: 2592000, age: 2 * time.Hour, wantSkip: false, wantReason: "expired"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clock := newManualClock(start)
			store := newTierTestStore()
			store.addNode("nk_a", false)
			store.settings.ProbeGeoTTLS = tc.ttl
			profile := completeSweepProfile(start.Add(-tc.age))
			setSweepProfile(store, "nk_a", profile)
			prober := newOptsRecordingProber()
			prober.setOutcome("nk_a", ProbeOutcome{
				OK: true, LatencyMS: 10,
				ExitProfile: &domain.ExitProfile{
					ExitIP: "203.0.113.77", Country: "JP", NetworkType: domain.NetworkTypeDatacenter,
				},
			})
			a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: &fakeEngine{}})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := a.Probes.Sweep(context.Background()); err != nil {
				t.Fatalf("Sweep: %v", err)
			}
			opts, _ := prober.optionsFor("nk_a")
			skipped := len(opts.IPURLs) == 0
			if skipped != tc.wantSkip {
				t.Fatalf("profile skipped = %v, want %v (IPURLs=%#v)", skipped, tc.wantSkip, opts.IPURLs)
			}
			logEntry := requireSweepLog(t, store)
			if logEntry.Attrs["profile_skipped_"+tc.wantReason] != 1 {
				t.Fatalf("reason counter = %#v", logEntry.Attrs)
			}
			wantMaxAge := int64(time.Hour / time.Millisecond)
			if tc.ttl < 3600 {
				wantMaxAge = int64(tc.ttl) * 1000
			}
			if logEntry.Attrs["profile_max_age_ms"] != wantMaxAge {
				t.Fatalf("profile_max_age_ms = %#v, want %d", logEntry.Attrs["profile_max_age_ms"], wantMaxAge)
			}
		})
	}
}

// sweepErrStore lets tests inject failures at specific sweep stages.
type sweepErrStore struct {
	*tierTestStore
	getSettingsErr  error
	getHealthErr    error
	updateHealthErr error
}

func (s *sweepErrStore) GetSettings(ctx context.Context) (domain.Settings, error) {
	if s.getSettingsErr != nil {
		return domain.Settings{}, s.getSettingsErr
	}
	return s.tierTestStore.GetSettings(ctx)
}

func (s *sweepErrStore) GetHealthIndex(ctx context.Context) (domain.HealthIndex, error) {
	if s.getHealthErr != nil {
		return nil, s.getHealthErr
	}
	return s.tierTestStore.GetHealthIndex(ctx)
}

func (s *sweepErrStore) UpdateNodeHealth(ctx context.Context, key domain.NodeKey, mutate func(*domain.Health) error) (domain.Health, error) {
	if s.updateHealthErr != nil {
		return domain.Health{}, s.updateHealthErr
	}
	return s.tierTestStore.UpdateNodeHealth(ctx, key, mutate)
}

func TestSweepLogsZeroTargetsAndSuspectPaths(t *testing.T) {
	t.Run("zero_targets", func(t *testing.T) {
		start := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
		clock := newManualClock(start)
		store := newTierTestStore()
		prober := newOptsRecordingProber()
		a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: &fakeEngine{}})
		if err != nil {
			t.Fatal(err)
		}
		result, err := a.Probes.Sweep(context.Background())
		if err != nil {
			t.Fatalf("Sweep: %v", err)
		}
		if !result.Applied || result.Total != 0 {
			t.Fatalf("sweep result = %+v", result)
		}
		logEntry := requireSweepLog(t, store)
		requireSweepStageFields(t, logEntry.Attrs)
		if logEntry.Attrs["total"] != 0 || logEntry.Attrs["applied"] != true || logEntry.Attrs["suspect"] != false {
			t.Fatalf("zero-target log = %#v", logEntry.Attrs)
		}
		if _, hasErr := logEntry.Attrs["error"]; hasErr {
			t.Fatalf("zero-target log unexpectedly has error: %#v", logEntry.Attrs)
		}
		if logEntry.Attrs["probe_timeout_ms"] != store.settings.ProbeTimeoutMS ||
			logEntry.Attrs["probe_concurrency"] != store.settings.ProbeConcurrency {
			t.Fatalf("config snapshot = %#v", logEntry.Attrs)
		}
	})

	t.Run("suspect", func(t *testing.T) {
		start := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
		clock := newManualClock(start)
		store := newTierTestStore()
		prober := newOptsRecordingProber()
		for _, k := range []domain.NodeKey{"nk_1", "nk_2", "nk_3", "nk_4", "nk_5"} {
			store.addNode(k, false)
			prober.setOutcome(k, ProbeOutcome{OK: false, Error: "timeout"})
		}
		a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: &fakeEngine{}})
		if err != nil {
			t.Fatal(err)
		}
		result, err := a.Probes.Sweep(context.Background())
		if err != nil {
			t.Fatalf("Sweep: %v", err)
		}
		if !result.Suspect || result.Applied {
			t.Fatalf("sweep result = %+v", result)
		}
		logEntry := requireSweepLog(t, store)
		requireSweepStageFields(t, logEntry.Attrs)
		if logEntry.Attrs["suspect"] != true || logEntry.Attrs["applied"] != false ||
			logEntry.Attrs["total"] != 5 || logEntry.Attrs["failed"] != 5 {
			t.Fatalf("suspect log = %#v", logEntry.Attrs)
		}
		if logEntry.Attrs["profile_fetched"] != 5 || logEntry.Attrs["profile_skipped_incomplete"] != 5 {
			t.Fatalf("suspect profile counters = %#v", logEntry.Attrs)
		}
		if logEntry.Attrs["apply_ms"] != int64(0) || logEntry.Attrs["geo_ms"] != int64(0) {
			t.Fatalf("suspect should skip geo/apply phases: %#v", logEntry.Attrs)
		}
	})
}

func TestSweepLogsErrorPaths(t *testing.T) {
	start := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)

	t.Run("settings_error", func(t *testing.T) {
		clock := newManualClock(start)
		base := newTierTestStore()
		store := &sweepErrStore{tierTestStore: base, getSettingsErr: errors.New("settings unavailable")}
		a, err := New(Deps{Clock: clock, Store: store, Prober: newOptsRecordingProber(), Engine: &fakeEngine{}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.Probes.Sweep(context.Background()); err == nil {
			t.Fatal("Sweep error = nil, want settings error")
		}
		logEntry := requireSweepLog(t, base)
		requireSweepStageFields(t, logEntry.Attrs)
		if logEntry.Level != "warn" {
			t.Fatalf("error log level = %q, want warn", logEntry.Level)
		}
		if logEntry.Attrs["error"] != "settings unavailable" {
			t.Fatalf("error attr = %#v", logEntry.Attrs["error"])
		}
		if logEntry.Attrs["applied"] != false || logEntry.Attrs["total"] != 0 {
			t.Fatalf("error log attrs = %#v", logEntry.Attrs)
		}
	})

	t.Run("health_index_error", func(t *testing.T) {
		clock := newManualClock(start)
		base := newTierTestStore()
		base.addNode("nk_a", false)
		store := &sweepErrStore{tierTestStore: base, getHealthErr: errors.New("health unavailable")}
		prober := newOptsRecordingProber()
		a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: &fakeEngine{}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.Probes.Sweep(context.Background()); err == nil {
			t.Fatal("Sweep error = nil, want health index error")
		}
		logEntry := requireSweepLog(t, base)
		requireSweepStageFields(t, logEntry.Attrs)
		if logEntry.Attrs["error"] != "health unavailable" || logEntry.Attrs["total"] != 1 {
			t.Fatalf("health error log = %#v", logEntry.Attrs)
		}
	})

	t.Run("apply_error", func(t *testing.T) {
		clock := newManualClock(start)
		base := newTierTestStore()
		base.addNode("nk_a", false)
		store := &sweepErrStore{tierTestStore: base, updateHealthErr: errors.New("write failed")}
		prober := newOptsRecordingProber()
		a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: &fakeEngine{}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.Probes.Sweep(context.Background()); err == nil {
			t.Fatal("Sweep error = nil, want apply error")
		}
		logEntry := requireSweepLog(t, base)
		requireSweepStageFields(t, logEntry.Attrs)
		if logEntry.Attrs["error"] != "write failed" || logEntry.Attrs["total"] != 1 ||
			logEntry.Attrs["applied"] != false {
			t.Fatalf("apply error log = %#v", logEntry.Attrs)
		}
	})
}

// stepClock advances on every Now call so stage timings are measurable.
type stepClock struct {
	mu   sync.Mutex
	t    time.Time
	step time.Duration
}

func (c *stepClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.t
	c.t = c.t.Add(c.step)
	return now
}

func TestSweepLogStageTimingsUseInjectedClock(t *testing.T) {
	clock := &stepClock{t: time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC), step: 5 * time.Millisecond}
	store := newTierTestStore()
	store.addNode("nk_a", false)
	profile := completeSweepProfile(clock.Now().Add(-time.Minute))
	setSweepProfile(store, "nk_a", profile)
	prober := newOptsRecordingProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: &fakeEngine{}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Probes.Sweep(context.Background()); err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	logEntry := requireSweepLog(t, store)
	requireSweepStageFields(t, logEntry.Attrs)
	for _, key := range []string{"setup_ms", "probe_ms", "geo_ms", "apply_ms", "health_ms", "auto_ms", "total_ms"} {
		if v := logEntry.Attrs[key].(int64); v <= 0 {
			t.Fatalf("sweep log %s = %d, want > 0 with stepping clock", key, v)
		}
	}
}

// timeoutRecordingProber fails probes whose timeout is below failBelow and
// succeeds otherwise, recording every timeout used.
type timeoutRecordingProber struct {
	mu        sync.Mutex
	timeouts  []int
	failBelow int
}

func (p *timeoutRecordingProber) Probe(_ context.Context, target ProbeTarget, opts ProbeOptions) (ProbeOutcome, error) {
	p.mu.Lock()
	p.timeouts = append(p.timeouts, opts.TimeoutMS)
	fail := opts.TimeoutMS < p.failBelow
	p.mu.Unlock()
	if fail {
		return ProbeOutcome{Target: target, OK: false, Error: "timeout"}, nil
	}
	return ProbeOutcome{Target: target, OK: true, LatencyMS: 120}, nil
}

func (p *timeoutRecordingProber) recorded() []int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]int(nil), p.timeouts...)
}

// TestSweepRecoveryShortTimeoutFallsBackToFull verifies down/T3 nodes use the
// short recovery timeout but receive a periodic full configured timeout so a
// slow node can still recover, and that a historically slow node gets the full
// timeout immediately.
func TestSweepRecoveryShortTimeoutFallsBackToFull(t *testing.T) {
	t.Run("periodic_full_timeout_recovers", func(t *testing.T) {
		start := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
		clock := newManualClock(start)
		store := newTierTestStore()
		store.settings.ProbeTimeoutMS = 3000
		store.addNode("nk_slow", false)
		store.setHealth("nk_slow", domain.Health{FailStreak: 3})
		store.setQuality(domain.NodeQualityState{
			NodeKey: "nk_slow", Tier: domain.NodeTierT3, QualityScore: 10,
			LastTierChangeAt: &start, Reason: "health_down", UpdatedAt: start,
		})
		prober := &timeoutRecordingProber{failBelow: 3000}
		a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: &fakeEngine{}})
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < nodeSweepRecoveryFullEvery; i++ {
			// Explicit keys keep the node in the round while it is inside its
			// disabled_until window; a default sweep would leave it to ladder
			// recovery.
			if _, err := a.Probes.Sweep(context.Background(), "nk_slow"); err != nil {
				t.Fatalf("Sweep %d: %v", i+1, err)
			}
		}
		got := prober.recorded()
		want := []int{nodeSweepRecoveryTimeoutMS, nodeSweepRecoveryTimeoutMS, nodeSweepRecoveryTimeoutMS, 3000}
		if len(got) != len(want) {
			t.Fatalf("timeouts = %v, want %v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("timeouts = %v, want %v", got, want)
			}
		}
		store.mu.Lock()
		h := store.health["nk_slow"]
		store.mu.Unlock()
		if h.StateAt(clock.Now()) != domain.HealthHealthy {
			t.Fatalf("health after full-timeout recovery = %+v, want healthy", h)
		}
		logEntry := requireSweepLog(t, store)
		requireSweepStageFields(t, logEntry.Attrs)
		if logEntry.Attrs["recovery_full_timeout"] != 1 || logEntry.Attrs["recovery_short_timeout"] != 0 {
			t.Fatalf("recovery counters on final sweep = %#v", logEntry.Attrs)
		}
	})

	t.Run("historical_slow_latency_uses_full_immediately", func(t *testing.T) {
		start := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
		clock := newManualClock(start)
		store := newTierTestStore()
		store.settings.ProbeTimeoutMS = 3000
		store.addNode("nk_lat", false)
		latency := int64(2500)
		until := start.Add(time.Hour)
		store.setHealth("nk_lat", domain.Health{FailStreak: 3, LatencyMS: &latency, DisabledUntil: &until})
		prober := &timeoutRecordingProber{failBelow: 3000}
		a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: &fakeEngine{}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.Probes.Sweep(context.Background(), "nk_lat"); err != nil {
			t.Fatalf("Sweep: %v", err)
		}
		got := prober.recorded()
		if len(got) != 1 || got[0] != 3000 {
			t.Fatalf("timeouts = %v, want [3000] for historically slow node", got)
		}
		logEntry := requireSweepLog(t, store)
		requireSweepStageFields(t, logEntry.Attrs)
		if logEntry.Attrs["recovery_full_timeout"] != 1 || logEntry.Attrs["recovery_short_timeout"] != 0 {
			t.Fatalf("recovery counters = %#v", logEntry.Attrs)
		}
	})
}

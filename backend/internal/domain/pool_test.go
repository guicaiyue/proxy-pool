package domain

import (
	"maps"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// Helpers. The base observation mirrors examples.py's Exit defaults: fresh
// effective path, fresh anthropic + openai passes, T1, healthy direct health
// and a known outbound. Tests mutate copies for the evidence variants.
// ---------------------------------------------------------------------------

func float64Ptr(v float64) *float64 { return &v }

func poolLimit(ms int64) *int64 { return &ms }

func poolNode(key NodeKey, ip, country string, ms int64, score float64) LandingObservation {
	healthLat := ms
	pathLat := ms
	return LandingObservation{
		Key:    key,
		Name:   string(key),
		Route:  NodeRoute{Key: key, Protocol: "vless", Country: country, ExitIP: ip},
		Health: Health{State: HealthHealthy, LatencyMS: &healthLat},
		Tier:   NodeTierHigh,
		// QualityKnown/QualityScore model a fresh quality evaluation.
		QualityKnown: true,
		QualityScore: float64Ptr(score),
		Path: EffectivePathObservation{
			Known:        true,
			Usable:       true,
			Managed:      true,
			PathKey:      "path:" + string(key),
			LatencyMS:    &pathLat,
			LatencyFresh: true,
		},
		Services: map[string]ServiceObservation{
			"anthropic": {Known: true, Fresh: true, Status: ReachabilityPass},
			"openai":    {Known: true, Fresh: true, Status: ReachabilityPass},
		},
		OutboundKnown: true,
		Outbound:      true,
		Observed:      true,
	}
}

// poolFilter is the examples.py default filter: countries (jp, tw, us),
// max_latency_ms 300, quality tier T1, required service anthropic.
func poolFilter(limit *int64) Filter {
	f := Filter{
		Countries:        []string{"jp", "tw", "us"},
		QualityTiers:     []NodeTier{NodeTierHigh},
		RequiredServices: []string{"anthropic"},
	}
	if limit != nil {
		v := *limit
		f.MaxLatencyMS = &v
	}
	return f
}

func poolOptions(limit *int64, rank FailoverRank, spread bool, order []string, others map[string]int) PoolOptions {
	return PoolOptions{
		Filter:   poolFilter(limit),
		Failover: EntryFailover{RankBy: rank, MinimizeReuse: spread, CountryOrder: order},
		Others:   others,
	}
}

// poolExampleOptions mirrors examples.py's default call: there the allowed
// countries (jp, tw, us) also act as the country preference order.
func poolExampleOptions(limit *int64, rank FailoverRank, spread bool, others map[string]int) PoolOptions {
	return poolOptions(limit, rank, spread, []string{"jp", "tw", "us"}, others)
}

func poolOthers(obs ...LandingObservation) map[string]int {
	out := make(map[string]int, len(obs))
	for _, o := range obs {
		group, _ := ExitGroup(o.Route.ExitIP, o.Key)
		out[group]++
	}
	return out
}

// poolEvaluate includes the current binding in the observation set, as the app
// layer does when it hands the snapshot to the domain.
func poolEvaluate(current LandingObservation, pool []LandingObservation, opts PoolOptions) PoolEvaluation {
	all := make([]LandingObservation, 0, len(pool)+1)
	all = append(all, current)
	all = append(all, pool...)
	return EvaluateBinding(current.Key, all, opts)
}

func poolKey(c *PoolCandidate) NodeKey {
	if c == nil {
		return ""
	}
	return c.Obs.Key
}

func poolKeys(cands []PoolCandidate) []NodeKey {
	out := make([]NodeKey, len(cands))
	for i, c := range cands {
		out[i] = c.Obs.Key
	}
	return out
}

func poolSameKeys(got, want []NodeKey) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

// ---------------------------------------------------------------------------
// examples.py parity
// ---------------------------------------------------------------------------

// TestPoolExamplesParity reproduces every assertion in
// ~/.codex/plans/proxy-pool-90fdec0/port-pool-failover/examples.py main().
func TestPoolExamplesParity(t *testing.T) {
	old := poolNode("old", "192.0.2.99", "tw", 600, 91)
	a := poolNode("TW02A", "192.0.2.1", "tw", 230, 90)
	b := poolNode("TW02B", "::ffff:192.0.2.1", "tw", 265, 91)
	c := poolNode("JP", "192.0.2.2", "jp", 175, 92)
	d := poolNode("US", "192.0.2.3", "us", 300, 98)
	pool := []LandingObservation{a, b, c, d}
	limit := poolLimit(300)

	t.Run("300/301/599 keep and 600/840 switch to c", func(t *testing.T) {
		for _, ms := range []int64{240, 300, 301, 450, 599, 600, 840} {
			cur := old
			cur.Path.LatencyMS = poolLimit(ms)
			cur.Health.LatencyMS = poolLimit(ms)
			ev := poolEvaluate(cur, pool, poolExampleOptions(limit, "", false, nil))
			if ms < 600 {
				if ev.Status != FailoverStatusKeep || ev.Switch || ev.Replacement != nil {
					t.Errorf("latency %d: status=%q switch=%v replacement=%q, want keep", ms, ev.Status, ev.Switch, poolKey(ev.Replacement))
				}
				continue
			}
			if ev.Status != FailoverStatusSwitch || !ev.Switch {
				t.Errorf("latency %d: status=%q switch=%v, want switch", ms, ev.Status, ev.Switch)
				continue
			}
			if ev.Replacement == nil || ev.Replacement.Obs.Key != c.Key {
				t.Errorf("latency %d: replacement=%q, want %q", ms, poolKey(ev.Replacement), c.Key)
			}
			if ev.Reason != FailoverReasonLatencyExceeded {
				t.Errorf("latency %d: reason=%q, want %q", ms, ev.Reason, FailoverReasonLatencyExceeded)
			}
		}
	})

	t.Run("no latency limit keeps", func(t *testing.T) {
		ev := poolEvaluate(old, pool, poolExampleOptions(nil, "", false, nil))
		if ev.Status != FailoverStatusKeep || ev.Switch {
			t.Fatalf("status=%q switch=%v, want keep", ev.Status, ev.Switch)
		}
		if ev.AdmissionMS != nil || ev.TriggerMS != nil {
			t.Fatalf("admission=%v trigger=%v, want both nil", ev.AdmissionMS, ev.TriggerMS)
		}
	})

	t.Run("quality picks d", func(t *testing.T) {
		ev := poolEvaluate(old, pool, poolExampleOptions(limit, FailoverRankQuality, false, nil))
		if ev.Replacement == nil || ev.Replacement.Obs.Key != d.Key {
			t.Fatalf("replacement=%q, want %q", poolKey(ev.Replacement), d.Key)
		}
	})

	t.Run("country picks a", func(t *testing.T) {
		ev := poolEvaluate(old, pool, poolExampleOptions(limit, FailoverRankCountry, false, nil))
		if ev.Replacement == nil || ev.Replacement.Obs.Key != a.Key {
			t.Fatalf("replacement=%q, want %q", poolKey(ev.Replacement), a.Key)
		}
	})

	t.Run("country over [d,c] picks c", func(t *testing.T) {
		ev := poolEvaluate(old, []LandingObservation{d, c}, poolExampleOptions(limit, FailoverRankCountry, false, nil))
		if ev.Replacement == nil || ev.Replacement.Obs.Key != c.Key {
			t.Fatalf("replacement=%q, want %q", poolKey(ev.Replacement), c.Key)
		}
	})

	t.Run("country plus spread over [a,b,c] with a occupied picks c", func(t *testing.T) {
		ev := poolEvaluate(old, []LandingObservation{a, b, c}, poolExampleOptions(limit, FailoverRankCountry, true, poolOthers(a)))
		if ev.Replacement == nil || ev.Replacement.Obs.Key != c.Key {
			t.Fatalf("replacement=%q, want %q", poolKey(ev.Replacement), c.Key)
		}
	})

	t.Run("only b with spread picks b", func(t *testing.T) {
		ev := poolEvaluate(old, []LandingObservation{b}, poolExampleOptions(limit, "", true, poolOthers(a)))
		if ev.Replacement == nil || ev.Replacement.Obs.Key != b.Key {
			t.Fatalf("replacement=%q, want %q", poolKey(ev.Replacement), b.Key)
		}
	})

	t.Run("only a@301 degrades", func(t *testing.T) {
		slow := a
		slow.Path.LatencyMS = poolLimit(301)
		slow.Health.LatencyMS = poolLimit(301)
		ev := poolEvaluate(old, []LandingObservation{slow}, poolExampleOptions(limit, "", false, nil))
		if ev.Status != FailoverStatusDegraded || ev.Switch || ev.Replacement != nil {
			t.Fatalf("status=%q switch=%v replacement=%q, want degraded", ev.Status, ev.Switch, poolKey(ev.Replacement))
		}
		if ev.Reason != FailoverReasonLatencyExceeded {
			t.Fatalf("reason=%q, want %q", ev.Reason, FailoverReasonLatencyExceeded)
		}
		if !ev.NeedsRetest {
			t.Fatal("NeedsRetest = false, want true")
		}
	})

	t.Run("unusable current with violating candidates is unavailable", func(t *testing.T) {
		failed := old
		failed.Path.Usable = false
		failed.Health.State = HealthDown
		fr := a
		fr.Route.Country = "fr"
		t3 := b
		t3.Tier = NodeTierBad
		noAnthropic := c
		// examples.py uses passed=('openai',), a hard violation of the required
		// anthropic service. A fresh explicit fail is the Go model of that same
		// confirmed violation; a missing or stale result would be missing
		// evidence instead.
		noAnthropic.Services = map[string]ServiceObservation{
			"anthropic": {Known: true, Fresh: true, Status: ReachabilityFail},
			"openai":    {Known: true, Fresh: true, Status: ReachabilityPass},
		}
		ev := poolEvaluate(failed, []LandingObservation{fr, t3, noAnthropic}, poolExampleOptions(limit, "", false, nil))
		if ev.Status != FailoverStatusUnavailable || ev.Switch || ev.Replacement != nil {
			t.Fatalf("status=%q switch=%v replacement=%q, want unavailable", ev.Status, ev.Switch, poolKey(ev.Replacement))
		}
		if len(ev.Ranked) != 0 {
			t.Fatalf("ranked=%v, want empty", poolKeys(ev.Ranked))
		}
		if ev.Reason != FailoverReasonPathUnavailable {
			t.Fatalf("reason=%q, want %q", ev.Reason, FailoverReasonPathUnavailable)
		}
	})

	t.Run("required gemini is unavailable", func(t *testing.T) {
		failed := old
		failed.Path.Usable = false
		opts := poolExampleOptions(limit, "", false, nil)
		opts.Filter.RequiredServices = []string{"anthropic", "gemini"}
		ev := poolEvaluate(failed, pool, opts)
		if ev.Status != FailoverStatusUnavailable || ev.Switch || ev.Replacement != nil {
			t.Fatalf("status=%q switch=%v replacement=%q, want unavailable", ev.Status, ev.Switch, poolKey(ev.Replacement))
		}
	})

	t.Run("unknown-IP c yields to d", func(t *testing.T) {
		failed := old
		failed.Path.Usable = false
		noIP := c
		noIP.Route.ExitIP = ""
		ev := poolEvaluate(failed, []LandingObservation{noIP, d}, poolExampleOptions(limit, "", true, nil))
		if ev.Status != FailoverStatusSwitch || ev.Replacement == nil || ev.Replacement.Obs.Key != d.Key {
			t.Fatalf("status=%q replacement=%q, want switch to %q", ev.Status, poolKey(ev.Replacement), d.Key)
		}
	})

	t.Run("12 assignments split 4/4/4 with spread and stay on one IP without", func(t *testing.T) {
		failed := old
		failed.Path.Usable = false
		for _, spread := range []bool{false, true} {
			assigned := make([]LandingObservation, 0, 12)
			for i := 0; i < 12; i++ {
				ev := poolEvaluate(failed, pool, poolExampleOptions(limit, "", spread, poolOthers(assigned...)))
				if ev.Status != FailoverStatusSwitch || ev.Replacement == nil {
					t.Fatalf("spread=%v assignment %d: status=%q replacement=%q", spread, i, ev.Status, poolKey(ev.Replacement))
				}
				assigned = append(assigned, ev.Replacement.Obs)
			}
			counts := make(map[string]int, 3)
			for _, o := range assigned {
				group, _ := ExitGroup(o.Route.ExitIP, o.Key)
				counts[group]++
			}
			want := map[string]int{"192.0.2.2": 12}
			if spread {
				want = map[string]int{"192.0.2.1": 4, "192.0.2.2": 4, "192.0.2.3": 4}
			}
			if !maps.Equal(counts, want) {
				t.Fatalf("spread=%v exit group counts=%v, want %v", spread, counts, want)
			}
		}
	})

	t.Run("current c already good keeps", func(t *testing.T) {
		fastOld := old
		fastOld.Path.LatencyMS = poolLimit(100)
		fastOld.Health.LatencyMS = poolLimit(100)
		ev := poolEvaluate(c, []LandingObservation{fastOld, c}, poolExampleOptions(limit, "", false, nil))
		if ev.Status != FailoverStatusKeep || ev.Switch {
			t.Fatalf("status=%q switch=%v, want keep", ev.Status, ev.Switch)
		}
		if ev.Current == nil || ev.Current.Obs.Key != c.Key {
			t.Fatalf("current=%q, want %q", poolKey(ev.Current), c.Key)
		}
	})
}

// ---------------------------------------------------------------------------
// README retention / admission matrix
// ---------------------------------------------------------------------------

// TestEvaluateBindingRetentionMatrix covers the README "准入和保留分开判断"
// rows: a binding that satisfies every hard condition stays even when a faster
// replacement exists; missing evidence pauses new connections instead of
// switching; only a confirmed violation or an unusable path triggers a switch.
func TestEvaluateBindingRetentionMatrix(t *testing.T) {
	a := poolNode("TW02A", "192.0.2.1", "tw", 230, 90)
	c := poolNode("JP", "192.0.2.2", "jp", 175, 92)
	pool := []LandingObservation{a, c}

	cases := []struct {
		name       string
		mutate     func(*LandingObservation, *Filter)
		wantStatus AccountFailoverStatus
		wantReason FailoverReason
		wantRetest bool
		wantRanked bool
	}{
		{
			name:       "valid binding keeps",
			wantStatus: FailoverStatusKeep,
			wantRanked: true,
		},
		{
			name:       "direct health down but managed path usable keeps",
			mutate:     func(o *LandingObservation, _ *Filter) { o.Health = Health{State: HealthDown} },
			wantStatus: FailoverStatusKeep,
			wantRanked: true,
		},
		{
			name:       "direct health latency is ignored",
			mutate:     func(o *LandingObservation, _ *Filter) { o.Health.LatencyMS = poolLimit(5000) },
			wantStatus: FailoverStatusKeep,
			wantRanked: true,
		},
		{
			name:       "unknown latency keeps and retests",
			mutate:     func(o *LandingObservation, _ *Filter) { o.Path.LatencyMS = nil },
			wantStatus: FailoverStatusKeep,
			wantReason: FailoverReasonLatencyUnknown,
			wantRetest: true,
			wantRanked: true,
		},
		{
			name:       "stale latency keeps and retests",
			mutate:     func(o *LandingObservation, _ *Filter) { o.Path.LatencyFresh = false },
			wantStatus: FailoverStatusKeep,
			wantReason: FailoverReasonLatencyUnknown,
			wantRetest: true,
			wantRanked: true,
		},
		{
			name:       "negative latency counts as unknown",
			mutate:     func(o *LandingObservation, _ *Filter) { o.Path.LatencyMS = poolLimit(-1) },
			wantStatus: FailoverStatusKeep,
			wantReason: FailoverReasonLatencyUnknown,
			wantRetest: true,
			wantRanked: true,
		},
		{
			name: "no latency limit keeps a slow binding",
			mutate: func(o *LandingObservation, f *Filter) {
				o.Path.LatencyMS = poolLimit(5000)
				f.MaxLatencyMS = nil
			},
			wantStatus: FailoverStatusKeep,
			wantRanked: true,
		},
		{
			name: "no latency limit keeps unknown latency without retest",
			mutate: func(o *LandingObservation, f *Filter) {
				o.Path.LatencyMS = nil
				f.MaxLatencyMS = nil
			},
			wantStatus: FailoverStatusKeep,
			wantRanked: true,
		},
		{
			name:       "path unknown waits for engine data",
			mutate:     func(o *LandingObservation, _ *Filter) { o.Path.Known = false },
			wantStatus: FailoverStatusWaiting,
			wantReason: FailoverReasonEvidenceMissing,
			wantRetest: true,
			wantRanked: true,
		},
		{
			name:       "outbound unknown waits for engine data",
			mutate:     func(o *LandingObservation, _ *Filter) { o.OutboundKnown = false },
			wantStatus: FailoverStatusWaiting,
			wantReason: FailoverReasonEvidenceMissing,
			wantRetest: true,
			wantRanked: true,
		},
		{
			name: "stale service pass waits",
			mutate: func(o *LandingObservation, _ *Filter) {
				o.Services["anthropic"] = ServiceObservation{Known: true, Fresh: false, Status: ReachabilityPass}
			},
			wantStatus: FailoverStatusWaiting,
			wantReason: FailoverReasonServiceEvidence,
			wantRetest: true,
			wantRanked: true,
		},
		{
			name: "stale service fail is missing evidence not a violation",
			mutate: func(o *LandingObservation, _ *Filter) {
				o.Services["anthropic"] = ServiceObservation{Known: true, Fresh: false, Status: ReachabilityFail}
			},
			wantStatus: FailoverStatusWaiting,
			wantReason: FailoverReasonServiceEvidence,
			wantRetest: true,
			wantRanked: true,
		},
		{
			name: "service known false waits",
			mutate: func(o *LandingObservation, _ *Filter) {
				o.Services["anthropic"] = ServiceObservation{Known: false, Fresh: true, Status: ReachabilityPass}
			},
			wantStatus: FailoverStatusWaiting,
			wantReason: FailoverReasonServiceEvidence,
			wantRetest: true,
			wantRanked: true,
		},
		{
			name: "fresh unknown does not trigger a switch",
			mutate: func(o *LandingObservation, _ *Filter) {
				o.Services["anthropic"] = ServiceObservation{Known: true, Fresh: true, Status: ReachabilityUnknown}
			},
			wantStatus: FailoverStatusWaiting,
			wantReason: FailoverReasonServiceEvidence,
			wantRetest: true,
			wantRanked: true,
		},
		{
			name: "fresh warn does not trigger a switch",
			mutate: func(o *LandingObservation, _ *Filter) {
				o.Services["anthropic"] = ServiceObservation{Known: true, Fresh: true, Status: ReachabilityWarn}
			},
			wantStatus: FailoverStatusWaiting,
			wantReason: FailoverReasonServiceEvidence,
			wantRetest: true,
			wantRanked: true,
		},
		{
			name: "fresh challenge does not trigger a switch",
			mutate: func(o *LandingObservation, _ *Filter) {
				o.Services["anthropic"] = ServiceObservation{Known: true, Fresh: true, Status: ReachabilityChallenge}
			},
			wantStatus: FailoverStatusWaiting,
			wantReason: FailoverReasonServiceEvidence,
			wantRetest: true,
			wantRanked: true,
		},
		{
			name:       "missing required service result waits",
			mutate:     func(o *LandingObservation, _ *Filter) { delete(o.Services, "anthropic") },
			wantStatus: FailoverStatusWaiting,
			wantReason: FailoverReasonServiceEvidence,
			wantRetest: true,
			wantRanked: true,
		},
		{
			name:       "quality unknown waits",
			mutate:     func(o *LandingObservation, _ *Filter) { o.QualityKnown = false },
			wantStatus: FailoverStatusWaiting,
			wantReason: FailoverReasonQualityEvidence,
			wantRetest: true,
			wantRanked: true,
		},
		{
			name:       "quality invalid tier waits",
			mutate:     func(o *LandingObservation, _ *Filter) { o.Tier = 0 },
			wantStatus: FailoverStatusWaiting,
			wantReason: FailoverReasonQualityEvidence,
			wantRetest: true,
			wantRanked: true,
		},
		{
			name:       "country unknown waits",
			mutate:     func(o *LandingObservation, _ *Filter) { o.Route.Country = "" },
			wantStatus: FailoverStatusWaiting,
			wantReason: FailoverReasonCountryUnknown,
			wantRetest: true,
			wantRanked: true,
		},
		{
			name: "measured exit country fills in",
			mutate: func(o *LandingObservation, _ *Filter) {
				o.Route.Country = ""
				o.Route.ExitCountry = "jp"
			},
			wantStatus: FailoverStatusKeep,
			wantRanked: true,
		},
		{
			name:       "source missing binding keeps and retests",
			mutate:     func(o *LandingObservation, _ *Filter) { o.SourceMissing = true },
			wantStatus: FailoverStatusKeep,
			wantRetest: true,
			wantRanked: true,
		},
		{
			name:       "required gemini missing waits",
			mutate:     func(_ *LandingObservation, f *Filter) { f.RequiredServices = []string{"anthropic", "gemini"} },
			wantStatus: FailoverStatusWaiting,
			wantReason: FailoverReasonServiceEvidence,
			wantRetest: true,
		},
		{
			name: "ip family unknown waits",
			mutate: func(o *LandingObservation, f *Filter) {
				o.Route.ExitIP = ""
				f.IPFamilies = []string{IPFamilyV4}
			},
			wantStatus: FailoverStatusWaiting,
			wantReason: FailoverReasonIPFamilyUnknown,
			wantRetest: true,
			wantRanked: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cur := poolNode("old", "192.0.2.99", "tw", 240, 91)
			f := poolFilter(poolLimit(300))
			if tc.mutate != nil {
				tc.mutate(&cur, &f)
			}
			opts := PoolOptions{Filter: f, Failover: EntryFailover{RankBy: FailoverRankLatency}}
			ev := poolEvaluate(cur, pool, opts)
			if ev.Status != tc.wantStatus {
				t.Fatalf("status=%q, want %q (detail=%s)", ev.Status, tc.wantStatus, ev.Detail)
			}
			if ev.Switch || ev.Replacement != nil {
				t.Fatalf("switch=%v replacement=%q, want no switch", ev.Switch, poolKey(ev.Replacement))
			}
			if ev.Reason != tc.wantReason {
				t.Fatalf("reason=%q, want %q", ev.Reason, tc.wantReason)
			}
			if ev.NeedsRetest != tc.wantRetest {
				t.Fatalf("needs_retest=%v, want %v", ev.NeedsRetest, tc.wantRetest)
			}
			if got := len(ev.Ranked) > 0; got != tc.wantRanked {
				t.Fatalf("ranked=%v, want non-empty=%v", poolKeys(ev.Ranked), tc.wantRanked)
			}
		})
	}
}

// TestEvaluateBindingSwitchAndUnavailableMatrix pins the confirmed-violation
// cases: with a valid replacement the binding switches; with none it becomes
// unavailable (degraded for a latency overrun) while keeping the old binding.
func TestEvaluateBindingSwitchAndUnavailableMatrix(t *testing.T) {
	a := poolNode("TW02A", "192.0.2.1", "tw", 230, 90)
	c := poolNode("JP", "192.0.2.2", "jp", 175, 92)
	pool := []LandingObservation{a, c}

	serviceStatus := func(status ReachabilityStatus) func(*LandingObservation, *Filter) {
		return func(o *LandingObservation, _ *Filter) {
			o.Services["anthropic"] = ServiceObservation{Known: true, Fresh: true, Status: status}
		}
	}
	cases := []struct {
		name       string
		mutate     func(*LandingObservation, *Filter)
		wantReason FailoverReason
		wantNoCand AccountFailoverStatus
	}{
		{
			name:       "disabled node",
			mutate:     func(o *LandingObservation, _ *Filter) { o.Route.Disabled = true },
			wantReason: FailoverReasonNodeUnavailable,
			wantNoCand: FailoverStatusUnavailable,
		},
		{
			name:       "unobserved node",
			mutate:     func(o *LandingObservation, _ *Filter) { o.Observed = false },
			wantReason: FailoverReasonNodeUnavailable,
			wantNoCand: FailoverStatusUnavailable,
		},
		{
			name:       "path unusable",
			mutate:     func(o *LandingObservation, _ *Filter) { o.Path.Usable = false },
			wantReason: FailoverReasonPathUnavailable,
			wantNoCand: FailoverStatusUnavailable,
		},
		{
			name:       "outbound down",
			mutate:     func(o *LandingObservation, _ *Filter) { o.Outbound = false },
			wantReason: FailoverReasonPathUnavailable,
			wantNoCand: FailoverStatusUnavailable,
		},
		{
			name:       "country outside allowed",
			mutate:     func(o *LandingObservation, _ *Filter) { o.Route.Country = "fr" },
			wantReason: FailoverReasonCountry,
			wantNoCand: FailoverStatusUnavailable,
		},
		{
			name:       "country excluded",
			mutate:     func(_ *LandingObservation, f *Filter) { f.ExcludeCountries = []string{"tw"} },
			wantReason: FailoverReasonCountry,
			wantNoCand: FailoverStatusUnavailable,
		},
		{
			name:       "quality tier outside gate",
			mutate:     func(o *LandingObservation, _ *Filter) { o.Tier = NodeTierNormal },
			wantReason: FailoverReasonQuality,
			wantNoCand: FailoverStatusUnavailable,
		},
		{
			name:       "service fresh fail",
			mutate:     serviceStatus(ReachabilityFail),
			wantReason: FailoverReasonService,
			wantNoCand: FailoverStatusUnavailable,
		},
		{
			name:       "latency at 2x limit",
			mutate:     func(o *LandingObservation, _ *Filter) { o.Path.LatencyMS = poolLimit(600) },
			wantReason: FailoverReasonLatencyExceeded,
			wantNoCand: FailoverStatusDegraded,
		},
		{
			name:       "latency above 2x limit",
			mutate:     func(o *LandingObservation, _ *Filter) { o.Path.LatencyMS = poolLimit(840) },
			wantReason: FailoverReasonLatencyExceeded,
			wantNoCand: FailoverStatusDegraded,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cur := poolNode("old", "192.0.2.99", "tw", 240, 91)
			f := poolFilter(poolLimit(300))
			if tc.mutate != nil {
				tc.mutate(&cur, &f)
			}
			opts := PoolOptions{Filter: f, Failover: EntryFailover{RankBy: FailoverRankLatency}}
			ev := poolEvaluate(cur, pool, opts)
			if ev.Status != FailoverStatusSwitch || !ev.Switch {
				t.Fatalf("with candidates: status=%q switch=%v, want switch (detail=%s)", ev.Status, ev.Switch, ev.Detail)
			}
			if ev.Replacement == nil || ev.Replacement.Obs.Key != c.Key {
				t.Fatalf("with candidates: replacement=%q, want %q", poolKey(ev.Replacement), c.Key)
			}
			if ev.Reason != tc.wantReason {
				t.Fatalf("with candidates: reason=%q, want %q", ev.Reason, tc.wantReason)
			}
			empty := poolEvaluate(cur, nil, opts)
			if empty.Status != tc.wantNoCand {
				t.Fatalf("without candidates: status=%q, want %q (detail=%s)", empty.Status, tc.wantNoCand, empty.Detail)
			}
			if empty.Switch || empty.Replacement != nil {
				t.Fatalf("without candidates: switch=%v replacement=%q", empty.Switch, poolKey(empty.Replacement))
			}
			if !empty.NeedsRetest {
				t.Fatal("without candidates: NeedsRetest = false, want true")
			}
		})
	}
}

func TestEvaluateBindingDeletedCurrentNode(t *testing.T) {
	a := poolNode("TW02A", "192.0.2.1", "tw", 230, 90)
	c := poolNode("JP", "192.0.2.2", "jp", 175, 92)
	opts := poolOptions(poolLimit(300), FailoverRankLatency, false, nil, nil)

	ev := EvaluateBinding("gone", []LandingObservation{a, c}, opts)
	if ev.Status != FailoverStatusSwitch || !ev.Switch {
		t.Fatalf("status=%q switch=%v, want switch", ev.Status, ev.Switch)
	}
	if ev.Replacement == nil || ev.Replacement.Obs.Key != c.Key {
		t.Fatalf("replacement=%q, want %q", poolKey(ev.Replacement), c.Key)
	}
	if ev.Reason != FailoverReasonNodeUnavailable {
		t.Fatalf("reason=%q, want %q", ev.Reason, FailoverReasonNodeUnavailable)
	}
	if ev.Current != nil {
		t.Fatalf("current=%q, want nil for a deleted node", poolKey(ev.Current))
	}

	empty := EvaluateBinding("gone", nil, opts)
	if empty.Status != FailoverStatusUnavailable || empty.Reason != FailoverReasonNodeUnavailable {
		t.Fatalf("no candidates: status=%q reason=%q, want unavailable/node_unavailable", empty.Status, empty.Reason)
	}
}

// ---------------------------------------------------------------------------
// Admission
// ---------------------------------------------------------------------------

func TestPoolAdmission(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*LandingObservation, *Filter)
		want   bool
	}{
		{name: "valid", want: true},
		{
			name:   "direct health down but managed path usable",
			mutate: func(o *LandingObservation, _ *Filter) { o.Health = Health{State: HealthDown} },
			want:   true,
		},
		{
			name:   "direct health latency ignored",
			mutate: func(o *LandingObservation, _ *Filter) { o.Health.LatencyMS = poolLimit(5000) },
			want:   true,
		},
		{
			name:   "path unusable",
			mutate: func(o *LandingObservation, _ *Filter) { o.Path.Usable = false },
			want:   false,
		},
		{
			name:   "outbound down",
			mutate: func(o *LandingObservation, _ *Filter) { o.Outbound = false },
			want:   false,
		},
		{
			name:   "outbound unknown",
			mutate: func(o *LandingObservation, _ *Filter) { o.OutboundKnown = false },
			want:   false,
		},
		{
			name:   "path unknown",
			mutate: func(o *LandingObservation, _ *Filter) { o.Path.Known = false },
			want:   false,
		},
		{
			name:   "source missing",
			mutate: func(o *LandingObservation, _ *Filter) { o.SourceMissing = true },
			want:   false,
		},
		{
			name:   "disabled",
			mutate: func(o *LandingObservation, _ *Filter) { o.Route.Disabled = true },
			want:   false,
		},
		{
			name:   "unobserved",
			mutate: func(o *LandingObservation, _ *Filter) { o.Observed = false },
			want:   false,
		},
		{
			name:   "latency unknown with limit",
			mutate: func(o *LandingObservation, _ *Filter) { o.Path.LatencyMS = nil },
			want:   false,
		},
		{
			name:   "latency stale with limit",
			mutate: func(o *LandingObservation, _ *Filter) { o.Path.LatencyFresh = false },
			want:   false,
		},
		{
			name:   "latency at limit",
			mutate: func(o *LandingObservation, _ *Filter) { o.Path.LatencyMS = poolLimit(300) },
			want:   true,
		},
		{
			name:   "latency over limit",
			mutate: func(o *LandingObservation, _ *Filter) { o.Path.LatencyMS = poolLimit(301) },
			want:   false,
		},
		{
			name: "no limit admits unknown latency",
			mutate: func(o *LandingObservation, f *Filter) {
				o.Path.LatencyMS = nil
				f.MaxLatencyMS = nil
			},
			want: true,
		},
		{
			name: "no limit admits slow latency",
			mutate: func(o *LandingObservation, f *Filter) {
				o.Path.LatencyMS = poolLimit(5000)
				f.MaxLatencyMS = nil
			},
			want: true,
		},
		{
			name:   "quality unknown with tier gate",
			mutate: func(o *LandingObservation, _ *Filter) { o.QualityKnown = false },
			want:   false,
		},
		{
			name:   "quality tier outside gate",
			mutate: func(o *LandingObservation, _ *Filter) { o.Tier = NodeTierNormal },
			want:   false,
		},
		{
			name: "quality ignored without tier gate",
			mutate: func(o *LandingObservation, f *Filter) {
				o.QualityKnown = false
				f.QualityTiers = nil
			},
			want: true,
		},
		{
			name:   "country unknown with allow list",
			mutate: func(o *LandingObservation, _ *Filter) { o.Route.Country = "" },
			want:   false,
		},
		{
			name: "country from measured exit",
			mutate: func(o *LandingObservation, _ *Filter) {
				o.Route.Country = ""
				o.Route.ExitCountry = "jp"
			},
			want: true,
		},
		{
			name: "country excluded",
			mutate: func(o *LandingObservation, f *Filter) {
				o.Route.Country = "fr"
				f.ExcludeCountries = []string{"fr"}
			},
			want: false,
		},
		{
			name:   "service missing",
			mutate: func(o *LandingObservation, _ *Filter) { delete(o.Services, "anthropic") },
			want:   false,
		},
		{
			name: "service stale",
			mutate: func(o *LandingObservation, _ *Filter) {
				o.Services["anthropic"] = ServiceObservation{Known: true, Fresh: false, Status: ReachabilityPass}
			},
			want: false,
		},
		{
			name: "service fresh fail",
			mutate: func(o *LandingObservation, _ *Filter) {
				o.Services["anthropic"] = ServiceObservation{Known: true, Fresh: true, Status: ReachabilityFail}
			},
			want: false,
		},
		{
			name: "service not required is ignored",
			mutate: func(o *LandingObservation, _ *Filter) {
				o.Services["openai"] = ServiceObservation{Known: true, Fresh: true, Status: ReachabilityFail}
			},
			want: true,
		},
		{
			name: "ip family mismatch",
			mutate: func(o *LandingObservation, f *Filter) {
				o.Route.ExitIP = "2001:db8::1"
				f.IPFamilies = []string{IPFamilyV4}
			},
			want: false,
		},
		{
			name: "ip family unknown",
			mutate: func(o *LandingObservation, f *Filter) {
				o.Route.ExitIP = ""
				f.IPFamilies = []string{IPFamilyV4}
			},
			want: false,
		},
		{
			name: "ip family mapped v4",
			mutate: func(o *LandingObservation, f *Filter) {
				o.Route.ExitIP = "::ffff:203.0.113.7"
				f.IPFamilies = []string{IPFamilyV4}
			},
			want: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			obs := poolNode("nk", "203.0.113.7", "jp", 200, 90)
			f := poolFilter(poolLimit(300))
			if tc.mutate != nil {
				tc.mutate(&obs, &f)
			}
			if got := Admits(obs, f); got != tc.want {
				t.Fatalf("Admits = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestRankRetestCandidatesToleratesMissingLatency pins the retest selector:
// missing or stale latency is exactly what the retest collects, so it is
// eligible there while every other gate (known over-limit latency, service,
// country, path) still excludes the node. New-binding ranking stays strict.
func TestRankRetestCandidatesToleratesMissingLatency(t *testing.T) {
	missing := poolNode("missing", "203.0.113.1", "jp", 0, 90)
	missing.Path.LatencyMS, missing.Path.LatencyFresh = nil, false
	stale := poolNode("stale", "203.0.113.2", "jp", 100, 90)
	stale.Path.LatencyFresh = false
	over := poolNode("over", "203.0.113.3", "jp", 500, 90)
	badService := poolNode("bad_service", "203.0.113.4", "jp", 100, 90)
	badService.Services["anthropic"] = ServiceObservation{Known: true, Fresh: true, Status: ReachabilityFail}
	outside := poolNode("outside", "203.0.113.5", "fr", 100, 90)
	healthy := poolNode("healthy", "203.0.113.6", "jp", 150, 90)
	pool := []LandingObservation{missing, stale, over, badService, outside, healthy}
	opts := poolOptions(poolLimit(300), FailoverRankLatency, false, nil, nil)

	strict := poolKeys(RankCandidates(pool, nil, opts))
	wantStrict := []NodeKey{"healthy"}
	if !poolSameKeys(strict, wantStrict) {
		t.Fatalf("RankCandidates = %v, want only %v (strict new-binding admission)", strict, wantStrict)
	}
	retest := poolKeys(RankRetestCandidates(pool, nil, opts))
	wantRetest := []NodeKey{"healthy", "missing", "stale"}
	if !poolSameKeys(retest, wantRetest) {
		t.Fatalf("RankRetestCandidates = %v, want %v", retest, wantRetest)
	}
	if len(retest) == 3 && retest[0] != "healthy" {
		t.Fatalf("retest order = %v, want known healthy first and missing/stale after", retest)
	}
}

// ---------------------------------------------------------------------------
// Ranking
// ---------------------------------------------------------------------------

func TestPoolRankingOrder(t *testing.T) {
	t.Run("latency ascending with quality then key tie-breaks", func(t *testing.T) {
		p := []LandingObservation{
			poolNode("k_b", "10.0.0.2", "jp", 200, 80),
			poolNode("k_a", "10.0.0.3", "jp", 200, 95),
			poolNode("k_c", "10.0.0.4", "jp", 200, 95),
			poolNode("k_fast", "10.0.0.5", "jp", 100, 10),
		}
		got := poolKeys(RankCandidates(p, nil, poolOptions(poolLimit(300), FailoverRankLatency, false, nil, nil)))
		want := []NodeKey{"k_fast", "k_a", "k_c", "k_b"}
		if !poolSameKeys(got, want) {
			t.Fatalf("order=%v, want %v", got, want)
		}
	})

	t.Run("missing latency ranks last, never zero", func(t *testing.T) {
		unknown := poolNode("k_unknown", "10.0.0.9", "jp", 0, 99)
		unknown.Path.LatencyMS = nil
		p := []LandingObservation{
			unknown,
			poolNode("k_slow", "10.0.0.2", "jp", 500, 10),
			poolNode("k_fast", "10.0.0.3", "jp", 100, 10),
		}
		got := poolKeys(RankCandidates(p, nil, poolOptions(nil, FailoverRankLatency, false, nil, nil)))
		want := []NodeKey{"k_fast", "k_slow", "k_unknown"}
		if !poolSameKeys(got, want) {
			t.Fatalf("order=%v, want %v", got, want)
		}
	})

	t.Run("quality descending with latency then key tie-breaks", func(t *testing.T) {
		p := []LandingObservation{
			poolNode("k_low", "10.0.0.2", "jp", 50, 70),
			poolNode("k_high_slow", "10.0.0.3", "jp", 250, 95),
			poolNode("k_high_fast_b", "10.0.0.4", "jp", 100, 95),
			poolNode("k_high_fast_a", "10.0.0.5", "jp", 100, 95),
		}
		got := poolKeys(RankCandidates(p, nil, poolOptions(poolLimit(300), FailoverRankQuality, false, nil, nil)))
		want := []NodeKey{"k_high_fast_a", "k_high_fast_b", "k_high_slow", "k_low"}
		if !poolSameKeys(got, want) {
			t.Fatalf("order=%v, want %v", got, want)
		}
	})

	t.Run("missing quality ranks last when tiers are not gated", func(t *testing.T) {
		unknown := poolNode("k_unknown_q", "10.0.0.9", "jp", 10, 0)
		unknown.QualityKnown = false
		unknown.QualityScore = nil
		p := []LandingObservation{unknown, poolNode("k_low_q", "10.0.0.2", "jp", 200, 10)}
		opts := poolOptions(nil, FailoverRankQuality, false, nil, nil)
		opts.Filter.QualityTiers = nil
		got := poolKeys(RankCandidates(p, nil, opts))
		want := []NodeKey{"k_low_q", "k_unknown_q"}
		if !poolSameKeys(got, want) {
			t.Fatalf("order=%v, want %v", got, want)
		}
	})

	t.Run("country order preserves declaration and ignores allowed-set order", func(t *testing.T) {
		current := poolNode("old", "192.0.2.99", "tw", 240, 91)
		p := []LandingObservation{
			poolNode("k_gb", "10.0.0.2", "gb", 50, 99),
			poolNode("k_jp", "10.0.0.3", "jp", 100, 98),
			poolNode("k_us", "10.0.0.4", "us", 150, 97),
		}
		opts := poolOptions(poolLimit(300), FailoverRankCountry, false, []string{"us", "jp"}, nil)
		opts.Filter.Countries = []string{"gb", "jp", "tw", "us"}
		got := poolKeys(RankCandidates(p, &current, opts))
		want := []NodeKey{"k_us", "k_jp", "k_gb"}
		if !poolSameKeys(got, want) {
			t.Fatalf("order=%v, want %v", got, want)
		}
	})

	t.Run("same-country preference beats declaration order", func(t *testing.T) {
		current := poolNode("old", "192.0.2.99", "tw", 240, 91)
		p := []LandingObservation{
			poolNode("k_tw", "10.0.0.2", "tw", 250, 80),
			poolNode("k_us", "10.0.0.3", "us", 100, 99),
		}
		opts := poolOptions(poolLimit(300), FailoverRankCountry, false, []string{"us"}, nil)
		got := poolKeys(RankCandidates(p, &current, opts))
		want := []NodeKey{"k_tw", "k_us"}
		if !poolSameKeys(got, want) {
			t.Fatalf("order=%v, want %v", got, want)
		}
	})

	t.Run("missing current country skips same-country preference", func(t *testing.T) {
		current := LandingObservation{Key: "old"}
		p := []LandingObservation{
			poolNode("k_tw", "10.0.0.2", "tw", 50, 99),
			poolNode("k_us", "10.0.0.3", "us", 150, 90),
		}
		opts := poolOptions(poolLimit(300), FailoverRankCountry, false, []string{"us"}, nil)
		opts.Filter.Countries = nil
		got := poolKeys(RankCandidates(p, &current, opts))
		want := []NodeKey{"k_us", "k_tw"}
		if !poolSameKeys(got, want) {
			t.Fatalf("order=%v, want %v", got, want)
		}
	})

	t.Run("country ties use latency then quality then key", func(t *testing.T) {
		current := poolNode("old", "192.0.2.99", "tw", 240, 91)
		p := []LandingObservation{
			poolNode("k_de_slow", "10.0.0.2", "de", 250, 99),
			poolNode("k_fr_fast_low", "10.0.0.3", "fr", 100, 80),
			poolNode("k_es_fast_high", "10.0.0.4", "es", 100, 90),
		}
		opts := poolOptions(poolLimit(300), FailoverRankCountry, false, []string{"jp"}, nil)
		opts.Filter.Countries = nil
		got := poolKeys(RankCandidates(p, &current, opts))
		want := []NodeKey{"k_es_fast_high", "k_fr_fast_low", "k_de_slow"}
		if !poolSameKeys(got, want) {
			t.Fatalf("order=%v, want %v", got, want)
		}
	})

	t.Run("unknown country ranks last in country rank", func(t *testing.T) {
		current := poolNode("old", "192.0.2.99", "tw", 240, 91)
		p := []LandingObservation{
			poolNode("k_unknown_country", "10.0.0.2", "", 50, 99),
			poolNode("k_us", "10.0.0.3", "us", 250, 80),
		}
		opts := poolOptions(poolLimit(300), FailoverRankCountry, false, []string{"us"}, nil)
		opts.Filter.Countries = nil
		got := poolKeys(RankCandidates(p, &current, opts))
		want := []NodeKey{"k_us", "k_unknown_country"}
		if !poolSameKeys(got, want) {
			t.Fatalf("order=%v, want %v", got, want)
		}
	})

	t.Run("minimize_reuse ranks lower occupancy before latency", func(t *testing.T) {
		p := []LandingObservation{
			poolNode("k_fast_busy", "10.0.0.2", "jp", 100, 90),
			poolNode("k_slow_idle", "10.0.0.3", "jp", 250, 90),
		}
		got := poolKeys(RankCandidates(p, nil, poolOptions(poolLimit(300), FailoverRankLatency, true, nil, map[string]int{"10.0.0.2": 2})))
		want := []NodeKey{"k_slow_idle", "k_fast_busy"}
		if !poolSameKeys(got, want) {
			t.Fatalf("order=%v, want %v", got, want)
		}
	})

	t.Run("minimize_reuse ranks unknown IP after known IP", func(t *testing.T) {
		known := poolNode("k_known", "10.0.0.2", "jp", 300, 90)
		unknown := poolNode("k_unknown_ip", "", "jp", 100, 99)
		got := poolKeys(RankCandidates([]LandingObservation{unknown, known}, nil,
			poolOptions(poolLimit(300), FailoverRankLatency, true, nil, map[string]int{"10.0.0.2": 5})))
		want := []NodeKey{"k_known", "k_unknown_ip"}
		if !poolSameKeys(got, want) {
			t.Fatalf("order=%v, want %v", got, want)
		}
	})

	t.Run("minimize_reuse occupancy tie falls back to primary rank", func(t *testing.T) {
		p := []LandingObservation{
			poolNode("k_slow", "10.0.0.2", "jp", 250, 90),
			poolNode("k_fast", "10.0.0.3", "jp", 100, 90),
		}
		others := map[string]int{"10.0.0.2": 1, "10.0.0.3": 1}
		got := poolKeys(RankCandidates(p, nil, poolOptions(poolLimit(300), FailoverRankLatency, true, nil, others)))
		want := []NodeKey{"k_fast", "k_slow"}
		if !poolSameKeys(got, want) {
			t.Fatalf("order=%v, want %v", got, want)
		}
	})

	t.Run("minimize_reuse off ignores occupancy", func(t *testing.T) {
		p := []LandingObservation{
			poolNode("k_fast_busy", "10.0.0.2", "jp", 100, 90),
			poolNode("k_slow_idle", "10.0.0.3", "jp", 250, 90),
		}
		got := poolKeys(RankCandidates(p, nil, poolOptions(poolLimit(300), FailoverRankLatency, false, nil, map[string]int{"10.0.0.2": 5})))
		want := []NodeKey{"k_fast_busy", "k_slow_idle"}
		if !poolSameKeys(got, want) {
			t.Fatalf("order=%v, want %v", got, want)
		}
	})

	t.Run("minimize_reuse occupancy precedes country preference", func(t *testing.T) {
		current := poolNode("old", "192.0.2.99", "tw", 240, 91)
		p := []LandingObservation{
			poolNode("k_same_busy", "10.0.0.2", "tw", 100, 90),
			poolNode("k_other_idle", "10.0.0.3", "us", 250, 90),
		}
		opts := poolOptions(poolLimit(300), FailoverRankCountry, true, []string{"us"}, map[string]int{"10.0.0.2": 1})
		got := poolKeys(RankCandidates(p, &current, opts))
		want := []NodeKey{"k_other_idle", "k_same_busy"}
		if !poolSameKeys(got, want) {
			t.Fatalf("order=%v, want %v", got, want)
		}
	})

	t.Run("shared exit IP aggregates occupancy across node keys", func(t *testing.T) {
		a := poolNode("k_a", "203.0.113.7", "jp", 200, 90)
		b := poolNode("k_b", "::ffff:203.0.113.7", "jp", 200, 90)
		got := RankCandidates([]LandingObservation{a, b}, nil,
			poolOptions(poolLimit(300), FailoverRankLatency, true, nil, map[string]int{"203.0.113.7": 3}))
		if len(got) != 2 {
			t.Fatalf("ranked=%v, want 2 candidates", poolKeys(got))
		}
		for _, c := range got {
			if c.Occupancy != 3 {
				t.Errorf("%s occupancy=%d, want 3", c.Obs.Key, c.Occupancy)
			}
			if !c.ExitKnown || c.ExitGroup != "203.0.113.7" {
				t.Errorf("%s exit known=%v group=%q, want known 203.0.113.7", c.Obs.Key, c.ExitKnown, c.ExitGroup)
			}
		}
	})

	t.Run("ineligible nodes are never ranked", func(t *testing.T) {
		f := poolFilter(poolLimit(300))
		f.ExcludeCountries = []string{"de"}
		f.IPFamilies = []string{IPFamilyV4}
		mutate := func(key NodeKey, fn func(*LandingObservation)) LandingObservation {
			o := poolNode(key, "10.0.0.9", "jp", 200, 90)
			fn(&o)
			return o
		}
		p := []LandingObservation{
			poolNode("k_ok", "10.0.0.2", "jp", 200, 90),
			poolNode("k_ok_mapped", "::ffff:10.0.0.2", "jp", 200, 90),
			mutate("k_latency", func(o *LandingObservation) { o.Path.LatencyMS = poolLimit(301) }),
			mutate("k_latency_unknown", func(o *LandingObservation) { o.Path.LatencyMS = nil }),
			mutate("k_latency_stale", func(o *LandingObservation) { o.Path.LatencyFresh = false }),
			mutate("k_country", func(o *LandingObservation) { o.Route.Country = "fr" }),
			mutate("k_excluded", func(o *LandingObservation) { o.Route.Country = "de" }),
			mutate("k_quality", func(o *LandingObservation) { o.Tier = NodeTierNormal }),
			mutate("k_quality_unknown", func(o *LandingObservation) { o.QualityKnown = false }),
			mutate("k_service_fail", func(o *LandingObservation) {
				o.Services["anthropic"] = ServiceObservation{Known: true, Fresh: true, Status: ReachabilityFail}
			}),
			mutate("k_service_stale", func(o *LandingObservation) {
				o.Services["anthropic"] = ServiceObservation{Known: true, Fresh: false, Status: ReachabilityPass}
			}),
			mutate("k_source", func(o *LandingObservation) { o.SourceMissing = true }),
			mutate("k_path", func(o *LandingObservation) { o.Path.Usable = false }),
			mutate("k_path_unknown", func(o *LandingObservation) { o.Path.Known = false }),
			mutate("k_outbound", func(o *LandingObservation) { o.Outbound = false }),
			mutate("k_outbound_unknown", func(o *LandingObservation) { o.OutboundKnown = false }),
			mutate("k_disabled", func(o *LandingObservation) { o.Route.Disabled = true }),
			mutate("k_unobserved", func(o *LandingObservation) { o.Observed = false }),
			mutate("k_ip_unknown", func(o *LandingObservation) { o.Route.ExitIP = "" }),
			mutate("k_ip_v6", func(o *LandingObservation) { o.Route.ExitIP = "2001:db8::1" }),
		}
		opts := PoolOptions{Filter: f, Failover: EntryFailover{RankBy: FailoverRankLatency}}
		got := poolKeys(RankCandidates(p, nil, opts))
		want := []NodeKey{"k_ok", "k_ok_mapped"}
		if !poolSameKeys(got, want) {
			t.Fatalf("order=%v, want %v", got, want)
		}
	})

	t.Run("current binding is excluded from replacements", func(t *testing.T) {
		current := poolNode("k_cur", "10.0.0.2", "jp", 240, 90)
		other := poolNode("k_other", "10.0.0.3", "jp", 200, 90)
		got := poolKeys(RankCandidates([]LandingObservation{current, other}, &current,
			poolOptions(poolLimit(300), FailoverRankLatency, false, nil, nil)))
		want := []NodeKey{"k_other"}
		if !poolSameKeys(got, want) {
			t.Fatalf("order=%v, want %v", got, want)
		}
	})
}

// ---------------------------------------------------------------------------
// Exit identity and service evidence
// ---------------------------------------------------------------------------

func TestExitGroupIPv4MappedIPv6(t *testing.T) {
	cases := []struct {
		in    string
		key   NodeKey
		want  string
		known bool
	}{
		{in: "203.0.113.7", key: "nk", want: "203.0.113.7", known: true},
		{in: "::ffff:203.0.113.7", key: "nk", want: "203.0.113.7", known: true},
		{in: " 203.0.113.7 ", key: "nk", want: "203.0.113.7", known: true},
		{in: "2001:DB8:0:0::1", key: "nk", want: "2001:db8::1", known: true},
		{in: "", key: "nk", want: "node:nk", known: false},
		{in: "not-an-ip", key: "nk", want: "node:nk", known: false},
		{in: "::ffff:203.0.113.7", key: "other", want: "203.0.113.7", known: true},
	}
	for _, tc := range cases {
		got, known := ExitGroup(tc.in, tc.key)
		if got != tc.want || known != tc.known {
			t.Errorf("ExitGroup(%q, %q) = (%q, %v), want (%q, %v)", tc.in, tc.key, got, known, tc.want, tc.known)
		}
	}
}

func TestServiceIndexPasses(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	route := NodeRoute{Key: "fresh", ExitIP: "203.0.113.1", ExitCountry: "jp"}
	sameExit := func(key NodeKey) NodeRoute {
		r := route
		r.Key = key
		return r
	}
	idx := ServiceIndex{
		"fresh": {
			CheckedAt: now, ExitIP: "203.0.113.1", ExitCountry: "JP", Fresh: true,
			Statuses: map[string]ReachabilityStatus{
				"anthropic": ReachabilityPass,
				"openai":    ReachabilityFail,
				"workbuddy": ReachabilityPass,
			},
		},
		"stale": {
			CheckedAt: now.Add(-ReachabilityResultTTL), ExitIP: "203.0.113.1", ExitCountry: "jp",
			Statuses: map[string]ReachabilityStatus{"anthropic": ReachabilityPass},
		},
		"unknown": {
			CheckedAt: now, ExitIP: "203.0.113.1", ExitCountry: "jp", Fresh: true,
			Statuses: map[string]ReachabilityStatus{"anthropic": ReachabilityUnknown},
		},
		"moved": {
			CheckedAt: now, ExitIP: "203.0.113.9", ExitCountry: "jp", Fresh: true,
			Statuses: map[string]ReachabilityStatus{"anthropic": ReachabilityPass},
		},
	}
	cases := []struct {
		name    string
		key     NodeKey
		route   NodeRoute
		service string
		want    bool
	}{
		{name: "fresh pass", key: "fresh", route: sameExit("fresh"), service: "anthropic", want: true},
		{name: "fresh workbuddy pass", key: "fresh", route: sameExit("fresh"), service: "workbuddy", want: true},
		{name: "fresh fail", key: "fresh", route: sameExit("fresh"), service: "openai", want: false},
		{name: "fresh missing workbuddy", key: "stale", route: sameExit("stale"), service: "workbuddy", want: false},
		{name: "missing service", key: "fresh", route: sameExit("fresh"), service: "gemini", want: false},
		{name: "stale pass", key: "stale", route: sameExit("stale"), service: "anthropic", want: false},
		{name: "fresh unknown", key: "unknown", route: sameExit("unknown"), service: "anthropic", want: false},
		{name: "exit changed", key: "moved", route: sameExit("moved"), service: "anthropic", want: false},
		{name: "missing node", key: "absent", route: sameExit("absent"), service: "anthropic", want: false},
	}
	for _, tc := range cases {
		if got := idx.PassesAt(tc.key, tc.route, tc.service, now, ReachabilityResultTTL); got != tc.want {
			t.Errorf("%s: PassesAt = %v, want %v", tc.name, got, tc.want)
		}
	}
	var nilIdx ServiceIndex
	if nilIdx.PassesAt("fresh", sameExit("fresh"), "anthropic", now, ReachabilityResultTTL) {
		t.Fatal("nil index passed a service")
	}
}

// ---------------------------------------------------------------------------
// Candidate selection for random/sticky/preview
// ---------------------------------------------------------------------------

func TestSelectEntryCandidatesUsesEffectivePath(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	svcEntry := func(ip string, checkedAt time.Time, status ReachabilityStatus) ServiceIndexEntry {
		return ServiceIndexEntry{
			CheckedAt: checkedAt, ExitIP: ip, ExitCountry: "jp", Fresh: true,
			Statuses: map[string]ReachabilityStatus{"anthropic": status},
		}
	}
	routes := []NodeRoute{
		{Key: "n_fast", Country: "jp", ExitIP: "203.0.113.7", Protocol: "vless"},
		{Key: "n_slow", Country: "jp", ExitIP: "203.0.113.8", Protocol: "vless"},
		{Key: "n_stale_latency", Country: "jp", ExitIP: "203.0.113.9", Protocol: "vless"},
		{Key: "n_unusable", Country: "jp", ExitIP: "203.0.113.10", Protocol: "vless"},
		{Key: "n_path_unknown", Country: "jp", ExitIP: "203.0.113.11", Protocol: "vless"},
		{Key: "n_no_effective", Country: "jp", ExitIP: "203.0.113.12", Protocol: "vless"},
		{Key: "n_stale_service", Country: "jp", ExitIP: "203.0.113.13", Protocol: "vless"},
		{Key: "n_fail_service", Country: "jp", ExitIP: "203.0.113.14", Protocol: "vless"},
		{Key: "n_missing_service", Country: "jp", ExitIP: "203.0.113.15", Protocol: "vless"},
		{Key: "n_tier2", Country: "jp", ExitIP: "203.0.113.16", Protocol: "vless"},
		{Key: "n_disabled", Country: "jp", ExitIP: "203.0.113.17", Protocol: "vless", Disabled: true},
		{Key: "n_extra_service_fail", Country: "jp", ExitIP: "203.0.113.18", Protocol: "vless"},
	}
	health := HealthIndex{
		// Direct health says down with a stale 900 ms sample; the usable managed
		// path at 200 ms must win.
		"n_fast": {State: HealthDown, LatencyMS: int64Ptr(900)},
		// Direct health is fast, but the effective path is 600 ms.
		"n_slow":               {State: HealthHealthy, LatencyMS: int64Ptr(100)},
		"n_stale_latency":      {State: HealthHealthy, LatencyMS: int64Ptr(100)},
		"n_unusable":           {State: HealthHealthy, LatencyMS: int64Ptr(100)},
		"n_extra_service_fail": {State: HealthHealthy, LatencyMS: int64Ptr(100)},
	}
	effectivePath := func(ms int64, fresh bool) EffectivePathObservation {
		return EffectivePathObservation{
			Known:        true,
			Usable:       true,
			Managed:      true,
			LatencyMS:    poolLimit(ms),
			LatencyFresh: fresh,
		}
	}
	effective := map[NodeKey]EffectivePathObservation{
		"n_fast":               effectivePath(200, true),
		"n_slow":               effectivePath(600, true),
		"n_stale_latency":      effectivePath(200, false),
		"n_unusable":           {Known: true, Usable: false, Managed: true, LatencyMS: poolLimit(100), LatencyFresh: true},
		"n_path_unknown":       {Known: false, PathKey: "p", LatencyMS: poolLimit(100), LatencyFresh: true},
		"n_stale_service":      effectivePath(200, true),
		"n_fail_service":       effectivePath(200, true),
		"n_missing_service":    effectivePath(200, true),
		"n_tier2":              effectivePath(200, true),
		"n_disabled":           effectivePath(200, true),
		"n_extra_service_fail": effectivePath(200, true),
	}
	missing := map[string]ReachabilityStatus{"openai": ReachabilityPass}
	fail := map[string]ReachabilityStatus{"anthropic": ReachabilityFail}
	extraFail := map[string]ReachabilityStatus{"anthropic": ReachabilityPass, "openai": ReachabilityFail}
	services := ServiceIndex{
		"n_fast":               svcEntry("203.0.113.7", now, ReachabilityPass),
		"n_slow":               svcEntry("203.0.113.8", now, ReachabilityPass),
		"n_stale_latency":      svcEntry("203.0.113.9", now, ReachabilityPass),
		"n_unusable":           svcEntry("203.0.113.10", now, ReachabilityPass),
		"n_path_unknown":       svcEntry("203.0.113.11", now, ReachabilityPass),
		"n_no_effective":       svcEntry("203.0.113.12", now, ReachabilityPass),
		"n_stale_service":      svcEntry("203.0.113.13", now.Add(-ReachabilityResultTTL-time.Second), ReachabilityPass),
		"n_fail_service":       {CheckedAt: now, ExitIP: "203.0.113.14", ExitCountry: "jp", Fresh: true, Statuses: fail},
		"n_missing_service":    {CheckedAt: now, ExitIP: "203.0.113.15", ExitCountry: "jp", Fresh: true, Statuses: missing},
		"n_tier2":              svcEntry("203.0.113.16", now, ReachabilityPass),
		"n_disabled":           svcEntry("203.0.113.17", now, ReachabilityPass),
		"n_extra_service_fail": {CheckedAt: now, ExitIP: "203.0.113.18", ExitCountry: "jp", Fresh: true, Statuses: extraFail},
	}
	quality := QualityIndex{
		"n_fast":               NodeTierHigh,
		"n_slow":               NodeTierHigh,
		"n_stale_latency":      NodeTierHigh,
		"n_unusable":           NodeTierHigh,
		"n_path_unknown":       NodeTierHigh,
		"n_no_effective":       NodeTierHigh,
		"n_stale_service":      NodeTierHigh,
		"n_fail_service":       NodeTierHigh,
		"n_missing_service":    NodeTierHigh,
		"n_tier2":              NodeTierNormal,
		"n_disabled":           NodeTierHigh,
		"n_extra_service_fail": NodeTierHigh,
	}

	cases := []struct {
		name   string
		filter Filter
		want   []NodeKey
	}{
		{
			name: "latency, tier and required service gates use effective path and fresh passes",
			filter: Filter{
				MaxLatencyMS:     poolLimit(500),
				QualityTiers:     []NodeTier{NodeTierHigh},
				RequiredServices: []string{"anthropic"},
			},
			want: []NodeKey{"n_extra_service_fail", "n_fast"},
		},
		{
			name:   "latency gate alone still ignores direct health",
			filter: Filter{MaxLatencyMS: poolLimit(500)},
			want:   []NodeKey{"n_extra_service_fail", "n_fail_service", "n_fast", "n_missing_service", "n_stale_service", "n_tier2"},
		},
		{
			name:   "unbounded filter admits every route with a known usable path",
			filter: Filter{},
			want:   []NodeKey{"n_extra_service_fail", "n_fail_service", "n_fast", "n_missing_service", "n_slow", "n_stale_latency", "n_stale_service", "n_tier2"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := SelectEntryCandidates(routes, health, quality, services, effective, tc.filter, now)
			if !poolSameKeys(got, tc.want) {
				t.Fatalf("candidates=%v, want %v", got, tc.want)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Runtime gate
// ---------------------------------------------------------------------------

func TestGateForEvaluation(t *testing.T) {
	cases := []struct {
		status AccountFailoverStatus
		want   AccountGateStatus
	}{
		{status: FailoverStatusKeep, want: AccountGateAllow},
		{status: FailoverStatusDegraded, want: AccountGateAllow},
		{status: FailoverStatusWaiting, want: AccountGateWait},
		{status: FailoverStatusUnavailable, want: AccountGateDeny},
	}
	for _, tc := range cases {
		ev := PoolEvaluation{Status: tc.status, Reason: FailoverReasonEvidenceMissing, Detail: "detail"}
		gate := GateForEvaluation(ev, FailoverReasonNone, "")
		if gate.Status != tc.want {
			t.Errorf("status %q: gate=%q, want %q", tc.status, gate.Status, tc.want)
		}
		if tc.want != AccountGateAllow && gate.Detail != "detail" {
			t.Errorf("status %q: gate detail=%q, want the evaluation detail", tc.status, gate.Detail)
		}
		if tc.want == AccountGateWait && gate.Reason != FailoverReasonEvidenceMissing {
			t.Errorf("wait gate reason=%q, want %q", gate.Reason, FailoverReasonEvidenceMissing)
		}
	}
}

package app

import (
	"slices"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func TestNodeAccessKeepaliveRankOrderAndRecovery(t *testing.T) {
	now := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	paths := measuredTestPaths("nk_l", "nk_r1", "nk_r2", "nk_r3")
	direct, a, b, c := paths[0], paths[1], paths[2], paths[3]
	direct.ScanRank, a.ScanRank = a.ScanRank, direct.ScanRank
	paths = []domain.NodeAccessPath{c, b, direct, a}
	interval, ttl := time.Minute, 3*time.Minute
	fresh := func(ms int64, at time.Time) domain.NodeAccessPathHealth {
		return domain.NodeAccessPathHealth{State: domain.HealthHealthy, CheckedAt: &at, SuccessCount: 1, LatencyMS: &ms}
	}
	end := now.Add(interval)
	failed := domain.NodeAccessPathHealth{State: domain.HealthDown, CooldownUntil: &end}
	for _, tc := range []struct {
		name            string
		current         string
		limitMS         int64
		wantReady       int
		stored, sampled domain.PathHealthIndex
		want            []string
		retry           bool
	}{
		{name: "ordinary refresh ignores faster lower ranks", stored: domain.PathHealthIndex{b.Tag: fresh(1, now)}, want: []string{a.Tag, direct.Tag}},
		{name: "maintain the active failover path and its first ranked standby", current: c.Tag, want: []string{c.Tag, a.Tag}},
		{name: "verify beyond over-limit current and first standby", current: a.Tag, limitMS: 50, wantReady: 3, sampled: domain.PathHealthIndex{a.Tag: fresh(100, now), direct.Tag: fresh(200, now)}, want: []string{a.Tag, direct.Tag, b.Tag}},
		{name: "verify rank four if both healthy leaders and rank three exceed limit", limitMS: 50, wantReady: 4, stored: domain.PathHealthIndex{a.Tag: fresh(100, now), direct.Tag: fresh(200, now)}, sampled: domain.PathHealthIndex{b.Tag: fresh(51, now)}, want: []string{b.Tag, c.Tag}},
		{name: "stop at the first pair when either already meets limit", limitMS: 50, stored: domain.PathHealthIndex{a.Tag: fresh(50, now), direct.Tag: fresh(200, now)}},
		{name: "fresh full scan and direct sweep reused", stored: domain.PathHealthIndex{a.Tag: fresh(100, now), direct.Tag: fresh(200, now)}},
		{name: "near expiry refreshes before next tick", stored: domain.PathHealthIndex{a.Tag: fresh(10, now.Add(-2*time.Minute)), direct.Tag: fresh(200, now)}, want: []string{a.Tag}},
		{name: "verify remaining backups immediately", sampled: domain.PathHealthIndex{a.Tag: failed, direct.Tag: failed}, want: []string{a.Tag, direct.Tag, b.Tag, c.Tag}, retry: true},
		{name: "skip cooled down primary", stored: domain.PathHealthIndex{a.Tag: failed, direct.Tag: fresh(20, now)}, want: []string{b.Tag}, retry: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls []string
			for i := range paths {
				paths[i].Health = tc.stored[paths[i].Tag]
			}
			ready, attempts, retry := nodeAccessKeepalive(paths, tc.current, tc.limitMS, func() time.Time { return now }, interval, ttl, func(p domain.NodeAccessPath) (domain.NodeAccessPathHealth, bool) {
				calls = append(calls, p.Tag)
				if h, ok := tc.sampled[p.Tag]; ok {
					return h, true
				}
				return fresh(50, now), true
			})
			if wantReady := max(2, tc.wantReady); ready != wantReady || attempts != len(tc.want) || !slices.Equal(calls, tc.want) || tc.retry != !retry.IsZero() {
				t.Fatalf("ready=%d attempts=%d probes=%v (want %v) retry=%v", ready, attempts, calls, tc.want, retry)
			}
		})
	}
}

func TestNodeAccessKeepaliveUnrankedDirectOnly(t *testing.T) {
	now := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	direct := testPath("nk_l", "nk_l")
	transit := testPath("nk_l", "nk_a", "nk_l")
	var got []string
	ready, attempts, _ := nodeAccessKeepalive([]domain.NodeAccessPath{transit, direct}, transit.Tag, 0, func() time.Time { return now }, time.Minute, 3*time.Minute, func(p domain.NodeAccessPath) (domain.NodeAccessPathHealth, bool) {
		got = append(got, p.Tag)
		return domain.NodeAccessPathHealth{State: domain.HealthDown}, true
	})
	if ready != 0 || attempts != 1 || !slices.Equal(got, []string{direct.Tag}) {
		t.Fatalf("un-compared paths ready=%d attempts=%d dials=%v", ready, attempts, got)
	}
}

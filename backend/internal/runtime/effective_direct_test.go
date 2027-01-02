package runtime

import (
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestEffectivePathLatencyComesFromPathSampleOnly pins the simplified model:
// the managed path's latency/checked_at is its own path sample, never
// inherited from the landing node's direct health latency. A path without a
// sample is usable but unmeasured; a multi-hop path with a sample reports its
// own latency.
func TestEffectivePathLatencyComesFromPathSampleOnly(t *testing.T) {
	now := time.Now().UTC()
	l := domain.NodeKey("nk_l")
	limit, directLat, sampleLat := int64(500), int64(120), int64(280)
	_ = limit

	t.Run("direct path without sample does not reuse direct health latency", func(t *testing.T) {
		direct := testPath(l, l)
		// No max_latency filter: an unmeasured path is still usable (a port
		// latency limit would require fresh measured latency).
		p := nodeAccessPolicy(l, []domain.NodeAccessPath{direct})
		m, _, _ := setupNodeAccessRuntime(t, p, Options{Now: func() time.Time { return now }})
		m.SetHealth(domain.HealthIndex{l: {CheckedAt: &now, LatencyMS: &directLat}})

		ep := m.EffectivePaths()[l]
		if !ep.Known || !ep.Usable || !ep.Managed || ep.LatencyFresh || ep.LatencyMS != nil {
			t.Fatalf("effective path = %+v, want usable managed path with unknown latency (no path sample)", ep)
		}
		if ep.Tag != "n:nk_l" {
			t.Fatalf("effective path tag = %q, want direct content tag n:nk_l", ep.Tag)
		}
		if d, err := m.Decide(3, ""); err != nil || d.Node != l {
			t.Fatalf("system JP decision = %+v, %v; want %s", d, err, l)
		}
		if d, err := m.Decide(2, "alice"); err != nil || d.Node != l {
			t.Fatalf("specify decision = %+v, %v; want %s", d, err, l)
		}
	})

	t.Run("path sample drives the effective latency", func(t *testing.T) {
		direct := testPath(l, l)
		p := nodeAccessPolicy(l, []domain.NodeAccessPath{direct})
		p.Entries[1].Filter.MaxLatencyMS = &limit
		p.Entries[1].SystemSlot = domain.SystemSlotJapan
		m, _, _ := setupNodeAccessRuntime(t, p, Options{Now: func() time.Time { return now }})
		m.SetHealth(domain.HealthIndex{l: {CheckedAt: &now, LatencyMS: &directLat}})
		testSetPathSamples(m, map[string]pathSample{direct.Tag: candidateHealthAt(float64(sampleLat), now)})

		ep := m.EffectivePaths()[l]
		if !ep.LatencyFresh || ep.LatencyMS == nil || *ep.LatencyMS != sampleLat {
			t.Fatalf("effective path = %+v, want the path sample %dms over the node direct health %dms", ep, sampleLat, directLat)
		}
		if ep.CheckedAt == nil || !ep.CheckedAt.Equal(now) {
			t.Fatalf("effective checked_at = %v, want the path sample timestamp", ep.CheckedAt)
		}
		if d, err := m.Decide(3, ""); err != nil || d.Node != l {
			t.Fatalf("system JP decision = %+v, %v; want %s", d, err, l)
		}
	})

	t.Run("multi-hop uses its own sample and never the direct latency", func(t *testing.T) {
		via := testPath(l, "nk_a", l)
		p := nodeAccessPolicy(l, []domain.NodeAccessPath{via})
		m, _, _ := setupNodeAccessRuntime(t, p, Options{Now: func() time.Time { return now }})
		m.SetHealth(domain.HealthIndex{
			l:      {CheckedAt: &now, LatencyMS: &directLat},
			"nk_a": {CheckedAt: &now, LatencyMS: &directLat},
		})

		// No path sample yet: usable but unmeasured (no direct latency reuse).
		ep := m.EffectivePaths()[l]
		if !ep.Known || !ep.Usable || !ep.Managed || !ep.Transit || ep.LatencyFresh || ep.LatencyMS != nil || ep.Tag != "p:nk_a/nk_l" {
			t.Fatalf("multi-hop effective path = %+v, want usable unmeasured transit path", ep)
		}
		if d, err := m.Decide(3, ""); err != nil || d.Node != l {
			t.Fatalf("system JP decision = %+v, %v; want %s", d, err, l)
		}
		// With its own sample the transit path reports that latency.
		testSetPathSamples(m, map[string]pathSample{via.Tag: candidateHealthAt(40, now)})
		ep = m.EffectivePaths()[l]
		if !ep.LatencyFresh || ep.LatencyMS == nil || *ep.LatencyMS != 40 || ep.Tag != "p:nk_a/nk_l" {
			t.Fatalf("measured multi-hop effective path = %+v, want 40ms toy sample, not direct %dms", ep, directLat)
		}
	})
}

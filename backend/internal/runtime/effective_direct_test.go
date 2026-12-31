package runtime

import (
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestEffectivePathSingleHopReusesDirectEvidence pins the single-hop managed
// path rule: a candidate that is exactly the landing node uses the same direct
// route, so a fresh direct health latency remains valid until the candidate's
// own end-to-end sample arrives. A multi-hop candidate never inherits the
// landing's direct latency.
func TestEffectivePathSingleHopReusesDirectEvidence(t *testing.T) {
	now := time.Now().UTC()
	l := domain.NodeKey("nk_l")
	limit, directLat, sampleLat := int64(500), int64(120), int64(280)

	t.Run("one-hop without sample", func(t *testing.T) {
		direct := testPath(l, l)
		p := nodeAccessPolicy(l, []domain.NodeAccessPath{direct})
		p.Entries[1].Filter.MaxLatencyMS = &limit
		p.Entries[1].SystemSlot = domain.SystemSlotJapan
		m, _, _ := setupNodeAccessRuntime(t, p, Options{Now: func() time.Time { return now }})
		m.SetHealth(domain.HealthIndex{l: {State: domain.HealthHealthy, CheckedAt: &now, LatencyMS: &directLat}})

		ep := m.EffectivePaths()[l]
		if !ep.Known || !ep.Usable || !ep.Managed || !ep.LatencyFresh || ep.LatencyMS == nil || *ep.LatencyMS != directLat {
			t.Fatalf("effective path = %+v, want usable managed fresh %dms from direct route", ep, directLat)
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

	t.Run("candidate sample wins when fresh", func(t *testing.T) {
		direct := testPath(l, l)
		p := nodeAccessPolicy(l, []domain.NodeAccessPath{direct})
		p.Entries[1].Filter.MaxLatencyMS = &limit
		p.Entries[1].SystemSlot = domain.SystemSlotJapan
		m, _, _ := setupNodeAccessRuntime(t, p, Options{Now: func() time.Time { return now }})
		m.SetHealth(domain.HealthIndex{l: {State: domain.HealthHealthy, CheckedAt: &now, LatencyMS: &directLat}})
		m.SetPathHealth(domain.PathHealthIndex{direct.Tag: candidateHealthAt(float64(sampleLat), now)})

		ep := m.EffectivePaths()[l]
		if !ep.LatencyFresh || ep.LatencyMS == nil || *ep.LatencyMS != sampleLat {
			t.Fatalf("effective path = %+v, want candidate sample %dms to win over direct %dms", ep, sampleLat, directLat)
		}
		if d, err := m.Decide(3, ""); err != nil || d.Node != l {
			t.Fatalf("system JP decision = %+v, %v; want %s", d, err, l)
		}
	})

	t.Run("multi-hop never reuses direct latency", func(t *testing.T) {
		via := testPath(l, "nk_a", l)
		p := nodeAccessPolicy(l, []domain.NodeAccessPath{via})
		p.Entries[1].Filter.MaxLatencyMS = &limit
		p.Entries[1].SystemSlot = domain.SystemSlotJapan
		m, _, _ := setupNodeAccessRuntime(t, p, Options{Now: func() time.Time { return now }})
		m.SetHealth(domain.HealthIndex{
			l:      {State: domain.HealthHealthy, CheckedAt: &now, LatencyMS: &directLat},
			"nk_a": {State: domain.HealthHealthy, CheckedAt: &now, LatencyMS: &directLat},
		})

		ep := m.EffectivePaths()[l]
		if !ep.Managed || ep.LatencyFresh || ep.LatencyMS != nil {
			t.Fatalf("multi-hop effective path = %+v, want managed but latency unknown (no direct reuse)", ep)
		}
		if ep.Tag != "p:nk_a/nk_l" {
			t.Fatalf("multi-hop effective tag = %q, want p:nk_a/nk_l", ep.Tag)
		}
		if d, err := m.Decide(3, ""); err == nil || d.Node != "" {
			t.Fatalf("system JP decision = %+v, %v; want no candidate while the transit path is unmeasured", d, err)
		}
	})
}

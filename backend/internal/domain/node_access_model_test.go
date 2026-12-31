package domain

import (
	"errors"
	"testing"
	"time"
)

func TestValidateNodeAccessHopsAndPath(t *testing.T) {
	landing := NodeKey("L")

	validHops := [][]NodeKey{
		{landing},
		{"R1", landing},
	}
	for _, h := range validHops {
		if err := ValidateNodeAccessHops(h, landing); err != nil {
			t.Fatalf("ValidateNodeAccessHops(%v) = %v, want nil", h, err)
		}
	}
	invalidHops := [][]NodeKey{
		nil,
		{},
		{"R1", "R2", landing},
		{"R1", "other"},
		{"R1", "R1", landing},
		{"", landing},
		{"R/1", landing},
	}
	for _, h := range invalidHops {
		if err := ValidateNodeAccessHops(h, landing); !errors.Is(err, ErrInvalid) {
			t.Fatalf("ValidateNodeAccessHops(%v) = %v, want ErrInvalid", h, err)
		}
	}
	if err := ValidateNodeAccessHops([]NodeKey{"R1"}, ""); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty landing err = %v, want ErrInvalid", err)
	}

	if err := ValidateNodeAccessPath(landing, "", "n:L", []NodeKey{landing}); err != nil {
		t.Fatalf("direct path err = %v", err)
	}
	if err := ValidateNodeAccessPath(landing, "R1", "p:R1/L", []NodeKey{"R1", landing}); err != nil {
		t.Fatalf("relay path err = %v", err)
	}
	badPaths := []struct {
		relay NodeKey
		tag   string
		hops  []NodeKey
	}{
		{"R1", "n:L", []NodeKey{landing}},          // relay set on direct
		{"", "p:R1/L", []NodeKey{"R1", landing}},   // empty relay on relay path
		{"R2", "p:R2/L", []NodeKey{"R1", landing}}, // relay != hops[0]
		{"R1", "n:L", []NodeKey{"R1", landing}},    // tag mismatch
		{"R1", "", []NodeKey{"R1", landing}},       // empty tag
		{"R1", "p:R1/L", []NodeKey{landing}},       // relay with direct hops
	}
	for i, bp := range badPaths {
		if err := ValidateNodeAccessPath(landing, bp.relay, bp.tag, bp.hops); !errors.Is(err, ErrInvalid) {
			t.Fatalf("badPaths[%d] err = %v, want ErrInvalid", i, err)
		}
	}
}

func TestNodeAccessLandingAndOutboundCost(t *testing.T) {
	if NodeAccessCandidateLimit != 4 || NodeAccessMaxHops != 2 || NodeAccessOutboundCost() != 4 {
		t.Fatalf("landing constants/cost = %d/%d/%d, want 4/2/4", NodeAccessCandidateLimit, NodeAccessMaxHops, NodeAccessOutboundCost())
	}
	l := NodeAccessLanding{LandingNodeKey: "  nk_a  "}.Normalize()
	if l.LandingNodeKey != "nk_a" || l.Hops == nil || l.Paths == nil || len(l.Hops) != 0 || len(l.Paths) != 0 {
		t.Fatalf("Normalize = %+v", l)
	}
	if err := l.Validate(); err != nil {
		t.Fatalf("valid empty-hops landing err = %v", err)
	}
	l.Hops = []NodeKey{"R1", "nk_a"}
	if err := l.Validate(); err != nil {
		t.Fatalf("valid 2-hop Hops view err = %v", err)
	}
	l.Hops = []NodeKey{"R1", "other"}
	if err := l.Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("Hops not ending at landing err = %v, want ErrInvalid", err)
	}
	if err := (NodeAccessLanding{}).Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty landing key err = %v, want ErrInvalid", err)
	}

	now := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	sel := NodeAccessSelection{Tag: "p:R1/nk_a", Since: now}
	if sel.Tag != "p:R1/nk_a" || !sel.Since.Equal(now) || NodeAccessDwell != 120*time.Second || NodeAccessSwitchCooldown != 60*time.Second {
		t.Fatalf("selection/timing constants mismatch: %+v", sel)
	}
}

func TestNodeAccessSamplesAndScore(t *testing.T) {
	base := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	samples := make([]NodeAccessPathSample, 0, 25)
	for i := 0; i < 25; i++ {
		samples = append(samples, NodeAccessPathSample{At: base.Add(time.Duration(i) * time.Second), LatencyMS: int64(100 + i), OK: true})
	}
	trimmed := TrimNodeAccessPathSamples(samples)
	if len(trimmed) != NodeAccessPathSampleWindow || trimmed[0].LatencyMS != 105 {
		t.Fatalf("TrimNodeAccessPathSamples = len %d first %+v", len(trimmed), trimmed)
	}
	appended := AppendNodeAccessPathSample(trimmed, NodeAccessPathSample{At: base.Add(30 * time.Second), LatencyMS: 200, OK: false})
	if len(appended) != NodeAccessPathSampleWindow || appended[len(appended)-1].LatencyMS != 200 {
		t.Fatalf("AppendNodeAccessPathSample len/last = %d / %+v", len(appended), appended[len(appended)-1])
	}

	lat := int64(150)
	h := NodeAccessPathHealth{
		State: HealthHealthy, LatencyMS: &lat, EWMAms: 150, P95ms: 180,
		SuccessCount: 5, SampleCount: 5, RecentSamples: trimmed,
	}
	score, measured := NodeAccessCandidateScore(h, true)
	if !measured || score != 180 {
		t.Fatalf("score with >=5 samples = %v/%v, want 180/true", score, measured)
	}
	// Unmeasured path scores above measured path.
	uScore, uMeasured := NodeAccessCandidateScore(NodeAccessPathHealth{}, false)
	if uMeasured || uScore <= score {
		t.Fatalf("unmeasured score = %v/%v, want > %v and false", uScore, uMeasured, score)
	}
}

func TestNodeAccessScheduleFunctions(t *testing.T) {
	if NodeAccessTierInterval(NodeTierT1) != 60*time.Second ||
		NodeAccessTierInterval(NodeTierT2) != 300*time.Second ||
		NodeAccessTierInterval(NodeTierT3) != 900*time.Second ||
		NodeAccessTierInterval(NodeTier(99)) != 300*time.Second {
		t.Fatal("NodeAccessTierInterval values mismatch")
	}
	if NodeAccessSchedulingTier(NodeTierT1) != NodeTierT1 ||
		NodeAccessSchedulingTier(NodeTierT2) != NodeTierT2 ||
		NodeAccessSchedulingTier(NodeTierBad) != NodeTierNormal ||
		NodeAccessSchedulingTier(NodeTier(99)) != NodeTierNormal {
		t.Fatal("NodeAccessSchedulingTier mapping mismatch")
	}
	if NodeAccessCandidateSampleTTL(NodeTierT1) != 180*time.Second ||
		NodeAccessCandidateSampleTTL(NodeTierT2) != 900*time.Second ||
		NodeAccessCandidateSampleTTL(NodeTierT3) != 900*time.Second {
		t.Fatal("NodeAccessCandidateSampleTTL values mismatch")
	}
	if NodeAccessTierTick(NodeTierT1) != 10*time.Second || NodeAccessTierTick(NodeTierT3) != 900*time.Second {
		t.Fatal("NodeAccessTierTick values mismatch")
	}

	interval, tick := 60*time.Second, 10*time.Second
	landing := NodeKey("nk_slot_landing")
	slot := NodeAccessProbeSlot(landing, interval, tick)
	if slot < 0 || slot >= 6 || slot != NodeAccessProbeSlot(landing, interval, tick) {
		t.Fatalf("NodeAccessProbeSlot = %d out of range or unstable", slot)
	}
	// Find a time inside this landing's slot bucket.
	base := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	boundary := base
	for !NodeAccessProbeSlotMatches(landing, interval, tick, boundary) {
		boundary = boundary.Add(tick)
	}
	if !NodeAccessProbeDue(nil, landing, interval, tick, boundary) {
		t.Fatal("never-probed landing should be due on its slot boundary")
	}
	if NodeAccessProbeDue(nil, landing, interval, tick, boundary.Add(tick)) {
		t.Fatal("never-probed landing should not be due off its slot")
	}
	start := boundary.Add(2 * time.Second)
	// Before interval/2 elapsed -> not due even if cycle changed.
	if NodeAccessProbeDue(&start, landing, interval, tick, start.Add(interval/2-time.Second)) {
		t.Fatal("probe due before interval/2 floor")
	}
	// After interval boundary cycle passes and interval/2 elapsed -> due.
	if !NodeAccessProbeDue(&start, landing, interval, tick, boundary.Add(interval)) {
		t.Fatal("probed landing should be due at next slot cycle after interval/2")
	}

	if NodeAccessCandidateCooldown(interval, 0, time.Minute) != 0 ||
		NodeAccessCandidateCooldown(interval, 1, 0) != 2*interval ||
		NodeAccessCandidateCooldown(interval, 10, 0) != 8*interval ||
		NodeAccessCandidateCooldown(10*time.Minute, 10, 0) != NodeAccessCandidateCooldownMax ||
		NodeAccessCandidateCooldown(interval, 10, 4*time.Minute) != 2*time.Minute {
		t.Fatal("NodeAccessCandidateCooldown values mismatch")
	}
}

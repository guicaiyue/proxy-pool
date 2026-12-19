package app

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// Node quality/tier evaluation.
//
// A tier is a scheduling attribute derived from node quality; it is never a
// substitute for node health as the availability authority. The score combines
// exit purity, probe stability and bandwidth:
//
//	quality_score = 100 * (0.5*purity_norm + 0.4*stability_norm + 0.1*bandwidth_norm)
//
// Missing purity (no profile) and missing bandwidth (not collected yet) are
// neutral 0.5 and never invented. Thresholds/rounds/dwell are code constants
// for v1 (no settings keys): T1 enters at >=80 and exits below 70, requiring
// two consecutive rounds for hysteresis, while a health "down" state moves a
// node straight to T3 and any successful probe recovers T3 to T2 only.
const (
	nodeTierWeightPurity      = 0.5
	nodeTierWeightStability   = 0.4
	nodeTierWeightBandwidth   = 0.1
	nodeTierBandwidthRefMbps  = 100.0
	nodeTierNeutralNorm       = 0.5
	nodeTierScoreT1Enter      = 80.0
	nodeTierScoreT1Exit       = 70.0
	nodeTierPromoteRounds     = 2
	nodeTierDemoteRounds      = 2
	nodeTierPromoteDwell      = 2 * time.Minute
	nodeTierReasonInitial     = "initial"
	nodeTierReasonHigh        = "quality_high"
	nodeTierReasonLow         = "quality_low"
	nodeTierReasonDown        = "health_down"
	nodeTierReasonRecovered   = "recovered"
	nodeTierReasonHighQuality = "high_quality"
	nodeTierReasonNormal      = "normal"
	nodeTierReasonUnavailable = "unavailable"
)

// nodeTierStreak holds the in-memory consecutive round counters used for
// hysteresis. Persisted health State/FailStreak/SuccessStreak and
// NodeQualityState.LastTierChangeAt carry the durable hysteresis; these
// counters only avoid flapping from isolated score dips and reset on restart
// (a restart needs two fresh rounds before promoting, which is conservative).
type nodeTierStreak struct {
	High int
	Low  int
}

func clampUnit(v float64) float64 {
	if math.IsNaN(v) || v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

func roundTo(v float64, places int) float64 {
	p := math.Pow(10, float64(places))
	return math.Round(v*p) / p
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// nodePurityNorm maps the node profile's purity score to 0..1. No profile (or
// an unscored profile) is neutral.
func nodePurityNorm(profile *domain.NodeProfile) float64 {
	if profile == nil {
		return nodeTierNeutralNorm
	}
	if profile.Purity.RulesVersion == "" && profile.Purity.Score == 0 {
		return nodeTierNeutralNorm
	}
	return clampUnit(float64(profile.Purity.Score) / 100)
}

// nodeStabilityNorm derives a 0..1 stability value from the persisted node
// health (state, success/fail streaks and last latency). Unknown is neutral,
// down is zero; latency penalties are mild so a single timeout cannot demote a
// T1 node by itself (the round hysteresis does that).
func nodeStabilityNorm(h domain.Health) float64 {
	switch h.State {
	case domain.HealthHealthy:
		v := 0.9 + 0.1*float64(minInt(h.SuccessStreak, 3))/3.0
		if h.LatencyMS != nil {
			switch lat := *h.LatencyMS; {
			case lat > 3000:
				v -= 0.35
			case lat > 1500:
				v -= 0.2
			case lat > 800:
				v -= 0.1
			}
		}
		if h.Stale {
			v -= 0.1
		}
		return clampUnit(v)
	case domain.HealthDegraded:
		v := 0.4 - 0.05*float64(minInt(h.FailStreak, 3))
		return clampUnit(v)
	case domain.HealthDown:
		return 0
	default:
		return nodeTierNeutralNorm
	}
}

// nodeBandwidthNorm maps an optional bandwidth measurement to 0..1. Bandwidth
// is not collected yet; nil (or non-positive) is neutral and never fabricated.
func nodeBandwidthNorm(mbps *float64) float64 {
	if mbps == nil || *mbps <= 0 {
		return nodeTierNeutralNorm
	}
	return clampUnit(*mbps / nodeTierBandwidthRefMbps)
}

// nodeQualityScore computes the 0..100 quality score and its normalized
// components.
func nodeQualityScore(profile *domain.NodeProfile, health domain.Health, bandwidthMbps *float64) (score, purityNorm, stabilityNorm, bandwidthNorm float64) {
	purityNorm = nodePurityNorm(profile)
	stabilityNorm = nodeStabilityNorm(health)
	bandwidthNorm = nodeBandwidthNorm(bandwidthMbps)
	raw := nodeTierWeightPurity*purityNorm + nodeTierWeightStability*stabilityNorm + nodeTierWeightBandwidth*bandwidthNorm
	score = roundTo(100*clampUnit(raw), 2)
	return score, purityNorm, stabilityNorm, bandwidthNorm
}

// nextNodeTier applies the tier transition rules. It returns the new tier,
// the reason and whether the tier actually changed. streak is updated in
// place. hasOld is false for a node without a persisted quality state.
func nextNodeTier(oldTier domain.NodeTier, hasOld bool, score float64, health domain.Health, downAfter int, now time.Time, lastChange *time.Time, streak *nodeTierStreak) (tier domain.NodeTier, reason string, changed bool) {
	if !hasOld || !oldTier.Valid() {
		streak.Low = 0
		if health.State == domain.HealthHealthy && score >= nodeTierScoreT1Enter {
			streak.High = 1
		} else {
			streak.High = 0
		}
		return domain.NodeTierT2, nodeTierReasonInitial, false
	}
	if downAfter <= 0 {
		downAfter = domain.DefaultProbePolicy().DownAfter
	}
	healthy := health.State == domain.HealthHealthy
	down := health.State == domain.HealthDown || health.FailStreak >= downAfter
	high := healthy && score >= nodeTierScoreT1Enter
	// A low round is either a score below the exit threshold or a second
	// consecutive failed probe while degraded (stability clearly dropped even
	// if high purity/bandwidth keeps the score above 70). One timeout alone
	// never demotes T1.
	low := score < nodeTierScoreT1Exit || (health.State == domain.HealthDegraded && health.FailStreak >= nodeTierDemoteRounds)
	switch oldTier {
	case domain.NodeTierT3:
		if healthy {
			streak.High, streak.Low = 0, 0
			return domain.NodeTierT2, nodeTierReasonRecovered, true
		}
		streak.High, streak.Low = 0, 0
		return domain.NodeTierT3, nodeTierReasonUnavailable, false
	case domain.NodeTierT1:
		if down {
			streak.High, streak.Low = 0, 0
			return domain.NodeTierT3, nodeTierReasonDown, true
		}
		if low {
			streak.Low++
			streak.High = 0
			if streak.Low >= nodeTierDemoteRounds {
				streak.Low = 0
				return domain.NodeTierT2, nodeTierReasonLow, true
			}
			return domain.NodeTierT1, nodeTierReasonHighQuality, false
		}
		streak.Low = 0
		streak.High = 0
		return domain.NodeTierT1, nodeTierReasonHighQuality, false
	default: // T2 normal
		if down {
			streak.High, streak.Low = 0, 0
			return domain.NodeTierT3, nodeTierReasonDown, true
		}
		if high {
			streak.Low = 0
			streak.High++
			dwellOK := lastChange == nil || now.Sub(*lastChange) >= nodeTierPromoteDwell
			if streak.High >= nodeTierPromoteRounds && dwellOK {
				streak.High = 0
				return domain.NodeTierT1, nodeTierReasonHigh, true
			}
			return domain.NodeTierT2, nodeTierReasonNormal, false
		}
		streak.High = 0
		if low {
			streak.Low++
		} else {
			streak.Low = 0
		}
		return domain.NodeTierT2, nodeTierReasonNormal, false
	}
}

// evaluateNodeTier evaluates one node after a probe outcome has been applied to
// its health/profile and persists its quality state (updating tier/score and
// emitting node.tier_changed only on a real tier transition).
func (s *ProbeService) evaluateNodeTier(ctx context.Context, key domain.NodeKey, health domain.Health, at time.Time, settings domain.Settings) error {
	s.tierMu.Lock()
	defer s.tierMu.Unlock()
	if s.tierStreaks == nil {
		s.tierStreaks = make(map[domain.NodeKey]nodeTierStreak)
	}
	node, err := s.store.GetNode(ctx, key)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			delete(s.tierStreaks, key)
			if derr := s.store.DeleteNodeQualityState(ctx, key); derr != nil && !errors.Is(derr, domain.ErrNotFound) {
				return derr
			}
			return nil
		}
		return err
	}
	if node.Disabled {
		delete(s.tierStreaks, key)
		if derr := s.store.DeleteNodeQualityState(ctx, key); derr != nil && !errors.Is(derr, domain.ErrNotFound) {
			return derr
		}
		return nil
	}
	old, ok, err := s.store.GetNodeQualityState(ctx, key)
	if err != nil {
		return err
	}
	hasOld := ok && old.Tier.Valid()
	var bandwidth *float64
	if hasOld && old.BandwidthMbps != nil {
		v := *old.BandwidthMbps
		bandwidth = &v
	}
	score, purityNorm, stabilityNorm, bandwidthNorm := nodeQualityScore(node.Profile, health, bandwidth)
	streak := s.tierStreaks[key]
	tier, reason, changed := nextNodeTier(old.Tier, hasOld, score, health, probePolicy(settings).DownAfter, at, old.LastTierChangeAt, &streak)
	state := domain.NodeQualityState{
		NodeKey:       key,
		Tier:          tier,
		QualityScore:  score,
		PurityNorm:    roundTo(purityNorm, 4),
		StabilityNorm: roundTo(stabilityNorm, 4),
		BandwidthMbps: bandwidth,
		LastProbeAt:   timePtr(at),
		Reason:        reason,
		UpdatedAt:     at,
	}
	if changed || !hasOld {
		state.LastTierChangeAt = timePtr(at)
	} else {
		state.LastTierChangeAt = old.LastTierChangeAt
	}
	if err := s.store.SetNodeQualityState(ctx, state); err != nil {
		return err
	}
	if streak.High == 0 && streak.Low == 0 {
		delete(s.tierStreaks, key)
	} else {
		s.tierStreaks[key] = streak
	}
	if changed {
		oldTier := old.Tier
		publish(ctx, s.bus, s.clock, domain.EventNodeTierChanged, map[string]any{
			"node_key":      string(key),
			"old_tier":      int(oldTier),
			"new_tier":      int(tier),
			"quality_score": score,
			"reason":        reason,
			"metrics": map[string]any{
				"purity_norm":    state.PurityNorm,
				"stability_norm": state.StabilityNorm,
				"bandwidth_norm": roundTo(bandwidthNorm, 4),
				"bandwidth_mbps": state.BandwidthMbps,
				"health_state":   string(health.State),
				"success_streak": health.SuccessStreak,
				"fail_streak":    health.FailStreak,
				"latency_ms":     health.LatencyMS,
				"last_probe_at":  at,
			},
		})
	}
	return nil
}

// cleanupNodeTierStates removes persisted tier state for disabled/removed
// nodes and prunes in-memory streak counters for nodes no longer present.
func (s *ProbeService) cleanupNodeTierStates(ctx context.Context, nodes []domain.Node) error {
	known := make(map[domain.NodeKey]struct{}, len(nodes))
	for _, n := range nodes {
		if n.Disabled {
			if err := s.store.DeleteNodeQualityState(ctx, n.Key); err != nil && !errors.Is(err, domain.ErrNotFound) {
				return err
			}
			s.tierMu.Lock()
			delete(s.tierStreaks, n.Key)
			s.tierMu.Unlock()
			continue
		}
		known[n.Key] = struct{}{}
	}
	s.tierMu.Lock()
	for k := range s.tierStreaks {
		if _, ok := known[k]; !ok {
			delete(s.tierStreaks, k)
		}
	}
	s.tierMu.Unlock()
	return nil
}

// nodeTierFor returns the persisted tier for a node, falling back to T2
// (normal/trial) when the node has no state or the state cannot be read. It is
// the lookup helper used by node-chain scheduling; it never mutates state.
func (s *ProbeService) nodeTierFor(ctx context.Context, key domain.NodeKey) domain.NodeTier {
	state, ok, err := s.store.GetNodeQualityState(ctx, key)
	if err != nil || !ok || !state.Tier.Valid() {
		return domain.NodeTierT2
	}
	return state.Tier
}

// nodeTierFromState maps a possibly-missing persisted state to a valid tier.
func nodeTierFromState(state domain.NodeQualityState, ok bool) domain.NodeTier {
	if !ok || !state.Tier.Valid() {
		return domain.NodeTierT2
	}
	return state.Tier
}

func timePtr(t time.Time) *time.Time { return &t }

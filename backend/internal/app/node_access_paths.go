package app

import (
	"context"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// replaceNodeAccessPathsWithSnapshot builds the active paths for a landing from
// relays ranked once over the batch's configs/health snapshot and calls
// ReplaceNodeAccessPaths once (which computes the active tag set diff inside
// the store transaction). It writes paths_updated_at = now on every call,
// guarded by landing.Revision; a stale revision returns false and the store
// precondition error without touching paths, timestamps or health.
func replaceNodeAccessPathsWithSnapshot(ctx context.Context, st Store, landing domain.NodeAccessLanding, relays []domain.NodeKey, now time.Time) (bool, error) {
	paths := nodeAccessPathsFromRelays(landing.LandingNodeKey, relays)
	changed, err := st.ReplaceNodeAccessPaths(ctx, landing.LandingNodeKey, landing.Revision, paths, &now)
	if err != nil {
		return false, mapStoreErr(err)
	}
	return changed, nil
}

// nodeAccessSampleTTL returns the sample freshness window for a landing tier
// (three semantic probe periods of the scheduling tier).
func nodeAccessSampleTTL(landingTier domain.NodeTier) time.Duration {
	return domain.NodeAccessCandidateSampleTTL(landingTier)
}

// nodeAccessSampleTTLs loads persisted landing tiers once and derives the
// per-landing sample validity map used by read views. Missing quality rows
// fall back to T2.
func nodeAccessSampleTTLs(ctx context.Context, st Store, landings []domain.NodeAccessLanding) map[domain.NodeKey]time.Duration {
	tiers := map[domain.NodeKey]domain.NodeTier{}
	if states, err := st.ListNodeQualityStates(ctx); err == nil {
		for _, state := range states {
			if state.Tier.Valid() {
				tiers[state.NodeKey] = state.Tier
			}
		}
	}
	out := make(map[domain.NodeKey]time.Duration, len(landings))
	for _, l := range landings {
		if l.LandingNodeKey != "" {
			out[l.LandingNodeKey] = nodeAccessSampleTTL(tiers[l.LandingNodeKey])
		}
	}
	return out
}

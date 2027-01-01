package runtime

import (
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func candidateHealth(ewma float64) domain.NodeAccessPathHealth {
	lat := int64(ewma)
	now := time.Now().UTC()
	return domain.NodeAccessPathHealth{
		State:        domain.HealthHealthy,
		LatencyMS:    &lat,
		EWMAms:       ewma,
		P95ms:        ewma,
		SampleCount:  10,
		SuccessCount: 10,
		Source:       "active",
		CheckedAt:    &now,
		UpdatedAt:    now,
	}
}

// testPath builds an active node-access path fixture whose content Tag and
// RelayNodeKey are derived from Hops, so fixtures can never disagree about a
// path's identity. RelayNodeKey is empty for a direct [L] path and Hops[0] for
// a two-hop [R, L] path.
func testPath(landing domain.NodeKey, hops ...domain.NodeKey) domain.NodeAccessPath {
	relay := domain.NodeKey("")
	rank := 2
	if len(hops) == 2 {
		relay = hops[0]
		rank = 1
	}
	return domain.NodeAccessPath{
		LandingNodeKey: landing,
		RelayNodeKey:   relay,
		Hops:           append([]domain.NodeKey(nil), hops...),
		Tag:            domain.PathTerminalTag(hops),
		Active:         true,
		ScanRank:       rank,
	}
}

// inactivePath marks a fixture path inactive.
func inactivePath(p domain.NodeAccessPath) domain.NodeAccessPath {
	p.Active = false
	return p
}

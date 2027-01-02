package runtime

import (
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// pathSample is one node-access path measurement for fixtures. The simplified
// health model carries latency_ms/checked_at on the path rows themselves (the
// removed path-health index and its EWMA/P95/sample counters are gone).
type pathSample struct {
	latency int64
	at      time.Time
}

func candidateHealth(ewma float64) pathSample {
	return pathSample{latency: int64(ewma), at: time.Now().UTC()}
}

func candidateHealthAt(ewma float64, at time.Time) pathSample {
	return pathSample{latency: int64(ewma), at: at}
}

func freshSampleAt(lat int64, at time.Time) pathSample {
	return pathSample{latency: lat, at: at}
}

// sampledPath attaches a measured latency/checked_at sample to a path fixture.
func sampledPath(p domain.NodeAccessPath, s pathSample) domain.NodeAccessPath {
	v := s.latency
	at := s.at
	p.LatencyMS = &v
	p.CheckedAt = &at
	return p
}

// testSetPathSamples republishes the current policy with the given path samples
// applied to matching path tags. In the new model a path sample lives on the
// policy's path row, so publishing it replaces the removed SetPathHealth /
// UpdatePathHealth index updates.
func testSetPathSamples(m *Manager, samples map[string]pathSample) {
	p := m.Policy()
	landings := make([]domain.NodeAccessLanding, len(p.NodeAccessLandings))
	for i, l := range p.NodeAccessLandings {
		paths := make([]domain.NodeAccessPath, len(l.Paths))
		for j, cand := range l.Paths {
			if s, ok := samples[cand.Tag]; ok {
				cand = sampledPath(cand, s)
			}
			paths[j] = cand
		}
		l.Paths = paths
		landings[i] = l
	}
	p.NodeAccessLandings = landings
	m.SetPolicy(p)
}

// downHealth builds a health row inside its disabled_until window (the new
// model's only "down" state: two failures set disabled_until on the ladder).
func downHealth(at time.Time) domain.Health {
	until := at.Add(time.Hour)
	return domain.Health{FailStreak: 2, DisabledUntil: &until}
}

// testPath builds an active node-access path fixture whose content Tag and
// RelayNodeKey are derived from Hops, so fixtures can never disagree about a
// path's identity. RelayNodeKey is empty for a direct [L] path and Hops[0] for
// a two-hop [R, L] path.
func testPath(landing domain.NodeKey, hops ...domain.NodeKey) domain.NodeAccessPath {
	var relay domain.NodeKey
	if len(hops) > 1 {
		relay = hops[0]
	}
	return domain.NodeAccessPath{
		LandingNodeKey: landing,
		RelayNodeKey:   relay,
		Hops:           append([]domain.NodeKey(nil), hops...),
		Tag:            domain.PathTerminalTag(hops),
		Active:         true,
	}
}

// inactivePath marks a fixture path inactive.
func inactivePath(p domain.NodeAccessPath) domain.NodeAccessPath {
	p.Active = false
	return p
}

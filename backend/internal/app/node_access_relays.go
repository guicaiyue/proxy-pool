package app

import "github.com/guicaiyue/proxy-pool/backend/internal/domain"

func directPath(landing domain.NodeKey) domain.NodeAccessPath {
	hops := []domain.NodeKey{landing}
	return domain.NodeAccessPath{LandingNodeKey: landing, Hops: hops, Tag: domain.PathTerminalTag(hops), Active: true}
}

// Always measure the entire pool. Only winners may trim the measured set.
func relayPaths(landing domain.NodeKey, relays []domain.NodeKey) []domain.NodeAccessPath {
	if landing == "" {
		return []domain.NodeAccessPath{}
	}
	out := make([]domain.NodeAccessPath, 0, len(relays)+1)
	out = append(out, directPath(landing))
	for _, relay := range relays {
		if relay == landing || relay == "" {
			continue
		}
		hops := []domain.NodeKey{relay, landing}
		out = append(out, domain.NodeAccessPath{
			LandingNodeKey: landing,
			RelayNodeKey:   relay,
			Hops:           hops,
			Tag:            domain.PathTerminalTag(hops),
			Active:         true,
		})
	}
	return out
}

package app

import (
	"sort"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// rankNodeChainRelays ranks valid transit candidate nodes by node health prior
// (health latency, or 1e9 when down/unknown) and breaks ties by node key. It
// returns at most nodeChainNodePoolSize keys and does not exclude any landing;
// callers building candidates for a landing skip that landing when consuming
// the list. Managed chains have an empty filter, so filters do not apply here.
func rankNodeChainRelays(configs []domain.NodeConfig, health domain.HealthIndex) []domain.NodeKey {
	type relayNode struct {
		key   domain.NodeKey
		prior float64
	}
	pool := make([]relayNode, 0, len(configs))
	for _, cfg := range configs {
		if !nodeChainNodeValid(cfg) {
			continue
		}
		pool = append(pool, relayNode{key: cfg.Key, prior: nodeChainNodePrior(cfg.Key, health)})
	}
	sort.Slice(pool, func(i, j int) bool {
		if pool[i].prior != pool[j].prior {
			return pool[i].prior < pool[j].prior
		}
		return pool[i].key < pool[j].key
	})
	if len(pool) > nodeChainNodePoolSize {
		pool = pool[:nodeChainNodePoolSize]
	}
	out := make([]domain.NodeKey, len(pool))
	for i, n := range pool {
		out[i] = n.key
	}
	return out
}

// nodeAccessPathsFromRelays builds the active path set for a landing from an
// already ranked relay list: the direct [landing] path first, followed by up
// to domain.NodeAccessCandidateLimit-1 [relay, landing] paths skipping the
// landing itself. Tag and RelayNodeKey are derived from Hops; Active is true.
func nodeAccessPathsFromRelays(landing domain.NodeKey, relays []domain.NodeKey) []domain.NodeAccessPath {
	if landing == "" {
		return []domain.NodeAccessPath{}
	}
	out := make([]domain.NodeAccessPath, 0, domain.NodeAccessCandidateLimit)
	add := func(hops []domain.NodeKey) {
		var relay domain.NodeKey
		if len(hops) == 2 {
			relay = hops[0]
		}
		out = append(out, domain.NodeAccessPath{
			LandingNodeKey: landing,
			RelayNodeKey:   relay,
			Hops:           hops,
			Tag:            domain.PathTerminalTag(hops),
			Active:         true,
		})
	}
	add([]domain.NodeKey{landing})
	for _, relay := range relays {
		if len(out) >= domain.NodeAccessCandidateLimit {
			break
		}
		if relay == landing || relay == "" {
			continue
		}
		add([]domain.NodeKey{relay, landing})
	}
	return out
}

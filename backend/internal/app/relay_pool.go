package app

import (
	"sort"
	"sync"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

const relayPoolMaxSize = 16

// relayPool is the ordered set of fastest currently usable nodes measured by
// target_health.latency_ms. Membership is recomputed from current health on
// each update (no incumbency, bad-streak retention or tightening state).
// Its zero value is ready to use. Do not copy it after first use.
type relayPool struct {
	mu     sync.Mutex
	keys   []domain.NodeKey
	prefix map[domain.NodeKey][]domain.NodeKey
}

// update selects up to settings.RelayPoolSize usable nodes with a measured
// target_health.latency_ms, ordered by latency ascending (ties by key).
func (p *relayPool) update(configs []domain.NodeConfig, health domain.HealthIndex, prefixes map[domain.NodeKey][]domain.NodeKey, settings domain.Settings, now time.Time) []domain.NodeKey {
	size := settings.RelayPoolSize
	if size <= 0 {
		size = domain.DefaultSettings().RelayPoolSize
	}
	size = min(max(size, 1), relayPoolMaxSize)

	type member struct {
		key domain.NodeKey
		ms  int64
	}
	pool := make([]member, 0, len(configs))
	seen := make(map[domain.NodeKey]bool, len(configs))
	for _, cfg := range configs {
		key := cfg.Key
		if seen[key] || !nodeAccessEligible(cfg) || !health.UsableAt(key, now) {
			continue
		}
		h, ok := health[key]
		if !ok || h.LatencyMS == nil {
			continue
		}
		seen[key] = true
		pool = append(pool, member{key: key, ms: *h.LatencyMS})
	}
	sort.Slice(pool, func(i, j int) bool {
		if pool[i].ms != pool[j].ms {
			return pool[i].ms < pool[j].ms
		}
		return pool[i].key < pool[j].key
	})
	if len(pool) > size {
		pool = pool[:size]
	}
	keys := make([]domain.NodeKey, 0, len(pool))
	pref := make(map[domain.NodeKey][]domain.NodeKey, len(pool))
	for _, m := range pool {
		keys = append(keys, m.key)
		p := prefixes[m.key]
		if len(p) == 0 || p[len(p)-1] != m.key {
			p = []domain.NodeKey{m.key}
		}
		pref[m.key] = append([]domain.NodeKey(nil), p...)
	}
	p.mu.Lock()
	p.keys = keys
	p.prefix = pref
	p.mu.Unlock()
	return append([]domain.NodeKey(nil), keys...)
}

func (p *relayPool) members() []domain.NodeKey {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]domain.NodeKey(nil), p.keys...)
}

// snapshot returns pool member keys and their best-path prefixes atomically.
func (p *relayPool) snapshot() ([]domain.NodeKey, map[domain.NodeKey][]domain.NodeKey) {
	p.mu.Lock()
	defer p.mu.Unlock()
	keys := append([]domain.NodeKey(nil), p.keys...)
	prefixes := make(map[domain.NodeKey][]domain.NodeKey, len(p.prefix))
	for k, v := range p.prefix {
		prefixes[k] = append([]domain.NodeKey(nil), v...)
	}
	return keys, prefixes
}

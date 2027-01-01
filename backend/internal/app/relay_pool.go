package app

import (
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

const relayPoolMaxSize = 16

// relayPool keeps an ordered list of relay incumbents. A healthy candidate
// only fills a vacancy; it cannot change the order or evict an incumbent.
// Samples never expire by age; every cycle re-measures member paths.
// Its zero value is ready to use. Do not copy it after first use.
type relayPool struct {
	mu         sync.Mutex
	slots      []relayPoolSlot
	maxLatency int64
}

type relayPoolSlot struct {
	key     domain.NodeKey
	checked time.Time
	bad     bool
	// prefix is the member's current best-path hops ending at key, e.g. [Q] for
	// a direct member or [R1, Q] for a member optimized through R1. Appending a
	// landing L yields the relay chain [Q, L] or [R1, Q, L].
	prefix []domain.NodeKey
}

// update validates incumbents and fills vacancies from health, where health[k]
// is the current best-path health of node k (not necessarily its direct probe).
func (p *relayPool) update(configs []domain.NodeConfig, health domain.HealthIndex, prefixes map[domain.NodeKey][]domain.NodeKey, settings domain.Settings, now time.Time) []domain.NodeKey {
	size := settings.RelayPoolSize
	if size == 0 {
		size = domain.DefaultSettings().RelayPoolSize
	}
	size = min(max(size, 1), relayPoolMaxSize)
	maxLatency := int64(settings.RelayMaxLatencyMS)
	if maxLatency <= 0 {
		maxLatency = int64(domain.DefaultSettings().RelayMaxLatencyMS)
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	tightened := p.maxLatency != 0 && maxLatency < p.maxLatency
	p.maxLatency = maxLatency

	// Only validate configured incumbents on the full-pool path. The rest
	// of the catalog is not ranked until there is a vacancy.
	var present [relayPoolMaxSize]bool
	if len(p.slots) > 0 {
		for _, cfg := range configs {
			if i := slices.IndexFunc(p.slots, func(s relayPoolSlot) bool { return s.key == cfg.Key }); i >= 0 {
				present[i] = nodeAccessEligible(cfg)
			}
		}
	}
	kept := p.slots[:0]
	for i, slot := range p.slots {
		if len(kept) == size {
			break
		}
		h := health[slot.key]
		if !present[i] || !relayPoolFresh(h, now) {
			continue
		}
		if relayPoolQualifies(h, maxLatency) {
			if !h.CheckedAt.Before(slot.checked) {
				slot.checked, slot.bad = *h.CheckedAt, false
			}
			slot.prefix = prefixForSlot(prefixes, slot.key, slot.prefix)
		} else {
			if tightened {
				continue
			}
			// A repeated snapshot or a passive degradation without a new
			// timestamp does not advance the active failure count.
			if h.CheckedAt.After(slot.checked) {
				if slot.bad {
					continue
				}
				slot.checked, slot.bad = *h.CheckedAt, true
			}
		}
		kept = append(kept, slot)
	}
	p.slots = kept
	if vacancies := size - len(kept); vacancies > 0 {
		p.fill(configs, health, prefixes, vacancies, maxLatency, now)
	}
	return p.copyKeys()
}

func prefixForSlot(prefixes map[domain.NodeKey][]domain.NodeKey, key domain.NodeKey, fallback []domain.NodeKey) []domain.NodeKey {
	if pref := prefixes[key]; len(pref) > 0 && pref[len(pref)-1] == key {
		return slices.Clone(pref)
	}
	if len(fallback) > 0 && fallback[len(fallback)-1] == key {
		return slices.Clone(fallback)
	}
	return []domain.NodeKey{key}
}

type relayPoolCandidate struct {
	relayPoolSlot
	latency int64
}

// fill retains only the best vacancy-count candidates, not a sorted copy
// of all eligible nodes. The caller holds mu.
func (p *relayPool) fill(configs []domain.NodeConfig, health domain.HealthIndex, prefixes map[domain.NodeKey][]domain.NodeKey, vacancies int, maxLatency int64, now time.Time) {
	var buf [relayPoolMaxSize]relayPoolCandidate
	best := buf[:0]
	for _, cfg := range configs {
		key := cfg.Key
		h := health[key]
		if !relayPoolFresh(h, now) || !relayPoolQualifies(h, maxLatency) || !nodeAccessEligible(cfg) {
			continue
		}
		if slices.ContainsFunc(p.slots, func(s relayPoolSlot) bool { return s.key == key }) {
			continue
		}
		latency := *h.LatencyMS
		i := sort.Search(len(best), func(i int) bool {
			return best[i].latency > latency || (best[i].latency == latency && best[i].key >= key)
		})
		if i >= vacancies || (i < len(best) && best[i].key == key) {
			continue
		}
		if len(best) < vacancies {
			best = best[:len(best)+1]
		}
		copy(best[i+1:], best[i:])
		best[i] = relayPoolCandidate{relayPoolSlot{key: key, checked: *h.CheckedAt, prefix: prefixForSlot(prefixes, key, nil)}, latency}
	}
	for _, candidate := range best {
		p.slots = append(p.slots, candidate.relayPoolSlot)
	}
}

func relayPoolFresh(h domain.Health, now time.Time) bool {
	return (h.State == domain.HealthHealthy || h.State == domain.HealthDegraded) &&
		!h.Stale && h.CheckedAt != nil && !h.CheckedAt.IsZero() && !h.CheckedAt.After(now)
}

func relayPoolQualifies(h domain.Health, maxLatency int64) bool {
	return h.State == domain.HealthHealthy && h.LatencyMS != nil && *h.LatencyMS >= 0 && *h.LatencyMS < maxLatency
}

func (p *relayPool) members() []domain.NodeKey {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.copyKeys()
}

// snapshot returns pool member keys and their best-path prefixes atomically.
func (p *relayPool) snapshot() ([]domain.NodeKey, map[domain.NodeKey][]domain.NodeKey) {
	p.mu.Lock()
	defer p.mu.Unlock()
	keys := make([]domain.NodeKey, len(p.slots))
	prefixes := make(map[domain.NodeKey][]domain.NodeKey, len(p.slots))
	for i, s := range p.slots {
		keys[i] = s.key
		prefixes[s.key] = slices.Clone(s.prefix)
	}
	return keys, prefixes
}

// copyKeys requires mu and never returns internal storage.
func (p *relayPool) copyKeys() []domain.NodeKey {
	if len(p.slots) == 0 {
		return nil
	}
	keys := make([]domain.NodeKey, len(p.slots))
	for i, slot := range p.slots {
		keys[i] = slot.key
	}
	return keys
}

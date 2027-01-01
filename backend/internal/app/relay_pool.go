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
}

func (p *relayPool) update(configs []domain.NodeConfig, health domain.HealthIndex, settings domain.Settings, now time.Time) []domain.NodeKey {
	size := settings.RelayPoolSize
	if size == 0 {
		size = domain.DefaultSettings().RelayPoolSize
	}
	size = min(max(size, 1), relayPoolMaxSize)
	maxLatency := int64(settings.RelayMaxLatencyMS)
	if maxLatency <= 0 {
		maxLatency = int64(domain.DefaultSettings().RelayMaxLatencyMS)
	}
	// Scan-only mode: node health is refreshed by the 4h direct [L] measurement,
	// so the pool keeps evidence until the next scan plus margin.
	cutoff := now.Add(-domain.NodeAccessSampleTTLForScanInterval(time.Duration(settings.RelayScanIntervalS) * time.Second))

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
		if !present[i] || !relayPoolFresh(h, cutoff, now) {
			continue
		}
		if relayPoolQualifies(h, maxLatency) {
			if !h.CheckedAt.Before(slot.checked) {
				slot.checked, slot.bad = *h.CheckedAt, false
			}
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
		p.fill(configs, health, vacancies, maxLatency, cutoff, now)
	}
	return p.copyKeys()
}

type relayPoolCandidate struct {
	relayPoolSlot
	latency int64
}

// fill retains only the best vacancy-count candidates, not a sorted copy
// of all eligible nodes. The caller holds mu.
func (p *relayPool) fill(configs []domain.NodeConfig, health domain.HealthIndex, vacancies int, maxLatency int64, cutoff, now time.Time) {
	var buf [relayPoolMaxSize]relayPoolCandidate
	best := buf[:0]
	for _, cfg := range configs {
		key := cfg.Key
		h := health[key]
		if !relayPoolFresh(h, cutoff, now) || !relayPoolQualifies(h, maxLatency) || !nodeAccessEligible(cfg) {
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
		best[i] = relayPoolCandidate{relayPoolSlot{key: key, checked: *h.CheckedAt}, latency}
	}
	for _, candidate := range best {
		p.slots = append(p.slots, candidate.relayPoolSlot)
	}
}

func relayPoolFresh(h domain.Health, cutoff, now time.Time) bool {
	return (h.State == domain.HealthHealthy || h.State == domain.HealthDegraded) &&
		!h.Stale && h.CheckedAt != nil && !h.CheckedAt.IsZero() &&
		!h.CheckedAt.Before(cutoff) && !h.CheckedAt.After(now)
}

func relayPoolQualifies(h domain.Health, maxLatency int64) bool {
	return h.State == domain.HealthHealthy && h.LatencyMS != nil && *h.LatencyMS >= 0 && *h.LatencyMS < maxLatency
}

func (p *relayPool) members() []domain.NodeKey {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.copyKeys()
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

package app

import (
	"encoding/json"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

const (
	nodeChainNodePoolSize = 16
	nodeChainHopPenaltyMS = 50.0
	nodeChainUnknownMS    = 1e9
	nodeChainEWMAAlpha    = 0.3
)

type nodeChainPath struct {
	hops  []domain.NodeKey
	score float64
}

func nodeChainNodeValid(cfg domain.NodeConfig) bool {
	protocol, server, port := cfg.Protocol, cfg.Server, cfg.Port
	if cfg.Config != nil {
		if protocol == "" {
			if v, ok := cfg.Config["type"].(string); ok {
				protocol = v
			}
		}
		if server == "" {
			if v, ok := cfg.Config["server"].(string); ok {
				server = v
			}
		}
		if port == 0 {
			port = nodeChainConfigInt(cfg.Config["server_port"])
		}
	}
	return strings.TrimSpace(protocol) != "" && strings.TrimSpace(server) != "" && port > 0 && port <= 65535
}

func nodeChainConfigInt(v any) int {
	switch n := v.(type) {
	case int:
		return n
	case int64:
		return int(n)
	case float64:
		return int(n)
	case uint16:
		return int(n)
	case json.Number:
		if i, err := n.Int64(); err == nil {
			return int(i)
		}
	case string:
		if i, err := strconv.Atoi(strings.TrimSpace(n)); err == nil {
			return i
		}
	default:
		return 0
	}
	return 0
}

func nodeChainNodeMatches(cfg domain.NodeConfig, filter domain.Filter) bool {
	route := domain.NodeRoute{
		Key:         cfg.Key,
		Protocol:    cfg.Protocol,
		Country:     cfg.Country,
		ExitCountry: cfg.ExitCountry,
		ExitIP:      cfg.ExitIP,
		SourceIDs:   cfg.SourceIDs,
		Tags:        cfg.Tags,
		Disabled:    cfg.Disabled,
	}
	// Unknown health is usable for Filter.Matches, so the filter only decides
	// membership; actual health is a separate prior/runtime gate. Node-chain
	// filters carry no quality-tier axis (it is entry-only), so no tier is
	// passed.
	return filter.Matches(route, domain.Health{State: domain.HealthUnknown}, 0)
}

func nodeChainNodePrior(key domain.NodeKey, health domain.HealthIndex) float64 {
	h, ok := health[key]
	if !ok || h.State == domain.HealthDown {
		return nodeChainUnknownMS
	}
	if h.LatencyMS != nil && *h.LatencyMS >= 0 {
		return float64(*h.LatencyMS)
	}
	return nodeChainUnknownMS
}

func nodeChainContains(hops []domain.NodeKey, key domain.NodeKey) bool {
	for _, h := range hops {
		if h == key {
			return true
		}
	}
	return false
}

func sortNodeChainPaths(paths []nodeChainPath) {
	sort.Slice(paths, func(i, j int) bool {
		if paths[i].score != paths[j].score {
			return paths[i].score < paths[j].score
		}
		return nodeChainHopsLess(paths[i].hops, paths[j].hops)
	})
}

func nodeChainHopsLess(a, b []domain.NodeKey) bool {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			return a[i] < b[i]
		}
	}
	return len(a) < len(b)
}

func sameNodeChainHops(a, b []domain.NodeKey) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func nodeRoutesFromConfigs(configs []domain.NodeConfig) []domain.NodeRoute {
	out := make([]domain.NodeRoute, 0, len(configs))
	for _, cfg := range configs {
		out = append(out, domain.NodeRoute{
			Key:         cfg.Key,
			Protocol:    cfg.Protocol,
			Country:     cfg.Country,
			ExitCountry: cfg.ExitCountry,
			ExitIP:      cfg.ExitIP,
			SourceIDs:   cfg.SourceIDs,
			Tags:        cfg.Tags,
			Disabled:    cfg.Disabled,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

func pathHealthFromCandidates(candidates []domain.ChainCandidate) domain.PathHealthIndex {
	idx := make(domain.PathHealthIndex, len(candidates))
	for _, c := range candidates {
		idx[c.PathKey] = c.Health
	}
	return idx
}

func selectNodeAccessHopsAt(candidates []domain.ChainCandidate, pathHealth domain.PathHealthIndex, routes []domain.NodeRoute, health domain.HealthIndex, now time.Time, toleranceMS int, staleAfter time.Duration) []domain.NodeKey {
	landing := nodeChainLandingFromCandidates(candidates)
	if landing == "" {
		return []domain.NodeKey{}
	}
	chosen, ok := domain.SelectNodeAccessCandidate(candidates, pathHealth, routes, health, landing, domain.NodeChainSelection{}, now, toleranceMS, staleAfter)
	if !ok {
		return []domain.NodeKey{}
	}
	return append([]domain.NodeKey(nil), chosen.Hops...)
}

func nodeChainHopsForEvent(hops []domain.NodeKey) []string {
	out := make([]string, 0, len(hops))
	for _, h := range hops {
		out = append(out, string(h))
	}
	return out
}

// applyChainCandidateProbe folds one end-to-end probe outcome into a candidate
// path's rolling health snapshot.
func applyChainCandidateProbe(old domain.ChainCandidateHealth, outcome ProbeOutcome, at time.Time, policy domain.ProbePolicy) domain.ChainCandidateHealth {
	h := old
	if h.State == "" {
		h.State = domain.HealthUnknown
	}
	h.CheckedAt = &at
	h.UpdatedAt = at
	h.Stale = false
	h.Source = "active"
	sample := domain.ChainCandidateSample{At: at, OK: outcome.OK}
	if outcome.OK {
		lat := outcome.LatencyMS
		sample.LatencyMS = lat
		if h.SampleCount > 0 && h.EWMAms > 0 {
			if old.LatencyMS != nil {
				delta := math.Abs(float64(lat - *old.LatencyMS))
				h.JitterMS = nodeChainEWMAAlpha*delta + (1-nodeChainEWMAAlpha)*h.JitterMS
			}
			h.EWMAms = nodeChainEWMAAlpha*float64(lat) + (1-nodeChainEWMAAlpha)*h.EWMAms
		} else {
			h.EWMAms = float64(lat)
			h.JitterMS = 0
		}
		h.LatencyMS = &lat
		h.SuccessCount++
		h.ConsecutiveFailures = 0
		h.State = domain.HealthHealthy
		h.LastError = ""
		h.CooldownUntil = nil
		h.SampleCount++
		h.RecentSamples = domain.AppendChainCandidateSample(h.RecentSamples, sample)
		h.P95ms = domain.CandidateP95MS(h.RecentSamples)
		return h
	}
	h.RecentSamples = domain.AppendChainCandidateSample(h.RecentSamples, sample)
	h.P95ms = domain.CandidateP95MS(h.RecentSamples)
	h.LatencyMS = nil
	h.FailureCount++
	h.ConsecutiveFailures++
	h.LastError = outcome.Error
	h.SampleCount++
	if h.ConsecutiveFailures >= policy.DownAfter {
		h.State = domain.HealthDown
		base := domain.DefaultProbePolicy()
		until := at.Add(domain.NextCooldown(h.ConsecutiveFailures, policy.DownAfter, base.CooldownBase, base.CooldownMax))
		h.CooldownUntil = &until
	} else {
		h.State = domain.HealthDegraded
		h.CooldownUntil = nil
	}
	return h
}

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

const nodeAccessEWMAAlpha = 0.3

// Account bindings can retain a node after its last source disappears. Do
// not use such nodes as automatic landings or shared relays.
func nodeAccessEligible(cfg domain.NodeConfig) bool {
	if cfg.Key == "" || cfg.Disabled || len(cfg.SourceIDs) == 0 {
		return false
	}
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
			port = nodeAccessConfigInt(cfg.Config["server_port"])
		}
	}
	return strings.TrimSpace(protocol) != "" && strings.TrimSpace(server) != "" && port > 0 && port <= 65535
}

func nodeAccessConfigInt(v any) int {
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

func nodeAccessHopsForEvent(hops []domain.NodeKey) []string {
	out := make([]string, 0, len(hops))
	for _, h := range hops {
		out = append(out, string(h))
	}
	return out
}

// applyNodeAccessPathProbe folds one end-to-end probe outcome into a candidate
// path's rolling health snapshot.
func applyNodeAccessPathProbe(old domain.NodeAccessPathHealth, outcome ProbeOutcome, at time.Time, policy domain.ProbePolicy) domain.NodeAccessPathHealth {
	h := old
	if h.State == "" {
		h.State = domain.HealthUnknown
	}
	h.CheckedAt = &at
	h.UpdatedAt = at
	h.Stale = false
	h.Source = "active"
	sample := domain.NodeAccessPathSample{At: at, OK: outcome.OK}
	if outcome.OK {
		lat := outcome.LatencyMS
		sample.LatencyMS = lat
		if h.SampleCount > 0 && h.EWMAms > 0 {
			if old.LatencyMS != nil {
				delta := math.Abs(float64(lat - *old.LatencyMS))
				h.JitterMS = nodeAccessEWMAAlpha*delta + (1-nodeAccessEWMAAlpha)*h.JitterMS
			}
			h.EWMAms = nodeAccessEWMAAlpha*float64(lat) + (1-nodeAccessEWMAAlpha)*h.EWMAms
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
		h.RecentSamples = domain.AppendNodeAccessPathSample(h.RecentSamples, sample)
		h.P95ms = domain.CandidateP95MS(h.RecentSamples)
		return h
	}
	h.RecentSamples = domain.AppendNodeAccessPathSample(h.RecentSamples, sample)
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

// applyNodeAccessCandidateSample folds one end-to-end probe sample and applies
// the shared candidate cooldown rule used by candidate probe rounds and sweep
// sample reuse. source labels who produced the sample (active vs sweep).
func applyNodeAccessCandidateSample(old domain.NodeAccessPathHealth, outcome ProbeOutcome, at time.Time, policy domain.ProbePolicy, tierInterval, staleAfter time.Duration, source string) domain.NodeAccessPathHealth {
	next := applyNodeAccessPathProbe(old, outcome, at, policy)
	if !outcome.OK && next.ConsecutiveFailures > 0 {
		if cd := domain.NodeAccessCandidateCooldown(tierInterval, next.ConsecutiveFailures, staleAfter); cd > 0 {
			until := at.Add(cd)
			if next.CooldownUntil == nil || until.Before(*next.CooldownUntil) {
				next.CooldownUntil = &until
			}
		}
	}
	if source != "" {
		next.Source = source
	}
	return next
}

package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

const (
	autoChainNodePoolSize = 16
	autoChainHopPenaltyMS = 50.0
	autoChainUnknownMS    = 1e9
)

type autoChainPath struct {
	hops  []domain.NodeKey
	score float64
}

// replaceAutoChainCandidates generates and persists the current candidate
// paths for an auto chain. It returns whether the active candidate set
// changed (health-only changes do not count).
func replaceAutoChainCandidates(ctx context.Context, store Store, chain domain.Chain) (bool, error) {
	candidates, err := generateAutoChainCandidates(ctx, store, chain)
	if err != nil {
		return false, err
	}
	old, err := store.ListChainCandidates(ctx, chain.ID)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return false, err
		}
		return false, mapStoreErr(err)
	}
	changed := !sameAutoChainCandidates(old, candidates)
	// Auto candidate refreshes never touch candidates_updated_at; that field
	// records the last successful node candidate refresh only.
	if err := store.ReplaceChainCandidates(ctx, chain.ID, candidates, nil); err != nil {
		return false, mapStoreErr(err)
	}
	return changed, nil
}

func generateAutoChainCandidates(ctx context.Context, store Store, chain domain.Chain) ([]domain.ChainCandidate, error) {
	configs, err := store.ListNodeConfigs(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	health, err := store.GetHealthIndex(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	return buildAutoChainCandidates(chain, configs, health), nil
}

// buildAutoChainCandidates is the pure candidate generator. Node health is
// used only as a prior for ordering; the heuristic never claims to be a
// measured latency. The result is deterministic for the same inputs.
func buildAutoChainCandidates(chain domain.Chain, configs []domain.NodeConfig, health domain.HealthIndex) []domain.ChainCandidate {
	chain = chain.Normalize()
	if chain.Mode != domain.ChainModeAuto {
		return []domain.ChainCandidate{}
	}
	type poolNode struct {
		key   domain.NodeKey
		prior float64
	}
	pool := make([]poolNode, 0, len(configs))
	for _, cfg := range configs {
		if !autoChainNodeValid(cfg) || !autoChainNodeMatches(cfg, chain.Filter) {
			continue
		}
		pool = append(pool, poolNode{key: cfg.Key, prior: autoChainNodePrior(cfg.Key, health)})
	}
	sort.Slice(pool, func(i, j int) bool {
		if pool[i].prior != pool[j].prior {
			return pool[i].prior < pool[j].prior
		}
		return pool[i].key < pool[j].key
	})
	if len(pool) > autoChainNodePoolSize {
		pool = pool[:autoChainNodePoolSize]
	}
	if len(pool) == 0 {
		return []domain.ChainCandidate{}
	}

	minHops := chain.MinHops
	if minHops < 1 {
		minHops = 1
	}
	maxHops := chain.MaxHops
	if maxHops < minHops {
		maxHops = minHops
	}
	if maxHops > domain.MaxChainHops {
		maxHops = domain.MaxChainHops
	}
	limit := chain.CandidateLimit
	if limit < 2 {
		limit = 2
	}
	if limit > 32 {
		limit = 32
	}
	beamWidth := limit * 2
	if beamWidth < 8 {
		beamWidth = 8
	}

	beam := make([]autoChainPath, 0, len(pool))
	for _, n := range pool {
		beam = append(beam, autoChainPath{hops: []domain.NodeKey{n.key}, score: n.prior})
	}
	all := make([]autoChainPath, 0)
	if minHops <= 1 {
		all = append(all, beam...)
	}
	for depth := 2; depth <= maxHops; depth++ {
		next := make([]autoChainPath, 0, len(beam)*len(pool))
		for _, p := range beam {
			for _, n := range pool {
				if autoChainContains(p.hops, n.key) {
					continue
				}
				hops := append(append([]domain.NodeKey(nil), p.hops...), n.key)
				next = append(next, autoChainPath{
					hops:  hops,
					score: p.score + n.prior + autoChainHopPenaltyMS,
				})
			}
		}
		sortAutoChainPaths(next)
		if len(next) > beamWidth {
			next = next[:beamWidth]
		}
		beam = next
		if depth >= minHops {
			all = append(all, beam...)
		}
		if len(beam) == 0 {
			break
		}
	}
	sortAutoChainPaths(all)
	if len(all) > limit {
		all = all[:limit]
	}

	out := make([]domain.ChainCandidate, 0, len(all))
	for i, p := range all {
		out = append(out, domain.ChainCandidate{
			ChainID: chain.ID,
			Slot:    i,
			Hops:    p.hops,
			PathKey: autoChainPathKey(p.hops),
			Active:  true,
		})
	}
	return out
}

func autoChainNodeValid(cfg domain.NodeConfig) bool {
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
			port = autoChainConfigInt(cfg.Config["server_port"])
		}
	}
	return strings.TrimSpace(protocol) != "" && strings.TrimSpace(server) != "" && port > 0 && port <= 65535
}

func autoChainConfigInt(v any) int {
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

func autoChainNodeMatches(cfg domain.NodeConfig, filter domain.Filter) bool {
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
	// membership; actual health is a separate prior/runtime gate. Chain filters
	// carry no quality-tier axis (it is entry-only), so no tier is passed.
	return filter.Matches(route, domain.Health{State: domain.HealthUnknown}, 0)
}

func autoChainNodePrior(key domain.NodeKey, health domain.HealthIndex) float64 {
	h, ok := health[key]
	if !ok || h.State == domain.HealthDown {
		return autoChainUnknownMS
	}
	if h.LatencyMS != nil && *h.LatencyMS >= 0 {
		return float64(*h.LatencyMS)
	}
	return autoChainUnknownMS
}

func autoChainContains(hops []domain.NodeKey, key domain.NodeKey) bool {
	for _, h := range hops {
		if h == key {
			return true
		}
	}
	return false
}

func sortAutoChainPaths(paths []autoChainPath) {
	sort.Slice(paths, func(i, j int) bool {
		if paths[i].score != paths[j].score {
			return paths[i].score < paths[j].score
		}
		return autoChainHopsLess(paths[i].hops, paths[j].hops)
	})
}

func autoChainHopsLess(a, b []domain.NodeKey) bool {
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

func autoChainPathKey(hops []domain.NodeKey) string {
	h := sha256.New()
	for _, hop := range hops {
		_, _ = h.Write([]byte(hop))
		_, _ = h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func sameAutoChainCandidates(a, b []domain.ChainCandidate) bool {
	if len(a) != len(b) {
		return false
	}
	ac := append([]domain.ChainCandidate(nil), a...)
	bc := append([]domain.ChainCandidate(nil), b...)
	sort.Slice(ac, func(i, j int) bool { return ac[i].Slot < ac[j].Slot })
	sort.Slice(bc, func(i, j int) bool { return bc[i].Slot < bc[j].Slot })
	for i := range ac {
		if ac[i].Slot != bc[i].Slot || ac[i].PathKey != bc[i].PathKey || !sameAutoChainHops(ac[i].Hops, bc[i].Hops) {
			return false
		}
	}
	return true
}

func sameAutoChainHops(a, b []domain.NodeKey) bool {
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

func selectAutoChainHopsAt(candidates []domain.ChainCandidate, pathHealth domain.PathHealthIndex, routes []domain.NodeRoute, health domain.HealthIndex, now time.Time, toleranceMS int, staleAfter time.Duration) []domain.NodeKey {
	chosen, ok := domain.PickAutoChainCandidateAt(candidates, pathHealth, routes, health, "", toleranceMS, now, staleAfter)
	if !ok {
		return []domain.NodeKey{}
	}
	return append([]domain.NodeKey(nil), chosen.Hops...)
}

package app

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// RelayOverview lists the published relay pool, not potential relay candidates.
type RelayOverview struct {
	Items []RelayItem `json:"items"`
}

// RelayItem is the public operational view. It contains no outbound config.
type RelayItem struct {
	NodeKey           domain.NodeKey     `json:"node_key"`
	Name              string             `json:"name"`
	Country           string             `json:"country"`
	State             domain.HealthState `json:"state"`
	LatencyMS         *int64             `json:"latency_ms"`
	UsageCount        int64              `json:"usage_count"`
	ActiveConnections int64              `json:"active_connections"`
	LandingCount      int                `json:"landing_count"`
	LandingKeys       []domain.NodeKey   `json:"landing_keys"`
}

// RelayUsage holds process-local counters for successful business dials.
type RelayUsage struct {
	UsageCount        int64
	ActiveConnections int64
}

// RelayUsageSource is an optional runtime capability independent of routing.
type RelayUsageSource interface {
	RelayUsage(keys []domain.NodeKey) map[domain.NodeKey]RelayUsage
}

// Relays reads the actual relay members and current effective landing paths.
func (a *App) Relays(ctx context.Context) (RelayOverview, error) {
	members := a.NodeAccess.relayMembers()
	result := RelayOverview{Items: make([]RelayItem, 0, len(members))}
	if len(members) == 0 {
		return result, nil
	}
	var view RoutingView
	if source, ok := a.engine.(RoutingViewSource); ok {
		view = source.RoutingView()
	}
	var usage map[domain.NodeKey]RelayUsage
	if source, ok := a.engine.(RelayUsageSource); ok {
		usage = source.RelayUsage(members)
	}
	landings := selectedRelayLandings(view)
	for _, key := range members {
		item := RelayItem{NodeKey: key, State: domain.HealthUnknown, LandingKeys: landings[key]}
		if item.LandingKeys == nil {
			item.LandingKeys = []domain.NodeKey{}
		}
		item.LandingCount = len(item.LandingKeys)
		item.UsageCount = usage[key].UsageCount
		item.ActiveConnections = usage[key].ActiveConnections
		node, err := a.store.GetNode(ctx, key)
		if err != nil && !errors.Is(err, domain.ErrNotFound) {
			return RelayOverview{}, mapStoreErr(err)
		}
		// The node may have disappeared concurrently after reading membership.
		item.Name, item.Country = node.Name, node.Country
		health, ok := view.Health[key]
		if !ok {
			health = node.Health
		}
		// Pool admission and retention evaluate the member's current best-path
		// health (landing aggregate health), so the overview shows the same
		// latency/state that keeps the member in the pool.
		if l, lerr := a.store.GetNodeAccessLanding(ctx, key); lerr == nil && (l.Health.CheckedAt != nil || l.Health.LatencyMS != nil || l.Health.State == domain.HealthHealthy || l.Health.State == domain.HealthDown || l.Health.State == domain.HealthDegraded) {
			health = l.Health
		}
		if health.State != "" {
			item.State = health.State
		}
		item.LatencyMS = health.LatencyMS
		result.Items = append(result.Items, item)
	}
	return result, nil
}

func selectedRelayLandings(view RoutingView) map[domain.NodeKey][]domain.NodeKey {
	landings := make(map[domain.NodeKey][]domain.NodeKey)
	if !view.Loaded {
		return landings
	}
	for landing, path := range view.Effective {
		if !path.Known || !path.Usable || !path.Transit {
			continue
		}
		// Effective observations carry the content tag rather than the hops.
		prefix, ok := strings.CutPrefix(path.Tag, "p:")
		if !ok {
			continue
		}
		parts := strings.Split(prefix, "/")
		if len(parts) < 2 || parts[len(parts)-1] != string(landing) {
			continue
		}
		// Every transit hop carries traffic to this landing (e.g. R1 and X for
		// p:<R1>/<X>/<L>); credit each distinct relay node once.
		seen := map[domain.NodeKey]bool{}
		for _, hop := range parts[:len(parts)-1] {
			key := domain.NodeKey(hop)
			if key == "" || key == landing || seen[key] {
				continue
			}
			seen[key] = true
			landings[key] = append(landings[key], landing)
		}
	}
	for _, keys := range landings {
		slices.Sort(keys)
	}
	return landings
}

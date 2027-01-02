package app

import (
	"encoding/json"
	"sort"
	"strconv"
	"strings"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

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

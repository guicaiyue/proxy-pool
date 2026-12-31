package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// BuildSpec compiles the desired engine generation from the current policy and
// node catalog. It is deterministic and side-effect free:
//
//   - Every enabled (non-disabled) node becomes an outbound tagged
//     "n:<node_key>". Nodes whose outbound fails ValidateOutbound are skipped
//     so one bad node cannot poison the whole generation.
//   - Every node-access landing shares hop 0 of each active path through the
//     node outbound n:<hops[0]> and gets one dedicated outbound per hop i>=1,
//     tagged by path content p:<hops[0]>/.../<hops[i]> with detour to hop i-1's
//     tag (so [L] emits no candidate outbound and [R, L] emits only p:<R>/<L>
//     with detour n:<R>). Tags shared by multiple paths (common path prefixes)
//     are emitted once; two different specs for the same tag are a program
//     error and fail the build. Only active paths whose last hop equals the
//     landing node, whose prefix never repeats it and whose tag matches the
//     hops' terminal tag are built. Paths whose hops are missing, disabled,
//     invalid, contain "/" or an empty key, or fail outbound validation are
//     omitted (routing then falls back to the direct path or reports
//     no_available_node / target_unavailable).
//   - BuilderVersion / SingBoxVersion come from the engine builder and
//     participate in the hash.
func (m *Manager) BuildSpec(input app.EngineInput) (domain.EngineSpec, error) {
	if m.builder == nil {
		return domain.EngineSpec{}, codedError(app.CodeEngineBuildFailed, "no engine builder configured", nil)
	}
	spec := domain.EngineSpec{
		BuilderVersion: m.builder.BuilderVersion(),
		SingBoxVersion: m.builder.SingBoxVersion(),
	}
	settings := domain.DefaultSettings()
	if input.Settings != nil {
		settings = *input.Settings
	}
	dnsCfg, err := domain.NormalizeDNSConfig(settings.DNSServers, settings.DNSStrategy, settings.DNSDisableCache, settings.DNSTimeoutMS)
	if err != nil {
		return domain.EngineSpec{}, codedError(app.CodeEngineBuildFailed, "invalid dns config: "+err.Error(), err)
	}
	spec.DNS = dnsCfg
	globalResolvers, err := domain.NormalizeDNSServers(settings.DNSServers)
	if err != nil {
		return domain.EngineSpec{}, codedError(app.CodeEngineBuildFailed, "invalid dns servers: "+err.Error(), err)
	}
	globalTag := domain.LocalDNSTag
	if len(globalResolvers) > 0 {
		globalTag = globalResolvers[0].Tag
	}

	nodes := make(map[domain.NodeKey]domain.NodeConfig, len(input.Nodes))
	keys := make([]domain.NodeKey, 0, len(input.Nodes))
	for _, n := range input.Nodes {
		if _, dup := nodes[n.Key]; !dup {
			keys = append(keys, n.Key)
		}
		nodes[n.Key] = n
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })

	valid := make(map[domain.NodeKey]domain.NodeConfig, len(keys))
	resolverTag := make(map[domain.NodeKey]string, len(keys))
	outbounds := make([]domain.OutboundSpec, 0, len(keys))
	for _, key := range keys {
		n := nodes[key]
		if n.Disabled {
			continue
		}
		tag := globalTag
		if len(n.DNSServers) > 0 {
			parsed, perr := domain.NormalizeDNSServers(n.DNSServers)
			if perr != nil {
				return domain.EngineSpec{}, codedError(app.CodeEngineBuildFailed, "node "+string(key)+" dns config: "+perr.Error(), perr)
			}
			if len(parsed) > 0 {
				tag = parsed[0].Tag
				addDNSServers(&spec.DNS, parsed)
			}
		}
		ob, ok := nodeOutbound(n, NodeTag(key), "", spec.DNS, tag)
		if !ok {
			continue
		}
		if err := m.builder.ValidateOutbound(context.Background(), ob); err != nil {
			continue
		}
		valid[key] = n
		resolverTag[key] = tag
		outbounds = append(outbounds, ob)
	}

	// Entries and accounts no longer reference paths explicitly; every
	// node-access landing's active paths are still built so transparent node
	// access keeps working. Landings are sorted by landing node key and paths
	// by content tag so the emitted outbound order (and therefore the engine
	// hash) is deterministic regardless of policy input order.
	landings := append([]domain.NodeAccessLanding(nil), input.Policy.NodeAccessLandings...)
	sort.Slice(landings, func(i, j int) bool { return landings[i].LandingNodeKey < landings[j].LandingNodeKey })

	candidateOutboundsSeen := make(map[string]domain.OutboundSpec)
	for _, l := range landings {
		if l.LandingNodeKey == "" {
			continue
		}
		paths := append([]domain.NodeAccessPath(nil), l.Paths...)
		sort.Slice(paths, func(i, j int) bool { return paths[i].Tag < paths[j].Tag })
		for _, cand := range paths {
			if !cand.Active || len(cand.Hops) == 0 {
				continue
			}
			if err := domain.ValidateNodeAccessPath(l.LandingNodeKey, cand.RelayNodeKey, cand.Tag, cand.Hops); err != nil {
				continue
			}
			if hops, ok := candidateOutbounds(cand, valid, resolverTag, globalTag, spec.DNS); ok {
				for _, ob := range hops {
					if prev, dup := candidateOutboundsSeen[ob.Tag]; dup {
						if !reflect.DeepEqual(prev, ob) {
							return domain.EngineSpec{}, codedError(app.CodeEngineBuildFailed, "conflicting candidate outbound spec for tag "+ob.Tag, nil)
						}
						continue
					}
					candidateOutboundsSeen[ob.Tag] = ob
					outbounds = append(outbounds, ob)
				}
			}
		}
	}

	spec.Outbounds = outbounds
	canon, err := domain.CanonicalizeEngineSpec(spec)
	if err != nil {
		return domain.EngineSpec{}, err
	}
	return canon, nil
}

// candidateOutbounds builds the dedicated i>=1 outbounds of one candidate path,
// tagged by path content and detouring hop 1 through the shared n:<hops[0]> node
// outbound and hop i>1 through hop i-1's tag. It returns ok=false when any hop
// (including hop 0) is missing/invalid, yields an empty tag, or fails conversion.
func candidateOutbounds(cand domain.NodeAccessPath, valid map[domain.NodeKey]domain.NodeConfig, resolverTag map[domain.NodeKey]string, globalTag string, dns domain.EngineDNS) ([]domain.OutboundSpec, bool) {
	if len(cand.Hops) == 0 || domain.PathHopTag(cand.Hops, 0) == "" {
		return nil, false
	}
	hops := make([]domain.OutboundSpec, 0, len(cand.Hops)-1)
	for i, hopKey := range cand.Hops {
		n, ok := valid[hopKey]
		if !ok {
			return nil, false
		}
		if i == 0 {
			continue
		}
		detour := domain.PathHopTag(cand.Hops, i-1)
		tag := domain.PathHopTag(cand.Hops, i)
		if tag == "" || detour == "" {
			return nil, false
		}
		resolver := resolverTag[hopKey]
		if resolver == "" {
			resolver = globalTag
		}
		ob, ok := nodeOutbound(n, tag, detour, dns, resolver)
		if !ok {
			return nil, false
		}
		hops = append(hops, ob)
	}
	return hops, true
}

// nodeOutbound converts one node config into an outbound spec. Config keys
// that the spec carries explicitly (type/tag/server/server_port/detour) are
// stripped from Options so the two representations never diverge.
// addDNSServers appends servers whose tags are not yet present in cfg.
func addDNSServers(cfg *domain.EngineDNS, servers []domain.DNSServerSpec) {
	for _, srv := range servers {
		exists := false
		for _, cur := range cfg.Servers {
			if cur.Tag == srv.Tag {
				exists = true
				break
			}
		}
		if !exists {
			cfg.Servers = append(cfg.Servers, srv)
		}
	}
}

func nodeOutbound(n domain.NodeConfig, tag, detour string, dns domain.EngineDNS, resolver string) (domain.OutboundSpec, bool) {
	protocol := n.Protocol
	server := n.Server
	port := n.Port
	if n.Config != nil {
		if protocol == "" {
			if v, ok := n.Config["type"].(string); ok {
				protocol = v
			}
		}
		if server == "" {
			if v, ok := n.Config["server"].(string); ok {
				server = v
			}
		}
		if port == 0 {
			port = anyToInt(n.Config["server_port"])
		}
	}
	if protocol == "" || server == "" || port <= 0 || port > 65535 {
		return domain.OutboundSpec{}, false
	}
	var opts map[string]any
	if len(n.Config) > 0 {
		opts = make(map[string]any, len(n.Config))
		for k, v := range n.Config {
			switch k {
			case "type", "tag", "server", "server_port", "detour", "domain_resolver":
				continue
			}
			opts[k] = v
		}
	}
	if opts == nil {
		opts = make(map[string]any, 1)
	}
	opts["domain_resolver"] = dns.DomainResolverOptions(resolver)
	return domain.OutboundSpec{
		Tag:        tag,
		Type:       protocol,
		Server:     server,
		ServerPort: uint16(port),
		Detour:     detour,
		Options:    opts,
	}, true
}

func anyToInt(v any) int {
	switch x := v.(type) {
	case int:
		return x
	case int32:
		return int(x)
	case int64:
		return int(x)
	case uint16:
		return int(x)
	case uint32:
		return int(x)
	case uint64:
		return int(x)
	case float64:
		return int(x)
	case float32:
		return int(x)
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return int(i)
		}
		if f, err := x.Float64(); err == nil {
			return int(f)
		}
	case string:
		var i int
		if _, err := fmt.Sscanf(x, "%d", &i); err == nil {
			return i
		}
	}
	return 0
}

package runtime

import (
	"context"
	"encoding/json"
	"fmt"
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
//   - Every fixed chain referenced by an entry (mode=chain) or by a specify
//     account target gets one outbound per hop, tagged c:<chainID>:<i>, with
//     hop i>0 detouring through hop i-1. Every candidate path of an auto chain
//     gets outbounds tagged ac:<chainID>:<slot>:<i> with the same detour
//     chain (auto chains are prebuilt while enabled). A node chain is built
//     only when it is enabled and referenced, and only candidate paths whose
//     last hop equals the fixed landing node and whose prefix never repeats it
//     are built. Chains/candidates whose hops are missing, disabled, invalid,
//     or fail outbound validation are omitted (routing then reports
//     chain_unavailable / target_unavailable).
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

	// Collect chains referenced by entries (chain mode) or account targets.
	refs := make(map[int64]struct{})
	for _, e := range input.Policy.Entries {
		if e.ChainID != nil && *e.ChainID > 0 {
			refs[*e.ChainID] = struct{}{}
		}
	}
	for _, a := range input.Policy.Accounts {
		if a.Target != nil && a.Target.Kind == domain.TargetKindChain && a.Target.ChainID != nil && *a.Target.ChainID > 0 {
			refs[*a.Target.ChainID] = struct{}{}
		}
	}
	// Auto chains need their candidate outbounds in the engine even before an
	// entry or specify account references them, otherwise the chain page cannot
	// probe candidates right after creation.
	for _, c := range input.Policy.Chains {
		if c.Mode == domain.ChainModeAuto && c.Enabled {
			refs[c.ID] = struct{}{}
		}
		// Managed node-access chains serve ordinary entries implicitly, so
		// they always need their candidate outbounds in the engine.
		if c.Mode == domain.ChainModeNode && c.Enabled && c.Managed {
			refs[c.ID] = struct{}{}
		}
	}
	chainIDs := make([]int64, 0, len(refs))
	for id := range refs {
		chainIDs = append(chainIDs, id)
	}
	sort.Slice(chainIDs, func(i, j int) bool { return chainIDs[i] < chainIDs[j] })

	candidatePaths := make(map[string]string)
	for _, cid := range chainIDs {
		chain, ok := input.Policy.ChainByID(cid)
		if !ok || !chain.Enabled {
			continue
		}
		switch chain.Mode {
		case domain.ChainModeAuto:
			for _, cand := range chain.Candidates {
				if !cand.Active || len(cand.Hops) == 0 || cand.Slot < 0 {
					continue
				}
				if err := domain.ValidateChainHops(cand.Hops); err != nil {
					continue
				}
				if hops, ok := candidateOutbounds(cid, cand, valid, resolverTag, globalTag, spec.DNS); ok {
					recordCandidatePath(candidatePaths, hops, cand.PathKey)
					outbounds = append(outbounds, hops...)
				}
			}
			continue
		case domain.ChainModeNode:
			if chain.LandingNodeKey == "" {
				continue
			}
			for _, cand := range chain.Candidates {
				if !cand.Active || len(cand.Hops) == 0 || cand.Slot < 0 {
					continue
				}
				if err := domain.ValidateNodeChainCandidate(cid, chain.LandingNodeKey, cand.Hops); err != nil {
					continue
				}
				if hops, ok := candidateOutbounds(cid, cand, valid, resolverTag, globalTag, spec.DNS); ok {
					recordCandidatePath(candidatePaths, hops, cand.PathKey)
					outbounds = append(outbounds, hops...)
				}
			}
			continue
		}
		if err := domain.ValidateChainHops(chain.Hops); err != nil {
			continue
		}
		hops := make([]domain.OutboundSpec, 0, len(chain.Hops))
		viable := true
		for i, hopKey := range chain.Hops {
			n, ok := valid[hopKey]
			if !ok {
				viable = false
				break
			}
			detour := ""
			if i > 0 {
				detour = domain.ChainTag(cid, i-1)
			}
			tag := resolverTag[hopKey]
			if tag == "" {
				tag = globalTag
			}
			ob, ok := nodeOutbound(n, domain.ChainTag(cid, i), detour, spec.DNS, tag)
			if !ok {
				viable = false
				break
			}
			hops = append(hops, ob)
		}
		if viable {
			recordCandidatePath(candidatePaths, hops, domain.FixedChainPathIdentity(cid, chain.Hops))
			outbounds = append(outbounds, hops...)
		}
	}

	spec.Outbounds = outbounds
	if len(candidatePaths) > 0 {
		spec.CandidatePaths = candidatePaths
	}
	canon, err := domain.CanonicalizeEngineSpec(spec)
	if err != nil {
		return domain.EngineSpec{}, err
	}
	return canon, nil
}

// recordCandidatePath records the path identity built at every outbound tag
// of one candidate/fixed chain path, so a later generation can verify that a
// reused slot still carries the same path.
func recordCandidatePath(paths map[string]string, hops []domain.OutboundSpec, identity string) {
	if identity == "" {
		return
	}
	for _, ob := range hops {
		if ob.Tag != "" {
			paths[ob.Tag] = identity
		}
	}
}

// candidateOutbounds builds the ac:<chainID>:<slot>:<hop> outbounds of one
// candidate path, chaining each hop through the previous hop via detour. It
// returns ok=false when any hop node is missing/invalid or fails conversion.
func candidateOutbounds(chainID int64, cand domain.ChainCandidate, valid map[domain.NodeKey]domain.NodeConfig, resolverTag map[domain.NodeKey]string, globalTag string, dns domain.EngineDNS) ([]domain.OutboundSpec, bool) {
	hops := make([]domain.OutboundSpec, 0, len(cand.Hops))
	for i, hopKey := range cand.Hops {
		n, ok := valid[hopKey]
		if !ok {
			return nil, false
		}
		detour := ""
		if i > 0 {
			detour = domain.AutoChainTag(chainID, cand.Slot, i-1)
		}
		resolver := resolverTag[hopKey]
		if resolver == "" {
			resolver = globalTag
		}
		ob, ok := nodeOutbound(n, domain.AutoChainTag(chainID, cand.Slot, i), detour, dns, resolver)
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

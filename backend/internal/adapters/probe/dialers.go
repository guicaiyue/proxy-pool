package probe

import (
	"context"
	"fmt"
	"net"
	"strconv"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// NodeDialer and ChainDialer decouple the probe adapter from internal/runtime
// (adapters must not import each other). internal/runtime.Manager already
// implements both methods, so wiring is:
//
//	prober := &probe.Prober{Dialers: &probe.RuntimeDialers{Nodes: mgr, Chains: mgr, Tags: mgr}}
type NodeDialer interface {
	DialNode(ctx context.Context, key domain.NodeKey, network, host string, port uint16) (net.Conn, error)
}

// ChainDialer dials a chain's terminal outbound.
type ChainDialer interface {
	DialChain(ctx context.Context, chainID int64, network, host string, port uint16) (net.Conn, error)
}

// TagDialer dials one specific engine outbound tag. It is used to probe an
// auto-chain candidate end to end without going through node health gates.
type TagDialer interface {
	DialTag(ctx context.Context, tag, network, host string, port uint16) (net.Conn, error)
}

// CandidateDialer dials one auto/node-chain candidate while verifying that the
// tag still carries pathKey in the active engine generation. It is optional:
// when the configured TagDialer implements it, candidate probes use it so a
// reused candidate slot in a pending rebuild is skipped instead of measuring
// the wrong path; otherwise the target's tag is dialed directly.
type CandidateDialer interface {
	DialChainCandidate(ctx context.Context, chainID int64, pathKey, tag, network, host string, port uint16) (net.Conn, error)
}

// NodeAccessDialer dials a node through the effective path a new ordinary
// connection would use right now (the managed node-access candidate when one
// is available, else the node's direct outbound). It is used by the
// user-triggered reachability check so the measurement describes actual
// access rather than a direct reading that may not be the effective path.
type NodeAccessDialer interface {
	DialNodeAccess(ctx context.Context, key domain.NodeKey, network, host string, port uint16) (net.Conn, error)
}

// RuntimeDialers implements DialerProvider using the runtime manager's
// DialNode/DialChain/DialTag methods. Access is optional: when it is nil the
// runtime's tag dialer is used when it implements NodeAccessDialer (the
// runtime Manager does), so existing wiring keeps working.
type RuntimeDialers struct {
	Nodes  NodeDialer
	Chains ChainDialer
	Tags   TagDialer
	Access NodeAccessDialer
}

var _ DialerProvider = (*RuntimeDialers)(nil)

// DialerFor returns a DialFunc that parses host:port and dials via the target
// node or chain. Entry targets are handled by Prober itself and are rejected
// here.
func (r *RuntimeDialers) DialerFor(ctx context.Context, target app.ProbeTarget) (DialFunc, error) {
	switch target.Kind {
	case app.ProbeTargetNode:
		if r == nil || r.Nodes == nil {
			return nil, fmt.Errorf("probe: node dialer is not configured")
		}
		key := target.NodeKey
		return func(ctx context.Context, network, address string) (net.Conn, error) {
			host, port, err := splitHostPort(address)
			if err != nil {
				return nil, err
			}
			return r.Nodes.DialNode(ctx, key, network, host, port)
		}, nil
	case app.ProbeTargetChain:
		if r == nil || r.Chains == nil {
			return nil, fmt.Errorf("probe: chain dialer is not configured")
		}
		id := target.ChainID
		return func(ctx context.Context, network, address string) (net.Conn, error) {
			host, port, err := splitHostPort(address)
			if err != nil {
				return nil, err
			}
			return r.Chains.DialChain(ctx, id, network, host, port)
		}, nil
	case app.ProbeTargetNodeAccess:
		access := r.Access
		if access == nil && r != nil && r.Tags != nil {
			if d, ok := r.Tags.(NodeAccessDialer); ok {
				access = d
			}
		}
		if r == nil || access == nil {
			return nil, fmt.Errorf("probe: node access dialer is not configured")
		}
		key := target.NodeKey
		return func(ctx context.Context, network, address string) (net.Conn, error) {
			host, port, err := splitHostPort(address)
			if err != nil {
				return nil, err
			}
			return access.DialNodeAccess(ctx, key, network, host, port)
		}, nil
	case app.ProbeTargetChainCandidate:
		if r == nil || r.Tags == nil {
			return nil, fmt.Errorf("probe: tag dialer is not configured")
		}
		tag := target.Tag
		if tag == "" {
			return nil, fmt.Errorf("probe: chain candidate tag is empty")
		}
		chainID, pathKey := target.ChainID, target.PathKey
		candidateDialer, _ := r.Tags.(CandidateDialer)
		return func(ctx context.Context, network, address string) (net.Conn, error) {
			host, port, err := splitHostPort(address)
			if err != nil {
				return nil, err
			}
			if candidateDialer != nil {
				return candidateDialer.DialChainCandidate(ctx, chainID, pathKey, tag, network, host, port)
			}
			return r.Tags.DialTag(ctx, tag, network, host, port)
		}, nil
	default:
		return nil, fmt.Errorf("probe: runtime dialers do not handle target kind %q", target.Kind)
	}
}

func splitHostPort(address string) (string, uint16, error) {
	host, portStr, err := net.SplitHostPort(address)
	if err != nil {
		return "", 0, fmt.Errorf("probe: destination %q: %w", address, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return "", 0, fmt.Errorf("probe: invalid destination port %q", portStr)
	}
	return host, uint16(port), nil
}

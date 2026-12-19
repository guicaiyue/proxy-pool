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

// RuntimeDialers implements DialerProvider using the runtime manager's
// DialNode/DialChain/DialTag methods.
type RuntimeDialers struct {
	Nodes  NodeDialer
	Chains ChainDialer
	Tags   TagDialer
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
	case app.ProbeTargetChainCandidate:
		if r == nil || r.Tags == nil {
			return nil, fmt.Errorf("probe: tag dialer is not configured")
		}
		tag := target.Tag
		if tag == "" {
			return nil, fmt.Errorf("probe: chain candidate tag is empty")
		}
		return func(ctx context.Context, network, address string) (net.Conn, error) {
			host, port, err := splitHostPort(address)
			if err != nil {
				return nil, err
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

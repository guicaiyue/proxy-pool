package singbox

import (
	"context"
	"net/netip"
	"strings"
	"sync"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/service"
)

// Server address fallback after a failed proxy handshake.
//
// Finding (sing-box v1.14.9, pinned by tests in this package): an outbound
// whose server is a domain resolves it per new connection and then walks the
// answer only until one address accepts TCP (common/dialer/resolve.go ->
// N.DialSerial; addresses of one family are never raced). The proxy handshake
// (TLS, AnyTLS session, ...) runs on that single connection and a handshake
// failure is returned as-is: the next address is never tried. A name whose
// answer contains one address that accepts TCP but does not serve the port
// therefore fails every new connection that happens to get that address
// first.
//
// The fix has two halves that only meet through the dial context:
//   - Engine.DialContext owns a dialAttempts record per logical dial and dials
//     the same outbound tag again when an attempt failed after resolving
//     (outbound types in fallbackTypes only).
//   - Every outbound is constructed with a context whose DNSRouter is wrapped
//     by orderedDNSRouter; with a dialAttempts record in the lookup context it
//     moves the addresses this dial already started with to the end.
//
// A chain can also switch inside one attempt: when a relay hop fails its
// handshake, sing-box moves the landing hop to its next address and dials the
// relay again, and that second relay lookup is reordered the same way.
//
// Nothing here is persisted or shared between dials: no address is ever
// blacklisted, the DNS cache is untouched, and a lookup without a record in
// its context (DNS bootstrap, anything outside Engine.DialContext) passes
// through unchanged.

type dialAttemptsKey struct{}

// DialStart is one server address a dial attempt started with: the first
// address the outbound Tag was handed for Server.
type DialStart struct {
	Tag    string
	Server string
	Addr   netip.Addr
}

// dialAttempts records, for one logical dial, the address every attempt
// started with for each (outbound tag, server name) it resolved. A chain dial
// resolves one name per hop, and two hops may share a name, so the outbound
// tag is part of the identity.
type dialAttempts struct {
	mu     sync.Mutex
	starts []DialStart
	// alternatives counts, over every lookup of the current attempt, the
	// addresses no attempt has started with besides the one this attempt
	// took. It is only compared with zero.
	alternatives int
	// looked reports that the current attempt resolved at least one name.
	looked bool
}

func attemptsFromContext(ctx context.Context) *dialAttempts {
	a, _ := ctx.Value(dialAttemptsKey{}).(*dialAttempts)
	return a
}

// begin starts one attempt: "did this attempt resolve anything" and "is there
// an address left to start with" are answered per attempt.
func (a *dialAttempts) begin() {
	a.mu.Lock()
	a.alternatives = 0
	a.looked = false
	a.mu.Unlock()
}

// worthRetrying reports whether the attempt that just failed resolved a server
// name whose answer still holds an address no attempt has started with. It is
// false for IP-literal servers, reused pooled sessions (no lookup happened),
// single-address answers and once every address was started with.
//
// A chain dial resolves one name per hop and the error does not say which hop
// failed, so an alternative on any hop counts; maxDialAttempts bounds the
// attempts that turn out not to help.
func (a *dialAttempts) worthRetrying() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.looked && a.alternatives > 0
}

// switched returns the addresses the dial moved away from: every recorded
// start that was followed by a later start of the same outbound tag and
// server name.
func (a *dialAttempts) switched() []DialStart {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.starts) < 2 {
		return nil
	}
	var out []DialStart
	for i, st := range a.starts {
		for _, later := range a.starts[i+1:] {
			if later.Tag == st.Tag && later.Server == st.Server {
				out = append(out, st)
				break
			}
		}
	}
	return out
}

// order returns addresses with the ones this dial already started with moved
// to the end (relative order preserved on both sides) and records the address
// this lookup starts with.
//
// The record is the head of the answer, not the address that finally
// connected: when sing-box skips a head that refuses TCP and the handshake
// then fails on the next address, that address is only demoted one attempt
// later.
func (a *dialAttempts) order(tag, server string, addresses []netip.Addr) []netip.Addr {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.looked = true
	if len(addresses) == 0 {
		return addresses
	}
	isUsed := func(addr netip.Addr) bool {
		for _, st := range a.starts {
			if st.Addr == addr && st.Tag == tag && st.Server == server {
				return true
			}
		}
		return false
	}
	out := make([]netip.Addr, 0, len(addresses))
	for _, addr := range addresses {
		if !isUsed(addr) {
			out = append(out, addr)
		}
	}
	fresh := len(out)
	for _, addr := range addresses {
		if isUsed(addr) {
			out = append(out, addr)
		}
	}
	if fresh > 0 {
		// The first fresh address is consumed by this attempt; the remaining
		// fresh ones are what a further attempt could start with.
		a.starts = append(a.starts, DialStart{Tag: tag, Server: server, Addr: out[0]})
		a.alternatives += fresh - 1
	}
	return out
}

// orderedDNSRouter is the DNSRouter one outbound resolves its server through.
// It delegates everything to the generation's real router and only reorders
// Lookup answers for dials that carry a dialAttempts record.
type orderedDNSRouter struct {
	adapter.DNSRouter
	tag string
}

func (r *orderedDNSRouter) Lookup(ctx context.Context, domain string, options adapter.DNSQueryOptions) ([]netip.Addr, error) {
	addresses, err := r.DNSRouter.Lookup(ctx, domain, options)
	if err != nil {
		return addresses, err
	}
	attempts := attemptsFromContext(ctx)
	if attempts == nil {
		return addresses, nil
	}
	return attempts.order(r.tag, strings.ToLower(strings.TrimSuffix(domain, ".")), addresses), nil
}

// dnsRouterOverlay is a service registry that answers the DNSRouter lookup
// with a fixed value and delegates every other key to the Box registry live.
// It deliberately does not snapshot the registry (service.ExtendContext
// would): box.New registers some services after the outbounds are created,
// and an outbound must keep seeing them.
type dnsRouterOverlay struct {
	service.Registry
	router adapter.DNSRouter
}

var dnsRouterServiceKey = common.DefaultValue[*adapter.DNSRouter]()

func (o *dnsRouterOverlay) Get(serviceType any) any {
	if serviceType == dnsRouterServiceKey {
		return o.router
	}
	return o.Registry.Get(serviceType)
}

func (o *dnsRouterOverlay) Clone() service.Registry {
	return &dnsRouterOverlay{Registry: o.Registry.Clone(), router: o.router}
}

// orderedOutboundRegistry wraps the outbound registry of one Box so every
// outbound is constructed with its own orderedDNSRouter. sing-box captures
// the router from the construction context when it builds the outbound's
// dialer, so this is the only place the wrapper can be introduced without
// touching the generation-wide router other components share.
type orderedOutboundRegistry struct {
	adapter.OutboundRegistry
}

func (r orderedOutboundRegistry) CreateOutbound(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, outboundType string, options any) (adapter.Outbound, error) {
	registry := service.RegistryFromContext(ctx)
	dnsRouter := service.FromContext[adapter.DNSRouter](ctx)
	if registry != nil && dnsRouter != nil {
		ctx = service.ContextWithRegistry(ctx, &dnsRouterOverlay{
			Registry: registry,
			router:   &orderedDNSRouter{DNSRouter: dnsRouter, tag: tag},
		})
	}
	return r.OutboundRegistry.CreateOutbound(ctx, router, logger, tag, outboundType, options)
}

// withOrderedOutbounds installs the outbound registry wrapper on a Box context.
func withOrderedOutbounds(ctx context.Context) context.Context {
	registry := service.FromContext[adapter.OutboundRegistry](ctx)
	if registry == nil {
		return ctx
	}
	return service.ContextWith[adapter.OutboundRegistry](ctx, orderedOutboundRegistry{OutboundRegistry: registry})
}

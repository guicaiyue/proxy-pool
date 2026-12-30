// Package singbox embeds the official sing-box Go library in outbound-only
// mode: one Box per engine generation, no inbounds, no cache_file, no
// PlatformLogWriter, no clash_api, no API service and no route rules. Each
// Box gets its own context cloned from include.Context so Box.New's service
// registrations never leak between generations.
//
// Finding (sing-box v1.14.9, verified by tests in this package):
//   - include.Context -> include.InboundRegistry writes the global
//     naive.ConfigureHTTP3ListenerFunc (quic_stub.go). Concurrent calls race;
//     context creation is serialized with includeMu.
//   - Box.Close closes connections dialed through Outbound().DialContext too:
//     the default dialer registers them with the Box ConnectionManager and
//     Box.Close calls CloseAll. The runtime therefore drains old generations
//     before calling Close.
//   - Domain destinations passed via M.ParseSocksaddrHostPort stay Fqdn and are
//     forwarded verbatim to the upstream (no local DNS resolution).
//   - A detour chain (hop i>0 carrying "detour":"c:<id>:<i-1>") works: the hop
//     dials its server through the previous hop and the terminal hop sees the
//     original destination FQDN.
package singbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-box"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/include"
	"github.com/sagernet/sing-box/option"
	singjson "github.com/sagernet/sing/common/json"
	"github.com/sagernet/sing/common/json/badoption"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/service"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
	rt "github.com/guicaiyue/proxy-pool/backend/internal/runtime"
)

const (
	// BuilderVersion identifies this adapter for the engine hash.
	BuilderVersion = "singbox-adapter/1"
	// fallbackSingBoxVersion is used when build info lacks the module version.
	fallbackSingBoxVersion = "v1.14.9"

	// maxDialAttempts bounds one logical dial: the first attempt plus at most
	// two more that start with a server address no earlier attempt used.
	maxDialAttempts = 3
	// dialRetryWindow is how long after the first attempt started a further
	// attempt may still begin. The failure this fallback targets (a server
	// address that accepts TCP and then drops the handshake) surfaces in well
	// under a second; a dial that already burned seconds is a slow or dead
	// server, and repeating it would multiply the caller's wait. Entry
	// connections carry no deadline of their own, so without this bound three
	// slow attempts could triple a dial. With it a dial costs at most the
	// window plus one attempt.
	dialRetryWindow = 5 * time.Second
)

// fallbackTypes lists the outbound types whose DialContext can only fail on
// the way to the proxy server: whatever they do synchronously (TLS handshake,
// AnyTLS session, multiplex session, v2ray transport) is with the server, and
// the returned stream is lazy, so the destination is not contacted before the
// first write. Types that issue the destination request inside DialContext
// (socks, http, hysteria2, ...) are left out on purpose: their error may be
// the destination's answer, which another server address cannot change.
//
// The fallback only sees failures DialContext returns. A plain-TCP
// shadowsocks/vmess/vless outbound has no synchronous handshake, so a server
// address that accepts TCP and then drops the stream still surfaces on the
// first read, after the dial succeeded.
var fallbackTypes = map[string]bool{
	C.TypeAnyTLS:      true,
	C.TypeVLESS:       true,
	C.TypeVMess:       true,
	C.TypeTrojan:      true,
	C.TypeShadowsocks: true,
}

// includeMu serializes include.Context calls: include.InboundRegistry writes
// package globals (e.g. naive.ConfigureHTTP3ListenerFunc) and is not safe for
// concurrent use. Verified with go test -race.
var includeMu sync.Mutex

// singBoxVersion returns the sing-box module version recorded in build info,
// falling back to the pinned version.
func singBoxVersion() string {
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range info.Deps {
			if dep.Path != "github.com/sagernet/sing-box" {
				continue
			}
			v := dep.Version
			if dep.Replace != nil && dep.Replace.Version != "" {
				v = dep.Replace.Version
			}
			if v != "" && v != "(devel)" {
				return v
			}
		}
	}
	return fallbackSingBoxVersion
}

// newBoxContext builds an independent context for one Box: fresh registries
// from include.Context, cloned service registry from service.ExtendContext,
// and a cancelable base context owned by the engine.
func newBoxContext() (context.Context, context.CancelFunc) {
	includeMu.Lock()
	base := include.Context(context.Background())
	includeMu.Unlock()
	ctx := withOrderedOutbounds(service.ExtendContext(base))
	return context.WithCancel(ctx)
}

// DialFallback describes one logical dial that moved to another server
// address after a failure on the way to the proxy server (see
// dial_fallback.go).
type DialFallback struct {
	Tag string
	// Attempts is how many times the outbound was dialed. It is 1 when a
	// chain switched a relay address inside a single attempt.
	Attempts int
	// Recovered is true when the dial succeeded in the end.
	Recovered bool
	// Err is the first failed attempt's error when Recovered (nil when no
	// attempt failed as a whole), else the final error.
	Err error
	// Switched lists the addresses the dial moved away from. For a single
	// outbound these are the addresses that accepted the connection and then
	// failed the handshake. A chain re-resolves every hop that has no pooled
	// session, so its list can include a hop that was not the one at fault.
	Switched []DialStart
}

// Builder implements runtime.EngineBuilder on top of sing-box.
type Builder struct {
	// OnDialFallback, when set, is called after every dial that moved to
	// another server address. It runs on the dialing goroutine and must not
	// block.
	OnDialFallback func(DialFallback)
}

var _ rt.EngineBuilder = (*Builder)(nil)

// NewBuilder creates the sing-box engine builder.
func NewBuilder() *Builder { return &Builder{} }

// BuilderVersion returns the builder version participating in EngineHash.
func (b *Builder) BuilderVersion() string { return BuilderVersion }

// SingBoxVersion returns the embedded sing-box library version.
func (b *Builder) SingBoxVersion() string { return singBoxVersion() }

// composeOutbound turns one domain.OutboundSpec into the sing-box outbound
// JSON object ({type, tag, server, server_port, detour, ...options}).
func composeOutbound(spec domain.OutboundSpec) ([]byte, error) {
	if spec.Tag == "" {
		return nil, fmt.Errorf("outbound tag is empty")
	}
	if spec.Type == "" {
		return nil, fmt.Errorf("outbound %q has no type", spec.Tag)
	}
	fields := make(map[string]any, len(spec.Options)+5)
	for k, v := range spec.Options {
		// type/tag are always owned by the spec; server/server_port/detour
		// fall back to options only when the spec field is unset.
		switch k {
		case "type", "tag":
			continue
		}
		fields[k] = v
	}
	fields["type"] = spec.Type
	fields["tag"] = spec.Tag
	if spec.Server != "" {
		fields["server"] = spec.Server
	}
	if spec.ServerPort != 0 {
		fields["server_port"] = spec.ServerPort
	}
	if spec.Detour != "" {
		fields["detour"] = spec.Detour
	}
	raw, err := json.Marshal(fields)
	if err != nil {
		return nil, fmt.Errorf("outbound %q: %w", spec.Tag, err)
	}
	return raw, nil
}

func localDNSOptions() *option.DNSOptions {
	return &option.DNSOptions{
		RawDNSOptions: option.RawDNSOptions{
			Servers: []option.DNSServerOptions{{Type: "local", Tag: "local"}},
		},
	}
}

func routeOptions(finalTag string) *option.RouteOptions {
	return &option.RouteOptions{
		Final:                 finalTag,
		DefaultDomainResolver: &option.DomainResolveOptions{Server: "local"},
	}
}

// parseOutbound parses one outbound JSON object in a context that carries the
// sing-box option registries.
func parseOutbound(ctx context.Context, spec domain.OutboundSpec) (option.Outbound, error) {
	raw, err := composeOutbound(spec)
	if err != nil {
		return option.Outbound{}, err
	}
	parsed, err := singjson.UnmarshalExtendedContext[option.Outbound](ctx, raw)
	if err != nil {
		return option.Outbound{}, fmt.Errorf("outbound %q: %w", spec.Tag, err)
	}
	return parsed, nil
}

// ValidateOutbound validates a single outbound in isolation so a bad node can
// be excluded before the all-or-nothing box build. It checks JSON/option
// decoding, known outbound type, and outbound construction (box.New without
// Start). A detour reference is stubbed with a direct outbound so chain hops
// can be validated individually.
func (b *Builder) ValidateOutbound(ctx context.Context, spec domain.OutboundSpec) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	return ValidateOutbound(spec)
}

// ValidateOutbound is the package-level single-outbound validator.
func ValidateOutbound(spec domain.OutboundSpec) error {
	bctx, cancel := newBoxContext()
	defer cancel()
	// Validation runs without the generation's DNS servers. The domain_resolver
	// reference would otherwise fail Box construction before the real build,
	// so strip it here; the full build validates the resolver tag and DNS
	// server definitions together.
	validateSpec := spec
	if len(spec.Options) > 0 {
		if _, ok := spec.Options["domain_resolver"]; ok {
			opts := make(map[string]any, len(spec.Options)-1)
			for k, v := range spec.Options {
				if k != "domain_resolver" {
					opts[k] = v
				}
			}
			validateSpec.Options = opts
		}
	}
	parsed, err := parseOutbound(bctx, validateSpec)
	if err != nil {
		return err
	}
	outbounds := make([]option.Outbound, 0, 2)
	if spec.Detour != "" && spec.Detour != spec.Tag {
		outbounds = append(outbounds, option.Outbound{
			Type:    "direct",
			Tag:     spec.Detour,
			Options: &option.DirectOutboundOptions{},
		})
	}
	outbounds = append(outbounds, parsed)
	bx, err := box.New(box.Options{
		Context: bctx,
		Options: option.Options{
			Log:       &option.LogOptions{Disabled: true},
			Outbounds: outbounds,
			DNS:       localDNSOptions(),
			Route:     routeOptions(parsed.Tag),
		},
	})
	if err != nil {
		return fmt.Errorf("outbound %q: %w", spec.Tag, err)
	}
	return bx.Close()
}

type outboundDialer interface {
	DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error)
}

// Engine is one started outbound-only sing-box Box with a tag index.
type Engine struct {
	spec    domain.EngineSpec
	box     *box.Box
	cancel  context.CancelFunc
	dialers map[string]outboundDialer
	// fallback marks the tags whose dial may be repeated with another server
	// address (outbound type in fallbackTypes).
	fallback       map[string]bool
	retryWindow    time.Duration
	onDialFallback func(DialFallback)

	closed    atomic.Bool
	closeOnce sync.Once
	closeErr  error
}

var _ rt.Engine = (*Engine)(nil)

// Build compiles spec into a started sing-box Box. It is all-or-nothing: any
// invalid outbound fails the whole build and the caller keeps its old engine.
func (b *Builder) Build(ctx context.Context, spec domain.EngineSpec) (rt.Engine, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	bctx, cancel := newBoxContext()
	parsed := make([]option.Outbound, 0, len(spec.Outbounds))
	seen := make(map[string]struct{}, len(spec.Outbounds))
	for _, os := range spec.Outbounds {
		if os.Tag == "" {
			cancel()
			return nil, fmt.Errorf("engine spec: outbound tag is empty")
		}
		if _, dup := seen[os.Tag]; dup {
			cancel()
			return nil, fmt.Errorf("engine spec: duplicate outbound tag %q", os.Tag)
		}
		seen[os.Tag] = struct{}{}
		ob, err := parseOutbound(bctx, os)
		if err != nil {
			cancel()
			return nil, err
		}
		parsed = append(parsed, ob)
	}
	finalTag := ""
	if len(parsed) > 0 {
		finalTag = parsed[0].Tag
	}
	dnsOptions, err := buildDNSOptions(spec.DNS)
	if err != nil {
		cancel()
		return nil, err
	}
	opts := option.Options{
		// No inbounds, no experimental cache_file/clash_api, no services, no
		// route rules, no PlatformLogWriter. Logging is disabled to keep the
		// library quiet.
		Log:       &option.LogOptions{Disabled: true},
		Outbounds: parsed,
		DNS:       dnsOptions,
		Route:     routeOptions(finalTag),
	}
	bx, err := box.New(box.Options{Context: bctx, Options: opts})
	if err != nil {
		cancel()
		return nil, err
	}
	if err := bx.Start(); err != nil {
		cancel()
		return nil, err
	}
	dialers := make(map[string]outboundDialer, len(parsed))
	fallback := make(map[string]bool)
	for _, ob := range parsed {
		out, ok := bx.Outbound().Outbound(ob.Tag)
		if !ok {
			_ = bx.Close()
			cancel()
			return nil, fmt.Errorf("outbound %q is not available after start", ob.Tag)
		}
		dialers[ob.Tag] = out
		if fallbackTypes[ob.Type] {
			fallback[ob.Tag] = true
		}
	}
	return &Engine{
		spec:           spec,
		box:            bx,
		cancel:         cancel,
		dialers:        dialers,
		fallback:       fallback,
		retryWindow:    dialRetryWindow,
		onDialFallback: b.OnDialFallback,
	}, nil
}

// buildDNSOptions compiles domain.EngineDNS into sing-box DNS options. Every
// generation keeps a "local" system resolver (also used to bootstrap DoH/DoT
// hostnames in the configured servers); configured servers are added with
// their deterministic tags and strategy/timeout/cache settings.
func buildDNSOptions(cfg domain.EngineDNS) (*option.DNSOptions, error) {
	servers := make([]option.DNSServerOptions, 0, len(cfg.Servers)+1)
	hasLocal := false
	for _, s := range cfg.Servers {
		switch s.Type {
		case "local", "":
			if hasLocal {
				continue
			}
			hasLocal = true
			tag := s.Tag
			if tag == "" {
				tag = domain.LocalDNSTag
			}
			servers = append(servers, option.DNSServerOptions{
				Type:    "local",
				Tag:     tag,
				Options: &option.LocalDNSServerOptions{},
			})
		case "udp", "tcp":
			if s.Server == "" {
				return nil, fmt.Errorf("dns server %q: empty server", s.Tag)
			}
			port := s.ServerPort
			if port == 0 {
				port = 53
			}
			servers = append(servers, option.DNSServerOptions{
				Type: s.Type,
				Tag:  s.Tag,
				Options: &option.RemoteDNSServerOptions{
					RawLocalDNSServerOptions: option.RawLocalDNSServerOptions{
						DialerOptions: option.DialerOptions{
							AbstractDialerOptions: option.AbstractDialerOptions{
								DomainResolver: &option.DomainResolveOptions{Server: domain.LocalDNSTag},
							},
						},
					},
					DNSServerAddressOptions: option.DNSServerAddressOptions{
						Server:     s.Server,
						ServerPort: port,
					},
				},
			})
		case "tls", "https":
			if s.Server == "" {
				return nil, fmt.Errorf("dns server %q: empty server", s.Tag)
			}
			port := s.ServerPort
			if port == 0 {
				if s.Type == "https" {
					port = 443
				} else {
					port = 853
				}
			}
			remote := option.RemoteTLSDNSServerOptions{
				RemoteDNSServerOptions: option.RemoteDNSServerOptions{
					RawLocalDNSServerOptions: option.RawLocalDNSServerOptions{
						DialerOptions: option.DialerOptions{
							AbstractDialerOptions: option.AbstractDialerOptions{
								DomainResolver: &option.DomainResolveOptions{Server: domain.LocalDNSTag},
							},
						},
					},
					DNSServerAddressOptions: option.DNSServerAddressOptions{
						Server:     s.Server,
						ServerPort: port,
					},
				},
				OutboundTLSOptionsContainer: option.OutboundTLSOptionsContainer{
					TLS: &option.OutboundTLSOptions{
						Enabled:    true,
						ServerName: s.Server,
					},
				},
			}
			if s.Type == "https" {
				path := s.Path
				if path == "" {
					path = "/dns-query"
				}
				servers = append(servers, option.DNSServerOptions{
					Type: "https",
					Tag:  s.Tag,
					Options: &option.RemoteHTTPSDNSServerOptions{
						RemoteTLSDNSServerOptions: remote,
						Path:                      path,
					},
				})
			} else {
				servers = append(servers, option.DNSServerOptions{
					Type:    "tls",
					Tag:     s.Tag,
					Options: &remote,
				})
			}
		default:
			return nil, fmt.Errorf("dns server %q: unsupported type %q", s.Tag, s.Type)
		}
	}
	if !hasLocal {
		servers = append(servers, option.DNSServerOptions{
			Type:    "local",
			Tag:     domain.LocalDNSTag,
			Options: &option.LocalDNSServerOptions{},
		})
	}
	timeout := time.Duration(cfg.TimeoutMS) * time.Millisecond
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	return &option.DNSOptions{
		RawDNSOptions: option.RawDNSOptions{
			Servers: servers,
			DNSClientOptions: option.DNSClientOptions{
				Strategy:     singBoxDomainStrategy(cfg.Strategy),
				Timeout:      badoption.Duration(timeout),
				DisableCache: cfg.DisableCache,
			},
		},
	}, nil
}

func singBoxDomainStrategy(s string) option.DomainStrategy {
	switch s {
	case domain.DNSStrategyPreferIPv4:
		return option.DomainStrategy(C.DomainStrategyPreferIPv4)
	case domain.DNSStrategyPreferIPv6:
		return option.DomainStrategy(C.DomainStrategyPreferIPv6)
	case domain.DNSStrategyIPv4Only:
		return option.DomainStrategy(C.DomainStrategyIPv4Only)
	case domain.DNSStrategyIPv6Only:
		return option.DomainStrategy(C.DomainStrategyIPv6Only)
	default:
		return option.DomainStrategy(C.DomainStrategyAsIS)
	}
}

// HasTag reports whether the engine exposes this outbound tag.
func (e *Engine) HasTag(tag string) bool {
	if e.closed.Load() {
		return false
	}
	_, ok := e.dialers[tag]
	return ok
}

// DialContext dials dest through the tagged outbound. Hostnames stay Fqdn
// (M.ParseSocksaddrHostPort) and are never resolved locally.
//
// For outbound types in fallbackTypes a failed attempt is repeated on the same
// tag when it resolved the server name and the answer still holds an address
// no attempt started with; the repeated attempt starts with that address.
// The routing decision, the engine generation and the tag are those of the
// first attempt: only the server address changes.
func (e *Engine) DialContext(ctx context.Context, tag, network string, dest rt.Dest) (net.Conn, error) {
	if e.closed.Load() {
		return nil, fmt.Errorf("singbox: engine closed: %w", rt.ErrClosed)
	}
	d, ok := e.dialers[tag]
	if !ok {
		return nil, fmt.Errorf("singbox: outbound tag %q unavailable: %w", tag, rt.ErrTargetUnavailable)
	}
	if network == "" {
		network = "tcp"
	}
	destination := M.ParseSocksaddrHostPort(dest.Host, dest.Port)
	if !e.fallback[tag] {
		return d.DialContext(ctx, network, destination)
	}
	attempts := &dialAttempts{}
	ctx = context.WithValue(ctx, dialAttemptsKey{}, attempts)
	var firstErr error
	started := time.Now()
	for n := 1; ; n++ {
		attempts.begin()
		conn, err := d.DialContext(ctx, network, destination)
		if err == nil {
			e.reportFallback(DialFallback{Tag: tag, Attempts: n, Recovered: true, Err: firstErr, Switched: attempts.switched()})
			return conn, nil
		}
		if firstErr == nil {
			firstErr = err
		}
		if n >= maxDialAttempts || ctx.Err() != nil || e.closed.Load() ||
			time.Since(started) > e.retryWindow || !attempts.worthRetrying() || connectFailed(err) {
			e.reportFallback(DialFallback{Tag: tag, Attempts: n, Err: err, Switched: attempts.switched()})
			return nil, err
		}
	}
}

// connectFailed reports whether err is a failed TCP connect made by this
// process (the outbound's own server, or the first hop of a chain). sing-box
// already walks every resolved address until one accepts TCP, so such an
// error means none did and another attempt has nothing new to try. A later
// hop's connect happens on the relay and never surfaces as this error.
func connectFailed(err error) bool {
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}

// reportFallback reports a dial that was attempted more than once or switched
// a server address; an ordinary single-attempt dial reports nothing.
func (e *Engine) reportFallback(f DialFallback) {
	if e.onDialFallback != nil && (f.Attempts > 1 || len(f.Switched) > 0) {
		e.onDialFallback(f)
	}
}

// Spec returns the canonical engine spec of this generation.
func (e *Engine) Spec() domain.EngineSpec { return e.spec }

// Close cancels the Box context and closes the Box. It is idempotent.
func (e *Engine) Close() error {
	e.closed.Store(true)
	e.closeOnce.Do(func() {
		if e.cancel != nil {
			e.cancel()
		}
		if e.box != nil {
			e.closeErr = e.box.Close()
		}
	})
	return e.closeErr
}

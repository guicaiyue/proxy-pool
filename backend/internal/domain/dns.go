package domain

import (
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
)

// DNS strategy values accepted by settings and passed to sing-box.
const (
	DNSStrategyAsIs       = "as_is"
	DNSStrategyPreferIPv4 = "prefer_ipv4"
	DNSStrategyPreferIPv6 = "prefer_ipv6"
	DNSStrategyIPv4Only   = "ipv4_only"
	DNSStrategyIPv6Only   = "ipv6_only"
)

// DNS defaults.
const (
	DefaultDNSStrategy     = DNSStrategyPreferIPv4
	DefaultDNSDisableCache = true
	DefaultDNSTimeoutMS    = 3000
	LocalDNSTag            = "local"
)

// ValidDNSStrategy reports whether s is a supported DNS strategy.
func ValidDNSStrategy(s string) bool {
	switch s {
	case DNSStrategyAsIs, DNSStrategyPreferIPv4, DNSStrategyPreferIPv6, DNSStrategyIPv4Only, DNSStrategyIPv6Only:
		return true
	}
	return false
}

// DNSServerSpec is the normalized definition of one DNS server carried by an
// EngineSpec. Type is local, udp, tcp, tls or https. Tag is deterministic so
// identical URIs always map to the same sing-box server tag.
type DNSServerSpec struct {
	Tag        string `json:"tag"`
	Type       string `json:"type"`
	Server     string `json:"server,omitempty"`
	ServerPort uint16 `json:"server_port,omitempty"`
	Path       string `json:"path,omitempty"`
}

// EngineDNS is the DNS configuration of one engine generation. It is part of
// EngineHash so DNS changes force a rebuild.
type EngineDNS struct {
	Servers      []DNSServerSpec `json:"servers"`
	Strategy     string          `json:"strategy"`
	DisableCache bool            `json:"disable_cache"`
	TimeoutMS    int             `json:"timeout_ms"`
}

// DefaultEngineDNS returns the default engine DNS configuration: the system
// local resolver, prefer_ipv4 and caching disabled for dynamic node domains.
func DefaultEngineDNS() EngineDNS {
	return EngineDNS{
		Servers:      []DNSServerSpec{{Tag: LocalDNSTag, Type: "local"}},
		Strategy:     DefaultDNSStrategy,
		DisableCache: DefaultDNSDisableCache,
		TimeoutMS:    DefaultDNSTimeoutMS,
	}
}

// ParseDNSServer parses one DNS server URI into a normalized spec.
//
// Accepted forms:
//   - system (or local): the system resolver, tag "local"
//   - udp://host[:port] (default port 53)
//   - tcp://host[:port] (default port 53)
//   - tls://host[:port] (default port 853, DoT)
//   - https://host[:port][/path] (default port 443 and path /dns-query, DoH)
//   - bare host or IP, equivalent to udp://host
func ParseDNSServer(raw string) (DNSServerSpec, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return DNSServerSpec{}, fmt.Errorf("%w: dns server is empty", ErrInvalid)
	}
	if strings.EqualFold(s, "system") || strings.EqualFold(s, "local") {
		return DNSServerSpec{Tag: LocalDNSTag, Type: "local"}, nil
	}
	if !strings.Contains(s, "://") {
		s = "udp://" + s
	}
	u, err := url.Parse(s)
	if err != nil {
		return DNSServerSpec{}, fmt.Errorf("%w: invalid dns server %q", ErrInvalid, raw)
	}
	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "udp", "tcp", "tls", "https":
	default:
		return DNSServerSpec{}, fmt.Errorf("%w: dns server scheme must be udp, tcp, tls, https or system", ErrInvalid)
	}
	if u.User != nil {
		return DNSServerSpec{}, fmt.Errorf("%w: dns server must not contain credentials", ErrInvalid)
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return DNSServerSpec{}, fmt.Errorf("%w: dns server must not contain query or fragment", ErrInvalid)
	}
	host := strings.ToLower(u.Hostname())
	if host == "" {
		return DNSServerSpec{}, fmt.Errorf("%w: dns server host is required", ErrInvalid)
	}
	if err := validateDNSHost(host); err != nil {
		return DNSServerSpec{}, err
	}
	port := 0
	if p := u.Port(); p != "" {
		n, err := strconv.Atoi(p)
		if err != nil || n < 1 || n > 65535 {
			return DNSServerSpec{}, fmt.Errorf("%w: dns server port is invalid", ErrInvalid)
		}
		port = n
	} else {
		switch scheme {
		case "tls":
			port = 853
		case "https":
			port = 443
		default:
			port = 53
		}
	}
	path := u.Path
	if scheme == "https" {
		if path == "" || path == "/" {
			path = "/dns-query"
		}
	} else if path != "" && path != "/" {
		return DNSServerSpec{}, fmt.Errorf("%w: only https dns servers may carry a path", ErrInvalid)
	} else {
		path = ""
	}
	canonical := scheme + "://" + net.JoinHostPort(host, strconv.Itoa(port)) + path
	sum := sha1.Sum([]byte(canonical))
	return DNSServerSpec{
		Tag:        "pp-dns:" + hex.EncodeToString(sum[:4]),
		Type:       scheme,
		Server:     host,
		ServerPort: uint16(port),
		Path:       path,
	}, nil
}

// ValidateDNSServer checks one DNS server URI.
func ValidateDNSServer(raw string) error {
	_, err := ParseDNSServer(raw)
	return err
}

// NormalizeDNSServers parses a list of DNS server URIs and removes duplicate
// tags while preserving order.
func NormalizeDNSServers(raw []string) ([]DNSServerSpec, error) {
	out := make([]DNSServerSpec, 0, len(raw))
	seen := make(map[string]bool, len(raw))
	for _, r := range raw {
		spec, err := ParseDNSServer(r)
		if err != nil {
			return nil, err
		}
		if seen[spec.Tag] {
			continue
		}
		seen[spec.Tag] = true
		out = append(out, spec)
	}
	return out, nil
}

// NormalizeDNSConfig builds the engine DNS config from settings-level inputs:
// the configured server list (empty means local), strategy, cache flag and
// timeout. The local server is always included as fallback/bootstrap.
func NormalizeDNSConfig(servers []string, strategy string, disableCache bool, timeoutMS int) (EngineDNS, error) {
	parsed, err := NormalizeDNSServers(servers)
	if err != nil {
		return EngineDNS{}, err
	}
	if strategy == "" {
		strategy = DefaultDNSStrategy
	}
	if !ValidDNSStrategy(strategy) {
		return EngineDNS{}, fmt.Errorf("%w: unknown dns strategy %q", ErrInvalid, strategy)
	}
	if timeoutMS <= 0 {
		timeoutMS = DefaultDNSTimeoutMS
	}
	out := EngineDNS{
		Strategy:     strategy,
		DisableCache: disableCache,
		TimeoutMS:    timeoutMS,
		Servers:      []DNSServerSpec{{Tag: LocalDNSTag, Type: "local"}},
	}
	for _, s := range parsed {
		if s.Tag == LocalDNSTag {
			continue
		}
		out.Servers = append(out.Servers, s)
	}
	return out, nil
}

func validateDNSHost(host string) error {
	if ip := net.ParseIP(host); ip != nil {
		return nil
	}
	if len(host) > 253 {
		return fmt.Errorf("%w: dns server host is too long", ErrInvalid)
	}
	labels := strings.Split(host, ".")
	for _, label := range labels {
		if label == "" || len(label) > 63 {
			return fmt.Errorf("%w: invalid dns server host %q", ErrInvalid, host)
		}
		if label[0] == '-' || label[len(label)-1] == '-' {
			return fmt.Errorf("%w: invalid dns server host %q", ErrInvalid, host)
		}
		for _, r := range label {
			if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
				continue
			}
			return fmt.Errorf("%w: invalid dns server host %q", ErrInvalid, host)
		}
	}
	return nil
}

// Package probe implements app.Prober: latency probes and exit-IP profile
// collection through a node/chain outbound or an entry listener.
//
// Health state transitions (probe outcomes → healthy/degraded/down, cooldowns,
// passive dial failures, sweep-level environment circuit breaker) and purity
// scoring live in internal/domain (ApplyProbe, ApplyDialFailure, ProbeRoundSuspect,
// ScorePurity) so that the app layer owns those pure rules; this adapter only
// measures and reports. The dialer for node/chain targets is injected by the
// composition root (runtime/engine); entry listeners are reached directly with
// a built-in SOCKS5 client handshake.
package probe

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

const (
	// DefaultTimeoutMS is used when ProbeOptions leaves the timeout unset.
	DefaultTimeoutMS = 8000
	// MaxProfileBytes caps the exit-profile response body.
	MaxProfileBytes int64 = 64 << 10
	// DefaultLatencyURL is a fallback when ProbeOptions.LatencyURL is empty.
	DefaultLatencyURL = "https://www.gstatic.com/generate_204"
)

// DialFunc dials one TCP connection to address (host:port), optionally through
// a proxy outbound. The address host must be passed through as a domain name
// (remote DNS) when the dialer supports it.
type DialFunc func(ctx context.Context, network, address string) (net.Conn, error)

// DialerProvider resolves a dial function for a probe target. The composition
// root wires node/chain targets to the engine's outbound dialers (using the
// node/chain identifier in the target) and entry targets to a direct dialer
// or its own client.
type DialerProvider interface {
	DialerFor(ctx context.Context, target app.ProbeTarget) (DialFunc, error)
}

// Prober implements app.Prober.
type Prober struct {
	Dialers DialerProvider
	// Now is the clock; nil defaults to time.Now.
	Now func() time.Time
}

var _ app.Prober = (*Prober)(nil)

func (p *Prober) now() time.Time {
	if p != nil && p.Now != nil {
		return p.Now().UTC()
	}
	return time.Now().UTC()
}

func (p *Prober) dialerFor(ctx context.Context, target app.ProbeTarget) (DialFunc, error) {
	switch target.Kind {
	case app.ProbeTargetNode, app.ProbeTargetChain, app.ProbeTargetChainCandidate:
		if p == nil || p.Dialers == nil {
			return nil, errors.New("probe: dialer provider is not configured")
		}
		return p.Dialers.DialerFor(ctx, target)
	case app.ProbeTargetEntry:
		host := strings.TrimSpace(target.ListenHost)
		switch host {
		case "", "0.0.0.0":
			host = "127.0.0.1"
		case "::", "[::]":
			host = "::1"
		}
		if target.Port <= 0 || target.Port > 65535 {
			return nil, errors.New("probe: entry port is invalid")
		}
		addr := net.JoinHostPort(host, strconv.Itoa(target.Port))
		return socks5Dialer(addr, target.Username, target.Password), nil
	default:
		return nil, fmt.Errorf("probe: unknown target kind %q", target.Kind)
	}
}

// Probe measures latency to opts.LatencyURL (200/204 = reachable) and, when
// opts.IPURL is set and latency succeeded, collects the exit profile. A failed
// measurement is returned as OK=false with a nil error; only unusable inputs
// (unknown target kind, invalid URLs) return an error.
func (p *Prober) Probe(ctx context.Context, target app.ProbeTarget, opts app.ProbeOptions) (app.ProbeOutcome, error) {
	timeout := time.Duration(opts.TimeoutMS) * time.Millisecond
	if timeout <= 0 {
		timeout = DefaultTimeoutMS * time.Millisecond
	}
	latencyURL := strings.TrimSpace(opts.LatencyURL)
	if latencyURL == "" {
		latencyURL = DefaultLatencyURL
	}
	if _, err := parseHTTPURL(latencyURL); err != nil {
		return app.ProbeOutcome{}, fmt.Errorf("probe: latency url: %w", err)
	}
	if ipURL := strings.TrimSpace(opts.IPURL); ipURL != "" {
		if _, err := parseHTTPURL(ipURL); err != nil {
			return app.ProbeOutcome{}, fmt.Errorf("probe: ip url: %w", err)
		}
	}

	switch target.Kind {
	case app.ProbeTargetNode, app.ProbeTargetChain, app.ProbeTargetChainCandidate, app.ProbeTargetEntry:
	default:
		return app.ProbeOutcome{}, fmt.Errorf("probe: unknown target kind %q", target.Kind)
	}
	pctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	at := p.now()
	out := app.ProbeOutcome{Target: target, At: at}

	dial, err := p.dialerFor(pctx, target)
	if err != nil {
		out.OK = false
		out.Error = "dialer unavailable: " + err.Error()
		return out, nil
	}

	latencyMS, _, err := measureLatency(pctx, dial, latencyURL, timeout)
	if err != nil {
		out.OK = false
		out.Error = sanitizeError(err)
		out.At = p.now()
		return out, nil
	}
	out.OK = true
	out.LatencyMS = latencyMS

	if ipURL := strings.TrimSpace(opts.IPURL); ipURL != "" && ipURL != latencyURL {
		// Profile fetch uses a fresh timeout so a slow geo API does not erase a
		// successful latency measurement.
		ictx, icancel := context.WithTimeout(ctx, timeout)
		profile, perr := fetchExitProfile(ictx, dial, ipURL, timeout)
		icancel()
		if perr == nil {
			out.ExitProfile = &profile
		}
	}
	out.At = p.now()
	return out, nil
}

func parseHTTPURL(raw string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, errors.New("must be an http or https URL")
	}
	return u, nil
}

func newHTTPClient(dial DialFunc, timeout time.Duration) *http.Client {
	tr := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return dial(ctx, network, addr)
		},
		DisableKeepAlives:     true,
		ForceAttemptHTTP2:     false,
		TLSHandshakeTimeout:   timeout,
		ResponseHeaderTimeout: timeout,
		TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12},
	}
	return &http.Client{
		Transport: tr,
		Timeout:   timeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 3 {
				return errors.New("too many redirects")
			}
			if req.URL.Scheme != "http" && req.URL.Scheme != "https" {
				return errors.New("redirect to non-http scheme")
			}
			return nil
		},
	}
}

// measureLatency performs GET latencyURL through dial and returns the time to
// response headers in milliseconds. Only 200 and 204 count as reachable.
func measureLatency(ctx context.Context, dial DialFunc, latencyURL string, timeout time.Duration) (int64, int, error) {
	client := newHTTPClient(dial, timeout)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, latencyURL, nil)
	if err != nil {
		return 0, 0, err
	}
	req.Header.Set("User-Agent", "proxy-pool-probe/1.0")
	start := time.Now()
	resp, err := client.Do(req)
	elapsed := time.Since(start)
	if err != nil {
		return 0, 0, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		return 0, resp.StatusCode, fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	ms := elapsed.Milliseconds()
	if ms < 1 {
		ms = 1
	}
	return ms, resp.StatusCode, nil
}

func fetchExitProfile(ctx context.Context, dial DialFunc, ipURL string, timeout time.Duration) (domain.ExitProfile, error) {
	client := newHTTPClient(dial, timeout)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ipURL, nil)
	if err != nil {
		return domain.ExitProfile{}, err
	}
	req.Header.Set("User-Agent", "proxy-pool-probe/1.0")
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return domain.ExitProfile{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return domain.ExitProfile{}, fmt.Errorf("profile status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, MaxProfileBytes+1))
	if err != nil {
		return domain.ExitProfile{}, err
	}
	if int64(len(body)) > MaxProfileBytes {
		return domain.ExitProfile{}, errors.New("profile response too large")
	}
	return ParseExitProfile(body)
}

// ParseExitProfile maps common IP/geo JSON responses into domain.ExitProfile.
// The parser lives in the domain package so adapters (probe and geo) share one
// classification/coordinate implementation without importing each other.
func ParseExitProfile(data []byte) (domain.ExitProfile, error) {
	return domain.ParseExitProfile(data)
}

func sanitizeError(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	if len(msg) > 200 {
		msg = msg[:200]
	}
	return msg
}

// SOCKS5 client --------------------------------------------------------------

func directDialFunc() DialFunc {
	d := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: -1}
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		return d.DialContext(ctx, network, address)
	}
}

// socks5Dialer returns a dial function that opens a SOCKS5 tunnel through the
// entry listener at proxyAddr. Credentials are sent with RFC 1929 user/pass
// auth when non-empty.
func socks5Dialer(proxyAddr, user, pass string) DialFunc {
	direct := directDialFunc()
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		switch network {
		case "tcp", "tcp4", "tcp6", "":
		default:
			return nil, fmt.Errorf("probe: unsupported network %q", network)
		}
		conn, err := direct(ctx, "tcp", proxyAddr)
		if err != nil {
			return nil, err
		}
		if dl, ok := ctx.Deadline(); ok {
			_ = conn.SetDeadline(dl)
		}
		if err := socks5Handshake(conn, address, user, pass); err != nil {
			_ = conn.Close()
			return nil, err
		}
		_ = conn.SetDeadline(time.Time{})
		return conn, nil
	}
}

func socks5Handshake(conn net.Conn, address, user, pass string) error {
	// Greeting: offer no-auth and, when credentials exist, user/pass.
	methods := []byte{0x00}
	if user != "" || pass != "" {
		methods = append(methods, 0x02)
	}
	greet := make([]byte, 0, 2+len(methods))
	greet = append(greet, 0x05, byte(len(methods)))
	greet = append(greet, methods...)
	if _, err := conn.Write(greet); err != nil {
		return fmt.Errorf("socks5: write greeting: %w", err)
	}
	reply := make([]byte, 2)
	if _, err := io.ReadFull(conn, reply); err != nil {
		return fmt.Errorf("socks5: read greeting reply: %w", err)
	}
	if reply[0] != 0x05 {
		return errors.New("socks5: bad version")
	}
	switch reply[1] {
	case 0x00:
		// no auth
	case 0x02:
		if user == "" && pass == "" {
			return errors.New("socks5: authentication required")
		}
		if len(user) > 255 || len(pass) > 255 {
			return errors.New("socks5: credentials too long")
		}
		auth := make([]byte, 0, 3+len(user)+len(pass))
		auth = append(auth, 0x01, byte(len(user)))
		auth = append(auth, user...)
		auth = append(auth, byte(len(pass)))
		auth = append(auth, pass...)
		if _, err := conn.Write(auth); err != nil {
			return fmt.Errorf("socks5: write auth: %w", err)
		}
		ar := make([]byte, 2)
		if _, err := io.ReadFull(conn, ar); err != nil {
			return fmt.Errorf("socks5: read auth reply: %w", err)
		}
		if ar[1] != 0x00 {
			return errors.New("socks5: authentication failed")
		}
	case 0xff:
		return errors.New("socks5: no acceptable authentication method")
	default:
		return fmt.Errorf("socks5: unsupported method 0x%02x", reply[1])
	}

	host, portStr, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("socks5: bad destination %q", address)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return errors.New("socks5: bad destination port")
	}
	req := []byte{0x05, 0x01, 0x00}
	if ip := net.ParseIP(host); ip != nil {
		if v4 := ip.To4(); v4 != nil {
			req = append(req, 0x01)
			req = append(req, v4...)
		} else {
			req = append(req, 0x04)
			req = append(req, ip.To16()...)
		}
	} else {
		if len(host) > 255 {
			return errors.New("socks5: destination host too long")
		}
		req = append(req, 0x03, byte(len(host)))
		req = append(req, host...)
	}
	req = binary.BigEndian.AppendUint16(req, uint16(port))
	if _, err := conn.Write(req); err != nil {
		return fmt.Errorf("socks5: write connect: %w", err)
	}
	head := make([]byte, 4)
	if _, err := io.ReadFull(conn, head); err != nil {
		return fmt.Errorf("socks5: read connect reply: %w", err)
	}
	if head[0] != 0x05 {
		return errors.New("socks5: bad connect reply version")
	}
	if head[1] != 0x00 {
		return fmt.Errorf("socks5: connect failed with code %d", head[1])
	}
	var skip int
	switch head[3] {
	case 0x01:
		skip = 4 + 2
	case 0x03:
		l := make([]byte, 1)
		if _, err := io.ReadFull(conn, l); err != nil {
			return fmt.Errorf("socks5: read bind address: %w", err)
		}
		skip = int(l[0]) + 2
	case 0x04:
		skip = 16 + 2
	default:
		return fmt.Errorf("socks5: unknown address type %d", head[3])
	}
	if skip > 0 {
		buf := make([]byte, skip)
		if _, err := io.ReadFull(conn, buf); err != nil {
			return fmt.Errorf("socks5: read bind address: %w", err)
		}
	}
	return nil
}

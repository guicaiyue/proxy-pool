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
	"net/netip"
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

// Probe measures latency through the first reachable heartbeat target (200/204
// only) and, when the heartbeat succeeded, collects the exit profile through the
// first target that returns a valid exit IP.
//
// Candidates come from opts.LatencyURLs (ordered, authoritative) and fall back to
// the single-value opts.LatencyURL when that list is empty; opts.IPURLs /
// opts.IPURL follow the same rule, and no profile target at all means no profile
// request.
//
// The heartbeat and the profile lookup each own an independent budget of
// opts.TimeoutMS (default DefaultTimeoutMS). Inside a group every attempt gets
// "remaining budget / remaining targets", so a target that fails fast leaves
// more time for the next one and the last target spends whatever is left. Only
// one heartbeat failure is reported for a whole group, failed wait time is never
// counted as latency, and a failed profile lookup neither clears OK nor touches
// the previously stored profile. A measured failure is returned as OK=false with
// a nil error; only unusable inputs (unknown target kind, invalid URLs) return an
// error.
func (p *Prober) Probe(ctx context.Context, target app.ProbeTarget, opts app.ProbeOptions) (app.ProbeOutcome, error) {
	timeout := time.Duration(opts.TimeoutMS) * time.Millisecond
	if timeout <= 0 {
		timeout = DefaultTimeoutMS * time.Millisecond
	}
	latencyURLs := latencyTargets(opts)
	for _, raw := range latencyURLs {
		if _, err := parseHTTPURL(raw); err != nil {
			return app.ProbeOutcome{}, fmt.Errorf("probe: latency url: %w", err)
		}
	}
	profileURLs := profileTargets(opts)
	for _, raw := range profileURLs {
		if _, err := parseHTTPURL(raw); err != nil {
			return app.ProbeOutcome{}, fmt.Errorf("probe: ip url: %w", err)
		}
	}

	switch target.Kind {
	case app.ProbeTargetNode, app.ProbeTargetChain, app.ProbeTargetChainCandidate, app.ProbeTargetEntry:
	default:
		return app.ProbeOutcome{}, fmt.Errorf("probe: unknown target kind %q", target.Kind)
	}
	at := p.now()
	out := app.ProbeOutcome{Target: target, At: at}

	heartbeatCtx, heartbeatCancel := context.WithTimeout(ctx, timeout)
	defer heartbeatCancel()
	dial, err := p.dialerFor(heartbeatCtx, target)
	if err != nil {
		out.Error = "dialer unavailable: " + err.Error()
		out.LatencyExhausted = 1
		out.FailedStage = app.ProbeStageLatency
		out.At = p.now()
		return out, nil
	}

	// Heartbeat: the first 200/204 wins and no backup is requested after it. A
	// target is only skipped by budget exhaustion or caller cancellation, so an
	// exhausted group is reported as exactly one node failure.
	heartbeatDeadline, _ := heartbeatCtx.Deadline()
	heartbeatStart := time.Now()
	var lastErr error
	for i, raw := range latencyURLs {
		if ctx.Err() != nil || heartbeatCtx.Err() != nil {
			lastErr = context.Cause(heartbeatCtx)
			break
		}
		budget := attemptBudget(heartbeatDeadline, len(latencyURLs)-i)
		if budget <= 0 {
			lastErr = context.DeadlineExceeded
			break
		}
		attemptCtx, attemptCancel := context.WithTimeout(heartbeatCtx, budget)
		latencyMS, _, reqErr := measureLatency(attemptCtx, dial, raw, budget)
		attemptCancel()
		out.LatencyAttempts = i + 1
		if reqErr == nil {
			out.OK = true
			out.LatencyMS = latencyMS
			out.LatencyURL = raw
			out.LatencyTargetIndex = i + 1
			out.LatencyFallbacks = i
			lastErr = nil
			break
		}
		lastErr = reqErr
	}
	out.LatencyElapsedMS = time.Since(heartbeatStart).Milliseconds()
	if !out.OK {
		if lastErr == nil {
			lastErr = errors.New("no heartbeat target")
		}
		out.Error = sanitizeError(lastErr)
		out.LatencyExhausted = 1
		out.FailedStage = app.ProbeStageLatency
		out.At = p.now()
		return out, nil
	}

	// A profile target that is the heartbeat that just succeeded answered
	// 200/204 without an exit IP, so it cannot contribute a profile.
	targets := make([]string, 0, len(profileURLs))
	for _, raw := range profileURLs {
		if raw == out.LatencyURL {
			continue
		}
		targets = append(targets, raw)
	}
	if len(targets) == 0 {
		out.At = p.now()
		return out, nil
	}
	// The profile lookup has its own budget: a slow geo API must not consume the
	// heartbeat budget or erase a successful latency measurement.
	profileCtx, profileCancel := context.WithTimeout(ctx, timeout)
	defer profileCancel()
	profileDeadline, _ := profileCtx.Deadline()
	profileStart := time.Now()
	for i, raw := range targets {
		if ctx.Err() != nil || profileCtx.Err() != nil {
			break
		}
		budget := attemptBudget(profileDeadline, len(targets)-i)
		if budget <= 0 {
			break
		}
		attemptCtx, attemptCancel := context.WithTimeout(profileCtx, budget)
		profile, reqErr := fetchExitProfile(attemptCtx, dial, raw, budget)
		attemptCancel()
		out.ProfileAttempts = i + 1
		if reqErr == nil {
			if ip, ok := normalizeExitIP(profile.ExitIP); ok {
				profile.ExitIP = ip
				out.ExitProfile = &profile
				out.ProfileURL = raw
				out.ProfileTargetIndex = i + 1
				out.ProfileFallbacks = i
				break
			}
			// A reachable target without a valid exit IP (error page, HTML body,
			// JSON without an address) keeps the old profile: try the next one.
		}
	}
	out.ProfileElapsedMS = time.Since(profileStart).Milliseconds()
	if out.ExitProfile == nil {
		out.ProfileExhausted = 1
		out.FailedStage = app.ProbeStageProfile
	}
	out.At = p.now()
	return out, nil
}

// latencyTargets returns the ordered heartbeat candidates: the configured list
// when non-empty, else the single-value mirror, else DefaultLatencyURL.
func latencyTargets(opts app.ProbeOptions) []string {
	urls := domain.NormalizeProbeURLs(opts.LatencyURLs, opts.LatencyURL)
	if len(urls) == 0 {
		return []string{DefaultLatencyURL}
	}
	return urls
}

// profileTargets returns the ordered exit-profile candidates. No configured
// target means no profile request; there is no default exit-IP service.
func profileTargets(opts app.ProbeOptions) []string {
	return domain.NormalizeProbeURLs(opts.IPURLs, opts.IPURL)
}

// attemptBudget splits the remaining group budget across the remaining targets.
// The last target gets everything that is left.
func attemptBudget(deadline time.Time, remainingTargets int) time.Duration {
	if remainingTargets < 1 {
		remainingTargets = 1
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return 0
	}
	budget := remaining / time.Duration(remainingTargets)
	if budget <= 0 {
		return remaining
	}
	return budget
}

// normalizeExitIP validates an exit IP and returns its canonical text. Only a
// real IP address is accepted, so a provider error page, an HTML body or a JSON
// error object never replaces a previously known profile.
func normalizeExitIP(raw string) (string, bool) {
	addr, err := netip.ParseAddr(strings.TrimSpace(raw))
	if err != nil {
		return "", false
	}
	if addr.Is4In6() {
		addr = addr.Unmap()
	}
	return addr.String(), true
}

// plainTextExitIP accepts a response body that is exactly one plain-text IP
// address (optionally quoted, as some services return a JSON string).
func plainTextExitIP(body []byte) (string, bool) {
	text := strings.TrimSpace(string(body))
	text = strings.Trim(text, `"`)
	if text == "" || len(text) > 64 {
		return "", false
	}
	return normalizeExitIP(text)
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
	profile, err := ParseExitProfile(body)
	if err != nil {
		// Some exit-IP services answer a bare IP as text/plain.
		if ip, ok := plainTextExitIP(body); ok {
			return domain.ExitProfile{ExitIP: ip}, nil
		}
		return domain.ExitProfile{}, err
	}
	return profile, nil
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
	// url.Error embeds the full request URL, which may carry credentials or
	// query parameters; keep only the underlying cause.
	var ue *url.Error
	if errors.As(err, &ue) && ue.Err != nil {
		err = ue.Err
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

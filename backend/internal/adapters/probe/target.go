package probe

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

const (
	// MaxReachabilityBodyBytes caps how much of a reachability response body is
	// retained for classification. The provider/challenge markers all sit in the
	// first bytes; a body longer than this is truncated, never treated as a
	// network failure.
	MaxReachabilityBodyBytes int64 = 8 << 10

	// reachabilityUserAgent is a plain desktop Chrome UA. The check is anonymous
	// and must look like an ordinary browser request; it must never carry an
	// Authorization header, API key or cookie.
	reachabilityUserAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
	// reachabilityAccept asks for JSON while still accepting a plain-text or
	// HTML error page (which is what a challenge looks like).
	reachabilityAccept = "application/json, text/plain, */*"
)

// ProbeReachabilityTarget sends one anonymous GET to one AI-entry target
// through the node's outbound and classifies the response.
//
// Rules (plan §5.2): explicit GET, redirects are never followed, exactly one
// request (no retry), no credentials/cookies, response headers within
// HeaderTimeoutMS, whole target within TimeoutMS, at most
// MaxReachabilityBodyBytes of body retained. Latency is measured from request
// start to response headers.
//
// A transport failure (DNS, connect, TLS) is returned as a fail item with the
// failing stage in its message, not as an error, so one unreachable target
// never aborts the four-target check. A local policy/outbound refusal (the
// node is disabled or has no effective local path) is returned as the coded
// target_unavailable error instead of being misclassified as a target network
// failure: the caller must stop the batch and keep the previous result. Invalid
// input (unknown target key, empty node key, bad URL or method) also returns an
// error.
func (p *Prober) ProbeReachabilityTarget(ctx context.Context, key domain.NodeKey, target domain.ReachabilityTarget) (domain.ReachabilityItem, error) {
	item := domain.ReachabilityItem{Target: strings.TrimSpace(target.Key), Name: target.Name}
	if !domain.IsBuiltInReachabilityTarget(target.Key) {
		return item, fmt.Errorf("probe: unknown reachability target %q", target.Key)
	}
	nodeKey := strings.TrimSpace(string(key))
	if nodeKey == "" {
		return item, errors.New("probe: reachability node key is required")
	}
	method := strings.ToUpper(strings.TrimSpace(target.Method))
	if method == "" {
		method = http.MethodGet
	}
	if method != http.MethodGet {
		return item, fmt.Errorf("probe: reachability target %q only supports GET (got %q)", target.Key, target.Method)
	}
	if _, err := parseHTTPURL(target.URL); err != nil {
		return item, fmt.Errorf("probe: reachability target url: %w", err)
	}

	totalTimeout := time.Duration(target.TimeoutMS) * time.Millisecond
	if totalTimeout <= 0 {
		totalTimeout = domain.DefaultReachabilityTimeoutMS * time.Millisecond
	}
	headerTimeout := time.Duration(target.HeaderTimeoutMS) * time.Millisecond
	if headerTimeout <= 0 {
		headerTimeout = domain.DefaultReachabilityHeaderTimeoutMS * time.Millisecond
	}
	if headerTimeout > totalTimeout {
		headerTimeout = totalTimeout
	}

	pctx, cancel := context.WithTimeout(ctx, totalTimeout)
	defer cancel()

	// Production dials through the node's effective path: the managed
	// node-access candidate selected for new connections when one exists, else
	// the node's direct outbound. There is no direct-dial fallback beyond that:
	// a missing outbound is a local condition and is reported as such.
	dial, err := p.dialerFor(pctx, app.ProbeTarget{Kind: app.ProbeTargetNodeAccess, NodeKey: domain.NodeKey(nodeKey)})
	if err != nil {
		if isLocalPolicyUnavailable(err) {
			return item, err
		}
		item.Status = domain.ReachabilityFail
		item.Message = "节点出站不可用，未能发起请求：" + sanitizeError(err)
		return item, nil
	}

	client := &http.Client{
		Transport: &http.Transport{
			// net/http dials with context.WithoutCancel(requestCtx), so a
			// Transport-level dial would keep running after this probe's
			// context is canceled (for example when a sibling target hits a
			// local policy refusal and the batch aborts) while the worker has
			// already returned and released its limiter slot. The probe owns
			// this independent request, so bind the dial to pctx directly:
			// cancellation and the total timeout release the underlying dial
			// together with the batch.
			DialContext: func(_ context.Context, network, address string) (net.Conn, error) {
				conn, derr := dial(pctx, network, address)
				if derr != nil && isLocalPolicyUnavailable(derr) {
					return nil, &localUnavailableDialError{err: derr}
				}
				return conn, derr
			},
			// No connection reuse means no implicit retry on a reused
			// connection: one check sends exactly one request per target.
			DisableKeepAlives:     true,
			ForceAttemptHTTP2:     false,
			TLSHandshakeTimeout:   headerTimeout,
			ResponseHeaderTimeout: headerTimeout,
			TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12},
		},
		// A redirect is a result, not a detour: return the 3xx response itself.
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	req, err := http.NewRequestWithContext(pctx, method, target.URL, nil)
	if err != nil {
		return item, fmt.Errorf("probe: build reachability request: %w", err)
	}
	req.Header.Set("User-Agent", reachabilityUserAgent)
	req.Header.Set("Accept", reachabilityAccept)

	start := time.Now()
	resp, err := client.Do(req)
	elapsed := time.Since(start)
	if err != nil {
		var local *localUnavailableDialError
		if errors.As(err, &local) {
			return item, local.err
		}
		item.Status = domain.ReachabilityFail
		item.Message = describeReachabilityTransportFailure(err, headerTimeout, totalTimeout)
		return item, nil
	}
	defer func() { _ = resp.Body.Close() }()

	// Only a prefix is read; a truncated body cannot invalidate the status line
	// and headers that already arrived, so a read error here is ignored.
	body, _ := io.ReadAll(io.LimitReader(resp.Body, MaxReachabilityBodyBytes))

	header := normalizeHeaders(resp.Header)
	status, message, cfRay := domain.ClassifyTargetProbe(target, resp.StatusCode, header, body)

	code := resp.StatusCode
	latencyMS := elapsed.Milliseconds()
	if latencyMS < 1 {
		latencyMS = 1
	}
	item.Status = status
	item.HTTPStatus = &code
	item.LatencyMS = &latencyMS
	item.Message = message
	item.CFRay = cfRay
	return item, nil
}

// localUnavailableDialError keeps a local policy/outbound refusal recognizable
// through net/http's transport wrapping so it can be returned as the original
// coded error instead of a target network failure.
type localUnavailableDialError struct{ err error }

func (e *localUnavailableDialError) Error() string { return e.err.Error() }
func (e *localUnavailableDialError) Unwrap() error { return e.err }

func isLocalPolicyUnavailable(err error) bool {
	code, _ := app.CodeOf(err)
	return code == app.CodeTargetUnavailable
}

// normalizeHeaders lower-cases HTTP field names (joining values that only
// differed by case) so the domain classifier can match them without depending
// on net/http's canonical form.
func normalizeHeaders(header http.Header) map[string][]string {
	out := make(map[string][]string, len(header))
	for name, values := range header {
		key := strings.ToLower(name)
		out[key] = append(out[key], values...)
	}
	return out
}

// describeReachabilityTransportFailure names the failing stage of a transport
// error. The raw error is deliberately not returned: the message is persisted
// and shown in the panel, and url.Error embeds the request URL.
func describeReachabilityTransportFailure(err error, headerTimeout, totalTimeout time.Duration) string {
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		if dnsErr.IsNotFound {
			return "网络连接失败：DNS 解析失败（主机不存在）"
		}
		return "网络连接失败：DNS 解析失败"
	}
	var certErr *tls.CertificateVerificationError
	if errors.As(err, &certErr) {
		return "TLS 握手失败：证书校验不通过"
	}
	var recordErr tls.RecordHeaderError
	if errors.As(err, &recordErr) {
		return "TLS 握手失败：对端返回的不是 TLS 记录"
	}
	msg := err.Error()
	switch {
	case errors.Is(err, context.Canceled):
		return "检测已取消，没有完成"
	case strings.Contains(msg, "timeout awaiting response headers"):
		return fmt.Sprintf("响应头超时：%s 内没有返回响应头", headerTimeout)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Sprintf("请求超时：%s 内没有完成", totalTimeout)
	case strings.Contains(msg, "connection refused"):
		return "连接失败：目标拒绝连接"
	case strings.Contains(msg, "connection reset"):
		return "连接失败：连接被重置"
	case strings.Contains(msg, "no route to host"):
		return "连接失败：目标不可达"
	case strings.Contains(msg, "i/o timeout"), strings.Contains(msg, "handshake timeout"):
		return "连接超时：未能在限定时间内完成握手"
	case strings.Contains(msg, "EOF"):
		return "连接被对端提前关闭，没有收到响应"
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return fmt.Sprintf("请求超时：%s 内没有完成", totalTimeout)
	}
	return "网络请求失败，没有收到响应"
}

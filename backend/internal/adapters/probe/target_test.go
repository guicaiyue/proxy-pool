package probe

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// reachabilityProvider is a fake DialerProvider: it records the target it was
// asked for and hands out a dial function (a direct one unless overridden).
type reachabilityProvider struct {
	mu      sync.Mutex
	targets []app.ProbeTarget
	dial    DialFunc
	err     error
}

func (p *reachabilityProvider) DialerFor(ctx context.Context, target app.ProbeTarget) (DialFunc, error) {
	p.mu.Lock()
	p.targets = append(p.targets, target)
	p.mu.Unlock()
	if p.err != nil {
		return nil, p.err
	}
	if p.dial != nil {
		return p.dial, nil
	}
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		return (&net.Dialer{Timeout: 2 * time.Second}).DialContext(ctx, network, address)
	}, nil
}

func (p *reachabilityProvider) calls() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.targets)
}

func (p *reachabilityProvider) lastTarget() app.ProbeTarget {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.targets) == 0 {
		return app.ProbeTarget{}
	}
	return p.targets[len(p.targets)-1]
}

// requestLog captures what the test server actually received, without a race
// between the handler goroutine and the assertions.
type requestLog struct {
	mu      sync.Mutex
	count   int
	paths   []string
	methods []string
	ua      []string
	accept  []string
	auth    []string
	cookie  []string
}

func (l *requestLog) record(r *http.Request) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.count++
	l.paths = append(l.paths, r.URL.Path)
	l.methods = append(l.methods, r.Method)
	l.ua = append(l.ua, r.Header.Get("User-Agent"))
	l.accept = append(l.accept, r.Header.Get("Accept"))
	l.auth = append(l.auth, r.Header.Get("Authorization"))
	l.cookie = append(l.cookie, r.Header.Get("Cookie"))
}

func (l *requestLog) snapshot() requestLog {
	l.mu.Lock()
	defer l.mu.Unlock()
	return requestLog{
		count: l.count, paths: append([]string(nil), l.paths...),
		methods: append([]string(nil), l.methods...), ua: append([]string(nil), l.ua...),
		accept: append([]string(nil), l.accept...), auth: append([]string(nil), l.auth...),
		cookie: append([]string(nil), l.cookie...),
	}
}

func reachabilityTargetFor(key, url string) domain.ReachabilityTarget {
	for _, target := range domain.DefaultReachabilityTargets() {
		if target.Key == key {
			target.URL = url
			target.TimeoutMS = 3000
			target.HeaderTimeoutMS = 2000
			return target
		}
	}
	panic("no built-in target " + key)
}

func TestProbeReachabilityTargetPassesAndSendsOneAnonymousRequest(t *testing.T) {
	log := &requestLog{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		log.record(r)
		w.Header().Set("CF-Ray", "8f1c2d3e4f5a6b7c-SJC")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":{"message":"You didn't provide an API key.","type":"invalid_request_error","param":null,"code":"invalid_api_key"}}`)
	}))
	defer srv.Close()

	provider := &reachabilityProvider{}
	p := &Prober{Dialers: provider}
	item, err := p.ProbeReachabilityTarget(context.Background(), "nk_a",
		reachabilityTargetFor("openai", srv.URL+"/v1/models"))
	if err != nil {
		t.Fatalf("ProbeReachabilityTarget: %v", err)
	}
	if item.Status != domain.ReachabilityPass {
		t.Fatalf("status = %q, message = %q", item.Status, item.Message)
	}
	if item.Target != "openai" || item.Name != "OpenAI" {
		t.Errorf("target/name = %q/%q", item.Target, item.Name)
	}
	if item.HTTPStatus == nil || *item.HTTPStatus != http.StatusUnauthorized {
		t.Errorf("http status = %v", item.HTTPStatus)
	}
	if item.LatencyMS == nil || *item.LatencyMS < 1 {
		t.Errorf("latency = %v", item.LatencyMS)
	}
	if item.CFRay != "8f1c2d3e4f5a6b7c-SJC" {
		t.Errorf("cf-ray = %q", item.CFRay)
	}
	if strings.TrimSpace(item.Message) == "" {
		t.Error("message is empty")
	}

	// Exactly one request, explicit GET, browser UA + Accept, no credentials.
	got := log.snapshot()
	if got.count != 1 {
		t.Fatalf("requests = %d, want 1", got.count)
	}
	if got.methods[0] != http.MethodGet {
		t.Errorf("method = %q, want GET", got.methods[0])
	}
	if got.paths[0] != "/v1/models" {
		t.Errorf("path = %q", got.paths[0])
	}
	if !strings.Contains(got.ua[0], "Chrome/") {
		t.Errorf("user-agent = %q, want a Chrome UA", got.ua[0])
	}
	if strings.TrimSpace(got.accept[0]) == "" {
		t.Error("Accept header is missing")
	}
	if got.auth[0] != "" || got.cookie[0] != "" {
		t.Errorf("credentials sent: authorization=%q cookie=%q", got.auth[0], got.cookie[0])
	}

	// The dialer was resolved for the node outbound, not a direct connection.
	if provider.calls() != 1 {
		t.Fatalf("dialer provider calls = %d, want 1", provider.calls())
	}
	target := provider.lastTarget()
	if target.Kind != app.ProbeTargetNodeAccess || target.NodeKey != "nk_a" {
		t.Errorf("probe target = %+v, want node nk_a", target)
	}
}

func TestProbeReachabilityTargetDoesNotFollowRedirect(t *testing.T) {
	log := &requestLog{}
	mux := http.NewServeMux()
	mux.HandleFunc("/start", func(w http.ResponseWriter, r *http.Request) {
		log.record(r)
		http.Redirect(w, r, "/next", http.StatusFound)
	})
	mux.HandleFunc("/next", func(w http.ResponseWriter, r *http.Request) {
		log.record(r)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"kind":"discovery#restDescription"}`)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	provider := &reachabilityProvider{}
	p := &Prober{Dialers: provider}
	item, err := p.ProbeReachabilityTarget(context.Background(), "nk_a",
		reachabilityTargetFor("gemini", srv.URL+"/start"))
	if err != nil {
		t.Fatalf("ProbeReachabilityTarget: %v", err)
	}
	got := log.snapshot()
	if got.count != 1 {
		t.Fatalf("requests = %d (%v), want only the redirect itself", got.count, got.paths)
	}
	for _, path := range got.paths {
		if path == "/next" {
			t.Fatalf("redirect target was followed: %v", got.paths)
		}
	}
	if item.Status != domain.ReachabilityWarn {
		t.Fatalf("status = %q, want warn (message %q)", item.Status, item.Message)
	}
	if item.HTTPStatus == nil || *item.HTTPStatus != http.StatusFound {
		t.Errorf("http status = %v, want 302", item.HTTPStatus)
	}
}

func TestProbeReachabilityTargetRetainsOnlyBodyPrefix(t *testing.T) {
	if MaxReachabilityBodyBytes != 8<<10 {
		t.Fatalf("MaxReachabilityBodyBytes = %d, want 8192", MaxReachabilityBodyBytes)
	}
	// The auth-error marker sits past the retained window, so the response is
	// a 401 without a recognizable feature: warn, not pass, and not a
	// transport failure either.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(strings.Repeat(" ", int(MaxReachabilityBodyBytes))))
		_, _ = io.WriteString(w, `{"error":{"code":"invalid_api_key"}}`)
	}))
	defer srv.Close()

	p := &Prober{Dialers: &reachabilityProvider{}}
	item, err := p.ProbeReachabilityTarget(context.Background(), "nk_a",
		reachabilityTargetFor("openai", srv.URL+"/v1/models"))
	if err != nil {
		t.Fatalf("ProbeReachabilityTarget: %v", err)
	}
	if item.Status != domain.ReachabilityWarn {
		t.Fatalf("status = %q, want warn (message %q)", item.Status, item.Message)
	}
	if item.HTTPStatus == nil || *item.HTTPStatus != http.StatusUnauthorized {
		t.Errorf("http status = %v, want 401", item.HTTPStatus)
	}
}

func TestProbeReachabilityTargetLargeDiscoveryDocumentStillPasses(t *testing.T) {
	// A real Discovery document is far larger than the prefix window; the
	// truncation must not turn an identifiable response into a failure.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"kind":"discovery#restDescription","discoveryVersion":"v1","id":"generativelanguage:v1beta","name":"generativelanguage","rootUrl":"https://generativelanguage.googleapis.com/","schemas":{`)
		_, _ = w.Write([]byte(strings.Repeat(`"Filler":{"type":"object"},`, 4096)))
	}))
	defer srv.Close()

	p := &Prober{Dialers: &reachabilityProvider{}}
	item, err := p.ProbeReachabilityTarget(context.Background(), "nk_a",
		reachabilityTargetFor("gemini", srv.URL+"/$discovery/rest?version=v1beta"))
	if err != nil {
		t.Fatalf("ProbeReachabilityTarget: %v", err)
	}
	if item.Status != domain.ReachabilityPass {
		t.Fatalf("status = %q, want pass (message %q)", item.Status, item.Message)
	}
	if item.HTTPStatus == nil || *item.HTTPStatus != http.StatusOK {
		t.Errorf("http status = %v, want 200", item.HTTPStatus)
	}
}

func TestProbeReachabilityTargetChallengeAndHeaderNormalization(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Deliberately non-canonical header names: the adapter must normalize
		// them before classification.
		w.Header()["CF-Ray"] = []string{"8f1c2d3e4f5a6b7c-SJC"}
		w.Header()["CF-Mitigated"] = []string{"challenge"}
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, `<html><body>Just a moment...</body></html>`)
	}))
	defer srv.Close()

	p := &Prober{Dialers: &reachabilityProvider{}}
	item, err := p.ProbeReachabilityTarget(context.Background(), "nk_a",
		reachabilityTargetFor("openai", srv.URL+"/v1/models"))
	if err != nil {
		t.Fatalf("ProbeReachabilityTarget: %v", err)
	}
	if item.Status != domain.ReachabilityChallenge {
		t.Fatalf("status = %q, want challenge (message %q)", item.Status, item.Message)
	}
	if item.CFRay != "8f1c2d3e4f5a6b7c-SJC" {
		t.Errorf("cf-ray = %q", item.CFRay)
	}
	if item.HTTPStatus == nil || *item.HTTPStatus != http.StatusForbidden {
		t.Errorf("http status = %v, want 403", item.HTTPStatus)
	}
}

func TestNormalizeHeaders(t *testing.T) {
	got := normalizeHeaders(http.Header{
		"CF-Ray":       {"abc-123"},
		"Cf-Mitigated": {"challenge"},
		"Server":       {"cloudflare", "edge"},
	})
	if len(got) != 3 {
		t.Fatalf("normalized headers = %v", got)
	}
	for _, key := range []string{"cf-ray", "cf-mitigated", "server"} {
		if _, ok := got[key]; !ok {
			t.Errorf("missing lower-case key %q in %v", key, got)
		}
	}
	if len(got["server"]) != 2 {
		t.Errorf("multi-value header lost values: %v", got["server"])
	}
}

func TestProbeReachabilityTargetLatencyMeasuresResponseHeaders(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(40 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":{"code":"invalid_api_key"}}`)
	}))
	defer srv.Close()

	p := &Prober{Dialers: &reachabilityProvider{}}
	item, err := p.ProbeReachabilityTarget(context.Background(), "nk_a",
		reachabilityTargetFor("openai", srv.URL+"/v1/models"))
	if err != nil {
		t.Fatalf("ProbeReachabilityTarget: %v", err)
	}
	if item.Status != domain.ReachabilityPass {
		t.Fatalf("status = %q (message %q)", item.Status, item.Message)
	}
	if item.LatencyMS == nil || *item.LatencyMS < 30 {
		t.Fatalf("latency = %v, want >= 30ms", item.LatencyMS)
	}
}

func TestProbeReachabilityTargetHeaderTimeout(t *testing.T) {
	var requests int
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests++
		mu.Unlock()
		time.Sleep(300 * time.Millisecond)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	target := reachabilityTargetFor("openai", srv.URL+"/v1/models")
	target.HeaderTimeoutMS = 60
	target.TimeoutMS = 3000
	p := &Prober{Dialers: &reachabilityProvider{}}
	item, err := p.ProbeReachabilityTarget(context.Background(), "nk_a", target)
	if err != nil {
		t.Fatalf("ProbeReachabilityTarget: %v", err)
	}
	if item.Status != domain.ReachabilityFail {
		t.Fatalf("status = %q, want fail (message %q)", item.Status, item.Message)
	}
	if !strings.Contains(item.Message, "响应头超时") {
		t.Errorf("message = %q, want a header-timeout stage", item.Message)
	}
	if item.HTTPStatus != nil || item.LatencyMS != nil {
		t.Errorf("timeout must not report measurements: status=%v latency=%v", item.HTTPStatus, item.LatencyMS)
	}
	mu.Lock()
	defer mu.Unlock()
	if requests != 1 {
		t.Fatalf("requests = %d, want 1 (no retry)", requests)
	}
}

func TestProbeReachabilityTargetServerErrorIsNotRetried(t *testing.T) {
	log := &requestLog{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		log.record(r)
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, "internal error")
	}))
	defer srv.Close()

	p := &Prober{Dialers: &reachabilityProvider{}}
	item, err := p.ProbeReachabilityTarget(context.Background(), "nk_a",
		reachabilityTargetFor("openai", srv.URL+"/v1/models"))
	if err != nil {
		t.Fatalf("ProbeReachabilityTarget: %v", err)
	}
	if item.Status != domain.ReachabilityFail {
		t.Fatalf("status = %q, want fail (message %q)", item.Status, item.Message)
	}
	if got := log.snapshot(); got.count != 1 {
		t.Fatalf("requests = %d, want 1 (no retry)", got.count)
	}
}

func TestProbeReachabilityTargetTransportFailuresAreFailItems(t *testing.T) {
	cases := []struct {
		name        string
		provider    *reachabilityProvider
		url         string
		wantMessage string
	}{
		{
			name: "dialer provider error",
			provider: &reachabilityProvider{
				err: errors.New("engine: node has no outbound"),
			},
			url:         "https://api.openai.com/v1/models",
			wantMessage: "节点出站不可用",
		},
		{
			name: "dns failure",
			provider: &reachabilityProvider{
				dial: func(ctx context.Context, network, address string) (net.Conn, error) {
					return nil, &net.DNSError{Err: "no such host", Name: "api.openai.com", IsNotFound: true}
				},
			},
			url:         "https://api.openai.com/v1/models",
			wantMessage: "DNS 解析失败",
		},
		{
			name: "connection refused",
			provider: &reachabilityProvider{
				dial: func(ctx context.Context, network, address string) (net.Conn, error) {
					return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
				},
			},
			url:         "https://api.openai.com/v1/models",
			wantMessage: "连接失败",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := &Prober{Dialers: tc.provider}
			target := reachabilityTargetFor("openai", tc.url)
			item, err := p.ProbeReachabilityTarget(context.Background(), "nk_a", target)
			if err != nil {
				t.Fatalf("transport failure returned an error: %v", err)
			}
			if item.Status != domain.ReachabilityFail {
				t.Fatalf("status = %q, want fail (message %q)", item.Status, item.Message)
			}
			if !strings.Contains(item.Message, tc.wantMessage) {
				t.Errorf("message = %q, want it to contain %q", item.Message, tc.wantMessage)
			}
			if item.HTTPStatus != nil || item.LatencyMS != nil {
				t.Errorf("transport failure must not report measurements: status=%v latency=%v", item.HTTPStatus, item.LatencyMS)
			}
			if item.Target != "openai" || item.Name != "OpenAI" {
				t.Errorf("target/name = %q/%q", item.Target, item.Name)
			}
		})
	}
}

func TestProbeReachabilityTargetTLSFailureIsFailItem(t *testing.T) {
	// The test server's certificate is not trusted by the probe transport, so
	// the handshake fails; that is a fail item naming the TLS stage.
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	p := &Prober{Dialers: &reachabilityProvider{}}
	item, err := p.ProbeReachabilityTarget(context.Background(), "nk_a",
		reachabilityTargetFor("openai", srv.URL+"/v1/models"))
	if err != nil {
		t.Fatalf("TLS failure returned an error: %v", err)
	}
	if item.Status != domain.ReachabilityFail {
		t.Fatalf("status = %q, want fail (message %q)", item.Status, item.Message)
	}
	if !strings.Contains(item.Message, "TLS 握手失败") {
		t.Errorf("message = %q, want a TLS stage", item.Message)
	}
	if item.HTTPStatus != nil || item.LatencyMS != nil {
		t.Errorf("TLS failure must not report measurements: status=%v latency=%v", item.HTTPStatus, item.LatencyMS)
	}
}

func TestProbeReachabilityTargetRejectsInvalidInput(t *testing.T) {
	p := &Prober{Dialers: &reachabilityProvider{}}
	base := reachabilityTargetFor("openai", "https://api.openai.com/v1/models")
	ctx := context.Background()

	unknown := base
	unknown.Key = "mistral"
	if _, err := p.ProbeReachabilityTarget(ctx, "nk_a", unknown); err == nil {
		t.Error("unknown target key should return an error")
	}
	if _, err := p.ProbeReachabilityTarget(ctx, "  ", base); err == nil {
		t.Error("empty node key should return an error")
	}
	badURL := base
	badURL.URL = "ftp://api.openai.com/v1/models"
	if _, err := p.ProbeReachabilityTarget(ctx, "nk_a", badURL); err == nil {
		t.Error("non-http target url should return an error")
	}
	badMethod := base
	badMethod.Method = "POST"
	if _, err := p.ProbeReachabilityTarget(ctx, "nk_a", badMethod); err == nil {
		t.Error("non-GET method should return an error")
	}
	// An unset method defaults to GET rather than failing.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("method = %q, want GET", r.Method)
		}
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":{"code":"invalid_api_key"}}`)
	}))
	defer srv.Close()
	noMethod := reachabilityTargetFor("openai", srv.URL+"/v1/models")
	noMethod.Method = ""
	item, err := p.ProbeReachabilityTarget(ctx, "nk_a", noMethod)
	if err != nil {
		t.Fatalf("empty method: %v", err)
	}
	if item.Status != domain.ReachabilityPass {
		t.Fatalf("empty method status = %q (message %q)", item.Status, item.Message)
	}
}

// TestProbeReachabilityTargetLocalPolicyRefusalIsError: a local policy/outbound
// refusal (disabled node or no effective local path) must stay a coded
// target_unavailable error so the batch can stop and the last persisted result
// is preserved. It is never downgraded to a per-target fail item; ordinary
// network errors remain fail items (covered above).
func TestProbeReachabilityTargetLocalPolicyRefusalIsError(t *testing.T) {
	local := app.NewError(app.CodeTargetUnavailable, "landing node unavailable")
	cases := []struct {
		name     string
		provider *reachabilityProvider
	}{
		{
			name: "dial refused by local policy",
			provider: &reachabilityProvider{
				dial: func(ctx context.Context, network, address string) (net.Conn, error) {
					return nil, local
				},
			},
		},
		{
			name:     "dialer provider refused locally",
			provider: &reachabilityProvider{err: local},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := &Prober{Dialers: tc.provider}
			item, err := p.ProbeReachabilityTarget(context.Background(), "nk_a",
				reachabilityTargetFor("openai", "https://api.openai.com/v1/models"))
			if err == nil {
				t.Fatalf("local refusal returned a fail item instead of an error: %+v", item)
			}
			if code, _ := app.CodeOf(err); code != app.CodeTargetUnavailable {
				t.Fatalf("err code = %q, want %q (err=%v)", code, app.CodeTargetUnavailable, err)
			}
			if item.Target != "openai" {
				t.Fatalf("item target = %q, want openai", item.Target)
			}
		})
	}
}

// TestProbeReachabilityTargetDialStopsWithProbeContext: net/http dials with
// context.WithoutCancel(requestCtx), so binding DialContext to its transport
// context would let a dial outlive the probe's timeout/cancellation. The probe
// owns this independent request; its dial must stop when pctx ends.
func TestProbeReachabilityTargetDialStopsWithProbeContext(t *testing.T) {
	started := make(chan struct{})
	exited := make(chan struct{})
	provider := &reachabilityProvider{
		dial: func(ctx context.Context, network, address string) (net.Conn, error) {
			close(started)
			<-ctx.Done()
			close(exited)
			return nil, ctx.Err()
		},
	}
	p := &Prober{Dialers: provider}
	target := reachabilityTargetFor("openai", "https://api.openai.com/v1/models")
	target.TimeoutMS = 50
	target.HeaderTimeoutMS = 50
	item, err := p.ProbeReachabilityTarget(context.Background(), "nk_a", target)
	if err != nil {
		t.Fatalf("probe returned unexpected error: %v", err)
	}
	select {
	case <-started:
	default:
		t.Fatal("dial never started")
	}
	select {
	case <-exited:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("dial did not stop when the probe context timed out")
	}
	if item.Status != domain.ReachabilityFail {
		t.Fatalf("timeout item status = %q, want fail", item.Status)
	}
}

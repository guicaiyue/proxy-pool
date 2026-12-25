package probe

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
)

// fallbackServer builds an httptest server with the endpoints used by the
// probe fallback tests and exposes per-path hit counters.
type fallbackServer struct {
	*httptest.Server
	hits map[string]*atomic.Int32
}

func newFallbackServer(t *testing.T) *fallbackServer {
	t.Helper()
	hits := map[string]*atomic.Int32{}
	// Counters are created up front: the test goroutine reads the map while
	// handler goroutines bump the counters, so the map itself must not change.
	counter := func(path string) *atomic.Int32 {
		c := &atomic.Int32{}
		hits[path] = c
		return c
	}
	hbOK := counter("/hb/ok")
	hbBackup := counter("/hb/backup")
	hbBad := counter("/hb/bad")
	hbSlow := counter("/hb/slow")
	hbBlock := counter("/hb/block")
	ipJSON := counter("/ip/json")
	ipInvalid := counter("/ip/invalid")
	ipPlain := counter("/ip/plain")
	ipError := counter("/ip/error")
	mux := http.NewServeMux()
	mux.HandleFunc("/hb/ok", func(w http.ResponseWriter, r *http.Request) {
		hbOK.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/hb/backup", func(w http.ResponseWriter, r *http.Request) {
		hbBackup.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/hb/bad", func(w http.ResponseWriter, r *http.Request) {
		hbBad.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	})
	mux.HandleFunc("/hb/slow", func(w http.ResponseWriter, r *http.Request) {
		hbSlow.Add(1)
		time.Sleep(300 * time.Millisecond)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/hb/block", func(w http.ResponseWriter, r *http.Request) {
		hbBlock.Add(1)
		<-r.Context().Done()
	})
	mux.HandleFunc("/ip/json", func(w http.ResponseWriter, r *http.Request) {
		ipJSON.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ip":"198.51.100.9","city":"Ashburn","country":"US"}`)
	})
	mux.HandleFunc("/ip/invalid", func(w http.ResponseWriter, r *http.Request) {
		ipInvalid.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ip":"not-an-ip"}`)
	})
	mux.HandleFunc("/ip/plain", func(w http.ResponseWriter, r *http.Request) {
		ipPlain.Add(1)
		w.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(w, "203.0.113.5\n")
	})
	mux.HandleFunc("/ip/error", func(w http.ResponseWriter, r *http.Request) {
		ipError.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return &fallbackServer{Server: srv, hits: hits}
}

func (s *fallbackServer) hitCount(t *testing.T, path string) int32 {
	t.Helper()
	c, ok := s.hits[path]
	if !ok {
		t.Fatalf("no hit counter for %q", path)
	}
	return c.Load()
}

func newFallbackProber() *Prober {
	return &Prober{Dialers: &directProvider{}}
}

func TestProbeHeartbeatFirstTargetSuccessSkipsBackups(t *testing.T) {
	srv := newFallbackServer(t)
	out, err := newFallbackProber().Probe(context.Background(),
		app.ProbeTarget{Kind: app.ProbeTargetNode, NodeKey: "nk_a"},
		app.ProbeOptions{
			LatencyURLs: []string{srv.URL + "/hb/ok", srv.URL + "/hb/backup"},
			IPURLs:      []string{srv.URL + "/ip/json", srv.URL + "/ip/plain"},
			TimeoutMS:   3000,
		})
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if !out.OK || out.LatencyMS < 1 || out.LatencyTargetIndex != 1 || out.LatencyAttempts != 1 || out.LatencyFallbacks != 0 {
		t.Fatalf("first-target outcome = %+v", out)
	}
	if out.LatencyURL != srv.URL+"/hb/ok" {
		t.Fatalf("latency target = %q", out.LatencyURL)
	}
	if got := srv.hitCount(t, "/hb/backup"); got != 0 {
		t.Fatalf("backup heartbeat target requested %d times, want 0", got)
	}
	if out.ExitProfile == nil || out.ExitProfile.ExitIP != "198.51.100.9" || out.ProfileTargetIndex != 1 {
		t.Fatalf("profile outcome = %+v", out)
	}
	if got := srv.hitCount(t, "/ip/plain"); got != 0 {
		t.Fatalf("backup profile target requested %d times, want 0", got)
	}
}

func TestProbeHeartbeatFallsBackAfterFailure(t *testing.T) {
	srv := newFallbackServer(t)
	out, err := newFallbackProber().Probe(context.Background(),
		app.ProbeTarget{Kind: app.ProbeTargetNode, NodeKey: "nk_a"},
		app.ProbeOptions{
			LatencyURLs: []string{srv.URL + "/hb/bad", srv.URL + "/hb/ok"},
			TimeoutMS:   3000,
		})
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if !out.OK || out.LatencyTargetIndex != 2 || out.LatencyAttempts != 2 || out.LatencyFallbacks != 1 {
		t.Fatalf("fallback outcome = %+v", out)
	}
	if out.LatencyURL != srv.URL+"/hb/ok" || out.LatencyMS < 1 {
		t.Fatalf("fallback target/latency = %q/%d, want the backup target with a measured latency", out.LatencyURL, out.LatencyMS)
	}
	if out.LatencyExhausted != 0 || out.FailedStage != "" {
		t.Fatalf("successful fallback reported failure: %+v", out)
	}
	// No profile list was configured: no profile request and no failure stage.
	if out.ExitProfile != nil || out.ProfileAttempts != 0 || out.ProfileExhausted != 0 {
		t.Fatalf("empty profile list sent a request: %+v", out)
	}
	if srv.hitCount(t, "/hb/bad") != 1 || srv.hitCount(t, "/hb/ok") != 1 {
		t.Fatalf("hits = bad:%d ok:%d", srv.hitCount(t, "/hb/bad"), srv.hitCount(t, "/hb/ok"))
	}
}

func TestProbeHeartbeatAllTargetsTimeoutReportsOneFailure(t *testing.T) {
	srv := newFallbackServer(t)
	started := time.Now()
	out, err := newFallbackProber().Probe(context.Background(),
		app.ProbeTarget{Kind: app.ProbeTargetNode, NodeKey: "nk_a"},
		app.ProbeOptions{
			LatencyURLs: []string{srv.URL + "/hb/slow", srv.URL + "/hb/slow?2"},
			TimeoutMS:   150,
		})
	elapsed := time.Since(started)
	if err != nil {
		t.Fatalf("Probe returned error for measured failure: %v", err)
	}
	if out.OK || out.LatencyMS != 0 || out.LatencyExhausted != 1 || out.FailedStage != app.ProbeStageLatency {
		t.Fatalf("timeout outcome = %+v", out)
	}
	if out.LatencyAttempts != 2 || out.Error == "" {
		t.Fatalf("attempts/error = %+v", out)
	}
	// Every attempt is bounded by its budget slice of the 150ms group budget.
	if elapsed > 2*time.Second {
		t.Fatalf("exhausted heartbeat took %v, want roughly the group budget", elapsed)
	}
}

func TestProbeShortBudgetLeavesTimeForBackup(t *testing.T) {
	srv := newFallbackServer(t)
	started := time.Now()
	out, err := newFallbackProber().Probe(context.Background(),
		app.ProbeTarget{Kind: app.ProbeTargetNode, NodeKey: "nk_a"},
		app.ProbeOptions{
			LatencyURLs: []string{srv.URL + "/hb/slow", srv.URL + "/hb/ok"},
			TimeoutMS:   400,
		})
	elapsed := time.Since(started)
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if !out.OK || out.LatencyTargetIndex != 2 || out.LatencyFallbacks != 1 {
		t.Fatalf("short-budget outcome = %+v", out)
	}
	// The slow first target spends only its share (~200ms) of the budget, so the
	// backup still gets a usable slice and latency stays the fast one's time.
	if elapsed > 3*time.Second {
		t.Fatalf("short-budget probe took %v", elapsed)
	}
	if out.LatencyMS > 200 {
		t.Fatalf("latency = %dms, want only the successful attempt's time", out.LatencyMS)
	}
	if out.LatencyElapsedMS < 100 {
		t.Fatalf("latency group elapsed = %dms, want the failed wait to be visible", out.LatencyElapsedMS)
	}
}

func TestProbeContextCancelStopsFallback(t *testing.T) {
	srv := newFallbackServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for srv.hitCount(t, "/hb/block") == 0 {
			time.Sleep(5 * time.Millisecond)
		}
		cancel()
	}()
	started := time.Now()
	out, err := newFallbackProber().Probe(ctx,
		app.ProbeTarget{Kind: app.ProbeTargetNode, NodeKey: "nk_a"},
		app.ProbeOptions{
			LatencyURLs: []string{srv.URL + "/hb/block", srv.URL + "/hb/ok"},
			TimeoutMS:   5000,
		})
	<-done
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if out.OK || out.LatencyAttempts != 1 || out.LatencyExhausted != 1 {
		t.Fatalf("canceled outcome = %+v", out)
	}
	if time.Since(started) > 2*time.Second {
		t.Fatalf("canceled probe took %v", time.Since(started))
	}
	if got := srv.hitCount(t, "/hb/ok"); got != 0 {
		t.Fatalf("backup requested after cancel (%d)", got)
	}
}

func TestProbeAlreadyCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	out, err := newFallbackProber().Probe(ctx,
		app.ProbeTarget{Kind: app.ProbeTargetNode, NodeKey: "nk_a"},
		app.ProbeOptions{LatencyURLs: []string{"https://probe.invalid/204"}, TimeoutMS: 1000})
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if out.OK || out.LatencyAttempts != 0 || out.LatencyExhausted != 1 || out.Error == "" {
		t.Fatalf("pre-canceled outcome = %+v", out)
	}
}

func TestProbeProfileFallsBackOnInvalidIP(t *testing.T) {
	srv := newFallbackServer(t)
	out, err := newFallbackProber().Probe(context.Background(),
		app.ProbeTarget{Kind: app.ProbeTargetNode, NodeKey: "nk_a"},
		app.ProbeOptions{
			LatencyURLs: []string{srv.URL + "/hb/ok"},
			IPURLs:      []string{srv.URL + "/ip/invalid", srv.URL + "/ip/json"},
			TimeoutMS:   3000,
		})
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if !out.OK {
		t.Fatalf("profile fallback cleared the heartbeat: %+v", out)
	}
	if out.ExitProfile == nil || out.ExitProfile.ExitIP != "198.51.100.9" {
		t.Fatalf("profile = %+v", out.ExitProfile)
	}
	if out.ProfileTargetIndex != 2 || out.ProfileAttempts != 2 || out.ProfileFallbacks != 1 || out.ProfileExhausted != 0 {
		t.Fatalf("profile diagnostics = %+v", out)
	}
}

func TestProbeProfilePlainTextIP(t *testing.T) {
	srv := newFallbackServer(t)
	out, err := newFallbackProber().Probe(context.Background(),
		app.ProbeTarget{Kind: app.ProbeTargetNode, NodeKey: "nk_a"},
		app.ProbeOptions{
			LatencyURLs: []string{srv.URL + "/hb/ok"},
			IPURLs:      []string{srv.URL + "/ip/plain"},
			TimeoutMS:   3000,
		})
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if out.ExitProfile == nil || out.ExitProfile.ExitIP != "203.0.113.5" {
		t.Fatalf("plain-text profile = %+v", out.ExitProfile)
	}
	if out.FailedStage != "" || out.ProfileExhausted != 0 {
		t.Fatalf("plain-text profile reported failure: %+v", out)
	}
}

func TestProbeProfileFailureKeepsHeartbeatSuccess(t *testing.T) {
	srv := newFallbackServer(t)
	out, err := newFallbackProber().Probe(context.Background(),
		app.ProbeTarget{Kind: app.ProbeTargetNode, NodeKey: "nk_a"},
		app.ProbeOptions{
			LatencyURLs: []string{srv.URL + "/hb/ok"},
			IPURLs:      []string{srv.URL + "/ip/error", srv.URL + "/ip/invalid"},
			TimeoutMS:   2000,
		})
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if !out.OK || out.LatencyMS < 1 || out.ExitProfile != nil {
		t.Fatalf("profile-failure outcome = %+v", out)
	}
	if out.ProfileExhausted != 1 || out.FailedStage != app.ProbeStageProfile || out.ProfileAttempts != 2 {
		t.Fatalf("profile diagnostics = %+v", out)
	}
}

func TestProbeProfileTargetEqualToHeartbeatIsSkipped(t *testing.T) {
	srv := newFallbackServer(t)
	url := srv.URL + "/hb/ok"
	out, err := newFallbackProber().Probe(context.Background(),
		app.ProbeTarget{Kind: app.ProbeTargetNode, NodeKey: "nk_a"},
		app.ProbeOptions{
			LatencyURLs: []string{url},
			IPURLs:      []string{url},
			TimeoutMS:   2000,
		})
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if !out.OK || out.ExitProfile != nil || out.ProfileAttempts != 0 {
		t.Fatalf("same-target outcome = %+v", out)
	}
	if out.FailedStage != "" || out.ProfileExhausted != 0 {
		t.Fatalf("skipped profile reported failure: %+v", out)
	}
}

func TestProbeInvalidCandidateURLIsAnInputError(t *testing.T) {
	srv := newFallbackServer(t)
	p := newFallbackProber()
	if _, err := p.Probe(context.Background(), app.ProbeTarget{Kind: app.ProbeTargetNode},
		app.ProbeOptions{LatencyURLs: []string{"ftp://x.example/204"}, TimeoutMS: 1000}); err == nil {
		t.Fatal("non-http latency target accepted")
	}
	if _, err := p.Probe(context.Background(), app.ProbeTarget{Kind: app.ProbeTargetNode},
		app.ProbeOptions{LatencyURLs: []string{srv.URL + "/hb/ok"}, IPURLs: []string{"nope"}, TimeoutMS: 1000}); err == nil {
		t.Fatal("invalid ip target accepted")
	}
}

func TestProbeSingleTargetKeepsConfiguredTimeout(t *testing.T) {
	srv := newFallbackServer(t)
	// A single target has the whole budget to itself: the 300ms response must
	// still be measured successfully under a 2s timeout.
	out, err := newFallbackProber().Probe(context.Background(),
		app.ProbeTarget{Kind: app.ProbeTargetNode, NodeKey: "nk_a"},
		app.ProbeOptions{LatencyURLs: []string{srv.URL + "/hb/slow"}, TimeoutMS: 2000})
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if !out.OK || out.LatencyTargetIndex != 1 || out.LatencyAttempts != 1 {
		t.Fatalf("single-target outcome = %+v", out)
	}
	if out.Error != "" {
		t.Fatalf("unexpected error text %q", out.Error)
	}
}

// Fixed chain and entry probes keep their existing single-target behavior: the
// app layer hands them one-element heartbeat and profile lists holding the
// highest-priority target, so they issue exactly one request per group and never
// walk the fallback lists.
func TestProbeSingleTargetPathsIssueOneRequest(t *testing.T) {
	srv := newFallbackServer(t)
	first := srv.URL + "/hb/ok"
	profile := srv.URL + "/ip/json"

	out, err := newFallbackProber().Probe(context.Background(),
		app.ProbeTarget{Kind: app.ProbeTargetChain, ChainID: 7},
		app.ProbeOptions{LatencyURLs: []string{first}, IPURLs: []string{profile}, TimeoutMS: 2000})
	if err != nil {
		t.Fatalf("fixed chain probe: %v", err)
	}
	if !out.OK || out.LatencyAttempts != 1 || out.LatencyURL != first || out.LatencyTargetIndex != 1 {
		t.Fatalf("fixed chain outcome = %+v", out)
	}
	if out.ExitProfile == nil || out.ExitProfile.ExitIP != "198.51.100.9" ||
		out.ProfileAttempts != 1 || out.ProfileTargetIndex != 1 {
		t.Fatalf("fixed chain profile outcome = %+v", out)
	}
	if got := srv.hitCount(t, "/hb/ok"); got != 1 {
		t.Fatalf("fixed chain requested the first target %d times, want 1", got)
	}
	if got := srv.hitCount(t, "/hb/backup"); got != 0 {
		t.Fatalf("fixed chain requested a backup target %d times, want 0", got)
	}
	if got := srv.hitCount(t, "/ip/json"); got != 1 {
		t.Fatalf("fixed chain requested the first profile target %d times, want 1", got)
	}
	if got := srv.hitCount(t, "/ip/plain"); got != 0 {
		t.Fatalf("fixed chain requested a backup profile target %d times, want 0", got)
	}

	addr, _, _ := startTestSOCKS5(t, "entryuser", "entrypass")
	_, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("split socks5 addr: %v", err)
	}
	port, err := net.LookupPort("tcp", portStr)
	if err != nil {
		t.Fatalf("resolve socks5 port: %v", err)
	}
	out, err = (&Prober{}).Probe(context.Background(),
		app.ProbeTarget{
			Kind: app.ProbeTargetEntry, EntryID: 3, ListenHost: "127.0.0.1", Port: port,
			Username: "entryuser", Password: "entrypass",
		},
		app.ProbeOptions{LatencyURLs: []string{first}, IPURLs: []string{profile}, TimeoutMS: 2000})
	if err != nil {
		t.Fatalf("entry probe: %v", err)
	}
	if !out.OK || out.LatencyAttempts != 1 || out.LatencyURL != first || out.LatencyTargetIndex != 1 {
		t.Fatalf("entry outcome = %+v", out)
	}
	if out.ExitProfile == nil || out.ProfileAttempts != 1 || out.ProfileTargetIndex != 1 {
		t.Fatalf("entry profile outcome = %+v", out)
	}
	if got := srv.hitCount(t, "/hb/ok"); got != 2 {
		t.Fatalf("entry probe requested the first target total %d times, want 2", got)
	}
	if got := srv.hitCount(t, "/hb/backup"); got != 0 {
		t.Fatalf("entry probe requested a backup target %d times, want 0", got)
	}
	if got := srv.hitCount(t, "/ip/json"); got != 2 {
		t.Fatalf("entry probe requested the first profile target total %d times, want 2", got)
	}
	if got := srv.hitCount(t, "/ip/plain"); got != 0 {
		t.Fatalf("entry probe requested a backup profile target %d times, want 0", got)
	}
}

// TestProbeHeartbeatAndProfileFollowConfiguredOrder pins the exact request
// sequence of both groups: heartbeat targets are tried in list order until the
// first 200/204, then the profile targets in list order until the first valid
// exit IP. Every target is requested exactly once.
func TestProbeHeartbeatAndProfileFollowConfiguredOrder(t *testing.T) {
	var mu sync.Mutex
	var order []string
	record := func(path string) {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, path)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/hb/first", func(w http.ResponseWriter, r *http.Request) {
		record("/hb/first")
		w.WriteHeader(http.StatusBadGateway)
	})
	mux.HandleFunc("/hb/second", func(w http.ResponseWriter, r *http.Request) {
		record("/hb/second")
		w.WriteHeader(http.StatusBadGateway)
	})
	mux.HandleFunc("/hb/third", func(w http.ResponseWriter, r *http.Request) {
		record("/hb/third")
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/ip/fail", func(w http.ResponseWriter, r *http.Request) {
		record("/ip/fail")
		w.WriteHeader(http.StatusInternalServerError)
	})
	mux.HandleFunc("/ip/invalid", func(w http.ResponseWriter, r *http.Request) {
		record("/ip/invalid")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ip":"not-an-ip"}`)
	})
	mux.HandleFunc("/ip/good", func(w http.ResponseWriter, r *http.Request) {
		record("/ip/good")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ip":"198.51.100.9"}`)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	out, err := newFallbackProber().Probe(context.Background(),
		app.ProbeTarget{Kind: app.ProbeTargetNode, NodeKey: "nk_a"},
		app.ProbeOptions{
			LatencyURLs: []string{srv.URL + "/hb/first", srv.URL + "/hb/second", srv.URL + "/hb/third"},
			IPURLs:      []string{srv.URL + "/ip/fail", srv.URL + "/ip/invalid", srv.URL + "/ip/good"},
			TimeoutMS:   3000,
		})
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if !out.OK || out.LatencyTargetIndex != 3 || out.LatencyAttempts != 3 || out.LatencyFallbacks != 2 ||
		out.LatencyURL != srv.URL+"/hb/third" || out.LatencyExhausted != 0 || out.FailedStage != "" {
		t.Fatalf("heartbeat fallback outcome = %+v", out)
	}
	if out.ExitProfile == nil || out.ExitProfile.ExitIP != "198.51.100.9" ||
		out.ProfileTargetIndex != 3 || out.ProfileAttempts != 3 || out.ProfileFallbacks != 2 ||
		out.ProfileURL != srv.URL+"/ip/good" || out.ProfileExhausted != 0 {
		t.Fatalf("profile fallback outcome = %+v", out)
	}
	want := []string{"/hb/first", "/hb/second", "/hb/third", "/ip/fail", "/ip/invalid", "/ip/good"}
	mu.Lock()
	got := append([]string(nil), order...)
	mu.Unlock()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("request order = %#v, want %#v", got, want)
	}
}

// recordingDialProvider records the addresses the prober dials and fails every
// dial immediately, so no network access is needed to observe the chosen target.
type recordingDialProvider struct {
	mu      sync.Mutex
	addrs   []string
	dialErr error
}

func (p *recordingDialProvider) DialerFor(context.Context, app.ProbeTarget) (DialFunc, error) {
	return func(_ context.Context, _ string, address string) (net.Conn, error) {
		p.mu.Lock()
		p.addrs = append(p.addrs, address)
		p.mu.Unlock()
		return nil, p.dialErr
	}, nil
}

// An empty heartbeat list keeps the adapter default target instead of sending
// no request.
func TestProbeEmptyHeartbeatListUsesDefaultTarget(t *testing.T) {
	provider := &recordingDialProvider{dialErr: errors.New("test dial refused")}
	p := &Prober{Dialers: provider}
	out, err := p.Probe(context.Background(),
		app.ProbeTarget{Kind: app.ProbeTargetNode, NodeKey: "nk_a"},
		app.ProbeOptions{TimeoutMS: 500})
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if out.OK || out.LatencyAttempts != 1 || out.LatencyExhausted != 1 || out.FailedStage != app.ProbeStageLatency {
		t.Fatalf("default-target outcome = %+v", out)
	}
	provider.mu.Lock()
	addrs := append([]string(nil), provider.addrs...)
	provider.mu.Unlock()
	if !reflect.DeepEqual(addrs, []string{"www.gstatic.com:443"}) {
		t.Fatalf("dial addresses = %#v, want only the default heartbeat target", addrs)
	}
}

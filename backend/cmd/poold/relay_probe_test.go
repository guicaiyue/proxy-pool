package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/singbox"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
	"github.com/guicaiyue/proxy-pool/backend/internal/runtime"
)

func TestRelayProbeFactoryMeasuresAllPathsInIsolation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(target.Close)
	landing, landingHits := relayProbeHTTPNode(t, "landing", strings.TrimPrefix(target.URL, "http://"))
	direct := relayProbePath(landing.Key, "")
	serving := runtime.NewManager(singbox.NewBuilder(), runtime.Options{})
	t.Cleanup(func() { _ = serving.Close() })
	input := app.EngineInput{Nodes: []domain.NodeConfig{landing}}
	spec, err := serving.BuildSpec(input)
	if err != nil {
		t.Fatal(err)
	}
	before, err := serving.Apply(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	paths := []domain.NodeAccessPath{direct}
	relayHits := make([]*atomic.Int64, 0, 16)
	for i := 1; i <= 16; i++ {
		relay, hits := relayProbeHTTPNode(t, domain.NodeKey(fmt.Sprintf("relay-%02d", i)), net.JoinHostPort(landing.Server, strconv.Itoa(landing.Port)))
		input.Nodes = append(input.Nodes, relay)
		paths = append(paths, relayProbePath(landing.Key, relay.Key))
		relayHits = append(relayHits, hits)
	}
	input.Policy.NodeAccessLandings = []domain.NodeAccessLanding{{LandingNodeKey: landing.Key, Paths: paths}}
	prober, closeProbe, err := newRelayProbeFactory(singbox.NewBuilder(), slog.Default())(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	defer closeProbe()
	options := app.ProbeOptions{LatencyURLs: []string{target.URL}, TimeoutMS: 1000}
	probeTarget := app.ProbeTarget{Kind: app.ProbeTargetNodeAccessPath, NodeKey: landing.Key}
	for _, p := range paths {
		probeTarget.Tag = p.Tag
		outcome, err := prober.Probe(t.Context(), probeTarget, options)
		if err != nil || !outcome.OK {
			t.Fatalf("probe path %s: %+v, %v", p.Tag, outcome, err)
		}
	}
	if got := landingHits.Load(); got != int64(len(paths)) {
		t.Fatalf("landing CONNECTs = %d, want %d", got, len(paths))
	}
	for i, hits := range relayHits {
		if got := hits.Load(); got != 1 {
			t.Fatalf("relay %d CONNECTs = %d, want 1", i+1, got)
		}
	}
	if _, err := serving.DialTag(ctx, probeTarget.Tag, "tcp", landing.Server, uint16(landing.Port)); !errors.Is(err, runtime.ErrTargetUnavailable) {
		t.Fatalf("temporary tag unexpectedly visible to serving runtime: %v", err)
	}
	cancel()
	deadline := time.Now().Add(2 * time.Second)
	for {
		outcome, err := prober.Probe(t.Context(), probeTarget, options)
		if err != nil || !outcome.OK {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("temporary runtime still usable after cancellation")
		}
		time.Sleep(time.Millisecond)
	}
	closeProbe() // also safe after automatic cancellation cleanup
	if after := serving.Status(); after.Hash != before.Hash || after.Generation != before.Generation || after.Outbounds != before.Outbounds {
		t.Fatalf("serving generation changed: before %+v, after %+v", before, after)
	}
}

func TestRelayProbeFactoryRejectsInvalidDNSAndCanceledInput(t *testing.T) {
	factory := newRelayProbeFactory(singbox.NewBuilder(), slog.Default())
	settings := domain.DefaultSettings()
	settings.DNSServers = []string{"not a DNS endpoint"}
	p, cleanup, err := factory(t.Context(), app.EngineInput{Settings: &settings})
	if p != nil || cleanup != nil || err == nil || !strings.Contains(err.Error(), "invalid dns") {
		t.Fatalf("invalid DNS: prober=%v, cleanup=%t, err=%v", p, cleanup != nil, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	p, cleanup, err = factory(ctx, app.EngineInput{})
	if p != nil || cleanup != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled context: prober=%v, cleanup=%t, err=%v", p, cleanup != nil, err)
	}
}

func TestRelayProbeFactoryClosesEngineWhenCanceledDuringBuild(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	engine := &relayProbeTestEngine{}
	builder := relayProbeTestBuilder{
		EngineBuilder: singbox.NewBuilder(),
		build: func() (runtime.Engine, error) {
			cancel()
			return engine, nil
		},
	}
	p, cleanup, err := newRelayProbeFactory(builder, slog.Default())(ctx, app.EngineInput{})
	if p != nil || cleanup != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled build: prober=%v, cleanup=%t, err=%v", p, cleanup != nil, err)
	}
	if got := engine.closes.Load(); got != 1 {
		t.Fatalf("engine closed %d times, want 1", got)
	}
}

type relayProbeTestBuilder struct {
	runtime.EngineBuilder
	build func() (runtime.Engine, error)
}

func (b relayProbeTestBuilder) Build(context.Context, domain.EngineSpec) (runtime.Engine, error) {
	return b.build()
}

type relayProbeTestEngine struct {
	runtime.Engine
	closes atomic.Int64
}

func (e *relayProbeTestEngine) Close() error {
	e.closes.Add(1)
	return nil
}

func relayProbePath(landing, relay domain.NodeKey) domain.NodeAccessPath {
	hops := []domain.NodeKey{landing}
	if relay != "" {
		hops = []domain.NodeKey{relay, landing}
	}
	return domain.NodeAccessPath{LandingNodeKey: landing, RelayNodeKey: relay, Tag: domain.PathTerminalTag(hops), Hops: hops, Active: true}
}

func relayProbeHTTPNode(t *testing.T, key domain.NodeKey, next string) (domain.NodeConfig, *atomic.Int64) {
	t.Helper()
	hits := &atomic.Int64{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect || r.Host != next {
			http.Error(w, "unexpected proxy request", http.StatusBadRequest)
			return
		}
		upstream, err := net.DialTimeout("tcp", next, time.Second)
		if err != nil {
			http.Error(w, "upstream unavailable", http.StatusBadGateway)
			return
		}
		defer func() { _ = upstream.Close() }()
		conn, rw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		hits.Add(1)
		if _, err := rw.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
			return
		}
		if err := rw.Flush(); err != nil {
			return
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = io.Copy(upstream, rw.Reader)
			_ = upstream.Close()
		}()
		_, _ = io.Copy(conn, upstream)
		_ = conn.Close()
		<-done
	}))
	t.Cleanup(srv.Close)
	host, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil {
		t.Fatal(err)
	}
	return domain.NodeConfig{Key: key, Protocol: "http", Server: host, Port: portNumber}, hits
}

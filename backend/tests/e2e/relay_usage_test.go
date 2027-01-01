//go:build e2e

package e2e

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/probe"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/singbox"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
	"github.com/guicaiyue/proxy-pool/backend/internal/entry"
	"github.com/guicaiyue/proxy-pool/backend/internal/runtime"
)

func TestRelayUsageExcludesEntrySOCKSSelfProbe(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer remote.Close()
	relay, landing := newRewriteSOCKSServer(t, nil, 0), newRewriteSOCKSServer(t, nil, 0)
	config := func(key domain.NodeKey, server *rewriteSOCKSServer) domain.NodeConfig {
		return domain.NodeConfig{Key: key, Protocol: "socks", Server: "127.0.0.1", Port: server.ln.Addr().(*net.TCPAddr).Port, Config: map[string]any{"version": "5"}}
	}
	m := runtime.NewManager(singbox.NewBuilder(), runtime.Options{})
	defer func() { _ = m.Close() }()
	listener := entry.NewManager(m, entryDial(m), entry.Options{})
	defer func() { _ = listener.Close(ctx) }()
	row := domain.Entry{ID: 1, Enabled: true, ListenHost: "127.0.0.1", Port: freePort(t), Strategy: domain.StrategyRotate, Filter: domain.Filter{Countries: []string{"JP"}}}
	hops := []domain.NodeKey{"nk_relay", "nk_landing"}
	via := domain.NodeAccessPath{LandingNodeKey: hops[1], RelayNodeKey: hops[0], Active: true, ScanRank: 1, Hops: hops, Tag: domain.PathTerminalTag(hops)}
	policy := domain.PolicySnapshot{
		Entries:            []domain.Entry{row},
		Nodes:              []domain.NodeRoute{{Key: hops[0], Protocol: "socks", Country: "KR"}, {Key: hops[1], Protocol: "socks", Country: "JP"}},
		NodeAccessLandings: []domain.NodeAccessLanding{{LandingNodeKey: hops[1], Paths: []domain.NodeAccessPath{via}}},
	}
	spec, err := m.BuildSpec(app.EngineInput{Policy: policy, Nodes: []domain.NodeConfig{config(hops[0], relay), config(hops[1], landing)}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Apply(ctx, spec); err != nil {
		t.Fatal(err)
	}
	m.SetPolicy(policy)
	ms, now := int64(30), time.Now().UTC()
	m.SetPathHealth(domain.PathHealthIndex{via.Tag: {State: domain.HealthHealthy, SuccessCount: 1, LatencyMS: &ms, CheckedAt: &now}})
	if _, err := listener.Sync(ctx, []domain.Entry{row}); err != nil {
		t.Fatal(err)
	}

	p := &probe.Prober{}
	result, err := p.Probe(ctx, app.ProbeTarget{Kind: app.ProbeTargetEntry, EntryID: row.ID, ListenHost: row.ListenHost, Port: row.Port}, app.ProbeOptions{LatencyURLs: []string{remote.URL}})
	if err != nil || !result.OK || relay.connects.Load() == 0 {
		t.Fatalf("SOCKS probe did not reach target through the relay: result=%+v err=%v", result, err)
	}
	if got := m.RelayUsage(hops)[hops[0]]; got != (app.RelayUsage{}) {
		t.Fatalf("internal probe counted as business dial: %+v", got)
	}

	proxyAddr := net.JoinHostPort(row.ListenHost, strconv.Itoa(row.Port))
	target := remote.Listener.Addr().(*net.TCPAddr)
	if response := socks5Get(t, proxyAddr, target.IP.String(), target.Port); !strings.HasPrefix(response, "HTTP/1.1 204") {
		t.Fatalf("ordinary SOCKS client did not reach target: %s", response)
	}
	if got := m.RelayUsage(hops)[hops[0]].UsageCount; got != 1 {
		t.Fatalf("ordinary SOCKS user usage_count=%d, want 1", got)
	}
}

package runtime

import (
	"context"
	"errors"
	"testing"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func TestRelayUsageCountsOnlySuccessfulBusinessDialsOnActualPath(t *testing.T) {
	ctx := context.Background()
	relay, landing := domain.NodeKey("nk_a"), domain.NodeKey("nk_l")
	direct, via := testPath(landing, landing), testPath(landing, relay, landing)
	policy := nodeAccessPolicy(landing, []domain.NodeAccessPath{via, direct})
	m, builder, engine := setupNodeAccessRuntime(t, policy, Options{})
	testSetPathSamples(m, map[string]pathSample{via.Tag: candidateHealth(40), direct.Tag: candidateHealth(280)})
	check := func(total, active int64) {
		t.Helper()
		got := m.RelayUsage([]domain.NodeKey{relay, landing})
		if got[relay] != (app.RelayUsage{UsageCount: total, ActiveConnections: active}) || got[landing] != (app.RelayUsage{}) {
			t.Fatalf("usage = %+v; want relay total=%d active=%d, landing zero", got, total, active)
		}
	}

	probe, err := m.DialTag(ctx, via.Tag, "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Close() }() // Leave the probe open across the first checks.
	directProbe, err := m.DialNode(ctx, relay, "tcp", "example.test", 443)
	if err != nil {
		t.Fatal(err)
	}
	_ = directProbe.Close()
	engine.setDialErr(errors.New("failed engine dial"))
	if _, _, err := m.DialWithRoute(ctx, 3, "", "tcp", "example.test", 443); err == nil {
		t.Fatal("failed user dial unexpectedly succeeded")
	}
	check(0, 0)
	engine.setDialErr(nil)
	conn, route, err := m.DialWithRoute(ctx, 3, "", "tcp", "example.test", 443)
	if err != nil || route.Tag != via.Tag {
		t.Fatalf("business transit route=%+v err=%v", route, err)
	}
	defer func() { _ = conn.Close() }()
	check(1, 1)

	// Replace the engine with one that can only dial the direct fallback.
	if _, err := m.Apply(ctx, testSpec("nk_a", "nk_b", "nk_l")); err != nil {
		t.Fatal(err)
	}
	fallback, route, err := m.DialWithRoute(ctx, 3, "", "tcp", "example.test", 443)
	if err != nil || route.Tag != direct.Tag {
		t.Fatalf("business fallback route=%+v err=%v", route, err)
	}
	_ = fallback.Close()
	check(1, 1)

	// Force-closing the drained generation and then closing the same client
	// handle must decrement the live counter exactly once.
	_ = m.Close()
	_ = conn.Close()
	check(1, 0)
	if len(builder.lastEngine().callsCopy()) != 1 {
		t.Fatal("unexpected dial count in replacement generation")
	}
}

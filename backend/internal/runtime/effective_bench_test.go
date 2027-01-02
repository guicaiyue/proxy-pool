package runtime

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

var effectivePathsBenchSink map[domain.NodeKey]domain.EffectivePathObservation

// benchMapBuilder wraps fakeBuilder so HasTag is a map lookup like the
// production sing-box outbound manager instead of fakeEngine's linear scan
// over ~7000 spec outbounds (which would otherwise dominate EffectivePaths).
type benchMapBuilder struct {
	*fakeBuilder
}

type benchMapEngine struct {
	Engine
	tags map[string]struct{}
}

func (e *benchMapEngine) HasTag(tag string) bool {
	_, ok := e.tags[tag]
	return ok
}

func (b benchMapBuilder) Build(ctx context.Context, spec domain.EngineSpec) (Engine, error) {
	eng, err := b.fakeBuilder.Build(ctx, spec)
	if err != nil {
		return nil, err
	}
	tags := make(map[string]struct{}, len(spec.Outbounds))
	for _, ob := range spec.Outbounds {
		tags[ob.Tag] = struct{}{}
	}
	return &benchMapEngine{Engine: eng, tags: tags}, nil
}

func runEffectivePathsBench(b *testing.B, n int) {
	b.Helper()
	policy := domain.PolicySnapshot{}
	nodeConfigs := make([]domain.NodeConfig, 0, n)
	for i := 0; i < n; i++ {
		key := domain.NodeKey(fmt.Sprintf("nk_node_%04d", i))
		policy.Nodes = append(policy.Nodes, domain.NodeRoute{Key: key, Protocol: "socks", Country: "JP"})
		nodeConfigs = append(nodeConfigs, testNode(key, "socks", fmt.Sprintf("127.0.0.%d", i%250+1), 10000+i))
	}
	sampledAt := time.Now().UTC()
	for i := 0; i < n; i++ {
		landing := policy.Nodes[i].Key
		// Pick three shared transit relays that never equal this landing.
		relays := make([]domain.NodeKey, 0, 3)
		for j := 0; len(relays) < 3; j++ {
			cand := policy.Nodes[j].Key
			if cand != landing {
				relays = append(relays, cand)
			}
		}
		// Path latency lives on the path row in the new model.
		direct := testPath(landing, landing)
		via1 := testPath(landing, relays[0], landing)
		via2 := testPath(landing, relays[1], landing)
		via3 := testPath(landing, relays[2], landing)
		paths := []domain.NodeAccessPath{
			sampledPath(direct, pathSample{latency: 220, at: sampledAt}),
			sampledPath(via1, pathSample{latency: 80, at: sampledAt}),
			sampledPath(via2, pathSample{latency: 80, at: sampledAt}),
			sampledPath(via3, pathSample{latency: 80, at: sampledAt}),
		}
		policy.NodeAccessLandings = append(policy.NodeAccessLandings, domain.NodeAccessLanding{
			LandingNodeKey: landing,
			Paths:          paths,
		})
	}

	bld := benchMapBuilder{newFakeBuilder()}
	opts := Options{Debounce: time.Hour}
	m := NewManager(bld, opts)
	b.Cleanup(func() { _ = m.Close() })
	spec, err := m.BuildSpec(buildInput(policy, nodeConfigs...))
	if err != nil {
		b.Fatalf("BuildSpec: %v", err)
	}
	if _, err := m.Apply(context.Background(), spec); err != nil {
		b.Fatalf("Apply: %v", err)
	}
	m.SetPolicy(policy)

	if got := m.EffectivePaths(); countManagedEffective(got) == 0 {
		b.Fatal("benchmark fixture produced no managed effective paths")
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		effectivePathsBenchSink = m.EffectivePaths()
	}
}

func countManagedEffective(m map[domain.NodeKey]domain.EffectivePathObservation) int {
	n := 0
	for _, ep := range m {
		if ep.Managed {
			n++
		}
	}
	return n
}

func BenchmarkEffectivePaths400(b *testing.B) {
	runEffectivePathsBench(b, 400)
}

func BenchmarkEffectivePaths100(b *testing.B) {
	runEffectivePathsBench(b, 100)
}

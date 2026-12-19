package runtime

import (
	"fmt"
	"sync"
	"testing"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func TestUpdatePathHealthMergesWithoutDroppingOtherChains(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	applyBase(t, m)
	builds := b.buildCount()

	m.SetPathHealth(domain.PathHealthIndex{
		"node-a": candidateHealth(100),
		"auto-a": candidateHealth(200),
	})
	m.UpdatePathHealth(domain.PathHealthIndex{
		"node-b": candidateHealth(300),
		// Updating an existing key overrides only that entry.
		"node-a": candidateHealth(50),
	})
	got := m.PathHealth()
	if len(got) != 3 {
		t.Fatalf("merged pathHealth keys = %v, want node-a/node-b/auto-a", got)
	}
	if got["node-a"].EWMAms != 50 || got["node-b"].EWMAms != 300 || got["auto-a"].EWMAms != 200 {
		t.Fatalf("merged pathHealth = %+v", got)
	}

	// Empty updates are no-ops and keep the existing index.
	m.UpdatePathHealth(nil)
	m.UpdatePathHealth(domain.PathHealthIndex{})
	if got = m.PathHealth(); len(got) != 3 {
		t.Fatalf("empty update dropped keys: %+v", got)
	}

	// The input map is cloned on write; mutating it afterwards must not leak
	// into the runtime snapshot. Returned snapshots are copies too.
	in := domain.PathHealthIndex{"node-c": candidateHealth(10)}
	m.UpdatePathHealth(in)
	in["node-c"] = candidateHealth(999)
	in["extra"] = candidateHealth(1)
	got = m.PathHealth()
	if got["node-c"].EWMAms != 10 || len(got) != 4 {
		t.Fatalf("input mutation leaked into runtime: %+v", got)
	}
	lat := int64(77)
	got["node-c"] = domain.ChainCandidateHealth{State: domain.HealthHealthy, EWMAms: 777, LatencyMS: &lat}
	if again := m.PathHealth(); again["node-c"].EWMAms != 10 || again["node-c"].LatencyMS == nil || *again["node-c"].LatencyMS != 10 {
		t.Fatalf("returned snapshot mutation leaked into runtime: %+v", again)
	}

	// SetPathHealth keeps its full-replace semantics.
	m.SetPathHealth(domain.PathHealthIndex{"only": candidateHealth(1)})
	got = m.PathHealth()
	if len(got) != 1 || got["only"].EWMAms != 1 {
		t.Fatalf("SetPathHealth did not replace the index: %+v", got)
	}

	// Neither SetPathHealth nor UpdatePathHealth may rebuild the engine.
	if b.buildCount() != builds {
		t.Fatalf("pathHealth update rebuilt engine: builds %d -> %d", builds, b.buildCount())
	}
}

func TestUpdatePathHealthConcurrentUpdatesPreserveAllKeys(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	applyBase(t, m)
	builds := b.buildCount()
	m.SetPathHealth(domain.PathHealthIndex{"base": candidateHealth(1)})

	const updates = 64
	var wg sync.WaitGroup
	for i := 0; i < updates; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			m.UpdatePathHealth(domain.PathHealthIndex{
				fmt.Sprintf("k-%02d", i): candidateHealth(float64(i)),
			})
		}(i)
	}
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				_ = m.PathHealth()
			}
		}()
	}
	wg.Wait()

	got := m.PathHealth()
	if len(got) != updates+1 {
		t.Fatalf("concurrent merged keys = %d, want %d", len(got), updates+1)
	}
	if got["base"].EWMAms != 1 {
		t.Fatalf("base key lost: %+v", got["base"])
	}
	for i := 0; i < updates; i++ {
		key := fmt.Sprintf("k-%02d", i)
		h, ok := got[key]
		if !ok {
			t.Fatalf("concurrent update %s was lost", key)
		}
		if h.EWMAms != float64(i) {
			t.Fatalf("key %s EWMA = %v, want %d", key, h.EWMAms, i)
		}
	}
	if b.buildCount() != builds {
		t.Fatalf("concurrent pathHealth updates rebuilt engine: builds %d -> %d", builds, b.buildCount())
	}
}

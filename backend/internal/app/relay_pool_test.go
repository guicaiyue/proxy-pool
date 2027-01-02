package app

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func relayPoolTestConfig(k domain.NodeKey) domain.NodeConfig {
	return domain.NodeConfig{Key: k, Protocol: "socks", Server: "relay.example", Port: 1080, SourceIDs: []int64{1}}
}

func relayPoolTestHealth(at time.Time, ms int64) domain.Health {
	return domain.Health{CheckedAt: &at, LatencyMS: &ms}
}

func assertRelayPoolKeys(t *testing.T, got []domain.NodeKey, want ...domain.NodeKey) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("relay pool = %v; want %v", got, want)
	}
}

// TestRelayPoolAdmission: membership is derived from current node health only:
// eligible (enabled, sourced, valid) nodes that are usable at now and carry a
// measured node latency. Degraded nodes stay admissible while usable; samples
// never expire by age; there is no latency ceiling at admission (membership is
// simply the fastest RelayPoolSize nodes).
func TestRelayPoolAdmission(t *testing.T) {
	var pool relayPool
	assertRelayPoolKeys(t, pool.members())
	now := time.Unix(10000, 0)
	configs := []domain.NodeConfig{relayPoolTestConfig("b"), relayPoolTestConfig("a"), relayPoolTestConfig("a")}
	health := domain.HealthIndex{"a": relayPoolTestHealth(now, 399), "b": relayPoolTestHealth(now, 399)}
	// Excluded for eligibility, usability or missing measurement.
	excluded := []struct {
		key       domain.NodeKey
		mutateCfg func(*domain.NodeConfig)
		mutate    func(*domain.Health)
	}{
		{key: "disabled", mutateCfg: func(c *domain.NodeConfig) { c.Disabled = true }},
		{key: "orphan", mutateCfg: func(c *domain.NodeConfig) { c.SourceIDs = nil }},
		{key: "invalid", mutateCfg: func(c *domain.NodeConfig) { c.Port = 0 }},
		{key: "", mutateCfg: func(c *domain.NodeConfig) { c.Key = "" }},
		{key: "down", mutate: func(h *domain.Health) { until := now.Add(time.Hour); h.DisabledUntil = &until }},
		{key: "missing-latency", mutate: func(h *domain.Health) { h.LatencyMS = nil }},
	}
	for _, tc := range excluded {
		cfg, h := relayPoolTestConfig(tc.key), relayPoolTestHealth(now, 1)
		if tc.mutateCfg != nil {
			tc.mutateCfg(&cfg)
		}
		if tc.mutate != nil {
			tc.mutate(&h)
		}
		configs, health[tc.key] = append(configs, cfg), h
	}
	// Admitted despite a fail streak while still usable.
	degraded := relayPoolTestConfig("degraded")
	degradedHealth := relayPoolTestHealth(now, 2)
	degradedHealth.FailStreak = 2
	configs, health["degraded"] = append(configs, degraded), degradedHealth
	// A 30-day-old sample does not expire by age.
	oldAt := now.Add(-30 * 24 * time.Hour)
	configs, health["ancient"] = append(configs, relayPoolTestConfig("ancient")), relayPoolTestHealth(oldAt, 3)
	// No health row at all (and a health row for a config that does not exist).
	configs = append(configs, relayPoolTestConfig("missing"))
	health["deleted"] = relayPoolTestHealth(now, 1)

	got := pool.update(configs, health, nil, domain.Settings{}, now)
	// Duplicate configs collapse to one member; the pool is ordered by measured
	// latency ascending: degraded (2ms), ancient (3ms), a/b (399ms tie -> key).
	assertRelayPoolKeys(t, got, "degraded", "ancient", "a", "b")

	now2 := now.Add(time.Second)
	health["b"] = relayPoolTestHealth(now2, 500)
	health["a"] = relayPoolTestHealth(now2, 10)
	health["ancient"] = relayPoolTestHealth(now2, 10)
	got = pool.update(configs, health, nil, domain.Settings{}, now2)
	assertRelayPoolKeys(t, got, "degraded", "a", "ancient", "b")

	// Returned slices and members() are copies of the pool state.
	got[0] = "changed"
	pool.members()[1] = "changed"
	assertRelayPoolKeys(t, pool.members(), "degraded", "a", "ancient", "b")
}

// TestRelayPoolPrefixSnapshot: the pool keeps each member's best-path prefix
// (defaulting to [key]) and snapshot returns keys and prefixes atomically.
func TestRelayPoolPrefixSnapshot(t *testing.T) {
	var pool relayPool
	now := time.Unix(10000, 0)
	configs := []domain.NodeConfig{relayPoolTestConfig("a"), relayPoolTestConfig("b")}
	health := domain.HealthIndex{"a": relayPoolTestHealth(now, 10), "b": relayPoolTestHealth(now, 20)}
	prefixes := map[domain.NodeKey][]domain.NodeKey{"a": {"x", "a"}}
	got := pool.update(configs, health, prefixes, domain.Settings{}, now)
	assertRelayPoolKeys(t, got, "a", "b")
	keys, pref := pool.snapshot()
	assertRelayPoolKeys(t, keys, "a", "b")
	if !slices.Equal(pref["a"], []domain.NodeKey{"x", "a"}) {
		t.Fatalf("prefix a = %v, want [x a]", pref["a"])
	}
	if !slices.Equal(pref["b"], []domain.NodeKey{"b"}) {
		t.Fatalf("prefix b = %v, want [b]", pref["b"])
	}
	keys[0], pref["a"][0] = "changed", "changed"
	keys2, pref2 := pool.snapshot()
	assertRelayPoolKeys(t, keys2, "a", "b")
	if !slices.Equal(pref2["a"], []domain.NodeKey{"x", "a"}) {
		t.Fatalf("snapshot alias mutated pool prefix: %v", pref2["a"])
	}
}

// TestRelayPoolOrderedByLatencyNoIncumbency: membership is recomputed from
// current health on every update. A faster node replaces the incumbent
// immediately and an incumbent that becomes slower than a pool candidate is
// evicted (no incumbency, bad-streak retention or tightening state).
func TestRelayPoolOrderedByLatencyNoIncumbency(t *testing.T) {
	var pool relayPool
	now := time.Unix(10000, 0)
	configs := []domain.NodeConfig{relayPoolTestConfig("a"), relayPoolTestConfig("b")}
	health := domain.HealthIndex{"a": relayPoolTestHealth(now, 60)}
	settings := domain.Settings{RelayPoolSize: 1}
	update := func() []domain.NodeKey { return pool.update(configs, health, nil, settings, now) }
	assertRelayPoolKeys(t, update(), "a")
	// b appears faster: it replaces a immediately.
	now = now.Add(time.Second)
	health["b"] = relayPoolTestHealth(now, 20)
	assertRelayPoolKeys(t, update(), "b")
	// a becomes faster again: it regains the single slot.
	now = now.Add(time.Second)
	health["a"] = relayPoolTestHealth(now, 10)
	assertRelayPoolKeys(t, update(), "a")
	// a degrades but stays usable: no eviction by fail count.
	now = now.Add(time.Second)
	degraded := relayPoolTestHealth(now, 10)
	degraded.FailStreak = 3
	health["a"] = degraded
	assertRelayPoolKeys(t, update(), "a")
	// a enters its disabled window: it is evicted and b takes the slot.
	now = now.Add(time.Second)
	until := now.Add(time.Minute)
	health["a"] = domain.Health{LatencyMS: int64Ptr(10), CheckedAt: &now, FailStreak: 4, DisabledUntil: &until}
	assertRelayPoolKeys(t, update(), "b")
	// Once the disabled window expires, a is usable again and returns.
	now = until.Add(time.Second)
	health["a"] = relayPoolTestHealth(now, 10)
	assertRelayPoolKeys(t, update(), "a")
}

// TestRelayPoolImmediateChanges: every cause that removes a node's usability or
// measurement drops it from the pool on the very next update, regardless of how
// slow the remaining candidates are.
func TestRelayPoolImmediateChanges(t *testing.T) {
	now := time.Unix(10000, 0)
	for _, reason := range []string{"deleted", "disabled", "orphan", "invalid", "down", "no-health", "no-latency"} {
		t.Run(reason, func(t *testing.T) {
			var pool relayPool
			configs := []domain.NodeConfig{relayPoolTestConfig("a"), relayPoolTestConfig("b")}
			health := domain.HealthIndex{"a": relayPoolTestHealth(now, 61)}
			settings := domain.Settings{RelayPoolSize: 1}
			assertRelayPoolKeys(t, pool.update(configs, health, nil, settings, now), "a")
			at := now.Add(time.Second)
			switch reason {
			case "deleted":
				configs = configs[1:]
			case "disabled":
				configs[0].Disabled = true
			case "orphan":
				configs[0].SourceIDs = nil
			case "invalid":
				configs[0].Server = ""
			case "down":
				h := health["a"]
				until := at.Add(time.Hour)
				h.DisabledUntil = &until
				health["a"] = h
			case "no-health":
				delete(health, "a")
			case "no-latency":
				h := health["a"]
				h.LatencyMS = nil
				health["a"] = h
			}
			health["b"] = relayPoolTestHealth(at, 1000)
			assertRelayPoolKeys(t, pool.update(configs, health, nil, settings, at), "b")
		})
	}
}

// TestRelayPoolStaysWhileDegradedUntilDisabled: a degraded node (fail streak
// while usable) keeps its pool membership; the second consecutive probe failure
// sets disabled_until through the probe ladder and only then removes it.
func TestRelayPoolStaysWhileDegradedUntilDisabled(t *testing.T) {
	var pool relayPool
	now := time.Unix(10000, 0)
	configs := []domain.NodeConfig{relayPoolTestConfig("a")}
	health := domain.HealthIndex{"a": relayPoolTestHealth(now, 60)}
	settings := domain.Settings{}
	ladder := domain.DefaultSettings().NodeProbeLadderS
	update := func() []domain.NodeKey { return pool.update(configs, health, nil, settings, now) }
	assertRelayPoolKeys(t, update(), "a")
	// First failure: degraded but still usable.
	now = now.Add(time.Second)
	health["a"], _ = domain.ApplyProbe(health["a"], false, 0, "timeout", now, ladder)
	assertRelayPoolKeys(t, update(), "a")
	// Second failure: disabled window from the ladder.
	now = now.Add(time.Second)
	health["a"], _ = domain.ApplyProbe(health["a"], false, 0, "timeout", now, ladder)
	if health["a"].UsableAt(now) {
		t.Fatalf("second failure did not disable the node: %+v", health["a"])
	}
	assertRelayPoolKeys(t, update())
	// After the disabled window expires the node is usable and returns.
	now = now.Add(domain.ProbeLadderDelay(health["a"].FailStreak, ladder)).Add(time.Second)
	assertRelayPoolKeys(t, update(), "a")
}

func TestRelayPoolLimitsAndConcurrentCopies(t *testing.T) {
	var pool relayPool
	now := time.Unix(10000, 0)
	var configs []domain.NodeConfig
	health := make(domain.HealthIndex)
	for i := 21; i >= 1; i-- {
		key := domain.NodeKey(fmt.Sprintf("node-%02d", i))
		configs = append(configs, relayPoolTestConfig(key))
		health[key] = relayPoolTestHealth(now, int64(i))
	}
	if got := pool.update(configs, health, nil, domain.Settings{}, now); len(got) != 10 || got[0] != "node-01" || got[9] != "node-10" {
		t.Fatalf("default pool = %v", got)
	}
	settings := domain.Settings{RelayPoolSize: 99}
	if got := pool.update(configs, health, nil, settings, now); len(got) != 16 || got[15] != "node-16" {
		t.Fatalf("grown pool = %v", got)
	}
	settings.RelayPoolSize = 1
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				pool.update(configs, health, nil, settings, now)[0] = "modified"
				pool.members()[0] = "modified"
			}
		})
	}
	wg.Wait()
	assertRelayPoolKeys(t, pool.members(), "node-01")
}

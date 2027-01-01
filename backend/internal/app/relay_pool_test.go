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
	return domain.Health{State: domain.HealthHealthy, CheckedAt: &at, LatencyMS: &ms}
}

func assertRelayPoolKeys(t *testing.T, got []domain.NodeKey, want ...domain.NodeKey) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("relay pool = %v; want %v", got, want)
	}
}

func TestRelayPoolAdmission(t *testing.T) {
	var pool relayPool
	assertRelayPoolKeys(t, pool.members())
	now := time.Unix(10000, 0)
	configs := []domain.NodeConfig{relayPoolTestConfig("b"), relayPoolTestConfig("a"), relayPoolTestConfig("a")}
	health := domain.HealthIndex{"a": relayPoolTestHealth(now, 399), "b": relayPoolTestHealth(now, 399)}
	for _, tc := range []struct {
		key       domain.NodeKey
		mutateCfg func(*domain.NodeConfig)
		mutate    func(*domain.Health)
	}{
		{key: "disabled", mutateCfg: func(c *domain.NodeConfig) { c.Disabled = true }},
		{key: "orphan", mutateCfg: func(c *domain.NodeConfig) { c.SourceIDs = nil }},
		{key: "invalid", mutateCfg: func(c *domain.NodeConfig) { c.Port = 0 }},
		{key: "", mutateCfg: func(c *domain.NodeConfig) { c.Key = "" }},
		{key: "down", mutate: func(h *domain.Health) { h.State = domain.HealthDown }},
		{key: "unknown", mutate: func(h *domain.Health) { h.State = domain.HealthUnknown }},
		{key: "degraded", mutate: func(h *domain.Health) { h.State = domain.HealthDegraded }},
		{key: "stale", mutate: func(h *domain.Health) { h.Stale = true }},
		{key: "missing-time", mutate: func(h *domain.Health) { h.CheckedAt = nil }},
		{key: "missing-latency", mutate: func(h *domain.Health) { h.LatencyMS = nil }},
		// Samples never expire by age: a 30-day-old sample still qualifies.
		{key: "future", mutate: func(h *domain.Health) { at := now.Add(time.Second); h.CheckedAt = &at }},
		{key: "at-limit", mutate: func(h *domain.Health) { *h.LatencyMS = 400 }},
		{key: "slow", mutate: func(h *domain.Health) { *h.LatencyMS = 401 }},
		{key: "negative", mutate: func(h *domain.Health) { *h.LatencyMS = -1 }},
	} {
		cfg, h := relayPoolTestConfig(tc.key), relayPoolTestHealth(now, 1)
		if tc.mutateCfg != nil {
			tc.mutateCfg(&cfg)
		}
		if tc.mutate != nil {
			tc.mutate(&h)
		}
		configs, health[tc.key] = append(configs, cfg), h
	}
	configs = append(configs, relayPoolTestConfig("missing"))
	health["deleted"] = relayPoolTestHealth(now, 1)
	got := pool.update(configs, health, nil, domain.Settings{}, now)
	assertRelayPoolKeys(t, got, "a", "b")
	// A 30-day-old sample does not expire by age and keeps pool membership.
	oldAt := now.Add(-30 * 24 * time.Hour)
	health["ancient"] = relayPoolTestHealth(oldAt, 50)
	configs = append(configs, relayPoolTestConfig("ancient"))
	got = pool.update(configs, health, nil, domain.Settings{}, now)
	if len(got) != 3 || !slices.Contains(got, "ancient") {
		t.Fatalf("aged healthy sample evicted: %v", got)
	}
	got[0] = "changed"
	pool.members()[1] = "changed"
	assertRelayPoolKeys(t, pool.members(), "a", "b", "ancient")
}

func TestRelayPoolStickyAndDistinctBadSamples(t *testing.T) {
	var pool relayPool
	now := time.Unix(10000, 0)
	configs := []domain.NodeConfig{relayPoolTestConfig("a"), relayPoolTestConfig("b")}
	health := domain.HealthIndex{"a": relayPoolTestHealth(now, 60)}
	settings := domain.Settings{RelayPoolSize: 1}
	update := func() []domain.NodeKey { return pool.update(configs, health, nil, settings, now) }
	assertRelayPoolKeys(t, update(), "a")
	health["b"] = relayPoolTestHealth(now, 20)
	assertRelayPoolKeys(t, update(), "a")
	next := func(ms int64) {
		now = now.Add(time.Second)
		health["a"] = relayPoolTestHealth(now, ms)
	}
	next(400)
	assertRelayPoolKeys(t, update(), "a")
	assertRelayPoolKeys(t, update(), "a")
	next(399) // Recovery clears the consecutive bad sample.
	assertRelayPoolKeys(t, update(), "a")
	next(400)
	assertRelayPoolKeys(t, update(), "a")
	next(400)
	assertRelayPoolKeys(t, update(), "b")
}

func TestRelayPoolImmediateChanges(t *testing.T) {
	now := time.Unix(10000, 0)
	for _, reason := range []string{"deleted", "disabled", "orphan", "invalid", "down", "tightened"} {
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
				h.State = domain.HealthDown
				health["a"] = h
			case "tightened":
				settings.RelayMaxLatencyMS = 60
			}
			health["b"] = relayPoolTestHealth(at, 10)
			assertRelayPoolKeys(t, pool.update(configs, health, nil, settings, at), "b")
		})
	}
}

func TestRelayPoolPassiveFailuresDoNotCountAsSamples(t *testing.T) {
	var pool relayPool
	now := time.Unix(10000, 0)
	configs := []domain.NodeConfig{relayPoolTestConfig("a")}
	health := domain.HealthIndex{"a": relayPoolTestHealth(now, 60)}
	settings := domain.Settings{}
	update := func() []domain.NodeKey { return pool.update(configs, health, nil, settings, now) }
	assertRelayPoolKeys(t, update(), "a")
	for range 3 {
		now = now.Add(time.Second)
		health["a"] = domain.ApplyDialFailure(health["a"], now, "timeout")
		assertRelayPoolKeys(t, update(), "a")
	}
	for i := 0; i < 2; i++ {
		now = now.Add(time.Second)
		// A degraded active probe advances CheckedAt; dampen one, not two.
		health["a"] = domain.ApplyProbe(health["a"], domain.ProbeResult{At: now}, domain.ProbePolicy{DownAfter: 10})
		if i == 0 {
			assertRelayPoolKeys(t, update(), "a")
		} else {
			assertRelayPoolKeys(t, update())
		}
	}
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

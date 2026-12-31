package runtime

import (
	"context"
	"testing"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestFailoverSystemEntryConsultsGateAndNotifier pins that auto-failover is
// available on system ports too: a system entry with a failover policy and a
// node-bound account consults the published gate and the notifier exactly like
// an ordinary port.
func TestFailoverSystemEntryConsultsGateAndNotifier(t *testing.T) {
	p := domain.PolicySnapshot{
		Nodes: []domain.NodeRoute{
			{Key: "nk_a", Protocol: "socks"},
			{Key: "nk_b", Protocol: "socks"},
		},
		Entries: []domain.Entry{{
			ID: 8, Enabled: true, SystemSlot: domain.SystemSlotLowLatency,
			Failover: &domain.EntryFailover{RankBy: domain.FailoverRankLatency},
		}},
		Accounts: []domain.Account{{
			ID: 1, EntryID: 8, Username: "alice", Enabled: true,
			Target: &domain.AccountTarget{NodeKey: "nk_a"},
		}},
	}
	m, b := setupNodeAccessManager(t, p, failoverNodeConfigs(), Options{})
	eng := b.lastEngine()
	m.SetHealth(domain.HealthIndex{
		"nk_a": {State: domain.HealthHealthy},
		"nk_b": {State: domain.HealthHealthy},
	})
	m.SetAccountGates(map[domain.AccountGateKey]domain.AccountGate{
		{EntryID: 8, Username: "alice"}: {Status: domain.AccountGateWait, Detail: "retesting"},
	})
	notified := 0
	m.SetAccountUnavailableNotifier(func(entryID int64, username string) bool {
		notified++
		// The allocator commits a new binding and releases the gate.
		next := p
		next.Accounts = []domain.Account{{
			ID: 1, EntryID: 8, Username: "alice", Enabled: true,
			Target: &domain.AccountTarget{NodeKey: "nk_b"},
		}}
		m.SetPolicy(next)
		m.SetAccountGates(map[domain.AccountGateKey]domain.AccountGate{
			{EntryID: 8, Username: "alice"}: {Status: domain.AccountGateAllow},
		})
		return true
	})

	conn, route, err := m.DialWithRoute(context.Background(), 8, "alice", "tcp", "example.test", 443)
	if err != nil {
		t.Fatalf("system failover dial: %v", err)
	}
	_ = conn.Close()
	if route.NodeKey != "nk_b" || route.Tag != NodeTag("nk_b") {
		t.Fatalf("system failover route = %+v, want committed nk_b", route)
	}
	if notified != 1 {
		t.Fatalf("notifier calls = %d, want 1", notified)
	}
	if calls := eng.callsCopy(); len(calls) != 1 || calls[0].Tag != NodeTag("nk_b") {
		t.Fatalf("system failover dials = %+v, want exactly nk_b", calls)
	}
}

// TestTargetNodeFailureWithoutFailoverErrors pins the other side of the
// failover switch: with failover disabled a node-bound account whose target is
// unusable fails with target_unavailable, never falls back to the node pool and
// never consults the notifier.
func TestTargetNodeFailureWithoutFailoverErrors(t *testing.T) {
	p := failoverSpecifyPolicy("nk_a", nil)
	m, b := setupNodeAccessManager(t, p, failoverNodeConfigs(), Options{})
	eng := b.lastEngine()
	m.SetHealth(domain.HealthIndex{
		"nk_a": {State: domain.HealthDown},
		"nk_b": {State: domain.HealthHealthy},
	})
	notified := 0
	m.SetAccountUnavailableNotifier(func(entryID int64, username string) bool {
		notified++
		return true
	})

	_, _, err := m.DialWithRoute(context.Background(), 5, "alice", "tcp", "example.test", 443)
	if codeOf(err) != app.CodeTargetUnavailable {
		t.Fatalf("code = %q, err = %v, want target_unavailable", codeOf(err), err)
	}
	if notified != 0 {
		t.Fatalf("notifier calls = %d, want 0 when failover is disabled", notified)
	}
	if calls := eng.callsCopy(); len(calls) != 0 {
		t.Fatalf("unusable fixed target dialed: %+v", calls)
	}
}

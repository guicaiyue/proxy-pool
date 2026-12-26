package runtime

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestServiceEvidenceRevalidatedForRandomStickyAndSpecify pins the unified
// admission gate: required-service evidence is revalidated at the decision
// clock and against the node's current exit for random, sticky and specify
// entries. Expiry, an exit change or missing evidence refuses new connections.
func TestServiceEvidenceRevalidatedForRandomStickyAndSpecify(t *testing.T) {
	base := time.Unix(1_700_000_000, 0).UTC()
	clock := &nodeChainClock{now: base}
	required := domain.Filter{RequiredServices: []string{"anthropic"}}
	policy := domain.PolicySnapshot{
		Nodes: []domain.NodeRoute{
			{Key: "nk_a", Protocol: "socks", ExitIP: "203.0.113.1", ExitCountry: "jp"},
			{Key: "nk_b", Protocol: "socks", ExitIP: "203.0.113.2", ExitCountry: "jp"},
		},
		Entries: []domain.Entry{
			{ID: 1, Enabled: true, Mode: domain.EntryModeRandom, Strategy: domain.StrategyRotate, Filter: required},
			{ID: 2, Enabled: true, Mode: domain.EntryModeSticky, Filter: required},
			{ID: 5, Enabled: true, Mode: domain.EntryModeSpecify, Filter: required, Failover: &domain.EntryFailover{}},
		},
		Accounts: []domain.Account{{
			ID: 1, EntryID: 5, Username: "alice", Enabled: true,
			Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_a"},
		}},
	}
	m, _ := setupNodeChainRuntime(t, policy, failoverNodeConfigs(), Options{Now: clock.Now})
	m.SetHealth(domain.HealthIndex{
		"nk_a": {State: domain.HealthHealthy},
		"nk_b": {State: domain.HealthHealthy},
	})
	pass := domain.ServiceIndex{
		"nk_a": {CheckedAt: base, ExitIP: "203.0.113.1", ExitCountry: "jp", Fresh: true,
			Statuses: map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityPass}},
		"nk_b": {CheckedAt: base, ExitIP: "203.0.113.2", ExitCountry: "jp", Fresh: true,
			Statuses: map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityPass}},
	}
	m.SetServices(pass)

	if _, err := m.Decide(1, ""); err != nil {
		t.Fatalf("random fresh pass: %v", err)
	}
	if _, err := m.Decide(2, "bob"); err != nil {
		t.Fatalf("sticky fresh pass: %v", err)
	}
	conn, route, err := m.DialWithRoute(context.Background(), 5, "alice", "tcp", "example.test", 443)
	if err != nil {
		t.Fatalf("specify fresh pass: %v", err)
	}
	_ = conn.Close()
	if route.NodeKey != "nk_a" {
		t.Fatalf("specify route = %+v, want committed nk_a", route)
	}

	// One second past the shared evidence TTL: every mode must refuse even
	// though the published Fresh snapshot still says true.
	clock.now = base.Add(domain.ReachabilityResultTTL + time.Second)
	for _, id := range []int64{1, 2} {
		if _, err := m.Decide(id, "bob"); !errors.Is(err, ErrNoAvailableNode) {
			t.Fatalf("expired random/sticky entry %d err = %v, want no_available_node", id, err)
		}
	}
	notified := 0
	m.SetAccountUnavailableNotifier(func(int64, string) bool { notified++; return false })
	if _, _, err := m.DialWithRoute(context.Background(), 5, "alice", "tcp", "example.test", 443); !errors.Is(err, ErrTargetUnavailable) {
		t.Fatalf("expired specify err = %v, want target_unavailable", err)
	}
	if notified != 1 {
		t.Fatalf("expired specify notifier calls = %d, want 1", notified)
	}

	// Restore the clock and move nk_a's exit: its cached pass no longer
	// describes the node, so random/sticky exclude it and specify refuses.
	clock.now = base
	moved := policy
	moved.Nodes = append([]domain.NodeRoute(nil), policy.Nodes...)
	moved.Nodes[0].ExitIP = "203.0.113.99"
	m.SetPolicy(moved)
	if d, err := m.Decide(1, ""); err != nil || d.Node != "nk_b" {
		t.Fatalf("exit-changed random = %+v, %v; want eligible nk_b only", d, err)
	}
	if d, err := m.Decide(2, "bob"); err != nil || d.Node != "nk_b" {
		t.Fatalf("exit-changed sticky = %+v, %v; want eligible nk_b only", d, err)
	}
	notified = 0
	if _, _, err := m.DialWithRoute(context.Background(), 5, "alice", "tcp", "example.test", 443); !errors.Is(err, ErrTargetUnavailable) {
		t.Fatalf("exit-changed specify err = %v, want target_unavailable", err)
	}
	if notified != 1 {
		t.Fatalf("exit-changed specify notifier calls = %d, want 1", notified)
	}

	// A matching exit with an unknown status is not a pass for new connections.
	m.SetPolicy(policy)
	unknown := domain.ServiceIndex{
		"nk_a": {CheckedAt: base, ExitIP: "203.0.113.1", ExitCountry: "jp", Fresh: true,
			Statuses: map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityUnknown}},
		"nk_b": {CheckedAt: base, ExitIP: "203.0.113.2", ExitCountry: "jp", Fresh: true,
			Statuses: map[string]domain.ReachabilityStatus{"anthropic": domain.ReachabilityPass}},
	}
	m.SetServices(unknown)
	if _, _, err := m.DialWithRoute(context.Background(), 5, "alice", "tcp", "example.test", 443); !errors.Is(err, ErrTargetUnavailable) {
		t.Fatalf("unknown service specify err = %v, want target_unavailable", err)
	}
	if _, err := m.Decide(1, ""); err != nil {
		t.Fatalf("random should still route via nk_b: %v", err)
	}

	// Clearing the published index removes all evidence.
	m.SetServices(nil)
	for _, id := range []int64{1, 2} {
		if _, err := m.Decide(id, "bob"); !errors.Is(err, ErrNoAvailableNode) {
			t.Fatalf("missing index entry %d err = %v, want no_available_node", id, err)
		}
	}
	if _, _, err := m.DialWithRoute(context.Background(), 5, "alice", "tcp", "example.test", 443); !errors.Is(err, ErrTargetUnavailable) {
		t.Fatalf("missing index specify err = %v, want target_unavailable", err)
	}
}

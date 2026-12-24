package domain

import (
	"testing"

	mrand "math/rand/v2"
)

func TestStickyPickDeterministicAndMinimalMigration(t *testing.T) {
	cands := []NodeKey{"nk_a", "nk_b", "nk_c", "nk_d"}
	first, ok := StickyPick(7, "alice", cands)
	if !ok {
		t.Fatal("no pick")
	}
	// Order independence.
	reversed := []NodeKey{cands[3], cands[2], cands[1], cands[0]}
	if got, _ := StickyPick(7, "alice", reversed); got != first {
		t.Fatalf("sticky depends on order: %q vs %q", got, first)
	}
	// Different usernames/entries spread.
	seen := map[NodeKey]struct{}{}
	for i := 0; i < 32; i++ {
		k, _ := StickyPick(7, "user-"+string(rune('a'+i)), cands)
		seen[k] = struct{}{}
	}
	if len(seen) < 2 {
		t.Fatalf("sticky never spreads: %v", seen)
	}
	// Removing the winner moves to the best remaining; the other users with a
	// different winner must not move when a non-winner is removed.
	var remaining []NodeKey
	for _, k := range cands {
		if k != first {
			remaining = append(remaining, k)
		}
	}
	second, _ := StickyPick(7, "alice", remaining)
	if second == first {
		t.Fatalf("pick did not change after removing winner")
	}
	// Removing a non-winner keeps the pick.
	for _, k := range cands {
		if k == first || k == second {
			continue
		}
		var without []NodeKey
		for _, c := range cands {
			if c != k {
				without = append(without, c)
			}
		}
		if got, _ := StickyPick(7, "alice", without); got != first {
			t.Fatalf("removing non-winner %q moved pick %q -> %q", k, first, got)
		}
	}
	if StickyScore(7, "alice", first) <= StickyScore(7, "alice", second) {
		t.Fatalf("winner score not highest")
	}
	if _, ok := StickyPick(7, "alice", nil); ok {
		t.Fatal("empty candidates must not pick")
	}
}

func TestRotatePick(t *testing.T) {
	cands := []NodeKey{"nk_a", "nk_b", "nk_c"}
	for counter, want := range map[uint64]NodeKey{0: "nk_a", 1: "nk_b", 2: "nk_c", 3: "nk_a", 4: "nk_b"} {
		got, ok := RotatePick(counter, cands)
		if !ok || got != want {
			t.Errorf("RotatePick(%d) = %q,%v want %q", counter, got, ok, want)
		}
	}
	if _, ok := RotatePick(1, nil); ok {
		t.Fatal("empty rotate must not pick")
	}
}

func TestRandomPickDeterministicWithSeed(t *testing.T) {
	cands := []NodeKey{"nk_a", "nk_b", "nk_c"}
	r1 := mrand.New(mrand.NewPCG(42, 99))
	r2 := mrand.New(mrand.NewPCG(42, 99))
	for i := 0; i < 10; i++ {
		a, ok1 := RandomPick(cands, r1)
		b, ok2 := RandomPick(cands, r2)
		if !ok1 || !ok2 || a != b {
			t.Fatalf("random pick not deterministic at %d: %q vs %q", i, a, b)
		}
	}
}

func TestLeastConnPick(t *testing.T) {
	cands := []NodeKey{"nk_a", "nk_b", "nk_c"}
	active := map[NodeKey]int{"nk_a": 5, "nk_b": 1, "nk_c": 1}
	seen := map[NodeKey]int{}
	r := mrand.New(mrand.NewPCG(1, 2))
	for i := 0; i < 100; i++ {
		k, ok := LeastConnPick(cands, active, r)
		if !ok {
			t.Fatal("no pick")
		}
		if k == "nk_a" {
			t.Fatalf("selected highest active node")
		}
		seen[k]++
	}
	if seen["nk_b"] == 0 || seen["nk_c"] == 0 {
		t.Fatalf("ties not broken randomly: %v", seen)
	}
	// Unknown keys count as zero active connections.
	if k, _ := LeastConnPick([]NodeKey{"nk_x"}, active, nil); k != "nk_x" {
		t.Fatalf("unknown active count wrong")
	}
	if _, ok := LeastConnPick(nil, active, nil); ok {
		t.Fatal("empty least_conn must not pick")
	}
}

func TestPickByStrategy(t *testing.T) {
	cands := []NodeKey{"nk_a", "nk_b"}
	if k, _ := PickByStrategy(StrategyRotate, cands, nil, 1, nil); k != "nk_b" {
		t.Fatalf("rotate dispatch wrong: %q", k)
	}
	if _, ok := PickByStrategy("nope", cands, nil, 0, nil); ok {
		t.Fatal("unknown strategy must not pick")
	}
}

func TestSelectCandidates(t *testing.T) {
	routes := []NodeRoute{
		{Key: "nk_a", Protocol: "vless", Country: "JP", SourceIDs: []int64{1}, Tags: []string{"fast"}},
		{Key: "nk_b", Protocol: "trojan", Country: "US", SourceIDs: []int64{2}, Tags: []string{"slow"}},
		{Key: "nk_c", Protocol: "vless", Country: "JP", SourceIDs: []int64{1}, Disabled: true},
		{Key: "nk_d", Protocol: "vless", Country: "JP", SourceIDs: []int64{1}},
		{Key: "nk_e", Protocol: "vless", Country: "JP", SourceIDs: []int64{1}},
	}
	health := HealthIndex{
		"nk_a": {State: HealthUnknown},
		"nk_b": {State: HealthHealthy, Stale: true},
		"nk_d": {State: HealthDown},
		"nk_e": {State: HealthDegraded},
	}
	got := SelectCandidates(routes, health, nil, Filter{Countries: []string{"jp"}, Protocols: []string{"VLESS"}})
	want := []NodeKey{"nk_a", "nk_e"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("SelectCandidates = %v, want %v", got, want)
	}
	got = SelectCandidates(routes, health, nil, Filter{SourceIDs: []int64{2}})
	if len(got) != 1 || got[0] != "nk_b" {
		t.Fatalf("source filter = %v", got)
	}
	got = SelectCandidates(routes, health, nil, Filter{Tags: []string{"fast"}})
	if len(got) != 1 || got[0] != "nk_a" {
		t.Fatalf("tag filter = %v", got)
	}
	got = SelectCandidates(routes, health, nil, Filter{})
	if len(got) != 3 || got[0] != "nk_a" || got[1] != "nk_b" || got[2] != "nk_e" {
		t.Fatalf("empty filter = %v", got)
	}
}

func TestEntryValidationAndNormalize(t *testing.T) {
	chainID := int64(3)
	valid := Entry{Name: "p1", ListenHost: "127.0.0.1", Port: 18080, Mode: EntryModeChain, ChainID: &chainID}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid entry rejected: %v", err)
	}
	random := Entry{Name: "p2", ListenHost: "127.0.0.1", Port: 18081, Mode: EntryModeRandom, Strategy: StrategyRotate}
	if err := random.Validate(); err != nil {
		t.Fatalf("valid random entry rejected: %v", err)
	}
	bad := []Entry{
		{Name: "", ListenHost: "127.0.0.1", Port: 1, Mode: EntryModeSticky},
		{Name: "x", ListenHost: "", Port: 1, Mode: EntryModeSticky},
		{Name: "x", ListenHost: "127.0.0.1", Port: 0, Mode: EntryModeSticky},
		{Name: "x", ListenHost: "127.0.0.1", Port: 70000, Mode: EntryModeSticky},
		{Name: "x", ListenHost: "127.0.0.1", Port: 1, Mode: "bogus"},
		{Name: "x", ListenHost: "127.0.0.1", Port: 1, Mode: EntryModeRandom, Strategy: "bogus"},
		{Name: "x", ListenHost: "127.0.0.1", Port: 1, Mode: EntryModeChain},
		{Name: "x", ListenHost: "127.0.0.1", Port: 1, Mode: EntryModeSticky, ChainID: &chainID},
		{Name: "x", ListenHost: "127.0.0.1", Port: 1, Mode: EntryModeSticky, Filter: Filter{Countries: []string{"JPN"}}},
	}
	for i, e := range bad {
		if err := e.Validate(); err == nil {
			t.Errorf("bad entry %d accepted: %+v", i, e)
		}
	}
	f := Filter{Countries: []string{" jp ", "JP", "us"}, Protocols: []string{"VLESS", "vless"}, SourceIDs: []int64{3, 1, 3}, Tags: []string{"b", "a", "a"}}
	n := f.Normalize()
	if len(n.Countries) != 2 || n.Countries[0] != "jp" || len(n.Protocols) != 1 ||
		len(n.SourceIDs) != 2 || n.SourceIDs[0] != 1 || len(n.Tags) != 2 || n.Tags[0] != "a" {
		t.Fatalf("filter normalize = %+v", n)
	}
}

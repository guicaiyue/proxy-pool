package domain

import "testing"

// TestNewQualityIndexTreatsMissingAndInvalidTiersAsUnevaluated pins the one
// place that turns persisted quality rows into the routing index: a row with an
// invalid tier (0, out of range) or no node key is "never evaluated", so it must
// not enter the index and a quality-gated filter must not match it.
func TestNewQualityIndexTreatsMissingAndInvalidTiersAsUnevaluated(t *testing.T) {
	if got := NewQualityIndex(nil); len(got) != 0 {
		t.Fatalf("NewQualityIndex(nil) = %v, want empty", got)
	}
	if got := NewQualityIndex([]NodeQualityState{}); len(got) != 0 {
		t.Fatalf("NewQualityIndex(empty) = %v, want empty", got)
	}

	index := NewQualityIndex([]NodeQualityState{
		{NodeKey: "nk_t1", Tier: NodeTierHigh},
		{NodeKey: "nk_zero", Tier: 0},
		{NodeKey: "nk_four", Tier: NodeTier(4)},
		{NodeKey: "nk_negative", Tier: NodeTier(-1)},
		{NodeKey: "", Tier: NodeTierHigh},
		{NodeKey: "nk_t3", Tier: NodeTierBad},
	})
	if len(index) != 2 {
		t.Fatalf("index = %v, want only the two evaluated nodes", index)
	}
	for _, key := range []NodeKey{"nk_zero", "nk_four", "nk_negative"} {
		if tier := index.Tier(key); tier != 0 {
			t.Fatalf("Tier(%s) = %v, want 0 (never evaluated)", key, tier)
		}
		if _, ok := index[key]; ok {
			t.Fatalf("index carries %s with an invalid tier", key)
		}
	}
	if got := index.Tier("nk_t1"); got != NodeTierHigh {
		t.Fatalf("Tier(nk_t1) = %v, want T1", got)
	}
	if got := index.Tier("nk_t3"); got != NodeTierBad {
		t.Fatalf("Tier(nk_t3) = %v, want T3", got)
	}
	if got := index.Tier("nk_absent"); got != 0 {
		t.Fatalf("Tier(absent) = %v, want 0", got)
	}

	// An invalid tier written straight into the map is unevaluated too.
	direct := QualityIndex{"nk_bad": NodeTier(9)}
	if got := direct.Tier("nk_bad"); got != 0 {
		t.Fatalf("Tier on a direct invalid value = %v, want 0", got)
	}
}

// TestNewQualityIndexDuplicateKeyLastWins pins the duplicate-key rule so a
// caller with two rows for one node (a re-read, a merged listing) does not get
// a nondeterministic tier.
func TestNewQualityIndexDuplicateKeyLastWins(t *testing.T) {
	index := NewQualityIndex([]NodeQualityState{
		{NodeKey: "nk_dup", Tier: NodeTierBad},
		{NodeKey: "nk_dup", Tier: NodeTierHigh},
	})
	if got := index.Tier("nk_dup"); got != NodeTierHigh {
		t.Fatalf("Tier(nk_dup) = %v, want the later T1", got)
	}

	// An invalid later row does not erase an earlier valid tier: it is skipped,
	// not stored.
	index = NewQualityIndex([]NodeQualityState{
		{NodeKey: "nk_dup", Tier: NodeTierHigh},
		{NodeKey: "nk_dup", Tier: 0},
	})
	if got := index.Tier("nk_dup"); got != NodeTierHigh {
		t.Fatalf("Tier(nk_dup) after an invalid duplicate = %v, want T1", got)
	}
}

// TestQualityIndexCloneIsCopyIsolated pins the copy boundary between a
// published index and a reader: changing either map must not change the other.
func TestQualityIndexCloneIsCopyIsolated(t *testing.T) {
	original := QualityIndex{"nk_a": NodeTierHigh, "nk_b": NodeTierNormal}
	clone := original.Clone()

	clone["nk_a"] = NodeTierBad
	clone["nk_c"] = NodeTierHigh
	if got := original.Tier("nk_a"); got != NodeTierHigh {
		t.Fatalf("original changed through its clone: Tier(nk_a) = %v", got)
	}
	if _, ok := original["nk_c"]; ok {
		t.Fatal("original gained a key added to its clone")
	}

	original["nk_b"] = NodeTierBad
	if got := clone.Tier("nk_b"); got != NodeTierNormal {
		t.Fatalf("clone changed through the original: Tier(nk_b) = %v", got)
	}
	if clone.Tier("nk_a") != NodeTierBad {
		t.Fatal("clone lost its own edit")
	}

	if got := QualityIndex(nil).Clone(); len(got) != 0 {
		t.Fatalf("Clone of nil = %v, want empty", got)
	}
}

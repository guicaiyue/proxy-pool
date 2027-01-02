package domain

import (
	"testing"
	"time"
)

func TestNodeAccessCandidateUsableByHops(t *testing.T) {
	now := time.Now()
	future := now.Add(time.Minute)
	routes := []NodeRoute{
		{Key: "nk_l"},
		{Key: "nk_r"},
		{Key: "nk_dis", Disabled: true},
	}
	health := HealthIndex{
		"nk_r": {DisabledUntil: &future},
	}
	lookup := linearNodeRouteLookup(routes)
	if !NodeAccessCandidateUsableLookup([]NodeKey{"nk_l"}, "nk_l", lookup, nil, now) {
		t.Fatal("direct to enabled node must be usable without samples")
	}
	if NodeAccessCandidateUsableLookup([]NodeKey{"nk_r", "nk_l"}, "nk_l", lookup, health, now) {
		t.Fatal("transit via disabled_until relay must be unusable")
	}
	if NodeAccessCandidateUsableLookup([]NodeKey{"nk_dis"}, "nk_dis", lookup, nil, now) {
		t.Fatal("disabled landing node must be unusable")
	}
	if NodeAccessCandidateUsableLookup([]NodeKey{"nk_missing"}, "nk_missing", lookup, nil, now) {
		t.Fatal("missing landing node must be unusable")
	}
	// Landing's own disabled_until also makes any path to it unusable.
	if NodeAccessCandidateUsableLookup([]NodeKey{"nk_r", "nk_l"}, "nk_l", lookup, HealthIndex{"nk_l": {DisabledUntil: &future}}, now) {
		t.Fatal("path to disabled_until landing must be unusable")
	}
}

func TestSelectNodeAccessCandidateLatencyAndSticky(t *testing.T) {
	now := time.Now()
	lat30, lat80 := int64(30), int64(80)
	future := now.Add(time.Minute)
	cands := []NodeAccessPath{
		{LandingNodeKey: "L", Hops: []NodeKey{"L"}, Tag: "n:L", Active: true, LatencyMS: &lat80},
		{LandingNodeKey: "L", Hops: []NodeKey{"R1", "L"}, Tag: "p:R1/L", Active: true, LatencyMS: &lat30},
	}
	routes := []NodeRoute{{Key: "L"}, {Key: "R1"}, {Key: "R2"}}

	// Fastest measured path wins when no current.
	got, ok := SelectNodeAccessCandidate(cands, routes, nil, "L", NodeAccessSelection{}, now, 0)
	if !ok || got.Tag != "p:R1/L" {
		t.Fatalf("fastest = %+v %v", got, got)
	}
	// Sticky kept when within limitMS.
	got, ok = SelectNodeAccessCandidate(cands, routes, nil, "L", NodeAccessSelection{Tag: "n:L"}, now, 100)
	if !ok || got.Tag != "n:L" {
		t.Fatalf("sticky = %+v %v", got, ok)
	}
	// Sticky replaced when exceeding limitMS.
	got, ok = SelectNodeAccessCandidate(cands, routes, nil, "L", NodeAccessSelection{Tag: "n:L"}, now, 50)
	if !ok || got.Tag != "p:R1/L" {
		t.Fatalf("sticky over limit = %+v %v", got, ok)
	}
	// Nil latency sorts last; all hops disabled => no usable path.
	unmeasured := NodeAccessPath{LandingNodeKey: "L", Hops: []NodeKey{"R2", "L"}, Tag: "p:R2/L", Active: true}
	if _, ok := SelectNodeAccessCandidate([]NodeAccessPath{unmeasured, {LandingNodeKey: "L", Hops: []NodeKey{"L"}, Tag: "n:L", Active: true}}, routes, nil, "L", NodeAccessSelection{}, now, 0); !ok {
		t.Fatal("unmeasured direct path should still be selected when nothing else exists")
	}
	health := HealthIndex{"L": {DisabledUntil: &future}}
	if _, ok := SelectNodeAccessCandidate(cands, routes, health, "L", NodeAccessSelection{}, now, 0); ok {
		t.Fatal("disabled landing yields no usable path")
	}
}

func TestSelectCandidatesFiltersDisabledUntil(t *testing.T) {
	future := time.Now().Add(time.Minute)
	routes := []NodeRoute{{Key: "nk_a"}, {Key: "nk_b"}}
	health := HealthIndex{"nk_a": {DisabledUntil: &future}, "nk_b": {LatencyMS: int64Ptr(100)}}
	got := SelectCandidates(routes, health, nil, Filter{}, time.Now())
	if len(got) != 1 || got[0] != "nk_b" {
		t.Fatalf("SelectCandidates = %v, want [nk_b]", got)
	}
}

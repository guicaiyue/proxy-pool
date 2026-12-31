package domain

import (
	"errors"
	"strings"
	"testing"
)

func TestIsSuspectDrop(t *testing.T) {
	cases := []struct {
		prev, next int
		ratio      float64
		want       bool
	}{
		{0, 0, 0.6, false},
		{0, 5, 0.6, false},
		{10, 6, 0.6, false}, // exactly 60% is not below threshold
		{10, 5, 0.6, true},
		{10, 0, 0.6, true},
		{10, 9, 0.6, false},
		{10, 5, 0, true}, // default ratio 0.6
		{10, 7, 0, false},
	}
	for _, c := range cases {
		if got := IsSuspectDrop(c.prev, c.next, c.ratio); got != c.want {
			t.Errorf("IsSuspectDrop(%d,%d,%v) = %v, want %v", c.prev, c.next, c.ratio, got, c.want)
		}
	}
}

func TestSourceValidateManualKind(t *testing.T) {
	base := Source{
		Name:    "xirizhi-us",
		Kind:    SourceKindManual,
		Content: "- name: xirizhi-us\ntype: vless\nserver: 172.245.22.18\nport: 45987\n",
		Enabled: true,
		Options: DefaultSourceOptions(),
	}
	if err := base.Validate(); err != nil {
		t.Fatalf("valid manual source rejected: %v", err)
	}
	emptyURL := base
	emptyURL.URL = ""
	if err := emptyURL.Validate(); err != nil {
		t.Fatalf("manual source with empty URL rejected: %v", err)
	}
	noContent := base
	noContent.Content = "  \n"
	if err := noContent.Validate(); err == nil {
		t.Fatal("manual source with blank content accepted")
	}
	huge := base
	huge.Content = strings.Repeat("a", (1<<20)+1)
	if err := huge.Validate(); err == nil {
		t.Fatal("oversized manual content accepted")
	}
}

func TestSourceValidation(t *testing.T) {
	ok := Source{
		Name: "sub", URL: "https://example.com/sub", Kind: SourceKindURL, Enabled: true,
		Options: DefaultSourceOptions(),
	}
	if err := ok.Validate(); err != nil {
		t.Fatalf("valid source rejected: %v", err)
	}
	file := ok
	file.Kind = SourceKindFile
	file.URL = "/etc/proxy/sub.yaml"
	if err := file.Validate(); err != nil {
		t.Fatalf("valid file source rejected: %v", err)
	}
	bad := []Source{
		{Name: "", URL: "https://x", Kind: SourceKindURL, Options: DefaultSourceOptions()},
		{Name: "x", URL: "", Kind: SourceKindURL, Options: DefaultSourceOptions()},
		{Name: "x", URL: "ftp://x", Kind: SourceKindURL, Options: DefaultSourceOptions()},
		{Name: "x", URL: "https://x", Kind: "bogus", Options: DefaultSourceOptions()},
		{Name: "x", URL: "https://x", Kind: SourceKindURL, Schedule: SourceSchedule{IntervalSeconds: -1}, Options: DefaultSourceOptions()},
		{Name: "x", URL: "https://x", Kind: SourceKindURL, Options: SourceOptions{TimeoutMS: 10, MaxBytes: 1 << 20, SuspectMinRatio: 0.6}},
		{Name: "x", URL: "https://x", Kind: SourceKindURL, Options: SourceOptions{TimeoutMS: 20000, MaxBytes: 1, SuspectMinRatio: 0.6}},
		{Name: "x", URL: "https://x", Kind: SourceKindURL, Options: SourceOptions{TimeoutMS: 20000, MaxBytes: 1 << 20, SuspectMinRatio: 0}},
	}
	for i, s := range bad {
		if err := s.Validate(); err == nil {
			t.Errorf("bad source %d accepted", i)
		} else if !errors.Is(err, ErrInvalid) {
			t.Errorf("bad source %d error not ErrInvalid: %v", i, err)
		}
	}
}

func TestValidateNodeAccessHops(t *testing.T) {
	landing := NodeKey("nk_land")
	// A persisted node-access path is either the direct [L] path or one
	// single-relay [R, L] path. Longer prefixes are rejected.
	for _, hops := range [][]NodeKey{{landing}, {"nk_relay", landing}} {
		if err := ValidateNodeAccessHops(hops, landing); err != nil {
			t.Fatalf("ValidateNodeAccessHops(%v) = %v, want nil", hops, err)
		}
	}
	bad := []struct {
		name    string
		landing NodeKey
		hops    []NodeKey
	}{
		{"nil hops", landing, nil},
		{"empty hops", landing, []NodeKey{}},
		{"three hops rejected", landing, []NodeKey{"nk_r1", "nk_r2", landing}},
		{"four hops rejected", landing, []NodeKey{"nk_r1", "nk_r2", "nk_r3", landing}},
		{"last hop not landing", landing, []NodeKey{"nk_r1"}},
		{"two hops ending elsewhere", landing, []NodeKey{"nk_r1", "nk_other"}},
		{"duplicate landing in prefix", landing, []NodeKey{landing, landing}},
		{"blank hop", landing, []NodeKey{" ", landing}},
		{"hop containing slash", landing, []NodeKey{"nk/r1", landing}},
		{"landing containing slash", "nk/land", []NodeKey{"nk/land"}},
		{"empty landing", "", []NodeKey{"nk_r1"}},
		{"whitespace landing", "  ", []NodeKey{"nk_r1"}},
	}
	for _, tc := range bad {
		if err := ValidateNodeAccessHops(tc.hops, tc.landing); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: ValidateNodeAccessHops(%v, %q) = %v, want ErrInvalid", tc.name, tc.hops, tc.landing, err)
		}
	}
}

func TestAccountValidation(t *testing.T) {
	node := AccountTarget{NodeKey: "nk_a"}
	if err := node.Validate(); err != nil {
		t.Fatalf("node target rejected: %v", err)
	}
	badTargets := []AccountTarget{
		{},
		{NodeKey: " "},
	}
	for i, tg := range badTargets {
		if err := tg.Validate(); err == nil {
			t.Errorf("bad target %d accepted", i)
		}
	}
	for _, u := range []string{"", "a:b", "a b", "a\nb"} {
		if err := ValidateUsername(u); err == nil {
			t.Errorf("bad username %q accepted", u)
		}
	}
	if err := ValidateUsername("user.name-1@x"); err != nil {
		t.Fatalf("valid username rejected: %v", err)
	}
	acc := Account{EntryID: 1, Username: "alice", Enabled: true, Target: &node}
	if err := acc.Validate(); err != nil {
		t.Fatalf("valid account rejected: %v", err)
	}
	if got, ok := ResolveAccount([]Account{acc}, 1, "alice"); !ok || got.ID != acc.ID {
		t.Fatalf("resolve failed")
	}
	if _, ok := ResolveAccount([]Account{acc}, 2, "alice"); ok {
		t.Fatal("resolved wrong entry")
	}
}

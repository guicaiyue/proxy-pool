package domain

import "testing"

func TestIPFamilyOf(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"1.2.3.4", IPFamilyV4},
		{"::ffff:1.2.3.4", IPFamilyV4},
		{"2001:db8::1", IPFamilyV6},
		{"", ""},
		{"example.com", ""},
		{" 1.2.3.4 ", IPFamilyV4},
	}
	for _, c := range cases {
		if got := IPFamilyOf(c.in); got != c.want {
			t.Errorf("IPFamilyOf(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestFilterCountryFallsBackToMeasuredExitCountry(t *testing.T) {
	f := Filter{Countries: []string{"hk"}}
	if !f.Matches(NodeRoute{Key: "a", Country: "HK"}, Health{}) {
		t.Fatal("configured country did not match")
	}
	if !f.Matches(NodeRoute{Key: "b", ExitCountry: "hk"}, Health{}) {
		t.Fatal("measured exit country did not match")
	}
	if f.Matches(NodeRoute{Key: "c"}, Health{}) {
		t.Fatal("node without any country matched a country allow list")
	}
	// The configured country wins: a node labeled JP is not a US candidate
	// even when its exit IP measures as US.
	if f.Matches(NodeRoute{Key: "d", Country: "jp", ExitCountry: "us"}, Health{}) {
		t.Fatal("exit country overrode the configured country")
	}
}

func TestFilterExcludeCountriesRemovesMatchesOnly(t *testing.T) {
	f := Filter{ExcludeCountries: []string{"hk", "sg"}}
	if f.Matches(NodeRoute{Key: "a", ExitCountry: "HK"}, Health{}) {
		t.Fatal("excluded exit country stayed a candidate")
	}
	if f.Matches(NodeRoute{Key: "b", Country: "sg"}, Health{}) {
		t.Fatal("excluded configured country stayed a candidate")
	}
	if !f.Matches(NodeRoute{Key: "c", Country: "us"}, Health{}) {
		t.Fatal("unlisted country was excluded")
	}
	// A node with no country at all is not a positive match, so it passes: the
	// catch-all bucket must not silently drop unprofiled nodes.
	if !f.Matches(NodeRoute{Key: "d"}, Health{}) {
		t.Fatal("unknown-country node was excluded")
	}
}

func TestFilterIPFamiliesGatesOnMeasuredExitIP(t *testing.T) {
	f := Filter{IPFamilies: []string{IPFamilyV4}}
	if !f.Matches(NodeRoute{Key: "v4", ExitIP: "1.2.3.4"}, Health{}) {
		t.Fatal("v4 exit was excluded")
	}
	if f.Matches(NodeRoute{Key: "v6", ExitIP: "2001:db8::1"}, Health{}) {
		t.Fatal("v6 exit stayed a candidate under a v4-only gate")
	}
	if f.Matches(NodeRoute{Key: "unknown"}, Health{}) {
		t.Fatal("node without an exit IP stayed a candidate under a family gate")
	}
	if !f.Matches(NodeRoute{Key: "mapped", ExitIP: "::ffff:10.0.0.1"}, Health{}) {
		t.Fatal("IPv4-mapped exit was not treated as v4")
	}
	both := Filter{IPFamilies: []string{IPFamilyV4, IPFamilyV6}}
	if !both.Matches(NodeRoute{Key: "v6", ExitIP: "2001:db8::1"}, Health{}) {
		t.Fatal("v6 exit excluded when both families are allowed")
	}
}

func TestFilterNormalizeCopiesNewAxes(t *testing.T) {
	maxLatency := int64(500)
	in := Filter{
		Countries:        []string{"HK", "hk", " "},
		ExcludeCountries: []string{"SG", "sg"},
		IPFamilies:       []string{"V4", "v4"},
		MaxLatencyMS:     &maxLatency,
	}
	out := in.Normalize()
	if len(out.ExcludeCountries) != 1 || out.ExcludeCountries[0] != "sg" {
		t.Fatalf("exclude countries not normalized: %v", out.ExcludeCountries)
	}
	if len(out.IPFamilies) != 1 || out.IPFamilies[0] != "v4" {
		t.Fatalf("ip families not normalized: %v", out.IPFamilies)
	}
	if out.MaxLatencyMS == nil || *out.MaxLatencyMS != 500 {
		t.Fatalf("latency lost in normalize")
	}
	if out.MaxLatencyMS == in.MaxLatencyMS {
		t.Fatal("latency pointer was shared")
	}
}

func TestEntryValidateRejectsContradictoryFilter(t *testing.T) {
	base := Entry{Name: "x", ListenHost: "127.0.0.1", Port: 20000, Mode: EntryModeRandom, Strategy: StrategyRotate}
	cases := []struct {
		name   string
		filter Filter
		slot   string
	}{
		{name: "overlap", filter: Filter{Countries: []string{"hk"}, ExcludeCountries: []string{"HK"}}},
		{name: "bad excluded code", filter: Filter{ExcludeCountries: []string{"hkg"}}},
		{name: "bad family", filter: Filter{IPFamilies: []string{"v5"}}},
		{name: "unknown slot", slot: "nowhere"},
	}
	for _, c := range cases {
		entry := base
		entry.Filter = c.filter
		entry.SystemSlot = c.slot
		if err := entry.Validate(); err == nil {
			t.Errorf("%s: invalid entry was accepted", c.name)
		}
	}
	ok := base
	ok.SystemSlot = SystemSlotHongKong
	ok.Filter = Filter{Countries: []string{"hk"}, ExcludeCountries: []string{"sg"}, IPFamilies: []string{"v4"}, MaxLatencyMS: int64Ptr(500)}
	if err := ok.Validate(); err != nil {
		t.Fatalf("valid entry rejected: %v", err)
	}
}

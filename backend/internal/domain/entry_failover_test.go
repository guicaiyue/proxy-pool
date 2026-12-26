package domain

import (
	"errors"
	"reflect"
	"testing"
)

func TestFailoverRankValidAndEffective(t *testing.T) {
	for _, rank := range []FailoverRank{FailoverRankLatency, FailoverRankCountry, FailoverRankQuality} {
		if !rank.Valid() {
			t.Errorf("%q.Valid() = false, want true", rank)
		}
		if got := rank.Effective(); got != rank {
			t.Errorf("%q.Effective() = %q, want itself", rank, got)
		}
	}
	for _, rank := range []FailoverRank{"", "random", "Latency", " fastest"} {
		if rank.Valid() {
			t.Errorf("%q.Valid() = true, want false", rank)
		}
		if got := rank.Effective(); got != FailoverRankLatency {
			t.Errorf("%q.Effective() = %q, want latency", rank, got)
		}
	}
}

func TestNormalizeEntryFailover(t *testing.T) {
	cases := []struct {
		name     string
		in       EntryFailover
		allowed  []string
		excluded []string
		want     EntryFailover
		wantErr  bool
	}{
		{
			name: "empty defaults to latency",
			want: EntryFailover{RankBy: FailoverRankLatency},
		},
		{
			name:    "explicit values are preserved",
			in:      EntryFailover{RankBy: FailoverRankQuality, MinimizeReuse: true, CountryOrder: []string{"us"}},
			allowed: []string{"us", "jp"},
			want:    EntryFailover{RankBy: FailoverRankQuality, MinimizeReuse: true, CountryOrder: []string{"us"}},
		},
		{
			name:    "country order is trimmed, lowercased, deduped and order-preserving",
			in:      EntryFailover{CountryOrder: []string{" US ", "gb", "us", "jp", "GB"}},
			allowed: []string{"jp", "us", "gb"},
			want:    EntryFailover{RankBy: FailoverRankLatency, CountryOrder: []string{"us", "gb", "jp"}},
		},
		{
			name:    "blank entries are skipped",
			in:      EntryFailover{CountryOrder: []string{"", "  ", "us"}},
			allowed: []string{"us"},
			want:    EntryFailover{RankBy: FailoverRankLatency, CountryOrder: []string{"us"}},
		},
		{
			name: "empty allowed set accepts any non-excluded code",
			in:   EntryFailover{CountryOrder: []string{"us", "de"}},
			want: EntryFailover{RankBy: FailoverRankLatency, CountryOrder: []string{"us", "de"}},
		},
		{
			name:    "code outside the allowed countries is rejected",
			in:      EntryFailover{CountryOrder: []string{"gb"}},
			allowed: []string{"jp", "us"},
			wantErr: true,
		},
		{
			name:     "excluded code is rejected even when allowed",
			in:       EntryFailover{CountryOrder: []string{"us"}},
			allowed:  []string{"jp", "us"},
			excluded: []string{"us"},
			wantErr:  true,
		},
		{
			name:     "excluded code is rejected when allowed is empty",
			in:       EntryFailover{CountryOrder: []string{"cn"}},
			excluded: []string{"cn"},
			wantErr:  true,
		},
		{
			name:    "three-letter code is rejected",
			in:      EntryFailover{CountryOrder: []string{"usa"}},
			allowed: []string{"us"},
			wantErr: true,
		},
		{
			name:    "one-letter code is rejected",
			in:      EntryFailover{CountryOrder: []string{"u"}},
			wantErr: true,
		},
		{
			name:    "unknown rank is rejected",
			in:      EntryFailover{RankBy: "random"},
			wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := NormalizeEntryFailover(tc.in, tc.allowed, tc.excluded)
			if tc.wantErr {
				if !errors.Is(err, ErrInvalid) {
					t.Fatalf("err = %v, want ErrInvalid", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestNormalizeEntryFailoverDoesNotMutateInput(t *testing.T) {
	order := []string{"US", "jp"}
	if _, err := NormalizeEntryFailover(EntryFailover{CountryOrder: order}, []string{"us", "jp"}, nil); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !reflect.DeepEqual(order, []string{"US", "jp"}) {
		t.Fatalf("input country_order mutated: %v", order)
	}
}

func TestEntryValidateFailover(t *testing.T) {
	specify := Entry{Name: "custom", ListenHost: "127.0.0.1", Port: 20000, Mode: EntryModeSpecify}
	random := Entry{Name: "random", ListenHost: "127.0.0.1", Port: 20001, Mode: EntryModeRandom, Strategy: StrategyRotate}
	sticky := Entry{Name: "sticky", ListenHost: "127.0.0.1", Port: 20002, Mode: EntryModeSticky}
	chain := Entry{Name: "chain", ListenHost: "127.0.0.1", Port: 20003, Mode: EntryModeChain, ChainID: int64Ptr(1)}
	failover := &EntryFailover{RankBy: FailoverRankQuality, MinimizeReuse: true, CountryOrder: []string{"jp"}}

	withFailover := func(e Entry, f *EntryFailover) Entry {
		e.Failover = f
		return e
	}
	withSlot := func(e Entry, slot string) Entry {
		e.SystemSlot = slot
		return e
	}

	cases := []struct {
		name    string
		entry   Entry
		wantErr bool
	}{
		{name: "specify without failover", entry: specify},
		{name: "specify with failover", entry: withFailover(specify, failover)},
		{name: "random with failover", entry: withFailover(random, failover), wantErr: true},
		{name: "sticky with failover", entry: withFailover(sticky, failover), wantErr: true},
		{name: "chain with failover", entry: withFailover(chain, failover), wantErr: true},
		{name: "system specify entry with failover", entry: withFailover(withSlot(specify, SystemSlotHongKong), failover), wantErr: true},
		{name: "system specify entry without failover", entry: withSlot(specify, SystemSlotHongKong)},
		{name: "random without failover", entry: random},
		{name: "specify failover with bad rank", entry: withFailover(specify, &EntryFailover{RankBy: "random"}), wantErr: true},
		{name: "specify failover with empty rank defaults", entry: withFailover(specify, &EntryFailover{MinimizeReuse: true})},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.entry.Validate()
			if tc.wantErr {
				if !errors.Is(err, ErrInvalid) {
					t.Fatalf("err = %v, want ErrInvalid", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestEntryValidateRequiredServices(t *testing.T) {
	base := Entry{Name: "svc", ListenHost: "127.0.0.1", Port: 20000, Mode: EntryModeRandom, Strategy: StrategyRotate}
	cases := []struct {
		name     string
		services []string
		wantErr  bool
	}{
		{name: "empty", services: nil},
		{name: "openai", services: []string{"openai"}},
		{name: "anthropic and gemini", services: []string{"anthropic", "gemini"}},
		{name: "grok is accepted for API symmetry", services: []string{"grok"}},
		{name: "uppercase and padding accepted", services: []string{" OpenAI "}},
		{name: "unknown service", services: []string{"bogus"}, wantErr: true},
		{name: "unknown service alongside a valid one", services: []string{"openai", "claude"}, wantErr: true},
		{name: "empty entry", services: []string{""}, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := base
			e.Filter = Filter{RequiredServices: tc.services}
			err := e.Validate()
			if tc.wantErr {
				if !errors.Is(err, ErrInvalid) {
					t.Fatalf("err = %v, want ErrInvalid", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}

	// Service filtering is reusable by the existing specify and sticky modes.
	for _, entry := range []Entry{
		{Name: "specify", ListenHost: "127.0.0.1", Port: 20001, Mode: EntryModeSpecify, Filter: Filter{RequiredServices: []string{"openai"}}},
		{Name: "sticky", ListenHost: "127.0.0.1", Port: 20002, Mode: EntryModeSticky, Filter: Filter{RequiredServices: []string{"gemini"}}},
	} {
		if err := entry.Validate(); err != nil {
			t.Errorf("%s entry with required services rejected: %v", entry.Mode, err)
		}
	}
}

func TestFilterNormalizeRequiredServices(t *testing.T) {
	f := Filter{RequiredServices: []string{" OpenAI ", "openai", "gemini", ""}}.Normalize()
	want := []string{"gemini", "openai"}
	if !reflect.DeepEqual(f.RequiredServices, want) {
		t.Fatalf("RequiredServices = %v, want %v", f.RequiredServices, want)
	}
	if !f.ServicesBounded() {
		t.Fatal("ServicesBounded = false after normalize, want true")
	}
	if (Filter{}).ServicesBounded() {
		t.Fatal("ServicesBounded = true for an empty filter")
	}
}

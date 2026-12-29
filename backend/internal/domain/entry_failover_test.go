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
	rotate := Entry{Name: "rotate", ListenHost: "127.0.0.1", Port: 20000, Strategy: StrategyRotate}
	random := Entry{Name: "random", ListenHost: "127.0.0.1", Port: 20001, Strategy: StrategyRandom}
	leastConn := Entry{Name: "least-conn", ListenHost: "127.0.0.1", Port: 20002, Strategy: StrategyLeastConn}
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
		{name: "rotate without failover", entry: rotate},
		{name: "rotate with failover", entry: withFailover(rotate, failover)},
		{name: "random with failover", entry: withFailover(random, failover)},
		{name: "least_conn with failover", entry: withFailover(leastConn, failover)},
		{name: "random without failover", entry: random},
		{name: "system entry with failover", entry: withFailover(withSlot(rotate, SystemSlotHongKong), failover)},
		{name: "system entry without failover", entry: withSlot(rotate, SystemSlotHongKong)},
		{name: "missing strategy", entry: Entry{Name: "no-strategy", ListenHost: "127.0.0.1", Port: 20003}, wantErr: true},
		{name: "failover with bad rank", entry: withFailover(rotate, &EntryFailover{RankBy: "random"}), wantErr: true},
		{name: "failover with empty rank defaults", entry: withFailover(rotate, &EntryFailover{MinimizeReuse: true})},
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
	base := Entry{Name: "svc", ListenHost: "127.0.0.1", Port: 20000, Strategy: StrategyRotate}
	cases := []struct {
		name     string
		services []string
		wantErr  bool
	}{
		{name: "empty", services: nil},
		{name: "openai", services: []string{"openai"}},
		{name: "anthropic and gemini", services: []string{"anthropic", "gemini"}},
		{name: "grok is accepted for API symmetry", services: []string{"grok"}},
		{name: "workbuddy", services: []string{"workbuddy"}},
		{name: "workbuddy alongside openai", services: []string{"openai", "workbuddy"}},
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

	// Service filtering is reusable by every entry strategy.
	for _, entry := range []Entry{
		{Name: "random", ListenHost: "127.0.0.1", Port: 20001, Strategy: StrategyRandom, Filter: Filter{RequiredServices: []string{"openai"}}},
		{Name: "least-conn", ListenHost: "127.0.0.1", Port: 20002, Strategy: StrategyLeastConn, Filter: Filter{RequiredServices: []string{"gemini"}}},
	} {
		if err := entry.Validate(); err != nil {
			t.Errorf("%s entry with required services rejected: %v", entry.Name, err)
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

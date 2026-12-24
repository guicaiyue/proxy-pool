package domain

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestNormalizeProbeURLs(t *testing.T) {
	cases := []struct {
		name   string
		list   []string
		mirror string
		want   []string
	}{
		{
			name:   "list is authoritative",
			list:   []string{"https://a.example/204", "https://b.example/204"},
			mirror: "https://stale.example/204",
			want:   []string{"https://a.example/204", "https://b.example/204"},
		},
		{
			name:   "trims and drops blanks keeping order",
			list:   []string{" https://a.example/204 ", "", "https://b.example/204", "   "},
			mirror: "https://stale.example/204",
			want:   []string{"https://a.example/204", "https://b.example/204"},
		},
		{
			name:   "dedupes keeping first occurrence",
			list:   []string{"https://b.example/204", "https://a.example/204", "https://b.example/204"},
			mirror: "",
			want:   []string{"https://b.example/204", "https://a.example/204"},
		},
		{
			name:   "mirror expands when the list has no target",
			list:   []string{" ", ""},
			mirror: " https://custom.example/204 ",
			want:   []string{"https://custom.example/204"},
		},
		{
			name:   "empty input stays empty",
			list:   nil,
			mirror: "",
			want:   nil,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := NormalizeProbeURLs(tc.list, tc.mirror)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("NormalizeProbeURLs(%#v, %q) = %#v, want %#v", tc.list, tc.mirror, got, tc.want)
			}
		})
	}

	// The list is never truncated: rejecting too many targets is the caller's job.
	many := make([]string, 0, MaxProbeURLs+2)
	for i := 0; i < MaxProbeURLs+2; i++ {
		many = append(many, "https://hb.example/"+strings.Repeat("x", i+1))
	}
	if got := NormalizeProbeURLs(many, ""); len(got) != len(many) {
		t.Fatalf("normalized %d targets, want %d", len(got), len(many))
	}
}

func TestValidateProbeURLs(t *testing.T) {
	tooMany := make([]string, 0, MaxProbeURLs+1)
	for i := 0; i <= MaxProbeURLs; i++ {
		tooMany = append(tooMany, "https://hb.example/"+strings.Repeat("y", i+1))
	}
	cases := []struct {
		name    string
		urls    []string
		wantErr string
	}{
		{name: "valid", urls: []string{"https://a.example/204", "http://b.example/204"}},
		{name: "empty", urls: nil, wantErr: "at least 1 target"},
		{name: "too many", urls: tooMany, wantErr: "at most 8 targets"},
		{name: "bad scheme", urls: []string{"ftp://a.example/204"}, wantErr: "probe_latency_urls[0]"},
		{name: "missing host", urls: []string{"https://a.example/204", "https:///x"}, wantErr: "probe_latency_urls[1]"},
		{name: "relative", urls: []string{"/generate_204"}, wantErr: "probe_latency_urls[0]"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateProbeURLs("probe_latency_urls", tc.urls)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("ValidateProbeURLs: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("ValidateProbeURLs err = %v, want substring %q", err, tc.wantErr)
			}
			// Error messages must not echo the full target URL.
			for _, raw := range tc.urls {
				if strings.Contains(raw, "?") && strings.Contains(err.Error(), raw) {
					t.Fatalf("error echoes the full target URL: %v", err)
				}
			}
		})
	}
}

func TestSettingsValidateProbeURLGroups(t *testing.T) {
	base := DefaultSettings()
	if err := base.Validate(); err != nil {
		t.Fatalf("default settings invalid: %v", err)
	}
	if !reflect.DeepEqual(base.ProbeLatencyURLs, []string{base.ProbeLatencyURL}) ||
		!reflect.DeepEqual(base.ProbeIPURLs, []string{base.ProbeIPURL}) {
		t.Fatalf("default lists do not mirror the default single values: %+v", base)
	}

	bad := base
	bad.ProbeLatencyURLs = []string{"https://ok.example/204", "ftp://bad.example/204"}
	if err := bad.Validate(); !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "probe_latency_urls[1]") {
		t.Fatalf("invalid list err = %v", err)
	}

	bad = base
	bad.ProbeIPURLs = []string{}
	bad.ProbeIPURL = ""
	if err := bad.Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty ip group err = %v", err)
	}

	// An over-long list is rejected rather than silently truncated.
	bad = base
	for i := 0; i < MaxProbeURLs; i++ {
		bad.ProbeIPURLs = append(bad.ProbeIPURLs, "https://extra.example/"+strings.Repeat("z", i+1))
	}
	if err := bad.Validate(); !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "probe_ip_urls") {
		t.Fatalf("over-long list err = %v", err)
	}
}

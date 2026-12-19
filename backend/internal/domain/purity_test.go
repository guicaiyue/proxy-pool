package domain

import "testing"

func TestScorePurity(t *testing.T) {
	rules := DefaultPurityRules()
	cases := []struct {
		name      string
		profile   ExitProfile
		wantScore int
		wantLabel string
		factors   []string
	}{
		{
			name:      "clean residential",
			profile:   ExitProfile{ExitIP: "1.2.3.4", Country: "JP", ASN: 123, Org: "Example Telecom"},
			wantScore: 100,
			wantLabel: "clean",
			factors:   nil,
		},
		{
			name:      "hosting",
			profile:   ExitProfile{Country: "US", ASN: 1, Org: "Acme", Hosting: true},
			wantScore: 65,
			wantLabel: "moderate",
			factors:   []string{"hosting"},
		},
		{
			name:      "hosting proxy and cloud org",
			profile:   ExitProfile{Country: "US", ASN: 1, Org: "Amazon AWS", Hosting: true, Proxy: true},
			wantScore: 20,
			wantLabel: "poor",
			factors:   []string{"hosting", "proxy", "org_keyword"},
		},
		{
			name:      "missing asn and org",
			profile:   ExitProfile{Country: "JP"},
			wantScore: 90,
			wantLabel: "clean",
			factors:   []string{"missing_asn_org"},
		},
		{
			name:      "everything clamped",
			profile:   ExitProfile{Org: "Vultr", Hosting: true, Proxy: true},
			wantScore: 20,
			wantLabel: "poor",
			factors:   []string{"hosting", "proxy", "org_keyword"},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := ScorePurity(c.profile, rules)
			if p.Score != c.wantScore || p.Label != c.wantLabel {
				t.Fatalf("got %d/%s, want %d/%s (%+v)", p.Score, p.Label, c.wantScore, c.wantLabel, p.Factors)
			}
			if p.RulesVersion != rules.Version {
				t.Fatalf("rules version = %q", p.RulesVersion)
			}
			if len(p.Factors) != len(c.factors) {
				t.Fatalf("factors = %+v, want %v", p.Factors, c.factors)
			}
			for i, f := range p.Factors {
				if f.Rule != c.factors[i] || f.Delta >= 0 {
					t.Fatalf("factor %d = %+v", i, f)
				}
			}
			// Deterministic.
			if again := ScorePurity(c.profile, rules); again.Score != p.Score || len(again.Factors) != len(p.Factors) {
				t.Fatalf("not deterministic")
			}
		})
	}
}

func TestPurityCountryPenaltyAndClamp(t *testing.T) {
	rules := DefaultPurityRules()
	rules.CountryPenalties = map[string]int{"KP": 90}
	p := ScorePurity(ExitProfile{Country: "kp", ASN: 1, Org: "X"}, rules)
	if p.Score != 10 || p.Label != "poor" {
		t.Fatalf("country penalty wrong: %+v", p)
	}
	if len(p.Factors) != 1 || p.Factors[0].Rule != "country" || p.Factors[0].Delta != -90 {
		t.Fatalf("factor = %+v", p.Factors)
	}
	rules.HostingPenalty = 500
	p = ScorePurity(ExitProfile{Hosting: true, ASN: 1, Org: "X"}, rules)
	if p.Score != 0 || p.Label != "poor" {
		t.Fatalf("clamp wrong: %+v", p)
	}
}

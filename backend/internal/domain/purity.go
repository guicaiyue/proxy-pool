package domain

import "strings"

// DefaultPurityRulesVersion identifies the built-in rule set.
const DefaultPurityRulesVersion = "purity-v1"

// PurityRules is the versioned rule set used to score an exit profile.
type PurityRules struct {
	Version              string
	HostingPenalty       int
	ProxyPenalty         int
	OrgKeywordPenalty    int
	OrgKeywords          []string
	CountryPenalties     map[string]int
	MissingASNOrgPenalty int
}

// DefaultPurityRules returns the documented default rule set. Score starts at
// 100 and each matching rule subtracts its penalty; the result is clamped to
// 0..100.
func DefaultPurityRules() PurityRules {
	return PurityRules{
		Version:              DefaultPurityRulesVersion,
		HostingPenalty:       35,
		ProxyPenalty:         25,
		OrgKeywordPenalty:    20,
		MissingASNOrgPenalty: 10,
		OrgKeywords: []string{
			"cloud", "hosting", "server", "datacenter", "data center", "vps",
			"vpn", "proxy", "digitalocean", "amazon", "aws", "google cloud",
			"azure", "oracle", "linode", "vultr", "hetzner", "ovh", "leaseweb",
			"m247", "choopa", "cloudflare",
		},
		CountryPenalties: map[string]int{},
	}
}

// PurityLabel maps a purity score to its stable label.
func PurityLabel(score int) string {
	switch {
	case score >= 80:
		return "clean"
	case score >= 60:
		return "moderate"
	case score >= 40:
		return "suspicious"
	default:
		return "poor"
	}
}

// ScorePurity evaluates an exit profile against the given rules. The factors
// are deterministic and ordered: hosting, proxy, org_keyword, country,
// missing_asn_org.
func ScorePurity(p ExitProfile, rules PurityRules) Purity {
	if rules.Version == "" {
		rules.Version = DefaultPurityRulesVersion
	}
	score := 100
	factors := make([]PurityFactor, 0, 5)
	add := func(rule, label string, delta int, detail string) {
		if delta <= 0 {
			return
		}
		score -= delta
		factors = append(factors, PurityFactor{
			Rule:   rule,
			Label:  label,
			Delta:  -delta,
			Detail: detail,
		})
	}
	if p.Hosting {
		add("hosting", "hosting", rules.HostingPenalty, p.Org)
	}
	if p.Proxy {
		add("proxy", "proxy", rules.ProxyPenalty, p.Org)
	}
	org := strings.ToLower(strings.TrimSpace(p.Org))
	if org != "" && rules.OrgKeywordPenalty > 0 {
		for _, kw := range rules.OrgKeywords {
			k := strings.ToLower(strings.TrimSpace(kw))
			if k == "" {
				continue
			}
			if strings.Contains(org, k) {
				add("org_keyword", "org_keyword", rules.OrgKeywordPenalty, kw)
				break
			}
		}
	}
	if p.Country != "" && len(rules.CountryPenalties) > 0 {
		if pen := rules.CountryPenalties[strings.ToUpper(strings.TrimSpace(p.Country))]; pen > 0 {
			add("country", "country", pen, strings.ToUpper(strings.TrimSpace(p.Country)))
		}
	}
	if p.ASN == 0 && org == "" {
		add("missing_asn_org", "missing_asn_org", rules.MissingASNOrgPenalty, "")
	}
	if score < 0 {
		score = 0
	}
	if score > 100 {
		score = 100
	}
	return Purity{
		Score:        score,
		Label:        PurityLabel(score),
		Factors:      factors,
		RulesVersion: rules.Version,
	}
}

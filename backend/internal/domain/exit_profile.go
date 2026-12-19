package domain

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// ParseExitProfile maps common IP/geo JSON responses (ipify, ipinfo.io,
// ip-api.com, ipapi.co, ipwho.is, ipapi.is) into ExitProfile. Unknown
// fields are ignored; the shape is detected per field alias.
func ParseExitProfile(data []byte) (ExitProfile, error) {
	var root map[string]any
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.UseNumber()
	if err := dec.Decode(&root); err != nil {
		return ExitProfile{}, fmt.Errorf("probe: decode profile: %w", err)
	}
	if root == nil {
		return ExitProfile{}, errors.New("probe: profile is not a JSON object")
	}
	var p ExitProfile
	p.ExitIP = firstStringField(root, "ip", "query", "ip_addr")
	if p.ExitIP == "" {
		if origin := firstStringField(root, "origin"); origin != "" {
			p.ExitIP = strings.TrimSpace(strings.Split(origin, ",")[0])
		}
	}
	country := firstStringField(root, "country_code", "countryCode", "country")
	if len(country) > 2 {
		// Some providers return a country name; keep only alpha-2 codes.
		country = ""
	}
	p.Country = strings.ToUpper(strings.TrimSpace(country))
	p.City = firstStringField(root, "city")

	connection := mapField(root, "connection")
	security := mapField(root, "security")
	privacy := mapField(root, "privacy")
	company := mapField(root, "company")
	asnMap := mapField(root, "asn")
	location := mapField(root, "location")
	if p.City == "" {
		p.City = firstStringField(location, "city")
	}

	org := firstStringField(root, "org", "organization", "isp")
	if org == "" {
		org = firstStringField(connection, "org", "isp", "organization")
	}
	if org == "" {
		org = firstStringField(asnMap, "org", "name")
	}
	if org == "" {
		org = firstStringField(company, "name")
	}
	asnText := firstStringField(root, "asn", "as")
	if asnText == "" {
		asnText = firstStringField(connection, "asn")
	}
	asn, asnOrg := ParseASN(asnText)
	if asn == 0 {
		if n := firstIntField(root, "asn"); n > 0 {
			asn = n
		} else if n := firstIntField(asnMap, "asn"); n > 0 {
			asn = n
		} else if n := firstIntField(connection, "asn"); n > 0 {
			asn = n
		}
	}
	if asn == 0 && org != "" {
		// Some providers (ipinfo) put "AS<number> <org>" in the org field.
		if n, rest := ParseASN(org); n > 0 {
			asn = n
			if rest != "" {
				org = rest
			}
		}
	}
	p.ASN = asn
	if org == "" {
		org = asnOrg
	}
	p.Org = strings.TrimSpace(org)

	// Coordinates: top-level lat/lon (ip-api, ipwho), ipinfo's "lat,lon" loc
	// string, or ipapi.is location.{latitude,longitude}.
	p.Latitude = firstFloatField(root, "lat", "latitude")
	p.Longitude = firstFloatField(root, "lon", "lng", "longitude")
	if p.Latitude == nil || p.Longitude == nil {
		if loc := firstStringField(root, "loc"); loc != "" {
			if lat, lon, ok := parseLocString(loc); ok {
				if p.Latitude == nil {
					p.Latitude = &lat
				}
				if p.Longitude == nil {
					p.Longitude = &lon
				}
			}
		}
	}
	if p.Latitude == nil {
		p.Latitude = firstFloatField(location, "latitude", "lat")
	}
	if p.Longitude == nil {
		p.Longitude = firstFloatField(location, "longitude", "lng", "lon")
	}

	// Network flags. Providers differ in what they report; remember whether
	// flags were present at all so "all false" (ip-api) can be called
	// residential while a missing classification (ipwho) stays unknown.
	hostingFlag := firstBoolField(root, "hosting") ||
		firstBoolField(security, "hosting") ||
		firstBoolField(privacy, "hosting")
	isDatacenter := firstBoolField(root, "is_datacenter")
	hasHostingFlag := fieldPresent(root, "hosting", "is_datacenter") ||
		fieldPresent(security, "hosting") || fieldPresent(privacy, "hosting")
	proxy := firstBoolField(root, "proxy") || firstBoolField(security, "proxy") || firstBoolField(privacy, "proxy")
	vpn := firstBoolField(root, "vpn") || firstBoolField(security, "vpn") || firstBoolField(privacy, "vpn")
	tor := firstBoolField(root, "tor") || firstBoolField(root, "is_tor") || firstBoolField(security, "tor")
	isProxy := firstBoolField(root, "is_proxy") || firstBoolField(root, "is_vpn")
	hasProxyFlag := fieldPresent(root, "proxy", "vpn", "is_proxy", "is_vpn", "is_tor") ||
		fieldPresent(security, "proxy") || fieldPresent(privacy, "proxy")
	mobile := firstBoolField(root, "mobile") || firstBoolField(root, "is_mobile")
	hasMobileFlag := fieldPresent(root, "mobile", "is_mobile")
	hasFlags := hasHostingFlag || hasProxyFlag || hasMobileFlag

	p.Hosting = hostingFlag || isDatacenter
	p.Proxy = proxy || vpn || tor || isProxy
	p.Mobile = mobile
	switch {
	case p.Hosting:
		p.NetworkType = NetworkTypeDatacenter
	case p.Proxy:
		p.NetworkType = NetworkTypeProxy
	case p.Mobile:
		p.NetworkType = NetworkTypeMobile
	case hasFlags:
		p.NetworkType = NetworkTypeResidential
	case orgLooksLikeDatacenter(p.Org):
		p.NetworkType = NetworkTypeDatacenter
	default:
		p.NetworkType = NetworkTypeUnknown
	}
	p.GeoSource = detectGeoSource(root, asnMap)
	return p, nil
}

func firstFloatField(m map[string]any, keys ...string) *float64 {
	if m == nil {
		return nil
	}
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		var f float64
		switch x := v.(type) {
		case json.Number:
			n, err := x.Float64()
			if err != nil {
				continue
			}
			f = n
		case float64:
			f = x
		case int:
			f = float64(x)
		case string:
			n, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
			if err != nil {
				continue
			}
			f = n
		default:
			continue
		}
		return &f
	}
	return nil
}

func parseLocString(s string) (float64, float64, bool) {
	parts := strings.Split(strings.TrimSpace(s), ",")
	if len(parts) != 2 {
		return 0, 0, false
	}
	lat, err1 := strconv.ParseFloat(strings.TrimSpace(parts[0]), 64)
	lon, err2 := strconv.ParseFloat(strings.TrimSpace(parts[1]), 64)
	if err1 != nil || err2 != nil || lat < -90 || lat > 90 || lon < -180 || lon > 180 {
		return 0, 0, false
	}
	return lat, lon, true
}

// fieldPresent reports whether any of keys exists with a non-nil value,
// regardless of whether the boolean itself is true or false.
func fieldPresent(m map[string]any, keys ...string) bool {
	if m == nil {
		return false
	}
	for _, k := range keys {
		if v, ok := m[k]; ok && v != nil {
			return true
		}
	}
	return false
}

func orgLooksLikeDatacenter(org string) bool {
	lower := strings.ToLower(strings.TrimSpace(org))
	if lower == "" {
		return false
	}
	for _, kw := range DefaultPurityRules().OrgKeywords {
		if kw != "" && strings.Contains(lower, strings.ToLower(kw)) {
			return true
		}
	}
	return false
}

func detectGeoSource(root map[string]any, asnMap map[string]any) string {
	if _, ok := root["is_datacenter"]; ok || asnMap != nil {
		return "ipapi.is"
	}
	if _, ok := root["connection"]; ok {
		return "ipwho"
	}
	if _, ok := root["privacy"]; ok {
		return "ipinfo"
	}
	if _, ok := root["loc"]; ok {
		return "ipinfo"
	}
	if _, ok := root["countryCode"]; ok {
		return "ip-api"
	}
	if _, ok := root["country_code"]; ok {
		if _, ok := root["latitude"]; ok {
			return "ipapi.co"
		}
		return "ipapi.co"
	}
	return ""
}

func mapField(m map[string]any, key string) map[string]any {
	if m == nil {
		return nil
	}
	if sub, ok := m[key].(map[string]any); ok {
		return sub
	}
	return nil
}

func firstStringField(m map[string]any, keys ...string) string {
	if m == nil {
		return ""
	}
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch x := v.(type) {
		case string:
			if strings.TrimSpace(x) != "" {
				return x
			}
		case json.Number:
			return x.String()
		case float64:
			return strconv.FormatInt(int64(x), 10)
		}
	}
	return ""
}

func firstIntField(m map[string]any, keys ...string) int {
	if m == nil {
		return 0
	}
	for _, k := range keys {
		if v, ok := m[k]; ok {
			if n := anyToInt(v); n > 0 {
				return n
			}
		}
	}
	return 0
}

func anyToInt(v any) int {
	switch x := v.(type) {
	case json.Number:
		if n, err := x.Int64(); err == nil {
			return int(n)
		}
		if f, err := x.Float64(); err == nil {
			return int(f)
		}
	case float64:
		return int(x)
	case int:
		return x
	case string:
		if n, err := strconv.Atoi(strings.TrimSpace(x)); err == nil {
			return n
		}
	}
	return 0
}

func firstBoolField(m map[string]any, keys ...string) bool {
	if m == nil {
		return false
	}
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch x := v.(type) {
		case bool:
			if x {
				return true
			}
		case string:
			if x == "true" || x == "1" {
				return true
			}
		case json.Number:
			if n, err := x.Int64(); err == nil && n != 0 {
				return true
			}
		}
	}
	return false
}

// parseASN parses strings such as "AS13335 Cloudflare, Inc." or "13335" into
// an ASN number and the trailing organization text.
func ParseASN(s string) (int, string) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, ""
	}
	rest := s
	if strings.HasPrefix(strings.ToUpper(rest), "AS") {
		rest = rest[2:]
	}
	rest = strings.TrimLeft(rest, " ")
	i := 0
	for i < len(rest) && rest[i] >= '0' && rest[i] <= '9' {
		i++
	}
	if i == 0 {
		return 0, ""
	}
	n, err := strconv.Atoi(rest[:i])
	if err != nil {
		return 0, ""
	}
	org := strings.TrimSpace(rest[i:])
	return n, org
}

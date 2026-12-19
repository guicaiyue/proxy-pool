package domain

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
)

// NodeKey is the stable identity of a node configuration. It is derived only
// from the normalized configuration plus a credential tag; display name, tag
// order and source order never participate.
type NodeKey string

const (
	NodeKeyPrefix  = "nk_"
	NodeKeyVersion = "nk1"
)

// Transport is the normalized transport section of a node.
type Transport struct {
	Type        string `json:"type"`
	Path        string `json:"path"`
	Host        string `json:"host"`
	ServiceName string `json:"service_name"`
}

// Normalize returns a canonical copy of the transport.
func (t Transport) Normalize() Transport {
	return Transport{
		Type:        strings.ToLower(strings.TrimSpace(t.Type)),
		Path:        strings.TrimSpace(t.Path),
		Host:        strings.ToLower(strings.TrimSpace(t.Host)),
		ServiceName: strings.TrimSpace(t.ServiceName),
	}
}

// Security is the normalized TLS section of a node.
type Security struct {
	Type string `json:"type"`
	SNI  string `json:"sni"`
}

// Normalize returns a canonical copy of the security section.
func (s Security) Normalize() Security {
	t := strings.ToLower(strings.TrimSpace(s.Type))
	if t == "" {
		t = "none"
	}
	return Security{
		Type: t,
		SNI:  strings.ToLower(strings.TrimSpace(s.SNI)),
	}
}

// NodeSpec carries the inputs used to derive a NodeKey.
type NodeSpec struct {
	Protocol  string
	Server    string
	Port      int
	Network   string
	TLS       bool
	SNI       string
	Transport Transport
	// Secrets is the canonical secret material (see CanonicalSecrets). It is
	// only hashed into credTag and never persisted or logged.
	Secrets string
}

// CanonicalSecrets builds a deterministic representation of credential
// key/value pairs so that key order and empty values never change the tag.
func CanonicalSecrets(kv map[string]string) string {
	if len(kv) == 0 {
		return ""
	}
	keys := make([]string, 0, len(kv))
	for k, v := range kv {
		if v == "" {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k)
		b.WriteByte(0)
		b.WriteString(kv[k])
		b.WriteByte(0)
	}
	return b.String()
}

// CredTag is the truncated HMAC of the canonical secret material. It lets
// node_key distinguish different credentials without exposing them.
func CredTag(pepper []byte, canonicalSecrets string) string {
	mac := hmac.New(sha256.New, pepper)
	mac.Write([]byte(canonicalSecrets))
	return hex.EncodeToString(mac.Sum(nil)[:8])
}

type nodeKeyTLS struct {
	Enabled bool   `json:"enabled"`
	SNI     string `json:"sni"`
}

type nodeKeyDoc struct {
	V         string     `json:"v"`
	Type      string     `json:"type"`
	Server    string     `json:"server"`
	Port      int        `json:"port"`
	Network   string     `json:"network"`
	TLS       nodeKeyTLS `json:"tls"`
	Transport Transport  `json:"transport"`
	CredTag   string     `json:"credTag"`
}

// ComputeNodeKey derives the stable node identity.
func ComputeNodeKey(spec NodeSpec, pepper []byte) NodeKey {
	doc := nodeKeyDoc{
		V:         NodeKeyVersion,
		Type:      strings.ToLower(strings.TrimSpace(spec.Protocol)),
		Server:    strings.ToLower(strings.TrimSpace(spec.Server)),
		Port:      spec.Port,
		Network:   strings.ToLower(strings.TrimSpace(spec.Network)),
		TLS:       nodeKeyTLS{Enabled: spec.TLS, SNI: strings.ToLower(strings.TrimSpace(spec.SNI))},
		Transport: spec.Transport.Normalize(),
		CredTag:   CredTag(pepper, spec.Secrets),
	}
	raw, err := marshalNoHTML(doc)
	if err != nil {
		// All fields are primitives; encoding cannot fail.
		panic(fmt.Sprintf("domain: node key marshal: %v", err))
	}
	sum := sha256.Sum256(raw)
	return NodeKey(NodeKeyPrefix + hex.EncodeToString(sum[:16]))
}

// SourceRef records whether a source currently provides a node.
type SourceRef struct {
	SourceID int64 `json:"source_id"`
	Present  bool  `json:"present"`
}

// NodeBase is the catalog view of a node (no health, no exit profile).
type NodeBase struct {
	Key           NodeKey     `json:"key"`
	Name          string      `json:"name"`
	Protocol      string      `json:"protocol"`
	Server        string      `json:"server"`
	Port          int         `json:"port"`
	Transport     Transport   `json:"transport"`
	Security      Security    `json:"security"`
	Sources       []SourceRef `json:"sources"`
	Country       string      `json:"country"`
	CountrySource string      `json:"country_source"`
	Disabled      bool        `json:"disabled"`
	Tags          []string    `json:"tags"`
	Note          string      `json:"note"`
	// DNSServers is the node-level DNS override for resolving the node's
	// server domain. Empty means inherit from source/global settings.
	DNSServers  []string  `json:"dns_servers"`
	FirstSeenAt time.Time `json:"first_seen_at"`
	LastSeenAt  time.Time `json:"last_seen_at"`
	Revision    string    `json:"revision"`
}

// Node is the catalog entry plus current health and exit profile.
type Node struct {
	NodeBase
	Health  Health       `json:"health"`
	Profile *NodeProfile `json:"profile"`
	// Quality/tier display fields are read-only views filled by the catalog
	// from node_quality_state and never persisted on the node row.
	QualityTier      *NodeTier  `json:"quality_tier,omitempty"`
	QualityScore     *float64   `json:"quality_score,omitempty"`
	QualityReason    string     `json:"quality_reason,omitempty"`
	QualityUpdatedAt *time.Time `json:"quality_updated_at,omitempty"`
	NextProbeAt      *time.Time `json:"next_probe_at,omitempty"`
}

// Purity is the exit purity assessment for a node.
type Purity struct {
	Score        int            `json:"score"`
	Label        string         `json:"label"`
	Factors      []PurityFactor `json:"factors"`
	RulesVersion string         `json:"rules_version"`
}

// PurityFactor explains one rule's contribution to the purity score.
type PurityFactor struct {
	Rule   string `json:"rule"`
	Label  string `json:"label"`
	Delta  int    `json:"delta"`
	Detail string `json:"detail,omitempty"`
}

// NodeProfile is the exit profile of a node.
type NodeProfile struct {
	ExitIP      string    `json:"exit_ip"`
	Country     string    `json:"country"`
	City        string    `json:"city"`
	ASN         int       `json:"asn"`
	Org         string    `json:"org"`
	Latitude    *float64  `json:"latitude,omitempty"`
	Longitude   *float64  `json:"longitude,omitempty"`
	NetworkType string    `json:"network_type,omitempty"`
	GeoSource   string    `json:"geo_source,omitempty"`
	Hosting     bool      `json:"hosting,omitempty"`
	Proxy       bool      `json:"proxy,omitempty"`
	Purity      Purity    `json:"purity"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// Network type classification values.
const (
	NetworkTypeResidential = "residential"
	NetworkTypeDatacenter  = "datacenter"
	NetworkTypeMobile      = "mobile"
	NetworkTypeProxy       = "proxy"
	NetworkTypeUnknown     = "unknown"
)

// ValidNetworkType reports whether s is a known network type.
func ValidNetworkType(s string) bool {
	switch s {
	case NetworkTypeResidential, NetworkTypeDatacenter, NetworkTypeMobile, NetworkTypeProxy, NetworkTypeUnknown:
		return true
	}
	return false
}

// ExitProfile is the raw exit data returned by the probe before scoring.
type ExitProfile struct {
	ExitIP      string
	Country     string
	City        string
	ASN         int
	Org         string
	Hosting     bool
	Proxy       bool
	Mobile      bool
	Latitude    *float64
	Longitude   *float64
	NetworkType string
	GeoSource   string
}

// NodeRef is the minimal node description used in source diffs.
type NodeRef struct {
	Key      NodeKey
	Name     string
	Protocol string
	Server   string
	Port     int
}

// NodeChange describes a node whose non-identity fields changed.
type NodeChange struct {
	Before NodeRef
	After  NodeRef
}

// NodeDiff is the result of comparing two node sets.
type NodeDiff struct {
	Added     []NodeRef
	Removed   []NodeRef
	Changed   []NodeChange
	Unchanged []NodeRef
}

// DiffNodes compares previous and next node sets. All slices are sorted by
// node_key for stable API output.
func DiffNodes(prev, next []NodeRef) NodeDiff {
	p := make(map[NodeKey]NodeRef, len(prev))
	for _, n := range prev {
		p[n.Key] = n
	}
	nx := make(map[NodeKey]NodeRef, len(next))
	for _, n := range next {
		nx[n.Key] = n
	}
	var d NodeDiff
	for k, a := range p {
		b, ok := nx[k]
		if !ok {
			d.Removed = append(d.Removed, a)
			continue
		}
		if a != b {
			d.Changed = append(d.Changed, NodeChange{Before: a, After: b})
		} else {
			d.Unchanged = append(d.Unchanged, a)
		}
	}
	for k, b := range nx {
		if _, ok := p[k]; !ok {
			d.Added = append(d.Added, b)
		}
	}
	sortRefs := func(s []NodeRef) {
		sort.Slice(s, func(i, j int) bool { return s[i].Key < s[j].Key })
	}
	sortRefs(d.Added)
	sortRefs(d.Removed)
	sortRefs(d.Unchanged)
	sort.Slice(d.Changed, func(i, j int) bool { return d.Changed[i].After.Key < d.Changed[j].After.Key })
	return d
}

// marshalNoHTML encodes v without HTML escaping and without a trailing newline.
func marshalNoHTML(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

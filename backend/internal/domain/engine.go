package domain

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
)

// OutboundSpec is one engine outbound in canonical, serializable form.
type OutboundSpec struct {
	Tag        string         `json:"tag"`
	Type       string         `json:"type"`
	Server     string         `json:"server,omitempty"`
	ServerPort uint16         `json:"server_port,omitempty"`
	Detour     string         `json:"detour,omitempty"`
	Options    map[string]any `json:"options,omitempty"`
}

// EngineSpec is the desired engine generation: the set of enabled node
// outbounds plus the outbounds of referenced chains.
type EngineSpec struct {
	BuilderVersion string         `json:"builder"`
	SingBoxVersion string         `json:"sing_box"`
	DNS            EngineDNS      `json:"dns"`
	Outbounds      []OutboundSpec `json:"outbounds"`
	// CandidatePaths maps an outbound tag to the path identity that was built
	// at that tag: the candidate PathKey for auto/node-chain candidates
	// (ac:<chain>:<slot>:<hop> tags), and a hop-sequence identity for fixed
	// chain hops (c:<chain>:<hop> tags). Slots can be reused for a different
	// path while a rebuild is still pending, so runtime routing, reachability,
	// candidate probing and the node-access view verify that the active
	// generation's tag still carries the expected path before using it.
	// It is part of the engine hash: the same outbound set with different path
	// identities is a different generation.
	CandidatePaths map[string]string `json:"candidate_paths,omitempty"`
}

// FixedChainPathIdentity returns the stable identity of one fixed chain's hop
// sequence, stored in EngineSpec.CandidatePaths for its c:<chain>:<hop> tags.
func FixedChainPathIdentity(chainID int64, hops []NodeKey) string {
	var b strings.Builder
	b.WriteString("fixed:")
	b.WriteString(strconv.FormatInt(chainID, 10))
	for _, h := range hops {
		b.WriteByte('>')
		b.WriteString(string(h))
	}
	return b.String()
}

// CanonicalizeEngineSpec returns a normalized copy: outbounds sorted by tag,
// duplicate or empty tags rejected, and options maps emptied to nil so nil and
// empty maps hash identically.
func CanonicalizeEngineSpec(spec EngineSpec) (EngineSpec, error) {
	out := spec
	out.BuilderVersion = strings.TrimSpace(out.BuilderVersion)
	out.SingBoxVersion = strings.TrimSpace(out.SingBoxVersion)
	// DNS servers are sorted by tag and deduplicated so order never changes
	// the engine hash; duplicate tags with different definitions are rejected.
	servers := make([]DNSServerSpec, len(spec.DNS.Servers))
	copy(servers, spec.DNS.Servers)
	sort.Slice(servers, func(i, j int) bool { return servers[i].Tag < servers[j].Tag })
	deduped := make([]DNSServerSpec, 0, len(servers))
	for i, srv := range servers {
		if srv.Tag == "" {
			return EngineSpec{}, fmt.Errorf("%w: engine dns server tag is empty", ErrInvalid)
		}
		if i > 0 && servers[i-1].Tag == srv.Tag {
			if servers[i-1] != srv {
				return EngineSpec{}, fmt.Errorf("%w: duplicate engine dns server tag %q", ErrInvalid, srv.Tag)
			}
			continue
		}
		deduped = append(deduped, srv)
	}
	out.DNS.Servers = deduped
	if out.DNS.Strategy == "" {
		out.DNS.Strategy = DefaultDNSStrategy
	}
	if out.DNS.TimeoutMS <= 0 {
		out.DNS.TimeoutMS = DefaultDNSTimeoutMS
	}
	out.Outbounds = make([]OutboundSpec, len(spec.Outbounds))
	copy(out.Outbounds, spec.Outbounds)
	if out.Outbounds == nil {
		out.Outbounds = []OutboundSpec{}
	}
	seen := make(map[string]struct{}, len(out.Outbounds))
	for i := range out.Outbounds {
		tag := strings.TrimSpace(out.Outbounds[i].Tag)
		if tag == "" {
			return EngineSpec{}, fmt.Errorf("%w: engine outbound tag is empty", ErrInvalid)
		}
		out.Outbounds[i].Tag = tag
		if _, dup := seen[tag]; dup {
			return EngineSpec{}, fmt.Errorf("%w: duplicate engine outbound tag %q", ErrInvalid, tag)
		}
		seen[tag] = struct{}{}
		if out.Outbounds[i].Type == "" {
			return EngineSpec{}, fmt.Errorf("%w: engine outbound %q has no type", ErrInvalid, tag)
		}
		if len(out.Outbounds[i].Options) == 0 {
			out.Outbounds[i].Options = nil
		}
	}
	sort.Slice(out.Outbounds, func(i, j int) bool { return out.Outbounds[i].Tag < out.Outbounds[j].Tag })
	if len(spec.CandidatePaths) > 0 {
		out.CandidatePaths = make(map[string]string, len(spec.CandidatePaths))
		for tag, pathKey := range spec.CandidatePaths {
			out.CandidatePaths[tag] = pathKey
		}
	} else {
		out.CandidatePaths = nil
	}
	return out, nil
}

type engineHashDoc struct {
	V              int               `json:"v"`
	Builder        string            `json:"builder"`
	SingBox        string            `json:"sing_box"`
	DNS            EngineDNS         `json:"dns"`
	Outbounds      []OutboundSpec    `json:"outbounds"`
	CandidatePaths map[string]string `json:"candidate_paths,omitempty"`
}

// EngineHash returns the canonical hash of an engine spec. It includes the
// builder and sing-box versions, is independent of outbound order and of map
// key order inside options, and changes whenever any outbound changes.
func EngineHash(spec EngineSpec) (string, error) {
	c, err := CanonicalizeEngineSpec(spec)
	if err != nil {
		return "", err
	}
	doc := engineHashDoc{
		V:              1,
		Builder:        c.BuilderVersion,
		SingBox:        c.SingBoxVersion,
		DNS:            c.DNS,
		Outbounds:      c.Outbounds,
		CandidatePaths: c.CandidatePaths,
	}
	raw, err := CanonicalJSON(doc)
	if err != nil {
		return "", fmt.Errorf("%w: canonicalize engine spec: %v", ErrInvalid, err)
	}
	h := sha256.New()
	h.Write([]byte("engine-hash:v1\n"))
	h.Write(raw)
	return hex.EncodeToString(h.Sum(nil)), nil
}

// DomainResolverOptions returns the outbound "domain_resolver" option object
// for the given DNS server tag using the engine DNS strategy, timeout and
// cache policy.
func (d EngineDNS) DomainResolverOptions(serverTag string) map[string]any {
	if serverTag == "" {
		serverTag = LocalDNSTag
	}
	strategy := d.Strategy
	if strategy == "" {
		strategy = DefaultDNSStrategy
	}
	timeout := d.TimeoutMS
	if timeout <= 0 {
		timeout = DefaultDNSTimeoutMS
	}
	return map[string]any{
		"server":        serverTag,
		"strategy":      strategy,
		"timeout":       strconv.Itoa(timeout) + "ms",
		"disable_cache": d.DisableCache,
	}
}

// CanonicalJSON encodes any JSON-compatible value deterministically: object
// keys sorted, no insignificant whitespace, no HTML escaping and numbers
// normalized (1 and 1.0 encode identically).
func CanonicalJSON(v any) ([]byte, error) {
	raw, err := marshalNoHTML(v)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var x any
	if err := dec.Decode(&x); err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	if err := writeCanonicalValue(&buf, x); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func writeCanonicalValue(buf *bytes.Buffer, v any) error {
	switch x := v.(type) {
	case nil:
		buf.WriteString("null")
	case bool:
		if x {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
	case string:
		s, err := encodeJSONString(x)
		if err != nil {
			return err
		}
		buf.WriteString(s)
	case json.Number:
		buf.WriteString(canonicalNumber(x))
	case float64:
		buf.WriteString(canonicalFloat(x))
	case int:
		buf.WriteString(strconv.Itoa(x))
	case int64:
		buf.WriteString(strconv.FormatInt(x, 10))
	case []any:
		buf.WriteByte('[')
		for i, item := range x {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := writeCanonicalValue(buf, item); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		buf.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				buf.WriteByte(',')
			}
			ks, err := encodeJSONString(k)
			if err != nil {
				return err
			}
			buf.WriteString(ks)
			buf.WriteByte(':')
			if err := writeCanonicalValue(buf, x[k]); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
	default:
		return fmt.Errorf("unsupported canonical JSON type %T", v)
	}
	return nil
}

func encodeJSONString(s string) (string, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(s); err != nil {
		return "", err
	}
	return strings.TrimSuffix(buf.String(), "\n"), nil
}

func canonicalNumber(n json.Number) string {
	s := n.String()
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		return strconv.FormatInt(i, 10)
	}
	if u, err := strconv.ParseUint(s, 10, 64); err == nil {
		return strconv.FormatUint(u, 10)
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return s
	}
	return canonicalFloat(f)
}

func canonicalFloat(f float64) string {
	if f == 0 {
		return "0"
	}
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return "null"
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

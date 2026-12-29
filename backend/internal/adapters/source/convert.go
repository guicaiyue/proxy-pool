package source

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
	"github.com/xmdhs/clash2singbox/convert"
	"github.com/xmdhs/clash2singbox/model"
	"github.com/xmdhs/clash2singbox/model/clash"
	"github.com/xmdhs/clash2singbox/model/singbox"
	"go.yaml.in/yaml/v3"
)

// Conversion errors.
var (
	ErrUnsupportedFormat = errors.New("source: unsupported payload format")
	ErrInvalidPayload    = errors.New("source: invalid payload")
	ErrEmpty             = errors.New("source: conversion produced no usable nodes")
)

// Converter implements app.Converter using github.com/xmdhs/clash2singbox.
// Supported inputs:
//   - Clash YAML containing `proxies` (and optionally `proxy-groups` of type
//     relay): each proxy is converted individually so one bad proxy lands in
//     Skipped instead of failing the whole source.
//   - Share-link lists (one link per line), optionally base64-encoded as a
//     whole body. Links are parsed with convert.ParseURL.
//
// Only outbounds derived from proxies/relay groups are kept. Groups of other
// types, rules, providers, dns, endpoints and other config sections are
// discarded. WireGuard endpoints and proxies that depend on an internal
// helper outbound (e.g. shadow-tls) are reported in Skipped.
type Converter struct {
	// Version selects the sing-box output generation; zero means SINGLATEST.
	Version model.SingBoxVer
}

var _ app.Converter = (*Converter)(nil)

// Convert converts a fetched payload into normalized node records.
func (c *Converter) Convert(ctx context.Context, req app.ConvertRequest) (app.ConvertResult, error) {
	if err := ctx.Err(); err != nil {
		return app.ConvertResult{}, err
	}
	raw := bytes.TrimPrefix(req.Payload, []byte{0xEF, 0xBB, 0xBF})
	// Trim only outer newlines, not leading spaces: an indented YAML list's
	// first line ("    - name: ...") must keep its column so its keys stay
	// aligned with continuation lines.
	raw = bytes.Trim(raw, "\r\n")
	if len(bytes.TrimSpace(raw)) == 0 {
		return app.ConvertResult{}, fmt.Errorf("%w: empty payload", ErrUnsupportedFormat)
	}
	var ver model.SingBoxVer = model.SINGLATEST
	if c != nil && c.Version != 0 {
		ver = c.Version
	}
	res, err := convertPayload(raw, req.Pepper, ver)
	if err != nil {
		return res, err
	}
	if len(res.Nodes) == 0 {
		return res, fmt.Errorf("%w: %d entries skipped", ErrEmpty, len(res.Skipped))
	}
	return res, nil
}

type collector struct {
	nodes   []domain.NodeRecord
	skipped []domain.SkippedNode
	seen    map[domain.NodeKey]bool
	pepper  []byte
}

func newCollector(pepper []byte) *collector {
	return &collector{
		nodes:   []domain.NodeRecord{},
		skipped: []domain.SkippedNode{},
		seen:    map[domain.NodeKey]bool{},
		pepper:  pepper,
	}
}

func (c *collector) result() app.ConvertResult {
	return app.ConvertResult{Nodes: c.nodes, Skipped: c.skipped}
}

func (c *collector) skip(index int, name, reason string) {
	c.skipped = append(c.skipped, domain.SkippedNode{Index: index, Name: name, Reason: truncate(reason, 200)})
}

// add converts one singbox outbound into a NodeRecord, normalizing the config
// (tag removed, key order stable, numbers preserved) and deduplicating by
// node_key.
func (c *collector) add(out singbox.SingBoxOut, index int, fallbackName string, stripDetour bool) {
	if out.Ignored {
		return
	}
	name := strings.TrimSpace(out.Tag)
	if name == "" {
		name = fallbackName
	}
	raw, err := marshalNoHTML(out)
	if err != nil {
		c.skip(index, name, "encode outbound: "+err.Error())
		return
	}
	var m map[string]any
	if err := decodeUseNumber(raw, &m); err != nil {
		c.skip(index, name, "decode outbound: "+err.Error())
		return
	}
	delete(m, "tag")
	if stripDetour {
		delete(m, "detour")
	}
	rec, err := recordFromConfig(m, name, c.pepper)
	if err != nil {
		c.skip(index, name, err.Error())
		return
	}
	if c.seen[rec.Key] {
		c.skip(index, name, "duplicate_node_key")
		return
	}
	c.seen[rec.Key] = true
	c.nodes = append(c.nodes, rec)
}

func convertPayload(raw []byte, pepper []byte, ver model.SingBoxVer) (app.ConvertResult, error) {
	if isClashYAML(raw) {
		return convertClash(raw, pepper, ver)
	}
	if wrapped, ok := wrapBareProxyYAML(raw); ok {
		return convertClash(wrapped, pepper, ver)
	}
	clean := stripSpace(string(raw))
	if dec, ok := decodeBase64Any(clean); ok {
		dec = bytes.TrimSpace(dec)
		if isClashYAML(dec) {
			return convertClash(dec, pepper, ver)
		}
		if looksLikeLinks(dec) {
			return convertLinks(dec, pepper, ver)
		}
	}
	if looksLikeLinks(raw) {
		return convertLinks(raw, pepper, ver)
	}
	return app.ConvertResult{Nodes: []domain.NodeRecord{}, Skipped: []domain.SkippedNode{}},
		fmt.Errorf("%w: payload is neither Clash YAML with proxies nor share links", ErrUnsupportedFormat)
}

// wrapBareProxyYAML accepts YAML pasted without a top-level `proxies:` key:
// either a sequence of proxy mappings (`- name: ... type: ...`) or a single
// proxy mapping (`name: ... type: ... server: ...`). It rewrites them into a
// standard Clash `proxies:` document so manual sources can paste a proxy block
// straight out of a mihomo/clash config.
func wrapBareProxyYAML(data []byte) ([]byte, bool) {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil || len(doc.Content) == 0 {
		return nil, false
	}
	root := doc.Content[0]
	switch root.Kind {
	case yaml.SequenceNode:
		if len(root.Content) == 0 || !looksLikeProxyMapping(root.Content[0]) {
			return nil, false
		}
		wrapped, err := yaml.Marshal(map[string]any{"proxies": root})
		return wrapped, err == nil
	case yaml.MappingNode:
		if !looksLikeProxyMapping(root) {
			return nil, false
		}
		seq := &yaml.Node{Kind: yaml.SequenceNode, Content: []*yaml.Node{root}}
		wrapped, err := yaml.Marshal(map[string]any{"proxies": seq})
		return wrapped, err == nil
	}
	return nil, false
}

func looksLikeProxyMapping(node *yaml.Node) bool {
	if node == nil || node.Kind != yaml.MappingNode {
		return false
	}
	hasType, hasServer := false, false
	for i := 0; i+1 < len(node.Content); i += 2 {
		k := node.Content[i]
		if k.Kind != yaml.ScalarNode {
			continue
		}
		switch k.Value {
		case "type":
			hasType = true
		case "server":
			hasServer = true
		}
	}
	return hasType && hasServer
}

func isClashYAML(data []byte) bool {
	var root yaml.Node
	if err := yaml.Unmarshal(data, &root); err != nil {
		return false
	}
	if len(root.Content) == 0 {
		return false
	}
	doc := root.Content[0]
	if doc.Kind != yaml.MappingNode {
		return false
	}
	for i := 0; i+1 < len(doc.Content); i += 2 {
		k := doc.Content[i]
		if k.Kind == yaml.ScalarNode && (k.Value == "proxies" || k.Value == "proxy-groups") {
			return true
		}
	}
	return false
}

func looksLikeLinks(data []byte) bool {
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "//") {
			continue
		}
		if strings.Contains(line, "://") {
			return true
		}
	}
	return false
}

func stripSpace(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsSpace(r) {
			return -1
		}
		return r
	}, s)
}

func decodeBase64Any(s string) ([]byte, bool) {
	if s == "" {
		return nil, false
	}
	encodings := []*base64.Encoding{
		base64.StdEncoding, base64.RawStdEncoding,
		base64.URLEncoding, base64.RawURLEncoding,
	}
	for _, enc := range encodings {
		b, err := enc.DecodeString(s)
		if err != nil || len(b) == 0 {
			continue
		}
		if !utf8.Valid(b) || bytes.IndexByte(b, 0) >= 0 {
			continue
		}
		return b, true
	}
	return nil, false
}

// convertClash converts Clash YAML proxies (and relay groups) individually.
func convertClash(data []byte, pepper []byte, ver model.SingBoxVer) (app.ConvertResult, error) {
	var c clash.Clash
	if err := yaml.Unmarshal(data, &c); err != nil {
		return app.ConvertResult{Nodes: []domain.NodeRecord{}, Skipped: []domain.SkippedNode{}},
			fmt.Errorf("%w: parse clash yaml: %v", ErrInvalidPayload, err)
	}
	var generic map[string]any
	_ = yaml.Unmarshal(data, &generic)

	col := newCollector(pepper)
	proxyRawList := asListOfMaps(generic["proxies"])

	for i, p := range c.Proxies {
		name := strings.TrimSpace(p.Name)
		if p.Type == "wireguard" {
			col.skip(i, name, "wireguard endpoint is not supported")
			continue
		}
		outs, _, cerr := convert.Clash2sing(clash.Clash{Proxies: []clash.Proxies{p}}, ver)
		if cerr != nil {
			col.skip(i, name, sanitizeProxyError(cerr.Error(), p))
			continue
		}
		if hasHelperDetour(outs) {
			col.skip(i, name, "proxy depends on an unsupported helper outbound (e.g. shadow-tls)")
			continue
		}
		var rawProxy map[string]any
		if i < len(proxyRawList) {
			rawProxy = proxyRawList[i]
		}
		patchSSPlugin(&outs, name, rawProxy)
		for _, out := range outs {
			col.add(out, i, name, false)
		}
	}

	// Relay groups: convert the whole config once and take only relay-derived
	// outbounds. The top relay outbound duplicates its first hop's node_key
	// (detour is not part of identity) and is therefore skipped by dedupe.
	var relayGroups []clash.ProxyGroup
	for _, g := range c.ProxyGroup {
		if g.Type == "relay" && len(g.Proxies) >= 2 {
			relayGroups = append(relayGroups, g)
		}
	}
	if len(relayGroups) > 0 {
		outs, _, _ := convert.Clash2sing(clash.Clash{Proxies: c.Proxies, ProxyGroup: relayGroups}, ver)
		for _, out := range outs {
			groupIdx := -1
			for gi, g := range relayGroups {
				if strings.HasSuffix(out.Tag, "-relay-"+g.Name) {
					groupIdx = len(c.Proxies) + gi
					break
				}
			}
			if groupIdx < 0 {
				continue
			}
			if out.Ignored {
				col.skip(groupIdx, out.Tag, "relay hop is internal to the chain")
				continue
			}
			col.add(out, groupIdx, out.Tag, true)
		}
	}
	return col.result(), nil
}

// hasHelperDetour reports whether a converted proxy relies on an internal
// (Ignored) helper outbound via detour. Such a proxy cannot be represented as a
// standalone outbound in the node catalog.
func hasHelperDetour(outs []singbox.SingBoxOut) bool {
	ignored := map[string]bool{}
	for _, o := range outs {
		if o.Ignored {
			ignored[o.Tag] = true
		}
	}
	for _, o := range outs {
		if !o.Ignored && o.Detour != "" && ignored[o.Detour] {
			return true
		}
	}
	return false
}

// patchSSPlugin restores Shadowsocks plugin options that clash2singbox's
// gopkg.in/yaml.v3 yaml.Node field cannot receive when the payload is decoded
// with go.yaml.in/yaml/v3 (the node types differ). The plugin-opts map is read
// from the generic YAML document and formatted exactly like clash2singbox
// would have done itself.
func patchSSPlugin(outs *[]singbox.SingBoxOut, name string, rawProxy map[string]any) {
	if len(*outs) == 0 || rawProxy == nil {
		return
	}
	plugin := asString(rawProxy["plugin"])
	if plugin == "" {
		return
	}
	opts := asMap(rawProxy["plugin-opts"])
	switch plugin {
	case "obfs":
		for i := range *outs {
			if (*outs)[i].Type != "shadowsocks" || (*outs)[i].Plugin == "" {
				continue
			}
			if (*outs)[i].Tag != name && name != "" {
				continue
			}
			(*outs)[i].Plugin = "obfs-local"
			(*outs)[i].PluginOpts = obfsPluginOpts(opts)
		}
	case "v2ray-plugin":
		for i := range *outs {
			if (*outs)[i].Type != "shadowsocks" || (*outs)[i].Plugin == "" {
				continue
			}
			if (*outs)[i].Tag != name && name != "" {
				continue
			}
			(*outs)[i].Plugin = "v2ray-plugin"
			(*outs)[i].PluginOpts = v2rayPluginOpts(opts)
		}
	}
}

func obfsPluginOpts(opts map[string]any) string {
	var parts []string
	if mode := asString(opts["mode"]); mode != "" {
		parts = append(parts, "obfs="+backslashEscape(mode))
	}
	if host := asString(opts["host"]); host != "" {
		parts = append(parts, "obfs-host="+backslashEscape(host))
	}
	return strings.Join(parts, ";")
}

func v2rayPluginOpts(opts map[string]any) string {
	var parts []string
	if asBool(opts["tls"]) {
		parts = append(parts, "tls")
	}
	if host := asString(opts["host"]); host != "" {
		parts = append(parts, "host="+backslashEscape(host))
	}
	if path := asString(opts["path"]); path != "" {
		parts = append(parts, "path="+backslashEscape(path))
	}
	if mode := asString(opts["mode"]); mode != "" {
		parts = append(parts, "mode="+backslashEscape(mode))
	}
	if asBool(opts["mux"]) {
		parts = append(parts, "mux")
	}
	return strings.Join(parts, ";")
}

// backslashEscape mirrors clash2singbox's escaping for plugin options.
func backslashEscape(s string) string {
	var buf bytes.Buffer
	for _, b := range []byte(s) {
		if b == '\\' || b == '=' || b == ';' {
			buf.WriteByte('\\')
		}
		buf.WriteByte(b)
	}
	return buf.String()
}

// convertLinks converts a share-link list.
func convertLinks(data []byte, pepper []byte, ver model.SingBoxVer) (app.ConvertResult, error) {
	col := newCollector(pepper)
	lines := strings.Split(string(data), "\n")
	for i, rawLine := range lines {
		line := strings.TrimSpace(strings.TrimSuffix(rawLine, "\r"))
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "//") {
			continue
		}
		if !strings.Contains(line, "://") {
			col.skip(i, "", "not a share link")
			continue
		}
		p, err := convert.ParseURL(line)
		if err != nil {
			col.skip(i, "", sanitizeLinkError(err.Error(), line))
			continue
		}
		if strings.TrimSpace(p.Name) == "" {
			p.Name = fmt.Sprintf("link-%d", i)
		}
		outs, _, cerr := convert.Clash2sing(clash.Clash{Proxies: []clash.Proxies{p}}, ver)
		if cerr != nil {
			col.skip(i, p.Name, sanitizeProxyError(cerr.Error(), p))
			continue
		}
		if hasHelperDetour(outs) {
			col.skip(i, p.Name, "proxy depends on an unsupported helper outbound (e.g. shadow-tls)")
			continue
		}
		for _, out := range outs {
			col.add(out, i, p.Name, false)
		}
	}
	return col.result(), nil
}

// recordFromConfig extracts the fingerprint inputs and metadata from a
// normalized sing-box outbound config (tag already removed) and derives the
// stable node_key via domain.ComputeNodeKey.
func recordFromConfig(m map[string]any, name string, pepper []byte) (domain.NodeRecord, error) {
	protocol := asString(m["type"])
	if protocol == "" {
		return domain.NodeRecord{}, errors.New("outbound has no type")
	}
	server := asString(m["server"])
	port := asInt(m["server_port"])
	if server == "" || port <= 0 {
		return domain.NodeRecord{}, errors.New("outbound has no server or server_port")
	}
	tlsMap := asMap(m["tls"])
	tlsEnabled := asBool(tlsMap["enabled"])
	sni := asString(tlsMap["server_name"])
	security := domain.Security{Type: "none", SNI: sni}
	if tlsEnabled {
		security.Type = "tls"
		if reality := asMap(tlsMap["reality"]); reality != nil && asBool(reality["enabled"]) {
			security.Type = "reality"
		}
	}
	security = security.Normalize()

	transport := domain.Transport{}
	if trMap := asMap(m["transport"]); trMap != nil {
		transport.Type = asString(trMap["type"])
		transport.Path = asString(trMap["path"])
		transport.ServiceName = asString(trMap["service_name"])
		transport.Host = hostString(trMap["host"])
		if transport.Host == "" {
			if headers := asMap(trMap["headers"]); headers != nil {
				transport.Host = hostString(headers["Host"])
			}
		}
	}
	transport = transport.Normalize()
	network := asString(m["network"])
	if network == "" {
		network = transport.Type
	}

	secrets := map[string]string{}
	for _, key := range []string{"password", "uuid", "auth_str", "private_key", "pre_shared_key", "plugin_opts", "username"} {
		if v := asString(m[key]); v != "" {
			secrets[key] = v
		}
	}
	if obfs := asMap(m["obfs"]); obfs != nil {
		if v := asString(obfs["password"]); v != "" {
			secrets["obfs.password"] = v
		}
	}
	key := domain.ComputeNodeKey(domain.NodeSpec{
		Protocol:  protocol,
		Server:    server,
		Port:      port,
		Network:   network,
		TLS:       tlsEnabled,
		SNI:       sni,
		Transport: transport,
		Secrets:   domain.CanonicalSecrets(secrets),
	}, pepper)

	return domain.NodeRecord{
		NodeConfig: domain.NodeConfig{
			Key:       key,
			Name:      name,
			Protocol:  protocol,
			Server:    server,
			Port:      port,
			Transport: transport,
			Security:  security,
			Country:   "",
			Tags:      []string{},
			Disabled:  false,
			SourceIDs: []int64{},
			Config:    m,
		},
		SourceID: 0,
	}, nil
}

// Sanitization helpers -------------------------------------------------------

func sanitizeLinkError(msg, link string) string {
	if link != "" {
		msg = strings.ReplaceAll(msg, link, "<link>")
	}
	msg = strings.TrimPrefix(msg, "<link>: ")
	if idx := strings.Index(msg, "://"); idx >= 0 {
		// Replace any residual URL-looking token up to the next whitespace.
		start := idx
		for start > 0 && !unicode.IsSpace(rune(msg[start-1])) && msg[start-1] != ':' && msg[start-1] != '"' {
			start--
		}
		end := idx + 3
		for end < len(msg) && !unicode.IsSpace(rune(msg[end])) && msg[end] != '"' {
			end++
		}
		msg = msg[:start] + "<link>" + msg[end:]
	}
	return truncate(msg, 200)
}

func sanitizeProxyError(msg string, p clash.Proxies) string {
	secrets := []string{p.Password, p.Uuid, p.AuthStr, p.AuthStr1, p.PrivateKey, p.PreSharedKey, p.ObfsPassword, p.Username}
	for _, s := range secrets {
		if len(s) >= 3 {
			msg = strings.ReplaceAll(msg, s, "***")
		}
	}
	return truncate(msg, 200)
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "..."
}

// Value helpers --------------------------------------------------------------

func asString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case json.Number:
		return x.String()
	case fmt.Stringer:
		return x.String()
	default:
		return ""
	}
}

func asInt(v any) int {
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
	case int64:
		return int(x)
	case string:
		if n, err := strconv.Atoi(strings.TrimSpace(x)); err == nil {
			return n
		}
	}
	return 0
}

func asBool(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case string:
		return x == "true" || x == "1"
	case json.Number:
		n, err := x.Int64()
		return err == nil && n != 0
	case float64:
		return x != 0
	case int:
		return x != 0
	}
	return false
}

func asMap(v any) map[string]any {
	if m, ok := v.(map[string]any); ok {
		return m
	}
	return nil
}

func asListOfMaps(v any) []map[string]any {
	list, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]map[string]any, 0, len(list))
	for _, item := range list {
		if m, ok := item.(map[string]any); ok {
			out = append(out, m)
		} else {
			out = append(out, nil)
		}
	}
	return out
}

func hostString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []any:
		for _, item := range x {
			if s, ok := item.(string); ok && s != "" {
				return s
			}
		}
	case []string:
		if len(x) > 0 {
			return x[0]
		}
	case map[string]any:
		for _, key := range []string{"Host", "host"} {
			if s := hostString(x[key]); s != "" {
				return s
			}
		}
	}
	return ""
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

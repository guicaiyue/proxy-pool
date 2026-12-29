package source

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

var testPepper = []byte("unit-test-pepper-0123456789abcdef")

func TestConvertManualInlinePayloads(t *testing.T) {
	// Mirrors NAS mihomo runtime.yaml xirizhi-us block, including dialer-proxy
	// and comments. dialer-proxy must not leak a dangling detour into sing-box.
	proxyYAML := `
    - name: xirizhi-us
      type: vless
      server: 172.245.22.18
      port: 45987
      uuid: 098631ec-decc-471a-964b-dde762d56d83
      udp: true
      flow: xtls-rprx-vision
      tls: true
      servername: www.lovelive-anime.jp
      reality-opts:
        public-key: PVTNrVRAahCd_5Ngv-vEGT6bYG48eCR_WOWDUiNesQ8
        short-id: 6ba85179e30d4fc2
      client-fingerprint: chrome
      dialer-proxy: "🔗 CPA 中转"
`
	// Build single mapping without sequence dash or extra indent.
	var sb strings.Builder
	for _, line := range strings.Split(strings.TrimSpace(proxyYAML), "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "- ") {
			trimmed = strings.TrimSpace(trimmed[2:])
		}
		sb.WriteString("\n" + trimmed)
	}
	proxyMapping := strings.TrimSpace(sb.String())

	link := "vless://098631ec-decc-471a-964b-dde762d56d83@172.245.22.18:45987?encryption=none&flow=xtls-rprx-vision&security=reality&sni=www.lovelive-anime.jp&fp=chrome&pbk=PVTNrVRAahCd_5Ngv-vEGT6bYG48eCR_WOWDUiNesQ8&sid=6ba85179e30d4fc2&type=tcp#xirizhi-us"

	for name, payload := range map[string]string{
		"clash_proxies": "proxies:\n" + proxyYAML,
		"bare_list":     proxyYAML,
		"single_map":    proxyMapping,
		"share_link":    link,
	} {
		t.Run(name, func(t *testing.T) {
			c := &Converter{}
			res, err := c.Convert(context.Background(), app.ConvertRequest{
				Source:  domain.Source{ID: 9, Kind: domain.SourceKindManual},
				Payload: []byte(payload),
				Pepper:  testPepper,
			})
			if err != nil {
				t.Fatalf("Convert: %v (skipped=%+v)", err, res.Skipped)
			}
			if len(res.Nodes) != 1 {
				t.Fatalf("nodes = %d, want 1 (skipped=%+v)", len(res.Nodes), res.Skipped)
			}
			n := res.Nodes[0]
			if n.Protocol != "vless" || n.Server != "172.245.22.18" || n.Port != 45987 {
				t.Fatalf("unexpected node summary: %+v", n)
			}
			if _, hasDetour := n.Config["detour"]; hasDetour {
				t.Fatalf("dialer-proxy produced dangling detour in node config: %v", n.Config["detour"])
			}
		})
	}

	// Non-proxy YAML sequence must not be misclassified as bare proxy YAML.
	c := &Converter{}
	if _, err := c.Convert(context.Background(), app.ConvertRequest{
		Source: domain.Source{Kind: domain.SourceKindManual}, Payload: []byte("- foo: bar\n  baz: qux\n"), Pepper: testPepper,
	}); err == nil {
		t.Fatal("non-proxy YAML sequence unexpectedly converted")
	}
}

func convertFile(t *testing.T, name string) (app.ConvertResult, error) {
	t.Helper()
	data, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	c := &Converter{}
	return c.Convert(context.Background(), app.ConvertRequest{Source: domain.Source{ID: 1}, Payload: data, Pepper: testPepper})
}

func findNode(t *testing.T, nodes []domain.NodeRecord, name string) domain.NodeRecord {
	t.Helper()
	for _, n := range nodes {
		if n.Name == name {
			return n
		}
	}
	t.Fatalf("node %q not found in %v", name, nodeNames(nodes))
	return domain.NodeRecord{}
}

func nodeNames(nodes []domain.NodeRecord) []string {
	out := make([]string, len(nodes))
	for i, n := range nodes {
		out[i] = n.Name
	}
	return out
}

func hasSkippedReason(skipped []domain.SkippedNode, substr string) bool {
	for _, s := range skipped {
		if strings.Contains(s.Reason, substr) {
			return true
		}
	}
	return false
}

func TestConvertClashFixture(t *testing.T) {
	res, err := convertFile(t, "clash.yaml")
	if err != nil {
		t.Fatalf("Convert: %v (skipped=%+v)", err, res.Skipped)
	}
	if len(res.Nodes) != 6 {
		t.Fatalf("nodes = %d %v, want 6", len(res.Nodes), nodeNames(res.Nodes))
	}
	// Expected skipped: unsupported ssr, shadow-tls helper detour, unsupported
	// ss plugin, relay-group outbound duplicate.
	if len(res.Skipped) != 4 {
		t.Fatalf("skipped = %+v, want 4", res.Skipped)
	}
	if !hasSkippedReason(res.Skipped, "wireguard endpoint") && !hasSkippedReason(res.Skipped, "不支持的类型") {
		t.Errorf("missing unsupported type skipped: %+v", res.Skipped)
	}
	if !hasSkippedReason(res.Skipped, "helper outbound") {
		t.Errorf("missing helper detour skipped: %+v", res.Skipped)
	}
	if !hasSkippedReason(res.Skipped, "duplicate_node_key") {
		t.Errorf("missing relay duplicate skipped: %+v", res.Skipped)
	}
	if !hasSkippedReason(res.Skipped, "不支持的插件") {
		t.Errorf("missing unsupported plugin skipped: %+v", res.Skipped)
	}
	// Secrets must not leak into skipped reasons.
	for _, s := range res.Skipped {
		for _, secret := range []string{"secret-stls", "tls-password", "secret-bad", "secret-ssr"} {
			if strings.Contains(s.Reason, secret) {
				t.Errorf("skipped reason leaked secret %q: %q", secret, s.Reason)
			}
		}
	}

	keys := map[domain.NodeKey]bool{}
	for _, n := range res.Nodes {
		if len(n.Key) != len("nk_")+32 || !strings.HasPrefix(string(n.Key), "nk_") {
			t.Errorf("bad node key %q", n.Key)
		}
		if keys[n.Key] {
			t.Errorf("duplicate key %s", n.Key)
		}
		keys[n.Key] = true
		if _, ok := n.Config["tag"]; ok {
			t.Errorf("node %s config still has tag", n.Name)
		}
		if _, ok := n.Config["detour"]; ok {
			t.Errorf("node %s config still has detour", n.Name)
		}
		if n.Protocol == "" || n.Server == "" || n.Port == 0 {
			t.Errorf("node %s missing metadata: %+v", n.Name, n.NodeConfig)
		}
		// vless-reality and hy2 may use the default transport; no strict
		// assertion is made on Transport.Type here.
	}

	// SS obfs plugin options restored from YAML.
	ss := findNode(t, res.Nodes, "ss-obfs")
	if ss.Protocol != "shadowsocks" || ss.Port != 8388 || ss.Server != "ss.example.com" {
		t.Errorf("ss-obfs metadata = %+v", ss.NodeConfig)
	}
	if got := ss.Config["plugin"]; got != "obfs-local" {
		t.Errorf("ss-obfs plugin = %v", got)
	}
	if got := ss.Config["plugin_opts"]; got != "obfs=tls;obfs-host=obfs.example.com" {
		t.Errorf("ss-obfs plugin_opts = %v", got)
	}

	ss2 := findNode(t, res.Nodes, "ss-v2ray")
	if got := ss2.Config["plugin"]; got != "v2ray-plugin" {
		t.Errorf("ss-v2ray plugin = %v", got)
	}
	if got := ss2.Config["plugin_opts"]; got != "tls;host=ws.example.com;path=/ray;mode=websocket" {
		t.Errorf("ss-v2ray plugin_opts = %v", got)
	}

	vm := findNode(t, res.Nodes, "vmess-ws")
	if vm.Protocol != "vmess" || vm.Transport.Type != "ws" || vm.Transport.Path != "/ws" {
		t.Errorf("vmess transport = %+v (config transport=%v)", vm.NodeConfig, vm.Config["transport"])
	}
	if vm.Security.Type != "tls" || vm.Security.SNI != "vm.example.com" {
		t.Errorf("vmess security = %+v", vm.Security)
	}
	if vm.Transport.Host == "" {
		t.Errorf("vmess ws host not extracted: config=%v", vm.Config["transport"])
	}

	tr := findNode(t, res.Nodes, "trojan-grpc")
	if tr.Protocol != "trojan" || tr.Security.Type != "tls" || tr.Security.SNI != "tr.example.com" {
		t.Errorf("trojan = %+v", tr.NodeConfig)
	}
	if tr.Transport.Type != "grpc" || tr.Transport.ServiceName != "svc" {
		t.Errorf("trojan transport = %+v", tr.Transport)
	}

	vl := findNode(t, res.Nodes, "vless-reality")
	if vl.Protocol != "vless" || vl.Security.Type != "reality" || vl.Security.SNI != "www.example.com" {
		t.Errorf("vless = %+v", vl.NodeConfig)
	}
	if len(vl.Tags) != 0 || vl.Disabled || vl.SourceID != 0 {
		t.Errorf("vless record extras = %+v", vl)
	}

	hy := findNode(t, res.Nodes, "hy2")
	if hy.Protocol != "hysteria2" || hy.Port != 443 {
		t.Errorf("hy2 = %+v", hy.NodeConfig)
	}
	if _, ok := hy.Config["password"]; !ok {
		t.Errorf("hy2 config missing password")
	}
}

func TestConvertLinksFixtureAndBase64(t *testing.T) {
	plain, err := convertFile(t, "links.txt")
	if err != nil {
		t.Fatalf("Convert links: %v (skipped=%+v)", err, plain.Skipped)
	}
	if len(plain.Nodes) != 5 {
		t.Fatalf("nodes = %d %v, want 5", len(plain.Nodes), nodeNames(plain.Nodes))
	}
	if len(plain.Skipped) != 3 {
		t.Fatalf("skipped = %+v, want 3", plain.Skipped)
	}
	if !hasSkippedReason(plain.Skipped, "unsupported protocol: ftp") {
		t.Errorf("ftp skip missing: %+v", plain.Skipped)
	}
	if !hasSkippedReason(plain.Skipped, "not a share link") {
		t.Errorf("non-link skip missing: %+v", plain.Skipped)
	}
	if !hasSkippedReason(plain.Skipped, "duplicate_node_key") {
		t.Errorf("duplicate skip missing: %+v", plain.Skipped)
	}
	// Invalid link reasons must not repeat the link or its credentials.
	for _, s := range plain.Skipped {
		if strings.Contains(s.Reason, "://") {
			t.Errorf("skipped reason contains a URL: %q", s.Reason)
		}
		if strings.Contains(s.Reason, "pass123") || strings.Contains(s.Reason, "trpass") {
			t.Errorf("skipped reason contains credentials: %q", s.Reason)
		}
	}
	if got := findNode(t, plain.Nodes, "ss-link"); got.Protocol != "shadowsocks" {
		t.Errorf("ss-link = %+v", got.NodeConfig)
	}
	if got := findNode(t, plain.Nodes, "vmess-link"); got.Protocol != "vmess" || got.Server != "vm2.example.com" || got.Transport.Type != "ws" {
		t.Errorf("vmess-link = %+v transport=%+v", got.NodeConfig, got.Transport)
	}
	if got := findNode(t, plain.Nodes, "trojan-link"); got.Protocol != "trojan" || got.Port != 443 || got.Security.SNI != "tr2.example.com" {
		t.Errorf("trojan-link = %+v", got.NodeConfig)
	}
	if got := findNode(t, plain.Nodes, "vless-link"); got.Protocol != "vless" || got.Transport.Type != "ws" || got.Transport.Path != "/ws" {
		t.Errorf("vless-link = %+v transport=%+v", got.NodeConfig, got.Transport)
	}
	if got := findNode(t, plain.Nodes, "hy2-link"); got.Protocol != "hysteria2" {
		t.Errorf("hy2-link = %+v", got.NodeConfig)
	}

	b64, err := convertFile(t, "links_b64.txt")
	if err != nil {
		t.Fatalf("Convert base64 links: %v", err)
	}
	if len(b64.Nodes) != len(plain.Nodes) {
		t.Fatalf("base64 nodes = %d, want %d", len(b64.Nodes), len(plain.Nodes))
	}
	for i := range plain.Nodes {
		if plain.Nodes[i].Key != b64.Nodes[i].Key {
			t.Errorf("base64 key mismatch at %d: %s vs %s", i, plain.Nodes[i].Key, b64.Nodes[i].Key)
		}
	}
}

func TestConvertErrorsAndEmpty(t *testing.T) {
	ctx := context.Background()
	c := &Converter{}
	cases := []struct {
		name    string
		payload string
		wantErr error
	}{
		{"empty", "", ErrUnsupportedFormat},
		{"garbage", "hello world, this is not a subscription", ErrUnsupportedFormat},
		{"whitespace", "   \n\t ", ErrUnsupportedFormat},
		{"invalid-base64-links", "!!!!", ErrUnsupportedFormat},
	}
	for _, tc := range cases {
		res, err := c.Convert(ctx, app.ConvertRequest{Payload: []byte(tc.payload), Pepper: testPepper})
		if !errors.Is(err, tc.wantErr) {
			t.Errorf("%s: err = %v, want %v", tc.name, err, tc.wantErr)
		}
		if len(res.Nodes) != 0 {
			t.Errorf("%s: produced nodes", tc.name)
		}
	}
	// Clash YAML with only unsupported proxies yields ErrEmpty plus skipped.
	res, err := convertFile(t, "invalid.yaml")
	if !errors.Is(err, ErrEmpty) {
		t.Fatalf("invalid.yaml err = %v, want ErrEmpty", err)
	}
	if len(res.Skipped) != 1 || res.Skipped[0].Name != "bad" {
		t.Fatalf("invalid.yaml skipped = %+v", res.Skipped)
	}
	// Empty yaml file parses as nil document -> unsupported format.
	if _, err := convertFile(t, "empty.yaml"); err == nil {
		t.Fatalf("empty.yaml succeeded")
	}
	// Canceled context propagates.
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := c.Convert(cctx, app.ConvertRequest{Payload: []byte("ss://aes-256-gcm:p@h.example:1#x"), Pepper: testPepper}); err == nil {
		t.Fatalf("canceled context accepted")
	}
}

func TestNodeKeyStabilityAndSensitivity(t *testing.T) {
	ctx := context.Background()
	c := &Converter{}
	mk := func(yaml string) domain.NodeRecord {
		t.Helper()
		res, err := c.Convert(ctx, app.ConvertRequest{Payload: []byte(yaml), Pepper: testPepper})
		if err != nil {
			t.Fatalf("convert: %v", err)
		}
		return res.Nodes[0]
	}
	base := `proxies:
  - name: one
    type: trojan
    server: key.example.com
    port: 443
    password: secret-a
    sni: key.example.com
`
	renamed := strings.Replace(base, "name: one", "name: renamed", 1)
	reordered := `proxies:
  - name: other
    type: trojan
    server: other.example.com
    port: 443
    password: other
    sni: other.example.com
  - name: one
    type: trojan
    server: key.example.com
    port: 443
    password: secret-a
    sni: key.example.com
`
	a := mk(base)
	b := mk(renamed)
	if a.Key != b.Key {
		t.Errorf("name changed node key: %s vs %s", a.Key, b.Key)
	}
	list, err := c.Convert(ctx, app.ConvertRequest{Payload: []byte(reordered), Pepper: testPepper})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, n := range list.Nodes {
		if n.Name == "one" {
			found = true
			if n.Key != a.Key {
				t.Errorf("reordering changed node key: %s vs %s", n.Key, a.Key)
			}
		}
	}
	if !found {
		t.Fatalf("reordered node missing")
	}
	// Password change -> new key (credential tag).
	if p := mk(strings.Replace(base, "secret-a", "secret-b", 1)); p.Key == a.Key {
		t.Errorf("password change did not change node key")
	}
	// SNI change -> new key.
	if s := mk(strings.Replace(base, "sni: key.example.com", "sni: other.example.com", 1)); s.Key == a.Key {
		t.Errorf("sni change did not change node key")
	}
	// Pepper change -> new key.
	res2, err := c.Convert(ctx, app.ConvertRequest{Payload: []byte(base), Pepper: []byte("different-pepper")})
	if err != nil {
		t.Fatal(err)
	}
	if res2.Nodes[0].Key == a.Key {
		t.Errorf("pepper change did not change node key")
	}
	// Name fallback for links without a fragment.
	res, err := c.Convert(ctx, app.ConvertRequest{Payload: []byte("trojan://pw@nofrag.example.com:443\n"), Pepper: testPepper})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(res.Nodes[0].Name, "link-") {
		t.Errorf("link fallback name = %q", res.Nodes[0].Name)
	}
}

func TestConfigNormalizationIsStable(t *testing.T) {
	res, err := convertFile(t, "clash.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range res.Nodes {
		raw, err := json.Marshal(n.Config)
		if err != nil {
			t.Fatal(err)
		}
		var back map[string]any
		if err := decodeUseNumber(raw, &back); err != nil {
			t.Fatalf("config not valid json object: %v", err)
		}
		raw2, _ := json.Marshal(back)
		if string(raw) != string(raw2) {
			t.Errorf("node %s config not canonical across reencode", n.Name)
		}
	}
}

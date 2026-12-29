//go:build e2e

package e2e

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/httpapi"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/singbox"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/source"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/store"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/runtime"
)

// TestManualSourceOverHTTPLifecycle drives kind=manual sources through the real
// HTTP API, store migration, converter and catalog: paste NAS xirizhi-us YAML
// (bare list with dialer-proxy), see it applied without calling refresh, edit
// content, reject invalid edits, then delete and clean up nodes.
func TestManualSourceOverHTTPLifecycle(t *testing.T) {
	clock := wallClock{}
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	mgr := runtime.NewManager(singbox.NewBuilder(), runtime.Options{})
	a, err := app.New(app.Deps{
		Clock:     clock,
		Store:     st,
		Fetcher:   &source.Fetcher{AllowFiles: false},
		Converter: &source.Converter{},
		Engine:    mgr,
		Bus:       app.NewHub(clock, st),
	})
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	apiSrv, err := httpapi.New(httpapi.Deps{App: a, Clock: clock, AdminToken: "manual-e2e-token", Version: "e2e"})
	if err != nil {
		t.Fatalf("httpapi.New: %v", err)
	}
	httpSrv := httptest.NewServer(apiSrv.Handler())
	t.Cleanup(func() {
		httpSrv.Close()
		_ = a.Close(t.Context())
		_ = st.Close()
	})
	e := &env{t: t, baseURL: httpSrv.URL, token: "manual-e2e-token", http: &http.Client{Timeout: 20 * time.Second}}

	yamlBlock := `- name: xirizhi-us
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
	src := e.doOK(http.MethodPost, "/api/v1/sources", map[string]any{
		"name": "xirizhi-us", "kind": "manual", "url": "", "content": yamlBlock,
		"schedule": map[string]any{"interval_seconds": 3600},
	}, nil, http.StatusCreated)
	srcID := int64(mustNumber(t, src["id"], "source id"))
	if got := mustNumber(t, src["schedule"].(map[string]any)["interval_seconds"], "interval"); got != 0 {
		t.Fatalf("manual interval_seconds = %v, want 0", got)
	}
	if got := mustNumber(t, src["state"].(map[string]any)["node_count"], "node_count"); got != 1 {
		t.Fatalf("manual source auto-applied node_count = %v, want 1", got)
	}

	nodes := e.doOK(http.MethodGet, "/api/v1/nodes?limit=50", nil, nil, http.StatusOK)
	items := nodes["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("catalog nodes = %d, want 1", len(items))
	}
	nodeMap := items[0].(map[string]any)
	if nodeMap["name"] != "xirizhi-us" || nodeMap["protocol"] != "vless" {
		t.Fatalf("unexpected node: %v", nodeMap)
	}
	nodeKey := mustString(t, nodeMap["key"], "node key")
	// Managed node-access landing path exists for the manually added node.
	e.doOK(http.MethodGet, "/api/v1/nodes/"+nodeKey+"/access", nil, nil, http.StatusOK)

	// Invalid content PATCH returns 400 and keeps prior content.
	rev := mustString(t, src["revision"], "revision")
	resp, _ := e.do(http.MethodPatch, fmt.Sprintf("/api/v1/sources/%d", srcID), map[string]any{
		"content": "proxies:\n  - {name: broken, type: not-a-real-protocol}\n",
	}, map[string]string{"If-Match": `"` + rev + `"`})
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid manual patch status = %d, want 400", resp.StatusCode)
	}

	// Valid edit to share link replaces content immediately.
	link := "vless://098631ec-decc-471a-964b-dde762d56d83@172.245.22.18:45987?encryption=none&flow=xtls-rprx-vision&security=reality&sni=www.lovelive-anime.jp&fp=chrome&pbk=PVTNrVRAahCd_5Ngv-vEGT6bYG48eCR_WOWDUiNesQ8&sid=6ba85179e30d4fc2&type=tcp#xirizhi-us-renamed"
	got := e.doOK(http.MethodPatch, fmt.Sprintf("/api/v1/sources/%d", srcID), map[string]any{
		"content": link,
	}, map[string]string{"If-Match": `"` + rev + `"`}, http.StatusOK)
	if got["content"] != link || mustNumber(t, got["state"].(map[string]any)["node_count"], "node_count") != 1 {
		t.Fatalf("manual patch result mismatch: %+v", got)
	}

	delResp, _ := e.do(http.MethodDelete, fmt.Sprintf("/api/v1/sources/%d", srcID), nil, map[string]string{"If-Match": `"` + mustString(t, got["revision"], "rev") + `"`})
	if delResp.StatusCode != http.StatusNoContent {
		t.Fatalf("delete manual source status = %d, want 204", delResp.StatusCode)
	}
	nodes = e.doOK(http.MethodGet, "/api/v1/nodes?limit=50", nil, nil, http.StatusOK)
	if n := len(nodes["items"].([]any)); n != 0 {
		t.Fatalf("nodes after deleting manual source = %d, want 0", n)
	}
}

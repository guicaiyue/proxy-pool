package httpapi

import (
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type fakeConnectionRegistry struct {
	mu     sync.Mutex
	items  []domain.Connection
	closed map[uint64]bool
}

func (f *fakeConnectionRegistry) ListConnections() []domain.Connection {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]domain.Connection, len(f.items))
	copy(out, f.items)
	return out
}

func (f *fakeConnectionRegistry) CloseConnection(id uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed == nil {
		f.closed = make(map[uint64]bool)
	}
	found := false
	for _, item := range f.items {
		if item.ID == id {
			found = true
			break
		}
	}
	if !found {
		return domain.ErrNotFound
	}
	if f.closed[id] {
		return domain.ErrConflict
	}
	f.closed[id] = true
	return nil
}

func TestListAndCloseConnections(t *testing.T) {
	started := time.Date(2026, 12, 22, 6, 0, 0, 0, time.UTC)
	reg := &fakeConnectionRegistry{items: []domain.Connection{{
		ID: 12, EntryID: 3, ListenAddr: "127.0.0.1:20006", ClientAddr: "127.0.0.1:5555",
		Username: "team-xirizhi01", Protocol: "socks5", Network: "tcp",
		Host: "www.google.com", Port: 443,
		Route: domain.DialRoute{NodeKey: "nk_jp", Country: "jp", Tag: "p:nk_sg/nk_jp"},
		State: domain.ConnectionActive, StartedAt: started, BytesUp: 1024, BytesDown: 2048,
	}}}
	env := newTestEnv(t, func(o *envOptions) { o.connections = reg })

	resp, body := env.do(http.MethodGet, "/api/v1/connections", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list connections: %d %s", resp.StatusCode, body)
	}
	list := decodeMap(t, body)
	items, _ := list["items"].([]any)
	if len(items) != 1 || list["active"].(float64) != 1 {
		t.Fatalf("connection list = %v", list)
	}
	item := items[0].(map[string]any)
	if item["host"] != "www.google.com" || item["protocol"] != "socks5" || item["state"] != "active" {
		t.Fatalf("connection = %v", item)
	}
	route, _ := item["route"].(map[string]any)
	if route["node_key"] != "nk_jp" || route["country"] != "jp" || route["tag"] != "p:nk_sg/nk_jp" {
		t.Fatalf("route = %v", route)
	}
	if _, has := route["chain_id"]; has {
		t.Fatalf("route must not expose chain_id: %v", route)
	}
	if _, has := route["path_key"]; has {
		t.Fatalf("route must not expose path_key: %v", route)
	}
	if item["bytes_up"].(float64) != 1024 || item["bytes_down"].(float64) != 2048 {
		t.Fatalf("bytes = %v/%v", item["bytes_up"], item["bytes_down"])
	}
	if item["closed_at"] != nil {
		t.Fatalf("active connection closed_at = %v", item["closed_at"])
	}

	resp, body = env.do(http.MethodPost, "/api/v1/connections/12/close", nil, nil)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("close connection: %d %s", resp.StatusCode, body)
	}
	resp, body = env.do(http.MethodPost, "/api/v1/connections/12/close", nil, nil)
	requireProblem(t, resp, body, http.StatusConflict, "conflict")
	resp, body = env.do(http.MethodPost, "/api/v1/connections/999/close", nil, nil)
	requireProblem(t, resp, body, http.StatusNotFound, "not_found")
}

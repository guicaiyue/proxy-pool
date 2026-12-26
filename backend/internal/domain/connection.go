package domain

import "time"

// ConnectionState is the lifecycle state of a tracked entry connection.
type ConnectionState string

const (
	ConnectionActive ConnectionState = "active"
	ConnectionClosed ConnectionState = "closed"
)

// Valid reports whether s is a known connection state.
func (s ConnectionState) Valid() bool {
	switch s {
	case ConnectionActive, ConnectionClosed:
		return true
	}
	return false
}

// DialRoute is the routing decision behind one dialed entry connection: which
// outbound tag served it, which node it landed on, and (for chain mode) which
// chain/path was selected. Country is the effective exit country at dial time.
type DialRoute struct {
	NodeKey NodeKey
	ChainID int64
	PathKey string
	Tag     string
	Country string
	// Managed is true when the connection used the transparent node-access
	// path of an ordinary entry (random/sticky/specify node target) instead of
	// an explicitly referenced chain.
	Managed bool
	// Hops is the full path actually dialed: [landing] for a direct fallback
	// or the selected node-access candidate's hops.
	Hops []NodeKey
}

// Connection is one accepted entry connection as observed by the entry
// listener. BytesUp counts client→target traffic, BytesDown target→client.
// Closed connections stay readable for a bounded history so a panel can show
// what just finished.
type Connection struct {
	ID         uint64          `json:"id"`
	EntryID    int64           `json:"entry_id"`
	ListenAddr string          `json:"listen_addr"`
	ClientAddr string          `json:"client_addr"`
	Username   string          `json:"username,omitempty"`
	Protocol   string          `json:"protocol"`
	Network    string          `json:"network"`
	Host       string          `json:"host"`
	Port       uint16          `json:"port"`
	Route      DialRoute       `json:"route"`
	State      ConnectionState `json:"state"`
	Error      string          `json:"error,omitempty"`
	StartedAt  time.Time       `json:"started_at"`
	ClosedAt   *time.Time      `json:"closed_at,omitempty"`
	BytesUp    int64           `json:"bytes_up"`
	BytesDown  int64           `json:"bytes_down"`
}

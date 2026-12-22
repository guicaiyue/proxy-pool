package entry

import (
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// DefaultClosedConnectionLimit bounds the closed-connection history kept for
// the panel; active connections are never capped (they are bounded by real
// traffic).
const DefaultClosedConnectionLimit = 200

// connInfo is the listener-side description of an accepted connection.
type connInfo struct {
	entryID    int64
	listenAddr string
	clientAddr string
	username   string
	protocol   string
	host       string
	port       uint16
}

type connRecord struct {
	id       uint64
	info     connInfo
	route    domain.DialRoute
	started  time.Time
	client   net.Conn
	remote   net.Conn
	wrapped  net.Conn
	up       atomic.Int64 // client → target
	down     atomic.Int64 // target → client
	mu       sync.Mutex
	state    domain.ConnectionState
	closedAt *time.Time
	error    string
}

func (r *connRecord) snapshot() domain.Connection {
	r.mu.Lock()
	state, closedAt, errMsg := r.state, r.closedAt, r.error
	r.mu.Unlock()
	return domain.Connection{
		ID:         r.id,
		EntryID:    r.info.entryID,
		ListenAddr: r.info.listenAddr,
		ClientAddr: r.info.clientAddr,
		Username:   r.info.username,
		Protocol:   r.info.protocol,
		Network:    "tcp",
		Host:       r.info.host,
		Port:       r.info.port,
		Route:      r.route,
		State:      state,
		Error:      errMsg,
		StartedAt:  r.started,
		ClosedAt:   closedAt,
		BytesUp:    r.up.Load(),
		BytesDown:  r.down.Load(),
	}
}

// finish marks the record closed, records the first terminal error and closes
// the remote side. Repeated calls are no-ops.
func (r *connRecord) finish(err error, now time.Time) {
	r.mu.Lock()
	if r.state == domain.ConnectionClosed {
		r.mu.Unlock()
		return
	}
	r.state = domain.ConnectionClosed
	r.closedAt = &now
	if err != nil && r.error == "" {
		r.error = err.Error()
	}
	r.mu.Unlock()
	_ = r.remote.Close()
}

// connTracker keeps active connections and a bounded closed history. Bytes are
// atomics so the relay paths never contend on the tracker lock.
type connTracker struct {
	mu     sync.Mutex
	seq    uint64
	active map[uint64]*connRecord
	closed []*connRecord
	limit  int
	now    func() time.Time
}

func newConnTracker(now func() time.Time, limit int) *connTracker {
	if limit <= 0 {
		limit = DefaultClosedConnectionLimit
	}
	if now == nil {
		now = time.Now
	}
	return &connTracker{
		active: make(map[uint64]*connRecord),
		limit:  limit,
		now:    now,
	}
}

func (t *connTracker) register(info connInfo, route domain.DialRoute, client, remote net.Conn) *connRecord {
	t.mu.Lock()
	t.seq++
	id := t.seq
	t.mu.Unlock()
	rec := &connRecord{
		id:      id,
		info:    info,
		route:   route,
		started: t.now(),
		client:  client,
		remote:  remote,
		state:   domain.ConnectionActive,
	}
	rec.wrapped = &countedConn{Conn: remote, up: &rec.up, down: &rec.down}
	t.mu.Lock()
	t.active[id] = rec
	t.mu.Unlock()
	return rec
}

func (t *connTracker) finish(rec *connRecord, err error) {
	if rec == nil {
		return
	}
	rec.finish(err, t.now())
	t.mu.Lock()
	if _, ok := t.active[rec.id]; ok {
		delete(t.active, rec.id)
		t.closed = append(t.closed, rec)
		if len(t.closed) > t.limit {
			t.closed = t.closed[len(t.closed)-t.limit:]
		}
	}
	t.mu.Unlock()
}

func (t *connTracker) list() []domain.Connection {
	t.mu.Lock()
	recs := make([]*connRecord, 0, len(t.active)+len(t.closed))
	for _, rec := range t.active {
		recs = append(recs, rec)
	}
	recs = append(recs, t.closed...)
	t.mu.Unlock()
	out := make([]domain.Connection, 0, len(recs))
	for _, rec := range recs {
		out = append(out, rec.snapshot())
	}
	sort.Slice(out, func(i, j int) bool {
		activeI, activeJ := out[i].State == domain.ConnectionActive, out[j].State == domain.ConnectionActive
		if activeI != activeJ {
			return activeI
		}
		return out[i].StartedAt.After(out[j].StartedAt)
	})
	return out
}

// closeByID closes an active connection. Unknown ids are ErrNotFound; closed
// history ids are ErrConflict (the connection already ended).
func (t *connTracker) closeByID(id uint64) error {
	t.mu.Lock()
	rec := t.active[id]
	if rec == nil {
		for _, closed := range t.closed {
			if closed.id == id {
				t.mu.Unlock()
				return domain.ErrConflict
			}
		}
		t.mu.Unlock()
		return domain.ErrNotFound
	}
	t.mu.Unlock()
	rec.mu.Lock()
	if rec.error == "" {
		rec.error = "closed by operator"
	}
	rec.mu.Unlock()
	// Close both sides: closing only the target leaves the client→target copy
	// blocked on the client read, so the relay never returns and the record
	// would stay active.
	if rec.client != nil {
		_ = rec.client.Close()
	}
	return rec.remote.Close()
}

// countedConn counts bytes on the target side: Write is client→target (up),
// Read is target→client (down). It forwards half-close so relay EOFs still
// propagate through the runtime's tracked connection wrappers.
type countedConn struct {
	net.Conn
	up   *atomic.Int64
	down *atomic.Int64
}

func (c *countedConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.down.Add(int64(n))
	}
	return n, err
}

func (c *countedConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 {
		c.up.Add(int64(n))
	}
	return n, err
}

func (c *countedConn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return c.Close()
}

// Upstream lets closeWrite reach the runtime's tracked wrapper and sing-box's
// own connection wrapper.
func (c *countedConn) Upstream() any { return c.Conn }

// registerConn adds a connection to the tracker after a successful dial. The
// listen address is read from the live listener state (empty if the entry was
// removed mid-flight).
func (m *Manager) registerConn(entryID int64, client net.Conn, username, protocol, host string, port uint16, result DialResult) *connRecord {
	listenAddr := ""
	m.mu.Lock()
	if st, ok := m.entries[entryID]; ok {
		listenAddr = st.addr
	}
	m.mu.Unlock()
	clientAddr := ""
	if client != nil && client.RemoteAddr() != nil {
		clientAddr = client.RemoteAddr().String()
	}
	return m.connections.register(connInfo{
		entryID:    entryID,
		listenAddr: listenAddr,
		clientAddr: clientAddr,
		username:   username,
		protocol:   protocol,
		host:       host,
		port:       port,
	}, result.Route, client, result.Conn)
}

func (m *Manager) finishConn(rec *connRecord, err error) { m.connections.finish(rec, err) }

// ListConnections returns active connections first, then the bounded closed
// history, newest first within each group. It implements app.ConnectionRegistry.
func (m *Manager) ListConnections() []domain.Connection { return m.connections.list() }

// CloseConnection closes an active connection by id.
func (m *Manager) CloseConnection(id uint64) error { return m.connections.closeByID(id) }

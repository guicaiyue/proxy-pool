// Package entry owns the self-managed mixed listener set (SOCKS5 + HTTP
// CONNECT) for entry ports. It listens on its own sockets instead of handing
// listeners to sing-box: the listener set is diffed by (entry id, address,
// enabled) so only changed entries are restarted; authentication reads the
// live policy through PolicyView and dialing goes through the injected
// DialFunc (runtime routing).
//
// Protocol handshake is implemented here with the standard library only:
// sing's protocol/socks.HandleConnectionEx and protocol/http.HandleConnectionEx
// (sing-box v1.14.9 has no transport/http package) take a static
// *auth.Authenticator whose Verify is a plain map lookup (not constant time),
// and the SOCKS helper accepts UDP ASSOCIATE. This package needs a live
// per-connection policy callback, constant-time password comparison, explicit
// rejection of unsupported SOCKS5 commands, and only HTTP CONNECT; hence the
// dedicated implementation.
package entry

import (
	"context"
	"errors"
	"net"
	"sort"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// Default listener retry backoff bounds (5s -> 60s).
const (
	DefaultBackoffBase = 5 * time.Second
	DefaultBackoffMax  = 60 * time.Second
)

// Listener failure codes (surfaced through Detail.Code, mapped to the
// port_in_use / listener_failed problem codes).
const (
	CodePortInUse      = "port_in_use"
	CodeListenerFailed = "listener_failed"
)

// PolicyView is the live authentication view read per connection. Both
// methods must read the current policy snapshot; runtime.Manager implements
// this interface.
type PolicyView interface {
	// EntryAuth reports whether the entry exists/enabled and whether it has
	// any account at all. Anonymous access is always allowed; hasAccounts only
	// decides whether supplied credentials are verified and whether SOCKS5
	// prefers the username/password method.
	EntryAuth(entryID int64) (exists bool, hasAccounts bool)
	// AccountPassword returns the expected password of an enabled account of
	// the entry. ok=false means unknown/disabled.
	AccountPassword(entryID int64, username string) (password string, ok bool)
}

// DialResult is the outbound connection plus the route that produced it. Entry
// listeners use the route only for connection tracking; routing itself stays
// in the runtime.
type DialResult struct {
	Conn  net.Conn
	Route domain.DialRoute
}

// DialFunc opens a connection for an entry through the runtime routing layer.
// host is forwarded verbatim (FQDN preserved).
type DialFunc func(ctx context.Context, entryID int64, username, network, host string, port uint16) (DialResult, error)

// Detail is the full listener status including failure code and bound address.
type Detail struct {
	EntryID int64                `json:"entry_id"`
	State   domain.ListenerState `json:"state"`
	Code    string               `json:"code,omitempty"`
	Error   string               `json:"error,omitempty"`
	Addr    string               `json:"addr,omitempty"`
	Since   *time.Time           `json:"since,omitempty"`
}

// Options tunes the listener manager.
type Options struct {
	BackoffBase time.Duration
	BackoffMax  time.Duration
	Now         func() time.Time
	// OnChange is called (without internal locks) when an entry listener
	// changes state.
	OnChange func(Detail)
	// OnError is called when a connection fails before/after dialing. It must
	// never receive passwords.
	OnError func(entryID int64, err error)
}

func (o Options) withDefaults() Options {
	if o.BackoffBase <= 0 {
		o.BackoffBase = DefaultBackoffBase
	}
	if o.BackoffMax <= 0 {
		o.BackoffMax = DefaultBackoffMax
	}
	if o.BackoffMax < o.BackoffBase {
		o.BackoffMax = o.BackoffBase
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return o
}

// entrySpec is the listener-relevant part of an entry. Policy changes (mode,
// accounts, filter, strategy) intentionally do not participate in the diff, so
// they never restart a listener.
type entrySpec struct {
	ListenHost string
	Port       int
	Enabled    bool
}

type entryState struct {
	id   int64
	spec entrySpec

	epoch    uint64
	listener net.Listener
	state    domain.ListenerState
	code     string
	errMsg   string
	addr     string
	since    time.Time

	retryAttempt int
	retryTimer   *time.Timer
}

// Manager implements app.ListenerManager and owns all entry listeners.
type Manager struct {
	policy PolicyView
	dial   DialFunc
	opts   Options

	mu      sync.Mutex
	entries map[int64]*entryState
	conns   map[net.Conn]struct{}
	closed  bool
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup

	connections *connTracker
}

var _ app.ListenerManager = (*Manager)(nil)

// NewManager creates a listener manager. No listeners are opened until Sync.
func NewManager(policy PolicyView, dial DialFunc, opts Options) *Manager {
	opts = opts.withDefaults()
	ctx, cancel := context.WithCancel(context.Background())
	return &Manager{
		policy:      policy,
		dial:        dial,
		opts:        opts,
		entries:     make(map[int64]*entryState),
		conns:       make(map[net.Conn]struct{}),
		connections: newConnTracker(opts.Now, DefaultClosedConnectionLimit),
		ctx:         ctx,
		cancel:      cancel,
	}
}

// Sync reconciles the listener set against entries. Listeners whose entry id,
// listen host, port and enabled flag are unchanged are left untouched. Changed
// entries have their listener closed and restarted; removed/disabled entries
// are stopped. Bind failures are recorded (state=error, code=port_in_use or
// listener_failed) and retried with 5s..60s backoff while the entry remains
// desired.
func (m *Manager) Sync(ctx context.Context, entries []domain.Entry) (map[int64]domain.ListenerStatus, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	want := make(map[int64]entrySpec, len(entries))
	ids := make([]int64, 0, len(entries))
	for _, e := range entries {
		if _, dup := want[e.ID]; !dup {
			ids = append(ids, e.ID)
		}
		want[e.ID] = entrySpec{ListenHost: e.ListenHost, Port: e.Port, Enabled: e.Enabled}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	var changed []Detail
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, errors.New("entry: manager closed")
	}
	// Remove entries that disappeared.
	for id, st := range m.entries {
		if _, ok := want[id]; !ok {
			m.stopStateLocked(st)
			detail := m.detailLocked(st)
			changed = append(changed, detail)
			delete(m.entries, id)
		}
	}
	for _, id := range ids {
		spec := want[id]
		st, ok := m.entries[id]
		if ok && st.spec == spec {
			// Unchanged: keep the listener (and any retry timer) exactly as is.
			continue
		}
		if !ok {
			st = &entryState{id: id, state: domain.ListenerStopped, since: m.opts.Now()}
			m.entries[id] = st
		} else {
			m.stopStateLocked(st)
		}
		st.spec = spec
		if spec.Enabled {
			st.state = domain.ListenerStarting
			st.code = ""
			st.errMsg = ""
			st.addr = ""
			st.since = m.opts.Now()
			m.startLocked(st, ctx)
		} else {
			st.state = domain.ListenerStopped
			st.code = ""
			st.errMsg = ""
			st.addr = ""
			st.since = m.opts.Now()
		}
		changed = append(changed, m.detailLocked(st))
	}
	statuses := m.statusesLocked()
	m.mu.Unlock()
	for _, d := range changed {
		m.notifyChange(d)
	}
	return statuses, nil
}

// Status returns the domain listener status for every known entry.
func (m *Manager) Status() map[int64]domain.ListenerStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.statusesLocked()
}

func (m *Manager) statusesLocked() map[int64]domain.ListenerStatus {
	out := make(map[int64]domain.ListenerStatus, len(m.entries))
	for id, st := range m.entries {
		out[id] = domain.ListenerStatus{State: st.state, Error: st.errMsg, Since: timePtr(st.since)}
	}
	return out
}

// DetailOf returns the detailed status of one entry.
func (m *Manager) DetailOf(entryID int64) (Detail, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st, ok := m.entries[entryID]
	if !ok {
		return Detail{}, false
	}
	return m.detailLocked(st), true
}

// Details returns detailed statuses for all known entries.
func (m *Manager) Details() map[int64]Detail {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[int64]Detail, len(m.entries))
	for id, st := range m.entries {
		out[id] = m.detailLocked(st)
	}
	return out
}

func (m *Manager) detailLocked(st *entryState) Detail {
	return Detail{
		EntryID: st.id,
		State:   st.state,
		Code:    st.code,
		Error:   st.errMsg,
		Addr:    st.addr,
		Since:   timePtr(st.since),
	}
}

func timePtr(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	cp := t
	return &cp
}

func (m *Manager) notifyChange(d Detail) {
	if m.opts.OnChange != nil {
		m.opts.OnChange(d)
	}
}

func (m *Manager) notifyError(entryID int64, err error) {
	if m.opts.OnError != nil && err != nil {
		m.opts.OnError(entryID, err)
	}
}

// stopStateLocked invalidates any timer/accept loop for the current state and
// closes its listener.
func (m *Manager) stopStateLocked(st *entryState) {
	st.epoch++
	if st.retryTimer != nil {
		st.retryTimer.Stop()
		st.retryTimer = nil
	}
	if st.listener != nil {
		ln := st.listener
		st.listener = nil
		_ = ln.Close()
	}
	st.retryAttempt = 0
	st.addr = ""
}

// startLocked attempts to bind the entry listener. On failure it records the
// error and schedules a backoff retry.
func (m *Manager) startLocked(st *entryState, ctx context.Context) {
	addr := net.JoinHostPort(st.spec.ListenHost, strconv.Itoa(st.spec.Port))
	lc := net.ListenConfig{}
	ln, err := lc.Listen(ctx, "tcp", addr)
	if err != nil {
		st.listener = nil
		st.state = domain.ListenerError
		st.code = listenerErrorCode(err)
		st.errMsg = err.Error()
		st.addr = ""
		st.since = m.opts.Now()
		m.scheduleRetryLocked(st)
		return
	}
	st.listener = ln
	st.state = domain.ListenerRunning
	st.code = ""
	st.errMsg = ""
	st.addr = ln.Addr().String()
	st.since = m.opts.Now()
	st.retryAttempt = 0
	if st.retryTimer != nil {
		st.retryTimer.Stop()
		st.retryTimer = nil
	}
	epoch := st.epoch
	m.wg.Add(1)
	go m.acceptLoop(st.id, epoch, ln)
}

func listenerErrorCode(err error) string {
	if errors.Is(err, syscall.EADDRINUSE) {
		return CodePortInUse
	}
	return CodeListenerFailed
}

func (m *Manager) scheduleRetryLocked(st *entryState) {
	if m.closed || st.retryTimer != nil || !st.spec.Enabled {
		return
	}
	delay := backoffDelay(st.retryAttempt, m.opts.BackoffBase, m.opts.BackoffMax)
	st.retryAttempt++
	epoch := st.epoch
	id := st.id
	st.retryTimer = time.AfterFunc(delay, func() {
		m.retry(id, epoch)
	})
}

func (m *Manager) retry(entryID int64, epoch uint64) {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	st, ok := m.entries[entryID]
	if !ok || st.epoch != epoch || !st.spec.Enabled || st.listener != nil {
		m.mu.Unlock()
		return
	}
	st.retryTimer = nil
	st.state = domain.ListenerStarting
	st.since = m.opts.Now()
	m.startLocked(st, m.ctx)
	detail := m.detailLocked(st)
	m.mu.Unlock()
	m.notifyChange(detail)
}

func backoffDelay(attempt int, base, max time.Duration) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	d := base
	for i := 0; i < attempt; i++ {
		if d >= max/2 {
			return max
		}
		d *= 2
		if d > max {
			return max
		}
	}
	return d
}

func (m *Manager) acceptLoop(entryID int64, epoch uint64, ln net.Listener) {
	defer m.wg.Done()
	for {
		conn, err := ln.Accept()
		if err != nil {
			m.handleAcceptError(entryID, epoch, ln, err)
			return
		}
		m.mu.Lock()
		st, ok := m.entries[entryID]
		if m.closed || !ok || st.epoch != epoch || st.listener != ln {
			m.mu.Unlock()
			_ = conn.Close()
			return
		}
		m.conns[conn] = struct{}{}
		m.wg.Add(1)
		m.mu.Unlock()
		go m.serve(entryID, conn)
	}
}

func (m *Manager) handleAcceptError(entryID int64, epoch uint64, ln net.Listener, err error) {
	if errors.Is(err, net.ErrClosed) {
		return
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	st, ok := m.entries[entryID]
	if !ok || st.epoch != epoch || st.listener != ln {
		m.mu.Unlock()
		return
	}
	st.epoch++
	st.listener = nil
	_ = ln.Close()
	st.state = domain.ListenerError
	st.code = CodeListenerFailed
	st.errMsg = err.Error()
	st.addr = ""
	st.since = m.opts.Now()
	st.retryAttempt = 0
	m.scheduleRetryLocked(st)
	d := m.detailLocked(st)
	m.mu.Unlock()
	m.notifyChange(d)
}

func (m *Manager) serve(entryID int64, conn net.Conn) {
	defer m.wg.Done()
	defer func() {
		m.mu.Lock()
		delete(m.conns, conn)
		m.mu.Unlock()
		_ = conn.Close()
	}()
	m.handleConn(m.ctx, entryID, conn)
}

// Close stops all listeners and retry timers, closes active connections and
// waits for handler goroutines (or ctx). The bound ports are released.
func (m *Manager) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	m.cancel()
	for _, st := range m.entries {
		m.stopStateLocked(st)
		st.state = domain.ListenerStopped
		st.code = ""
		st.errMsg = ""
		st.since = m.opts.Now()
	}
	conns := make([]net.Conn, 0, len(m.conns))
	for c := range m.conns {
		conns = append(conns, c)
	}
	m.mu.Unlock()

	for _, c := range conns {
		_ = c.Close()
	}
	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// handleConn recognizes SOCKS5 (first byte 0x05) and HTTP (anything else;
// SOCKS4 0x04 is rejected by closing). It is also the hook for tests.
func (m *Manager) handleConn(ctx context.Context, entryID int64, conn net.Conn) {
	br := newConnReader(conn)
	first, err := br.Peek(1)
	if err != nil {
		return
	}
	if first[0] == socks5Version {
		m.serveSOCKS5(app.EntryProbeContext(ctx, conn), entryID, conn, br)
		return
	}
	if first[0] == socks4Version {
		// SOCKS4/SOCKS4a is not supported; close without reply.
		return
	}
	m.serveHTTP(ctx, entryID, conn, br)
}

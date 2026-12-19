package runtime

import (
	"net"
	"sync"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// EngineHandle is one engine generation with reference counting and connection
// tracking. The Manager owns one reference while the handle is active; every
// dial acquires a reference and hands it to the tracked connection, which
// releases it on Close. When the handle is retired (replaced by a new
// generation) it drains until refs and tracked connections reach zero, or the
// drain timeout fires and tracked connections are force-closed before the
// engine is closed.
//
// Why draining is mandatory: sing-box's default dialer registers every
// connection (including connections made through Outbound().DialContext) with
// the Box ConnectionManager, and Box.Close closes all of them. Closing the box
// while old connections are still in use would cut them off immediately.
type EngineHandle struct {
	spec         domain.EngineSpec
	hash         string
	engine       Engine
	drainTimeout time.Duration
	now          func() time.Time

	mu         sync.Mutex
	refs       int
	replaced   bool
	closed     bool
	conns      map[*trackedConn]struct{}
	drainTimer *time.Timer
}

func newEngineHandle(spec domain.EngineSpec, hash string, engine Engine, drainTimeout time.Duration, now func() time.Time) *EngineHandle {
	return &EngineHandle{
		spec:         spec,
		hash:         hash,
		engine:       engine,
		drainTimeout: drainTimeout,
		now:          now,
		refs:         1, // owned by the Manager while this generation is active
		conns:        make(map[*trackedConn]struct{}),
	}
}

// Hash returns the generation hash.
func (h *EngineHandle) Hash() string { return h.hash }

// Spec returns the canonical spec of the generation.
func (h *EngineHandle) Spec() domain.EngineSpec { return h.spec }

// IsClosed reports whether the engine has been closed.
func (h *EngineHandle) IsClosed() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.closed
}

// Acquire adds a reference. It returns false when the handle is already closed.
func (h *EngineHandle) Acquire() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return false
	}
	h.refs++
	return true
}

// Release drops a reference. When the handle has been retired and this was the
// last reference with no tracked connections, the engine is closed.
func (h *EngineHandle) Release() {
	h.mu.Lock()
	if h.refs > 0 {
		h.refs--
	}
	eng := h.maybeCloseLocked()
	h.mu.Unlock()
	if eng != nil {
		_ = eng.Close()
	}
}

// Track registers conn and returns a wrapper whose Close untracks it and
// releases the reference the caller acquired for this connection. If the
// handle is already closed the connection is closed immediately and the
// caller's reference is released.
//
// The caller MUST have called Acquire for this connection. Closing the
// returned net.Conn exactly once is enforced with sync.Once.
func (h *EngineHandle) Track(conn net.Conn) net.Conn {
	return h.track(conn, nil)
}

func (h *EngineHandle) track(conn net.Conn, onClose func()) net.Conn {
	if conn == nil {
		return nil
	}
	tc := &trackedConn{Conn: conn, handle: h, onClose: onClose}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		// Closing the tracked wrapper untracks (no-op on the cleared map) and
		// releases the caller's reference.
		_ = tc.Close()
		return tc
	}
	h.conns[tc] = struct{}{}
	h.mu.Unlock()
	return tc
}

func (h *EngineHandle) untrack(tc *trackedConn) {
	h.mu.Lock()
	if h.conns != nil {
		delete(h.conns, tc)
	}
	if h.refs > 0 {
		h.refs--
	}
	eng := h.maybeCloseLocked()
	h.mu.Unlock()
	if eng != nil {
		_ = eng.Close()
	}
}

// maybeCloseLocked returns the engine when the handle must close now.
func (h *EngineHandle) maybeCloseLocked() Engine {
	if h.closed || !h.replaced || h.refs > 0 || len(h.conns) > 0 {
		return nil
	}
	h.closed = true
	h.stopTimerLocked()
	return h.engine
}

func (h *EngineHandle) stopTimerLocked() {
	if h.drainTimer != nil {
		h.drainTimer.Stop()
		h.drainTimer = nil
	}
}

// retire marks the handle replaced and drops the Manager's reference. If
// references or connections remain, a drain timer starts.
func (h *EngineHandle) retire() {
	h.mu.Lock()
	if h.replaced {
		h.mu.Unlock()
		return
	}
	h.replaced = true
	if h.refs > 0 {
		h.refs--
	}
	if eng := h.maybeCloseLocked(); eng != nil {
		h.mu.Unlock()
		_ = eng.Close()
		return
	}
	if h.closed {
		h.mu.Unlock()
		return
	}
	if h.drainTimeout <= 0 {
		h.mu.Unlock()
		_ = h.forceClose()
		return
	}
	if h.drainTimer == nil {
		h.drainTimer = time.AfterFunc(h.drainTimeout, func() {
			_ = h.forceClose()
		})
	}
	h.mu.Unlock()
}

// forceClose immediately closes every tracked connection and the engine. It is
// idempotent. It is used on drain timeout and on Manager.Close.
func (h *EngineHandle) forceClose() error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	h.stopTimerLocked()
	conns := make([]*trackedConn, 0, len(h.conns))
	for tc := range h.conns {
		conns = append(conns, tc)
	}
	h.conns = nil
	eng := h.engine
	h.mu.Unlock()

	for _, tc := range conns {
		_ = tc.Close()
	}
	if eng == nil {
		return nil
	}
	return eng.Close()
}

// Close force-closes the handle. Equivalent to forceClose.
func (h *EngineHandle) Close() error { return h.forceClose() }

// Stats returns a snapshot for tests and diagnostics.
type HandleStats struct {
	Refs     int
	Conns    int
	Replaced bool
	Closed   bool
}

// Stats returns current reference/connection counters.
func (h *EngineHandle) Stats() HandleStats {
	h.mu.Lock()
	defer h.mu.Unlock()
	return HandleStats{Refs: h.refs, Conns: len(h.conns), Replaced: h.replaced, Closed: h.closed}
}

// trackedConn wraps a connection returned by an Engine and releases its
// reference when closed.
type trackedConn struct {
	net.Conn
	handle   *EngineHandle
	onClose  func()
	once     sync.Once
	closeErr error
}

// CloseWrite forwards TCP half-close to the underlying connection so relay
// layers (e.g. the entry tunnel) can propagate EOF without closing both
// directions. Wrappers must not hide this method or tunnels hang on client EOF.
func (c *trackedConn) CloseWrite() error {
	return halfCloseAny(c.Conn)
}

// halfCloseAny finds a half-close capable layer beneath wrapper chains. The
// sing-box outbound returns its own route.trackedConn wrapper (which embeds
// net.Conn and exposes Upstream() any) and that wrapper hides CloseWrite;
// without unwrapping it, half-close is a silent no-op and entry relays hang
// after client EOF.
func halfCloseAny(v any) error {
	for depth := 0; depth < 16; depth++ {
		if cw, ok := v.(interface{ CloseWrite() error }); ok {
			return cw.CloseWrite()
		}
		if up, ok := v.(interface{ Upstream() any }); ok {
			v = up.Upstream()
			continue
		}
		if up, ok := v.(interface{ Unwrap() net.Conn }); ok {
			v = up.Unwrap()
			continue
		}
		return nil
	}
	return nil
}

func (c *trackedConn) Close() error {
	c.once.Do(func() {
		c.closeErr = c.Conn.Close()
		if c.handle != nil {
			c.handle.untrack(c)
		}
		if c.onClose != nil {
			c.onClose()
		}
	})
	return c.closeErr
}

package runtime

import (
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// EngineHandle is one engine generation with reference counting and connection
// tracking. The Manager owns one reference while the handle is active; every
// dial acquires a reference and hands it to the tracked connection, which
// releases it on Close. When the handle is retired (replaced by a new
// generation) it drains until refs and tracked connections reach zero.
//
// Why draining is mandatory: sing-box's default dialer registers every
// connection (including connections made through Outbound().DialContext) with
// the Box ConnectionManager, and Box.Close closes all of them. Closing the box
// while old connections are still in use would cut them off immediately.
//
// Retirement never cuts a connection that is still transferring data. The
// drain timeout only reclaims connections that have been idle (no successful
// read or write) for the full timeout, so a long-lived stream survives any
// number of engine rebuilds while an idle tunnel cannot pin a retired
// generation forever. A retired generation whose only remaining references are
// in-flight dials (no tracked connection yet) is force-closed once the timeout
// expires, so a stuck dial cannot pin it either. Manager.Close still
// force-closes the active generation and its connections.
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
	tc.lastActivity.Store(h.now().UnixNano())
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		// Closing the tracked wrapper untracks (no-op on the cleared map) and
		// releases the caller's reference.
		_ = tc.Close()
		return tc
	}
	h.conns[tc] = struct{}{}
	if h.replaced {
		// A dial that acquired this generation before it was replaced can
		// still finish afterwards; make sure the drain check covers it.
		h.ensureDrainTimerLocked()
	}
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

// ensureDrainTimerLocked arms the drain check for a retired handle when it is
// not already armed. The check runs one drain timeout later and re-arms itself
// for the remaining connections, so one timer is always enough.
func (h *EngineHandle) ensureDrainTimerLocked() {
	if h.closed || !h.replaced || h.drainTimer != nil {
		return
	}
	h.drainTimer = time.AfterFunc(h.drainTimeout, h.drainTick)
}

// retire marks the handle replaced and drops the Manager's reference. If
// references or connections remain, the handle drains: active connections are
// left to finish, and the drain check reclaims only connections that stay idle
// for the full drain timeout.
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
	h.ensureDrainTimerLocked()
	h.mu.Unlock()
}

// drainTick is the drain timer callback for a retired generation. It closes
// connections that have been idle for the full drain timeout and re-arms for
// the earliest remaining idle deadline while active connections keep
// transferring data. When no tracked connection exists but in-flight dial
// references remain, it force-closes the generation so a stuck dial cannot pin
// it forever.
func (h *EngineHandle) drainTick() {
	h.mu.Lock()
	if h.closed || !h.replaced {
		h.mu.Unlock()
		return
	}
	h.drainTimer = nil
	now := h.now()
	idle := make([]*trackedConn, 0, len(h.conns))
	var next time.Duration
	for tc := range h.conns {
		remaining := tc.lastActivityTime().Add(h.drainTimeout).Sub(now)
		if remaining <= 0 {
			idle = append(idle, tc)
			continue
		}
		if next == 0 || remaining < next {
			next = remaining
		}
	}
	if len(h.conns) == 0 {
		if h.refs > 0 {
			// Only in-flight dials keep this generation alive. They have not
			// carried data yet, so aborting them is safe and keeps a stuck
			// dial from pinning the retired engine forever.
			h.mu.Unlock()
			_ = h.forceClose()
			return
		}
		eng := h.maybeCloseLocked()
		h.mu.Unlock()
		if eng != nil {
			_ = eng.Close()
		}
		return
	}
	// Re-arm before closing: closing the last connection can close the engine
	// (maybeCloseLocked stops this timer). An active connection keeps the
	// generation alive until its own idle deadline. When every tracked
	// connection is idle but an in-flight dial reference remains, re-arm so
	// the next tick sees the connection-less generation and aborts the dials.
	if next > 0 {
		h.drainTimer = time.AfterFunc(next, h.drainTick)
	} else if h.refs > len(h.conns) {
		h.drainTimer = time.AfterFunc(h.drainTimeout, h.drainTick)
	}
	h.mu.Unlock()
	for _, tc := range idle {
		_ = tc.Close()
	}
}

// forceClose immediately closes every tracked connection and the engine. It is
// idempotent. It is used on Manager.Close and when only in-flight dials keep a
// retired generation alive past the drain timeout.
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
	handle       *EngineHandle
	onClose      func()
	lastActivity atomic.Int64
	once         sync.Once
	closeErr     error
}

// Read forwards to the underlying connection and records data activity so a
// retired generation can tell a connection that is still transferring data
// from one that has gone idle.
func (c *trackedConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.touch()
	}
	return n, err
}

// Write forwards to the underlying connection and records data activity.
func (c *trackedConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 {
		c.touch()
	}
	return n, err
}

// touch records the current time as the last data activity of the connection.
func (c *trackedConn) touch() {
	if c.handle != nil {
		c.lastActivity.Store(c.handle.now().UnixNano())
	}
}

// lastActivityTime returns the time of the last successful read or write.
func (c *trackedConn) lastActivityTime() time.Time {
	return time.Unix(0, c.lastActivity.Load())
}

// CloseWrite forwards TCP half-close to the underlying connection so relay
// layers (e.g., the entry tunnel) can propagate EOF without closing both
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

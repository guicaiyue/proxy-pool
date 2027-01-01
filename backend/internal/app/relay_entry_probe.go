package app

import (
	"context"
	"net"
	"net/netip"
	"sync"
)

type entryProbeSocket struct{ client, listener netip.AddrPort }
type entryProbeContextKey struct{}

var entryProbeSockets sync.Map // entryProbeSocket -> *byte registration token

// RegisterEntryProbe bridges the context lost across the probe's real SOCKS5
// socket. Trust only the kernel-reported TCP endpoints, not protocol bytes
// (which any client could send). Register before writing the SOCKS greeting;
// unregister once the handshake has finished or failed.
func RegisterEntryProbe(conn net.Conn) func() {
	client, listener := entryProbeAddr(conn.LocalAddr()), entryProbeAddr(conn.RemoteAddr())
	if !client.IsValid() || !listener.IsValid() {
		return func() {}
	}
	key := entryProbeSocket{client: client, listener: listener}
	token := new(byte)
	entryProbeSockets.Store(key, token)
	return func() { entryProbeSockets.CompareAndDelete(key, token) }
}

// EntryProbeContext marks an accepted socket if it belongs to an in-process
// entry probe. The listener calls it after reading the first SOCKS5 byte to
// avoid racing registration with TCP accept.
func EntryProbeContext(ctx context.Context, conn net.Conn) context.Context {
	key := entryProbeSocket{client: entryProbeAddr(conn.RemoteAddr()), listener: entryProbeAddr(conn.LocalAddr())}
	if _, ok := entryProbeSockets.Load(key); ok {
		return context.WithValue(ctx, entryProbeContextKey{}, true)
	}
	return ctx
}

// IsEntryProbe reports whether the dial originated from an entry self-test.
func IsEntryProbe(ctx context.Context) bool {
	marked, _ := ctx.Value(entryProbeContextKey{}).(bool)
	return marked
}

func entryProbeAddr(addr net.Addr) netip.AddrPort {
	if tcp, ok := addr.(*net.TCPAddr); ok {
		ap := tcp.AddrPort()
		return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
	}
	return netip.AddrPort{}
}

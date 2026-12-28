package entry

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"syscall"
)

const (
	socks4Version = 0x04
	socks5Version = 0x05

	socks5MethodNoAuth       = 0x00
	socks5MethodUserPass     = 0x02
	socks5MethodNoAcceptable = 0xff

	socks5CmdConnect = 0x01

	socks5ReplySuccess              = 0x00
	socks5ReplyGeneralFailure       = 0x01
	socks5ReplyNotAllowed           = 0x02
	socks5ReplyNetworkUnreachable   = 0x03
	socks5ReplyHostUnreachable      = 0x04
	socks5ReplyConnectionRefused    = 0x05
	socks5ReplyTTLExpired           = 0x06
	socks5ReplyCommandNotSupported  = 0x07
	socks5ReplyAddrTypeNotSupported = 0x08

	socks5ATYPIPv4   = 0x01
	socks5ATYPDomain = 0x03
	socks5ATYPIPv6   = 0x04

	socks5AuthVersion = 0x01

	defaultConnectPort = 443
)

var errUnsupportedAddressType = errors.New("entry: unsupported address type")

func newConnReader(conn net.Conn) *bufio.Reader {
	return bufio.NewReaderSize(conn, 4096)
}

func entryAuthInfo(policy PolicyView, entryID int64) (exists, hasAccounts bool) {
	if policy == nil {
		return false, false
	}
	return policy.EntryAuth(entryID)
}

// verifyPassword compares the supplied password against the expected one in
// constant time (SHA-256 digests make the comparison length-independent). The
// expected password is read from the live policy per attempt.
func verifyPassword(policy PolicyView, entryID int64, username, password string) bool {
	var expected string
	var ok bool
	if policy != nil {
		expected, ok = policy.AccountPassword(entryID, username)
	}
	supplied := sha256.Sum256([]byte(password))
	want := sha256.Sum256([]byte(expected))
	match := subtle.ConstantTimeCompare(supplied[:], want[:]) == 1
	return ok && match
}

// ---------------------------------------------------------------------------
// SOCKS5
// ---------------------------------------------------------------------------

func (m *Manager) serveSOCKS5(ctx context.Context, entryID int64, conn net.Conn, br *bufio.Reader) {
	exists, hasAccounts := entryAuthInfo(m.policy, entryID)
	if !exists {
		return
	}
	ver, err := br.ReadByte()
	if err != nil || ver != socks5Version {
		return
	}
	nMethods, err := br.ReadByte()
	if err != nil {
		return
	}
	methods := make([]byte, int(nMethods))
	if _, err := io.ReadFull(br, methods); err != nil {
		return
	}
	hasNoAuth := bytes.IndexByte(methods, socks5MethodNoAuth) >= 0
	hasUserPass := bytes.IndexByte(methods, socks5MethodUserPass) >= 0

	username := ""
	if hasAccounts {
		// An entry with accounts prefers the username/password method when
		// the client offers it, so a client configured with credentials is
		// authenticated even when it also offers no-auth. A client that only
		// offers no-auth is accepted anonymously.
		switch {
		case hasUserPass:
			if err := writeAll(conn, []byte{socks5Version, socks5MethodUserPass}); err != nil {
				return
			}
			user, pass, err := readUserPassAuth(br)
			if err != nil {
				return
			}
			username = user
			if !verifyPassword(m.policy, entryID, username, pass) {
				_ = writeAll(conn, []byte{socks5AuthVersion, 0x01})
				m.notifyError(entryID, errors.New("socks5 authentication failed"))
				return
			}
			if err := writeAll(conn, []byte{socks5AuthVersion, 0x00}); err != nil {
				return
			}
		case hasNoAuth:
			if err := writeAll(conn, []byte{socks5Version, socks5MethodNoAuth}); err != nil {
				return
			}
		default:
			_ = writeAll(conn, []byte{socks5Version, socks5MethodNoAcceptable})
			return
		}
	} else {
		// No accounts: anonymous access, credentials are ignored. The client
		// may offer either method; no-auth is preferred when both are offered.
		switch {
		case hasNoAuth:
			if err := writeAll(conn, []byte{socks5Version, socks5MethodNoAuth}); err != nil {
				return
			}
		case hasUserPass:
			if err := writeAll(conn, []byte{socks5Version, socks5MethodUserPass}); err != nil {
				return
			}
			if _, _, err := readUserPassAuth(br); err != nil {
				return
			}
			if err := writeAll(conn, []byte{socks5AuthVersion, 0x00}); err != nil {
				return
			}
		default:
			_ = writeAll(conn, []byte{socks5Version, socks5MethodNoAcceptable})
			return
		}
	}

	// Request header: VER CMD RSV ATYP.
	hdr := make([]byte, 4)
	if _, err := io.ReadFull(br, hdr); err != nil {
		return
	}
	if hdr[0] != socks5Version {
		return
	}
	cmd := hdr[1]
	atyp := hdr[3]
	if cmd != socks5CmdConnect {
		// BIND (0x02), UDP ASSOCIATE (0x03) and unknown commands are rejected
		// explicitly with "command not supported".
		_ = writeSOCKS5Reply(conn, socks5ReplyCommandNotSupported)
		m.notifyError(entryID, fmt.Errorf("socks5 unsupported command 0x%02x", cmd))
		return
	}
	host, err := readSOCKS5Addr(br, atyp)
	if err != nil {
		if errors.Is(err, errUnsupportedAddressType) {
			_ = writeSOCKS5Reply(conn, socks5ReplyAddrTypeNotSupported)
		} else {
			_ = writeSOCKS5Reply(conn, socks5ReplyGeneralFailure)
		}
		return
	}
	portBuf := make([]byte, 2)
	if _, err := io.ReadFull(br, portBuf); err != nil {
		return
	}
	port := binary.BigEndian.Uint16(portBuf)

	if m.dial == nil {
		_ = writeSOCKS5Reply(conn, socks5ReplyGeneralFailure)
		return
	}
	result, err := m.dial(ctx, entryID, username, "tcp", host, port)
	if err != nil {
		_ = writeSOCKS5Reply(conn, socks5ReplyForDialError(err))
		m.notifyError(entryID, err)
		return
	}
	rec := m.registerConn(entryID, conn, username, "socks5", host, port, result)
	defer m.finishConn(rec, nil)
	if err := writeSOCKS5Reply(conn, socks5ReplySuccess); err != nil {
		return
	}
	relay(conn, br, rec.wrapped)
}

func readUserPassAuth(br *bufio.Reader) (username, password string, err error) {
	ver, err := br.ReadByte()
	if err != nil {
		return "", "", err
	}
	if ver != socks5AuthVersion {
		return "", "", fmt.Errorf("entry: bad socks5 auth version %d", ver)
	}
	ulen, err := br.ReadByte()
	if err != nil {
		return "", "", err
	}
	ubuf := make([]byte, int(ulen))
	if _, err := io.ReadFull(br, ubuf); err != nil {
		return "", "", err
	}
	plen, err := br.ReadByte()
	if err != nil {
		return "", "", err
	}
	pbuf := make([]byte, int(plen))
	if _, err := io.ReadFull(br, pbuf); err != nil {
		return "", "", err
	}
	return string(ubuf), string(pbuf), nil
}

func readSOCKS5Addr(br *bufio.Reader, atyp byte) (string, error) {
	switch atyp {
	case socks5ATYPIPv4:
		b := make([]byte, 4)
		if _, err := io.ReadFull(br, b); err != nil {
			return "", err
		}
		return net.IP(b).String(), nil
	case socks5ATYPIPv6:
		b := make([]byte, 16)
		if _, err := io.ReadFull(br, b); err != nil {
			return "", err
		}
		return net.IP(b).String(), nil
	case socks5ATYPDomain:
		l, err := br.ReadByte()
		if err != nil {
			return "", err
		}
		if l == 0 {
			return "", errors.New("entry: empty domain")
		}
		b := make([]byte, int(l))
		if _, err := io.ReadFull(br, b); err != nil {
			return "", err
		}
		return string(b), nil
	default:
		return "", errUnsupportedAddressType
	}
}

func writeSOCKS5Reply(conn net.Conn, code byte) error {
	// BND.ADDR/BND.PORT are not meaningful for CONNECT; 0.0.0.0:0 is standard.
	return writeAll(conn, []byte{socks5Version, code, 0x00, socks5ATYPIPv4, 0, 0, 0, 0, 0, 0})
}

func socks5ReplyForDialError(err error) byte {
	switch {
	case errors.Is(err, syscall.ECONNREFUSED):
		return socks5ReplyConnectionRefused
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return socks5ReplyTTLExpired
	case errors.Is(err, syscall.ENETUNREACH):
		return socks5ReplyNetworkUnreachable
	case errors.Is(err, syscall.EHOSTUNREACH):
		return socks5ReplyHostUnreachable
	default:
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			return socks5ReplyTTLExpired
		}
		return socks5ReplyGeneralFailure
	}
}

func writeAll(conn net.Conn, b []byte) error {
	_, err := conn.Write(b)
	return err
}

// ---------------------------------------------------------------------------
// HTTP CONNECT
// ---------------------------------------------------------------------------

func (m *Manager) serveHTTP(ctx context.Context, entryID int64, conn net.Conn, br *bufio.Reader) {
	exists, hasAccounts := entryAuthInfo(m.policy, entryID)
	if !exists {
		return
	}
	req, err := http.ReadRequest(br)
	if err != nil {
		writeHTTPStatus(conn, http.StatusBadRequest, "Bad Request", "malformed HTTP request", nil)
		return
	}
	if req.Method != http.MethodConnect {
		// This mixed listener supports HTTP CONNECT only.
		writeHTTPStatus(conn, http.StatusMethodNotAllowed, "Method Not Allowed", "only CONNECT is supported",
			map[string]string{"Allow": "CONNECT"})
		m.notifyError(entryID, fmt.Errorf("http method %s not allowed", req.Method))
		return
	}
	username := ""
	// HTTP CONNECT: credentials are checked only when the client sends
	// Proxy-Authorization; a request without it is anonymous. An entry with no
	// accounts ignores supplied credentials entirely.
	if authValues := req.Header.Values("Proxy-Authorization"); hasAccounts && len(authValues) > 0 {
		user, pass, ok := parseProxyBasicAuth(authValues[0])
		if !ok || !verifyPassword(m.policy, entryID, user, pass) {
			writeHTTPStatus(conn, http.StatusProxyAuthRequired, "Proxy Authentication Required", "authentication required",
				map[string]string{"Proxy-Authenticate": `Basic realm="proxy-pool"`})
			m.notifyError(entryID, errors.New("http proxy authentication failed"))
			return
		}
		username = user
	}
	authority := req.RequestURI
	if req.URL != nil && req.URL.Host != "" {
		authority = req.URL.Host
	}
	if authority == "" {
		authority = req.Host
	}
	host, port, err := splitAuthority(authority, defaultConnectPort)
	if err != nil {
		writeHTTPStatus(conn, http.StatusBadRequest, "Bad Request", "invalid CONNECT authority", nil)
		return
	}
	if m.dial == nil {
		writeHTTPStatus(conn, http.StatusBadGateway, "Bad Gateway", "", nil)
		return
	}
	result, err := m.dial(ctx, entryID, username, "tcp", host, port)
	if err != nil {
		writeHTTPStatus(conn, http.StatusBadGateway, "Bad Gateway", "", nil)
		m.notifyError(entryID, err)
		return
	}
	rec := m.registerConn(entryID, conn, username, "http", host, port, result)
	defer m.finishConn(rec, nil)
	if _, err := io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
		return
	}
	relay(conn, br, rec.wrapped)
}

func parseProxyBasicAuth(value string) (username, password string, ok bool) {
	const prefix = "basic "
	if len(value) < len(prefix) || !strings.EqualFold(value[:len(prefix)], prefix) {
		return "", "", false
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(value[len(prefix):]))
	if err != nil {
		return "", "", false
	}
	i := bytes.IndexByte(decoded, ':')
	if i < 0 {
		return "", "", false
	}
	return string(decoded[:i]), string(decoded[i+1:]), true
}

func splitAuthority(authority string, defaultPort uint16) (string, uint16, error) {
	if authority == "" {
		return "", 0, errors.New("entry: empty authority")
	}
	if host, portStr, err := net.SplitHostPort(authority); err == nil {
		if host == "" {
			return "", 0, errors.New("entry: empty host")
		}
		p, perr := strconv.ParseUint(portStr, 10, 16)
		if perr != nil || p == 0 {
			return "", 0, errors.New("entry: invalid port")
		}
		return host, uint16(p), nil
	}
	host := authority
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
	}
	if host == "" || strings.ContainsAny(host, " /\\\t\r\n") {
		return "", 0, errors.New("entry: invalid authority")
	}
	return host, defaultPort, nil
}

func writeHTTPStatus(conn net.Conn, status int, text, body string, headers map[string]string) {
	var b strings.Builder
	fmt.Fprintf(&b, "HTTP/1.1 %d %s\r\n", status, text)
	hasConn := false
	for k := range headers {
		if strings.EqualFold(k, "Connection") {
			hasConn = true
		}
	}
	if body != "" {
		fmt.Fprintf(&b, "Content-Type: text/plain; charset=utf-8\r\nContent-Length: %d\r\n", len(body))
	}
	for k, v := range headers {
		fmt.Fprintf(&b, "%s: %s\r\n", k, v)
	}
	if !hasConn {
		b.WriteString("Connection: close\r\n")
	}
	b.WriteString("\r\n")
	b.WriteString(body)
	_ = writeAll(conn, []byte(b.String()))
}

// ---------------------------------------------------------------------------
// Relay
// ---------------------------------------------------------------------------

// relay copies bytes both ways, half-closing each side on EOF. The caller
// closes both connections when relay returns.
func relay(client net.Conn, clientReader io.Reader, remote net.Conn) {
	done := make(chan struct{}, 2)
	go func() {
		_, _ = io.Copy(remote, clientReader)
		closeWrite(remote)
		done <- struct{}{}
	}()
	go func() {
		_, _ = io.Copy(client, remote)
		closeWrite(client)
		done <- struct{}{}
	}()
	<-done
	<-done
}

// closeWrite propagates EOF to the far side. If no layer supports half-close
// it falls back to a full close so the opposite copy cannot hang forever.
func closeWrite(c net.Conn) {
	var v any = c
	for depth := 0; depth < 16; depth++ {
		if cw, ok := v.(interface{ CloseWrite() error }); ok {
			_ = cw.CloseWrite()
			return
		}
		if up, ok := v.(interface{ Upstream() any }); ok {
			v = up.Upstream()
			continue
		}
		if up, ok := v.(interface{ Unwrap() net.Conn }); ok {
			v = up.Unwrap()
			continue
		}
		break
	}
	_ = c.Close()
}

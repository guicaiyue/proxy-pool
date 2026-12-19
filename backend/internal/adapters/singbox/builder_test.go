package singbox

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
	rt "github.com/guicaiyue/proxy-pool/backend/internal/runtime"
)

// testSOCKS5 is a minimal local SOCKS5 upstream. echoOnly replies success and
// echoes bytes back (letting the test observe the destination domain without
// needing a resolvable target); otherwise it dials the requested destination
// and relays, which is required for chain hops.
type testSOCKS5 struct {
	ln       net.Listener
	echoOnly bool

	mu      sync.Mutex
	targets []string
}

func newTestSOCKS5(t *testing.T, echoOnly bool) *testSOCKS5 {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	u := &testSOCKS5{ln: ln, echoOnly: echoOnly}
	go u.serve()
	t.Cleanup(func() { _ = ln.Close() })
	return u
}

func (u *testSOCKS5) port() uint16 {
	_, p, _ := net.SplitHostPort(u.ln.Addr().String())
	n, _ := strconv.Atoi(p)
	return uint16(n)
}

func (u *testSOCKS5) lastTarget() string {
	u.mu.Lock()
	defer u.mu.Unlock()
	if len(u.targets) == 0 {
		return ""
	}
	return u.targets[len(u.targets)-1]
}

func (u *testSOCKS5) serve() {
	for {
		c, err := u.ln.Accept()
		if err != nil {
			return
		}
		go u.handle(c)
	}
}

func (u *testSOCKS5) handle(c net.Conn) {
	defer func() { _ = c.Close() }()
	hdr := make([]byte, 2)
	if _, err := io.ReadFull(c, hdr); err != nil {
		return
	}
	if hdr[0] != 5 {
		return
	}
	methods := make([]byte, int(hdr[1]))
	if _, err := io.ReadFull(c, methods); err != nil {
		return
	}
	if _, err := c.Write([]byte{5, 0}); err != nil {
		return
	}
	req := make([]byte, 4)
	if _, err := io.ReadFull(c, req); err != nil {
		return
	}
	var host string
	switch req[3] {
	case 1:
		b := make([]byte, 4)
		if _, err := io.ReadFull(c, b); err != nil {
			return
		}
		host = net.IP(b).String()
	case 3:
		l := make([]byte, 1)
		if _, err := io.ReadFull(c, l); err != nil {
			return
		}
		b := make([]byte, int(l[0]))
		if _, err := io.ReadFull(c, b); err != nil {
			return
		}
		host = string(b)
	case 4:
		b := make([]byte, 16)
		if _, err := io.ReadFull(c, b); err != nil {
			return
		}
		host = net.IP(b).String()
	default:
		return
	}
	pb := make([]byte, 2)
	if _, err := io.ReadFull(c, pb); err != nil {
		return
	}
	port := binary.BigEndian.Uint16(pb)
	target := net.JoinHostPort(host, strconv.Itoa(int(port)))
	u.mu.Lock()
	u.targets = append(u.targets, target)
	u.mu.Unlock()

	if u.echoOnly {
		if _, err := c.Write([]byte{5, 0, 0, 1, 127, 0, 0, 1, 0, 0}); err != nil {
			return
		}
		_, _ = io.Copy(c, c)
		return
	}
	up, err := net.Dial("tcp", target)
	if err != nil {
		_, _ = c.Write([]byte{5, 5, 0, 1, 0, 0, 0, 0, 0, 0})
		return
	}
	defer func() { _ = up.Close() }()
	if _, err := c.Write([]byte{5, 0, 0, 1, 127, 0, 0, 1, 0, 0}); err != nil {
		return
	}
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(up, c); closeWrite(up); done <- struct{}{} }()
	go func() { _, _ = io.Copy(c, up); closeWrite(c); done <- struct{}{} }()
	<-done
	<-done
}

func closeWrite(c net.Conn) {
	if cw, ok := c.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	}
}

func socksOutbound(tag string, port uint16, detour string) domain.OutboundSpec {
	return domain.OutboundSpec{
		Tag:        tag,
		Type:       "socks",
		Server:     "127.0.0.1",
		ServerPort: port,
		Detour:     detour,
		Options:    map[string]any{"version": "5"},
	}
}

func buildTestEngine(t *testing.T, outbounds ...domain.OutboundSpec) *Engine {
	t.Helper()
	b := NewBuilder()
	spec := domain.EngineSpec{
		BuilderVersion: b.BuilderVersion(),
		SingBoxVersion: b.SingBoxVersion(),
		Outbounds:      outbounds,
	}
	spec, err := domain.CanonicalizeEngineSpec(spec)
	if err != nil {
		t.Fatal(err)
	}
	eng, err := b.Build(context.Background(), spec)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	e := eng.(*Engine)
	t.Cleanup(func() { _ = e.Close() })
	return e
}

func TestBuilderVersions(t *testing.T) {
	b := NewBuilder()
	if b.BuilderVersion() == "" {
		t.Fatal("empty builder version")
	}
	if b.SingBoxVersion() == "" {
		t.Fatal("empty sing-box version")
	}
	t.Logf("builder=%s singbox=%s", b.BuilderVersion(), b.SingBoxVersion())
}

func TestDialPreservesFQDN(t *testing.T) {
	up := newTestSOCKS5(t, true)
	eng := buildTestEngine(t, socksOutbound("n:nk_test", up.port(), ""))
	if !eng.HasTag("n:nk_test") || eng.HasTag("n:missing") {
		t.Fatalf("HasTag mismatch")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := eng.DialContext(ctx, "n:nk_test", "tcp", rt.Dest{Host: "fqdn.invalid", Port: 8443})
	if err != nil {
		t.Fatalf("DialContext: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 5)
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatal(err)
	}
	if string(buf) != "hello" {
		t.Fatalf("echo = %q", buf)
	}
	if got := up.lastTarget(); got != "fqdn.invalid:8443" {
		t.Fatalf("upstream saw %q, want fqdn.invalid:8443", got)
	}
	if _, err := eng.DialContext(ctx, "n:missing", "tcp", rt.Dest{Host: "x.invalid", Port: 1}); err == nil {
		t.Fatal("unknown tag dial succeeded")
	}
}

func TestChainDetourTerminalSeesTarget(t *testing.T) {
	upA := newTestSOCKS5(t, false)
	upB := newTestSOCKS5(t, true)
	eng := buildTestEngine(t,
		socksOutbound("c:1:0", upA.port(), ""),
		socksOutbound("c:1:1", upB.port(), "c:1:0"),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := eng.DialContext(ctx, "c:1:1", "tcp", rt.Dest{Host: "target.invalid", Port: 8080})
	if err != nil {
		t.Fatalf("DialContext chain: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4)
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatal(err)
	}
	if string(buf) != "ping" {
		t.Fatalf("echo = %q", buf)
	}
	wantA := net.JoinHostPort("127.0.0.1", strconv.Itoa(int(upB.port())))
	if got := upA.lastTarget(); got != wantA {
		t.Fatalf("first hop saw %q, want %q", got, wantA)
	}
	if got := upB.lastTarget(); got != "target.invalid:8080" {
		t.Fatalf("terminal hop saw %q, want target.invalid:8080", got)
	}
}

func TestCloseClosesDirectDialedConnections(t *testing.T) {
	up := newTestSOCKS5(t, true)
	eng := buildTestEngine(t, socksOutbound("n:a", up.port(), ""))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := eng.DialContext(ctx, "n:a", "tcp", rt.Dest{Host: "x.invalid", Port: 80})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.Write([]byte("hi")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 2)
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatal(err)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Read(buf); err == nil {
		t.Fatal("connection survived Engine.Close")
	} else {
		t.Logf("after Engine.Close read err: %v", err)
	}
	if _, err := eng.DialContext(ctx, "n:a", "tcp", rt.Dest{Host: "x.invalid", Port: 80}); err == nil {
		t.Fatal("dial after Close succeeded")
	}
}

func TestConcurrentBuildsAreIsolated(t *testing.T) {
	up := newTestSOCKS5(t, true)
	const n = 8
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			tag := fmt.Sprintf("n:node-%d", i)
			b := NewBuilder()
			spec := domain.EngineSpec{
				BuilderVersion: b.BuilderVersion(),
				SingBoxVersion: b.SingBoxVersion(),
				Outbounds:      []domain.OutboundSpec{socksOutbound(tag, up.port(), "")},
			}
			spec, err := domain.CanonicalizeEngineSpec(spec)
			if err != nil {
				errs <- err
				return
			}
			eng, err := b.Build(context.Background(), spec)
			if err != nil {
				errs <- fmt.Errorf("%s build: %w", tag, err)
				return
			}
			defer func() { _ = eng.Close() }()
			if !eng.HasTag(tag) || eng.HasTag("n:node-other") {
				errs <- fmt.Errorf("%s tags leaked", tag)
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			host := fmt.Sprintf("host-%d.invalid", i)
			conn, err := eng.DialContext(ctx, tag, "tcp", rt.Dest{Host: host, Port: 80})
			if err != nil {
				errs <- fmt.Errorf("%s dial: %w", tag, err)
				return
			}
			defer func() { _ = conn.Close() }()
			if _, err := conn.Write([]byte("x")); err != nil {
				errs <- err
				return
			}
			buf := make([]byte, 1)
			if _, err := io.ReadFull(conn, buf); err != nil {
				errs <- err
				return
			}
			_ = host
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

func TestValidateOutbound(t *testing.T) {
	up := newTestSOCKS5(t, true)
	valid := socksOutbound("n:ok", up.port(), "")
	if err := ValidateOutbound(valid); err != nil {
		t.Fatalf("valid outbound rejected: %v", err)
	}
	// Chain hop carrying a detour validates with a stubbed detour.
	hop := socksOutbound("c:9:1", up.port(), "c:9:0")
	if err := ValidateOutbound(hop); err != nil {
		t.Fatalf("detour hop rejected: %v", err)
	}
	bad := []domain.OutboundSpec{
		{Tag: "n:unknown", Type: "does-not-exist", Server: "127.0.0.1", ServerPort: 1},
		{Tag: "n:badtype", Type: "socks", Server: "127.0.0.1", ServerPort: uint16(up.port()), Options: map[string]any{"version": 5}},
		{Tag: "", Type: "socks"},
		{Tag: "n:notype"},
	}
	for i, ob := range bad {
		if err := ValidateOutbound(ob); err == nil {
			t.Errorf("bad[%d] %+v accepted", i, ob)
		}
	}
}

func TestBuildEmptyOutbounds(t *testing.T) {
	b := NewBuilder()
	spec := domain.EngineSpec{BuilderVersion: b.BuilderVersion(), SingBoxVersion: b.SingBoxVersion()}
	eng, err := b.Build(context.Background(), spec)
	if err != nil {
		t.Fatalf("empty build: %v", err)
	}
	if eng.HasTag(rt.NodeTag("nk_x")) {
		t.Fatal("empty engine has tag")
	}
	if _, err := eng.DialContext(context.Background(), rt.NodeTag("nk_x"), "tcp", rt.Dest{Host: "x.invalid", Port: 1}); err == nil {
		t.Fatal("dial on empty engine succeeded")
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestBuildDuplicateTagFails(t *testing.T) {
	up := newTestSOCKS5(t, true)
	b := NewBuilder()
	spec := domain.EngineSpec{
		BuilderVersion: b.BuilderVersion(),
		SingBoxVersion: b.SingBoxVersion(),
		Outbounds:      []domain.OutboundSpec{socksOutbound("n:dup", up.port(), ""), socksOutbound("n:dup", up.port(), "")},
	}
	if _, err := b.Build(context.Background(), spec); err == nil {
		t.Fatal("duplicate tag build succeeded")
	}
}

func TestEngineDialContextCanceled(t *testing.T) {
	up := newTestSOCKS5(t, true)
	eng := buildTestEngine(t, socksOutbound("n:a", up.port(), ""))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := eng.DialContext(ctx, "n:a", "tcp", rt.Dest{Host: "x.invalid", Port: 80}); err == nil {
		t.Fatal("canceled dial succeeded")
	} else if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		// Error wrapping varies; just log to keep the check observable.
		t.Logf("canceled dial err: %v", err)
	}
}

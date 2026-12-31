package singbox

import (
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
	rt "github.com/guicaiyue/proxy-pool/backend/internal/runtime"
)

// sharedSOCKSTargets returns a snapshot of every SOCKS5 CONNECT target a
// testSOCKS5 has seen so far.
func sharedSOCKSTargets(u *testSOCKS5) []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]string(nil), u.targets...)
}

func sharedCountTarget(targets []string, want string) int {
	n := 0
	for _, t := range targets {
		if t == want {
			n++
		}
	}
	return n
}

// sharedBuildEngine builds an Engine directly from spec.Outbounds without
// CanonicalizeEngineSpec, so tests can control outbound slice order.
func sharedBuildEngine(t *testing.T, outbounds ...domain.OutboundSpec) *Engine {
	t.Helper()
	b := NewBuilder()
	eng, err := b.Build(context.Background(), domain.EngineSpec{
		BuilderVersion: b.BuilderVersion(),
		SingBoxVersion: b.SingBoxVersion(),
		Outbounds:      outbounds,
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	e := eng.(*Engine)
	t.Cleanup(func() { _ = e.Close() })
	return e
}

// sharedDialEcho dials dest via tag, checks one payload round trip and returns
// the still-open connection (with its deadline reset to zero).
func sharedDialEcho(ctx context.Context, eng *Engine, tag string, dest rt.Dest, payload string) (net.Conn, error) {
	conn, err := eng.DialContext(ctx, tag, "tcp", dest)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", tag, err)
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.WriteString(conn, payload); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("%s write %q: %w", tag, payload, err)
	}
	buf := make([]byte, len(payload))
	if _, err := io.ReadFull(conn, buf); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("%s read for %q: %w", tag, payload, err)
	}
	if string(buf) != payload {
		_ = conn.Close()
		return nil, fmt.Errorf("%s echo = %q, want own payload %q", tag, buf, payload)
	}
	_ = conn.SetDeadline(time.Time{})
	return conn, nil
}

func TestSharedDetourManyLandings(t *testing.T) {
	relay := newTestSOCKS5(t, false)
	const n = 8
	landings := make([]*testSOCKS5, n)
	specs := make([]domain.OutboundSpec, 0, n+1)
	// Put landings BEFORE the relay they detour to: sing-box resolves detour
	// tags lazily and sorts dependencies itself, so slice order must not matter.
	for i := 0; i < n; i++ {
		landings[i] = newTestSOCKS5(t, true)
		tag := fmt.Sprintf("p:L%d", i+1)
		specs = append(specs, socksOutbound(tag, landings[i].port(), "n:relay"))
	}
	specs = append(specs, socksOutbound("n:relay", relay.port(), ""))
	eng := sharedBuildEngine(t, specs...)

	if !eng.HasTag("n:relay") {
		t.Fatal("engine missing n:relay")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	relaySaw := make(map[string]int)
	for i := 0; i < n; i++ {
		tag := fmt.Sprintf("p:L%d", i+1)
		if !eng.HasTag(tag) {
			t.Fatalf("engine missing %s", tag)
		}
		dest := rt.Dest{Host: fmt.Sprintf("landing-%d.example.invalid", i+1), Port: uint16(8000 + i)}
		conn, err := sharedDialEcho(ctx, eng, tag, dest, fmt.Sprintf("hello-from-%s", tag))
		if err != nil {
			t.Fatalf("landing %d: %v", i, err)
		}
		_ = conn.Close()

		landingTargets := sharedSOCKSTargets(landings[i])
		wantLanding := net.JoinHostPort(dest.Host, strconv.Itoa(int(dest.Port)))
		if sharedCountTarget(landingTargets, wantLanding) != 1 {
			t.Fatalf("landing %s saw targets %v, want exactly one %s", tag, landingTargets, wantLanding)
		}
		relaySaw[net.JoinHostPort("127.0.0.1", strconv.Itoa(int(landings[i].port())))] = 1
	}

	allRelayTargets := sharedSOCKSTargets(relay)
	if len(allRelayTargets) != n {
		t.Fatalf("relay saw %d connections %v, want %d (one per landing dial)", len(allRelayTargets), allRelayTargets, n)
	}
	for addr, wantCount := range relaySaw {
		if got := sharedCountTarget(allRelayTargets, addr); got != wantCount {
			t.Fatalf("relay saw landing address %s %d times, want %d (all relay targets: %v)", addr, got, wantCount, allRelayTargets)
		}
	}
}

func TestSharedDetourConcurrent(t *testing.T) {
	relay := newTestSOCKS5(t, false)
	const numLandings = 8
	landings := make([]*testSOCKS5, numLandings)
	specs := make([]domain.OutboundSpec, 0, numLandings+1)
	for i := 0; i < numLandings; i++ {
		landings[i] = newTestSOCKS5(t, true)
		specs = append(specs, socksOutbound(fmt.Sprintf("p:L%d", i+1), landings[i].port(), "n:relay"))
	}
	specs = append(specs, socksOutbound("n:relay", relay.port(), ""))
	eng := sharedBuildEngine(t, specs...)

	// Raw TCP echo target for direct dials through n:relay.
	directEchoPort := startLabEcho(t)
	const (
		landingWorkers = 16
		directWorkers  = 8
		iterations     = 5
	)
	workers := landingWorkers + directWorkers
	errs := make([]error, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			<-start
			ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
			defer cancel()
			for k := 0; k < iterations; k++ {
				if w < landingWorkers {
					l := (w + k) % numLandings
					tag := fmt.Sprintf("p:L%d", l+1)
					dest := rt.Dest{Host: fmt.Sprintf("conc-w%d-k%d.invalid", w, k), Port: uint16(9000 + l)}
					payload := fmt.Sprintf("own-payload-landing-w%d-k%d-%s", w, k, strings.Repeat("x", w))
					conn, err := sharedDialEcho(ctx, eng, tag, dest, payload)
					if err != nil {
						errs[w] = err
						return
					}
					_ = conn.Close()
				} else {
					dest := rt.Dest{Host: "127.0.0.1", Port: directEchoPort}
					payload := fmt.Sprintf("own-payload-direct-w%d-k%d", w, k)
					conn, err := sharedDialEcho(ctx, eng, "n:relay", dest, payload)
					if err != nil {
						errs[w] = err
						return
					}
					_ = conn.Close()
				}
			}
		}(w)
	}
	close(start)
	wg.Wait()
	for w, err := range errs {
		if err != nil {
			t.Errorf("worker %d: %v", w, err)
		}
	}
	if t.Failed() {
		return
	}

	// Relay saw one upstream connection per landing dial plus one per direct dial,
	// each going to its intended upstream (no cross-talk at the relay hop).
	relayTargets := sharedSOCKSTargets(relay)
	if len(relayTargets) != (landingWorkers+directWorkers)*iterations {
		t.Fatalf("relay saw %d connections, want %d", len(relayTargets), (landingWorkers+directWorkers)*iterations)
	}
	wantDirect := net.JoinHostPort("127.0.0.1", strconv.Itoa(int(directEchoPort)))
	if got := sharedCountTarget(relayTargets, wantDirect); got != directWorkers*iterations {
		t.Fatalf("relay saw direct target %d times, want %d", got, directWorkers*iterations)
	}
	for i, up := range landings {
		addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(int(up.port())))
		if got := sharedCountTarget(relayTargets, addr); got != (landingWorkers*iterations)/numLandings {
			t.Fatalf("relay saw landing %d address %d times, want %d", i, got, (landingWorkers*iterations)/numLandings)
		}
		for _, tgt := range sharedSOCKSTargets(up) {
			host, _, err := net.SplitHostPort(tgt)
			if err != nil || !strings.HasSuffix(host, ".invalid") {
				t.Fatalf("landing %d saw non-FQDN target %q", i, tgt)
			}
		}
	}
}

func TestSharedDetourRelayAlsoDialedDirectly(t *testing.T) {
	relay := newTestSOCKS5(t, false)
	up1 := newTestSOCKS5(t, true)
	up2 := newTestSOCKS5(t, true)
	eng := buildTestEngine(t,
		socksOutbound("p:L1", up1.port(), "n:relay"),
		socksOutbound("p:L2", up2.port(), "n:relay"),
		socksOutbound("n:relay", relay.port(), ""),
	)
	directPort := startLabEcho(t)
	directDest := rt.Dest{Host: "127.0.0.1", Port: directPort}
	directTarget := net.JoinHostPort(directDest.Host, strconv.Itoa(int(directDest.Port)))
	relayTarget1 := net.JoinHostPort("127.0.0.1", strconv.Itoa(int(up1.port())))
	relayTarget2 := net.JoinHostPort("127.0.0.1", strconv.Itoa(int(up2.port())))

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const rounds = 6
	for r := 0; r < rounds; r++ {
		// Direct dial to n:relay: relay sees the final destination itself.
		conn, err := sharedDialEcho(ctx, eng, "n:relay", directDest, fmt.Sprintf("direct-%d", r))
		if err != nil {
			t.Fatalf("round %d direct dial: %v", r, err)
		}
		_ = conn.Close()
		if got := sharedSOCKSTargets(relay); got[len(got)-1] != directTarget {
			t.Fatalf("round %d relay saw %q for direct dial, want %q", r, got[len(got)-1], directTarget)
		}

		// Detoured dial through the same relay: relay sees the landing server.
		dest1 := rt.Dest{Host: "final-one.invalid", Port: 7001}
		conn, err = sharedDialEcho(ctx, eng, "p:L1", dest1, fmt.Sprintf("via-L1-%d", r))
		if err != nil {
			t.Fatalf("round %d landing 1 dial: %v", r, err)
		}
		_ = conn.Close()
		if got := sharedSOCKSTargets(relay); got[len(got)-1] != relayTarget1 {
			t.Fatalf("round %d relay saw %q for landing 1, want %q", r, got[len(got)-1], relayTarget1)
		}
		if got := up1.lastTarget(); got != "final-one.invalid:7001" {
			t.Fatalf("round %d landing 1 saw %q, want final-one.invalid:7001", r, got)
		}

		dest2 := rt.Dest{Host: "final-two.invalid", Port: 7002}
		conn, err = sharedDialEcho(ctx, eng, "p:L2", dest2, fmt.Sprintf("via-L2-%d", r))
		if err != nil {
			t.Fatalf("round %d landing 2 dial: %v", r, err)
		}
		_ = conn.Close()
		if got := up2.lastTarget(); got != "final-two.invalid:7002" {
			t.Fatalf("round %d landing 2 saw %q, want final-two.invalid:7002", r, got)
		}
	}

	relayTargets := sharedSOCKSTargets(relay)
	if got := sharedCountTarget(relayTargets, directTarget); got != rounds {
		t.Fatalf("relay direct target count = %d, want %d", got, rounds)
	}
	if got := sharedCountTarget(relayTargets, relayTarget1); got != rounds {
		t.Fatalf("relay landing 1 target count = %d, want %d", got, rounds)
	}
	if got := sharedCountTarget(relayTargets, relayTarget2); got != rounds {
		t.Fatalf("relay landing 2 target count = %d, want %d", got, rounds)
	}
}

func TestSharedDetourCloseOneConnKeepsOthers(t *testing.T) {
	relay := newTestSOCKS5(t, false)
	up1 := newTestSOCKS5(t, true)
	up2 := newTestSOCKS5(t, true)
	eng := buildTestEngine(t,
		socksOutbound("p:L1", up1.port(), "n:relay"),
		socksOutbound("p:L2", up2.port(), "n:relay"),
		socksOutbound("n:relay", relay.port(), ""),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	c1, err := sharedDialEcho(ctx, eng, "p:L1", rt.Dest{Host: "first.invalid", Port: 8081}, "first")
	if err != nil {
		t.Fatalf("dial conn 1: %v", err)
	}
	c2, err := sharedDialEcho(ctx, eng, "p:L2", rt.Dest{Host: "second.invalid", Port: 8082}, "second")
	if err != nil {
		_ = c1.Close()
		t.Fatalf("dial conn 2: %v", err)
	}
	defer func() { _ = c2.Close() }()

	if err := c1.Close(); err != nil {
		t.Fatalf("close conn 1: %v", err)
	}

	for i := 0; i < 3; i++ {
		payload := fmt.Sprintf("still-alive-%d", i)
		_ = c2.SetDeadline(time.Now().Add(5 * time.Second))
		if _, err := io.WriteString(c2, payload); err != nil {
			t.Fatalf("conn 2 write after closing conn 1: %v", err)
		}
		buf := make([]byte, len(payload))
		if _, err := io.ReadFull(c2, buf); err != nil {
			t.Fatalf("conn 2 read after closing conn 1: %v", err)
		}
		if string(buf) != payload {
			t.Fatalf("conn 2 read %q, want %q", buf, payload)
		}
	}

	// The shared relay itself is still usable for new connections to L1 too.
	c3, err := sharedDialEcho(ctx, eng, "p:L1", rt.Dest{Host: "third.invalid", Port: 8083}, "reopened")
	if err != nil {
		t.Fatalf("new dial to L1 after closing conn 1: %v", err)
	}
	_ = c3.Close()
}

func TestSharedDetourDialFallback(t *testing.T) {
	// Shared relay: one SOCKS5 tag used by both landings' detour.
	relay := newTestSOCKS5(t, false)
	const (
		relayTag  = "n:relay"
		landing1  = "ac:shared:L1"
		landing2  = "ac:shared:L2"
		landing1N = "l1.fallback.test"
		landing2N = "l2.fallback.test"
	)
	lab, drops := newFallbackLab(t, labOptions{
		good: []string{labGoodA, labGoodB},
		drop: []string{labBad},
		answer: func(query int) []string {
			// Landing 1's first two A lookups put the bad address first; every
			// later lookup (landing 2's lookups) returns only good addresses.
			if query < 2 {
				return []string{labBad, labGoodA, labGoodB}
			}
			return []string{labGoodB, labGoodA}
		},
		outbounds: func(port uint16) []domain.OutboundSpec {
			return []domain.OutboundSpec{
				socksOutbound(relayTag, relay.port(), ""),
				labAnyTLSOutbound(landing1, landing1N, port, relayTag),
				labAnyTLSOutbound(landing2, landing2N, port, relayTag),
			}
		},
	})

	// a. Landing 1 fails its handshake on labBad and recovers by switching address.
	lab.mustDial(t, landing1)
	if got := drops[labBad].accepts.Load(); got != 1 {
		t.Fatalf("bad address accepted %d connections, want 1", got)
	}
	rep := lab.reported()
	if len(rep) != 1 || !rep[0].Recovered || rep[0].Attempts != 2 || rep[0].Tag != landing1 || rep[0].Err == nil {
		t.Fatalf("fallback reports after landing 1 = %+v, want one recovered on attempt 2 for %s", rep, landing1)
	}
	if got, want := switchedFrom(rep[0]), landing1+"@"+labBad; got != want {
		t.Fatalf("landing 1 switched from %s, want %s", got, want)
	}
	if rep[0].Switched[0].Server != landing1N {
		t.Fatalf("switched server = %q, want landing server %q (not relay tag/server)", rep[0].Switched[0].Server, landing1N)
	}

	// b. Immediately dial a second landing through the SAME shared relay tag:
	// it must succeed on the first attempt without any fallback record leaking
	// over from landing 1's dial.
	lab.mustDial(t, landing2)
	if got := drops[labBad].accepts.Load(); got != 1 {
		t.Fatalf("bad address accepted %d connections after landing 2, want still 1", got)
	}
	if got := lab.dns.count(); got != 3 {
		t.Fatalf("A queries = %d, want 3 (2 for landing 1 attempts + 1 for landing 2 single attempt)", got)
	}
	if rep := lab.reported(); len(rep) != 1 {
		t.Fatalf("fallback reports after landing 2 = %+v, want still only landing 1's report", rep)
	}
}

func TestValidateOutboundSharedDetour(t *testing.T) {
	up := newTestSOCKS5(t, true)
	landing := socksOutbound("p:L1", up.port(), "n:relay")
	if err := ValidateOutbound(landing); err != nil {
		t.Fatalf("ValidateOutbound detour to n:relay rejected: %v", err)
	}
	b := NewBuilder()
	if err := b.ValidateOutbound(context.Background(), landing); err != nil {
		t.Fatalf("Builder.ValidateOutbound detour to n:relay rejected: %v", err)
	}

	// Guard against a vacuous pass: detour must not hide invalid options.
	bad := socksOutbound("p:bad", up.port(), "n:relay")
	bad.Type = "does-not-exist"
	if err := ValidateOutbound(bad); err == nil {
		t.Fatal("ValidateOutbound accepted invalid type with shared detour")
	}
}

// TestSharedDetourAnyTLSRelaySuccessPath checks that one shared AnyTLS transit
// outbound safely multiplexes sessions across concurrent detoured landings and
// direct dials on the success path (no handshake failures, avoiding the known
// sing-anytls v0.0.11 Stream.dieErr race on failed landing handshakes).
func TestSharedDetourAnyTLSRelaySuccessPath(t *testing.T) {
	relayPort := labFreePort(t, "127.0.0.1")
	startLabServer(t, "anytls", relayPort, "127.0.0.1")

	const (
		numLandings = 4
		workersPerL = 2
		iterations  = 6
	)
	landings := make([]*testSOCKS5, numLandings)
	specs := make([]domain.OutboundSpec, 0, numLandings+1)
	for i := 0; i < numLandings; i++ {
		landings[i] = newTestSOCKS5(t, true)
		specs = append(specs, socksOutbound(fmt.Sprintf("ac:shared:%d:1", i+1), landings[i].port(), "n:relay"))
	}
	specs = append(specs, labAnyTLSOutbound("n:relay", "127.0.0.1", relayPort, ""))
	eng := sharedBuildEngine(t, specs...)

	directEchoPort := startLabEcho(t)
	workers := numLandings*workersPerL + 2
	errs := make([]error, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			<-start
			ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
			defer cancel()
			for k := 0; k < iterations; k++ {
				var tag string
				var dest rt.Dest
				if w < numLandings*workersPerL {
					l := w % numLandings
					tag = fmt.Sprintf("ac:shared:%d:1", l+1)
					dest = rt.Dest{Host: fmt.Sprintf("landing-%d-w%d-k%d.example.invalid", l, w, k), Port: uint16(9100 + l)}
				} else {
					tag = "n:relay"
					dest = rt.Dest{Host: "127.0.0.1", Port: directEchoPort}
				}
				payload := fmt.Sprintf("anytls-shared-w%d-k%d-%s", w, k, strings.Repeat("p", w+1))
				conn, err := sharedDialEcho(ctx, eng, tag, dest, payload)
				if err != nil {
					errs[w] = err
					return
				}
				_ = conn.Close()
			}
		}(w)
	}
	close(start)
	wg.Wait()
	for w, err := range errs {
		if err != nil {
			t.Errorf("worker %d: %v", w, err)
		}
	}
	if t.Failed() {
		return
	}

	// Each landing server must see exactly its own workers' targets and no
	// targets belonging to another landing (no cross-talk through the shared
	// AnyTLS session pool).
	allowed := make([]map[string]bool, numLandings)
	for l := 0; l < numLandings; l++ {
		allowed[l] = make(map[string]bool)
		for w := 0; w < workers; w++ {
			if w >= numLandings*workersPerL || w%numLandings != l {
				continue
			}
			for k := 0; k < iterations; k++ {
				wantTarget := net.JoinHostPort(fmt.Sprintf("landing-%d-w%d-k%d.example.invalid", l, w, k), strconv.Itoa(9100+l))
				allowed[l][wantTarget] = true
			}
		}
		got := sharedSOCKSTargets(landings[l])
		if len(got) != len(allowed[l]) {
			t.Fatalf("landing %d saw %d targets %v, want %d", l, len(got), got, len(allowed[l]))
		}
		counts := map[string]int{}
		for _, tgt := range got {
			counts[tgt]++
			if !allowed[l][tgt] {
				t.Fatalf("landing %d saw foreign or unexpected target %q", l, tgt)
			}
		}
		for tgt := range allowed[l] {
			if counts[tgt] != 1 {
				t.Fatalf("landing %d target %s count = %d, want 1", l, tgt, counts[tgt])
			}
		}
	}
}

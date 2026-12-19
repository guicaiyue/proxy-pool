package runtime

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type fakeDialCall struct {
	Tag     string
	Network string
	Dest    Dest
}

type fakeEngine struct {
	builder *fakeBuilder
	spec    domain.EngineSpec
	hash    string

	mu        sync.Mutex
	calls     []fakeDialCall
	peers     []net.Conn
	dialErr   error
	closeCnt  atomic.Int32
	closed    atomic.Bool
	closeHook func()
}

func (e *fakeEngine) HasTag(tag string) bool {
	if e.closed.Load() {
		return false
	}
	for _, ob := range e.spec.Outbounds {
		if ob.Tag == tag {
			return true
		}
	}
	return false
}

func (e *fakeEngine) DialContext(ctx context.Context, tag, network string, dest Dest) (net.Conn, error) {
	e.mu.Lock()
	e.calls = append(e.calls, fakeDialCall{Tag: tag, Network: network, Dest: dest})
	err := e.dialErr
	e.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if e.closed.Load() {
		return nil, errors.New("fake engine closed")
	}
	c1, c2 := net.Pipe()
	e.mu.Lock()
	e.peers = append(e.peers, c2)
	e.mu.Unlock()
	return c1, nil
}

func (e *fakeEngine) Close() error {
	e.closed.Store(true)
	e.closeCnt.Add(1)
	e.mu.Lock()
	peers := e.peers
	e.peers = nil
	hook := e.closeHook
	e.mu.Unlock()
	for _, p := range peers {
		_ = p.Close()
	}
	if hook != nil {
		hook()
	}
	return nil
}

func (e *fakeEngine) callsCopy() []fakeDialCall {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]fakeDialCall(nil), e.calls...)
}

func (e *fakeEngine) setDialErr(err error) {
	e.mu.Lock()
	e.dialErr = err
	e.mu.Unlock()
}

type fakeBuilder struct {
	mu             sync.Mutex
	builderVersion string
	singboxVersion string
	builds         int
	failNext       bool
	failAlways     bool
	buildErr       error
	hook           func(ctx context.Context, spec domain.EngineSpec) error
	validate       func(domain.OutboundSpec) error
	engines        []*fakeEngine
	inFlight       int
	maxInFlight    int
}

func newFakeBuilder() *fakeBuilder {
	return &fakeBuilder{builderVersion: "fake-builder/1", singboxVersion: "v1.14.9"}
}

func (b *fakeBuilder) BuilderVersion() string { return b.builderVersion }
func (b *fakeBuilder) SingBoxVersion() string { return b.singboxVersion }

func (b *fakeBuilder) ValidateOutbound(ctx context.Context, spec domain.OutboundSpec) error {
	b.mu.Lock()
	v := b.validate
	b.mu.Unlock()
	if v != nil {
		return v(spec)
	}
	return nil
}

func (b *fakeBuilder) Build(ctx context.Context, spec domain.EngineSpec) (Engine, error) {
	b.mu.Lock()
	b.builds++
	b.inFlight++
	if b.inFlight > b.maxInFlight {
		b.maxInFlight = b.inFlight
	}
	hook := b.hook
	fail := b.failAlways || b.failNext
	b.failNext = false
	buildErr := b.buildErr
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		b.inFlight--
		b.mu.Unlock()
	}()
	if hook != nil {
		if err := hook(ctx, spec); err != nil {
			return nil, err
		}
	}
	if fail {
		if buildErr == nil {
			buildErr = errors.New("fake build failure")
		}
		return nil, buildErr
	}
	hash, err := domain.EngineHash(spec)
	if err != nil {
		return nil, err
	}
	eng := &fakeEngine{builder: b, spec: spec, hash: hash}
	b.mu.Lock()
	b.engines = append(b.engines, eng)
	b.mu.Unlock()
	return eng, nil
}

func (b *fakeBuilder) buildCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.builds
}

func (b *fakeBuilder) lastEngine() *fakeEngine {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.engines) == 0 {
		return nil
	}
	return b.engines[len(b.engines)-1]
}

func testNode(key domain.NodeKey, proto, server string, port int) domain.NodeConfig {
	return domain.NodeConfig{
		Key:      key,
		Protocol: proto,
		Server:   server,
		Port:     port,
		Config: map[string]any{
			"type":        proto,
			"tag":         "should-be-stripped",
			"server":      server,
			"server_port": port,
			"password":    "secret",
		},
	}
}

func testSpec(nodes ...domain.NodeKey) domain.EngineSpec {
	spec := domain.EngineSpec{BuilderVersion: "fake-builder/1", SingBoxVersion: "v1.14.9"}
	for _, n := range nodes {
		spec.Outbounds = append(spec.Outbounds, domain.OutboundSpec{
			Tag:        NodeTag(n),
			Type:       "socks",
			Server:     "127.0.0.1",
			ServerPort: 1080,
			Options:    map[string]any{"version": "5"},
		})
	}
	canon, _ := domain.CanonicalizeEngineSpec(spec)
	return canon
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(2 * time.Millisecond)
	}
	return cond()
}

func codeOf(err error) string {
	if err == nil {
		return ""
	}
	code, _ := app.CodeOf(err)
	return code
}

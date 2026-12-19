package httpapi

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type streamConn struct {
	resp   *http.Response
	reader *bufio.Reader
	cancel context.CancelFunc
}

func openStream(t *testing.T, env *testEnv, path string, headers map[string]string) *streamConn {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, env.url+path, nil)
	if err != nil {
		cancel()
		t.Fatalf("new stream request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+env.token)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		cancel()
		t.Fatalf("open stream: %v", err)
	}
	sc := &streamConn{resp: resp, reader: bufio.NewReader(resp.Body), cancel: cancel}
	t.Cleanup(func() {
		cancel()
		_ = resp.Body.Close()
	})
	return sc
}

// readBlock reads one SSE event block (terminated by an empty line) or fails
// after timeout.
func readBlock(t *testing.T, sc *streamConn, timeout time.Duration) string {
	t.Helper()
	type result struct {
		block string
		err   error
	}
	done := make(chan result, 1)
	go func() {
		var b strings.Builder
		for {
			line, err := sc.reader.ReadString('\n')
			if err != nil {
				done <- result{block: b.String(), err: err}
				return
			}
			if line == "\n" || line == "\r\n" {
				done <- result{block: b.String()}
				return
			}
			b.WriteString(line)
		}
	}()
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("read SSE block: %v (partial %q)", r.err, r.block)
		}
		return r.block
	case <-time.After(timeout):
		t.Fatalf("timed out waiting for SSE block")
		return ""
	}
}

func TestSSEHeartbeatHeaders(t *testing.T) {
	env := newTestEnv(t, func(o *envOptions) {
		o.deps = func(d *Deps) { d.PingInterval = 15 * time.Millisecond }
	})
	sc := openStream(t, env, "/api/v1/stream?channels=events", nil)
	if ct := sc.resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("Content-Type = %q", ct)
	}
	if cc := sc.resp.Header.Get("Cache-Control"); cc != "no-cache" {
		t.Fatalf("Cache-Control = %q", cc)
	}
	if xab := sc.resp.Header.Get("X-Accel-Buffering"); xab != "no" {
		t.Fatalf("X-Accel-Buffering = %q", xab)
	}
	block := readBlock(t, sc, 2*time.Second)
	if !strings.HasPrefix(block, ": ping") {
		t.Fatalf("expected ping comment, got %q", block)
	}
}

func TestSSEReplayFromLastEventID(t *testing.T) {
	env := newTestEnv(t, func(o *envOptions) {
		o.deps = func(d *Deps) { d.PingInterval = 5 * time.Second }
	})
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if err := env.bus.Publish(ctx, domain.Event{Type: domain.EventSettingsChanged, Data: map[string]any{"n": i}}); err != nil {
			t.Fatalf("publish event %d: %v", i, err)
		}
	}
	sc := openStream(t, env, "/api/v1/stream?channels=events", map[string]string{"Last-Event-ID": "1"})
	first := readBlock(t, sc, 2*time.Second)
	second := readBlock(t, sc, 2*time.Second)
	if !strings.Contains(first, "id: 2\n") || !strings.Contains(first, "event: settings.changed\n") {
		t.Fatalf("first replayed block = %q", first)
	}
	if !strings.Contains(second, "id: 3\n") || !strings.Contains(second, "event: settings.changed\n") {
		t.Fatalf("second replayed block = %q", second)
	}
	if strings.Contains(first, "id: 1\n") || strings.Contains(second, "id: 1\n") {
		t.Fatalf("replay must not resend the last seen id: %q / %q", first, second)
	}
	// Data must be the serialized persisted event including seq.
	dataLine := ""
	for _, line := range strings.Split(first, "\n") {
		if strings.HasPrefix(line, "data: ") {
			dataLine = strings.TrimPrefix(line, "data: ")
		}
	}
	var evt domain.Event
	if err := json.Unmarshal([]byte(dataLine), &evt); err != nil {
		t.Fatalf("decode replayed event %q: %v", dataLine, err)
	}
	if evt.Seq != 2 || evt.Type != domain.EventSettingsChanged {
		t.Fatalf("replayed event = %+v", evt)
	}
	// "after" query alias also works.
	sc2 := openStream(t, env, "/api/v1/stream?channels=events&after=1", nil)
	block := readBlock(t, sc2, 2*time.Second)
	if !strings.Contains(block, "id: 2\n") {
		t.Fatalf("after alias replay block = %q", block)
	}
}

func TestSSEReplayGap(t *testing.T) {
	env := newTestEnv(t, func(o *envOptions) {
		o.deps = func(d *Deps) { d.PingInterval = 5 * time.Second }
	})
	// Fill more than one replay window directly in the store so the hub's
	// LatestSeq loads the high-water mark on replay.
	for i := 0; i < app.StreamReplayWindow+3; i++ {
		if _, err := env.store.AppendEvent(context.Background(), domain.Event{
			Type: domain.EventNodeHealthChanged,
			At:   time.Date(2026, 1, 1, 0, 0, int(i%60), 0, time.UTC),
			Data: map[string]any{"i": i},
		}); err != nil {
			t.Fatalf("append event: %v", err)
		}
	}
	latest, _ := env.store.LatestEventSeq(context.Background())
	sc := openStream(t, env, "/api/v1/stream?channels=events", map[string]string{"Last-Event-ID": "1"})
	block := readBlock(t, sc, 2*time.Second)
	if !strings.Contains(block, "event: stream.gap\n") {
		t.Fatalf("first block should be stream.gap, got %q", block)
	}
	if strings.Contains(block, "id:") {
		t.Fatalf("stream.gap must not carry an id: %q", block)
	}
	dataLine := ""
	for _, line := range strings.Split(block, "\n") {
		if strings.HasPrefix(line, "data: ") {
			dataLine = strings.TrimPrefix(line, "data: ")
		}
	}
	var gap struct {
		LatestSeq int64 `json:"latest_seq"`
		Window    int   `json:"window"`
	}
	if err := json.Unmarshal([]byte(dataLine), &gap); err != nil {
		t.Fatalf("decode gap %q: %v", dataLine, err)
	}
	if gap.LatestSeq != latest || gap.Window != app.StreamReplayWindow {
		t.Fatalf("unexpected gap payload: %+v (want latest=%d)", gap, latest)
	}
}

func TestSSELogChannelNoID(t *testing.T) {
	env := newTestEnv(t, func(o *envOptions) {
		o.deps = func(d *Deps) { d.PingInterval = 5 * time.Second }
	})
	sc := openStream(t, env, "/api/v1/stream?channels=logs", nil)
	env.bus.PublishLog(context.Background(), domain.LogEntry{Level: "warn", Message: "hello log", Attrs: map[string]any{"k": "v"}})
	block := readBlock(t, sc, 2*time.Second)
	if !strings.Contains(block, "event: log\n") {
		t.Fatalf("expected log event, got %q", block)
	}
	if strings.Contains(block, "id:") {
		t.Fatalf("log events must not carry an id: %q", block)
	}
	if !strings.Contains(block, "hello log") {
		t.Fatalf("log data missing message: %q", block)
	}
}

func TestSSEInvalidParameters(t *testing.T) {
	env := newTestEnv(t)
	resp, body := env.do(http.MethodGet, "/api/v1/stream?channels=bogus", nil, nil)
	requireProblem(t, resp, body, http.StatusBadRequest, "validation_failed")
	resp, body = env.do(http.MethodGet, "/api/v1/stream", nil, map[string]string{"Last-Event-ID": "abc"})
	requireProblem(t, resp, body, http.StatusBadRequest, "validation_failed")
	resp, body = env.do(http.MethodGet, "/api/v1/stream?channels=events", nil, map[string]string{"Authorization": ""})
	requireProblem(t, resp, body, http.StatusUnauthorized, "unauthenticated")
}

// fakeBus lets tests control the subscriber channel directly (to simulate a
// slow consumer disconnect and client cancellation).
type fakeBus struct {
	app.EventBus
	ch       chan app.StreamMessage
	subs     atomic.Int32
	unsubs   atomic.Int32
	lastID   atomic.Int64
	mu       sync.Mutex
	channels []string
}

func (b *fakeBus) Subscribe(channels []string, lastEventID int64) (<-chan app.StreamMessage, func()) {
	b.mu.Lock()
	b.channels = append([]string(nil), channels...)
	b.mu.Unlock()
	b.lastID.Store(lastEventID)
	b.subs.Add(1)
	var once sync.Once
	return b.ch, func() { once.Do(func() { b.unsubs.Add(1) }) }
}

func (b *fakeBus) LatestSeq() int64 { return 0 }

func (b *fakeBus) Publish(context.Context, domain.Event) error { return nil }

func (b *fakeBus) PublishLog(context.Context, domain.LogEntry) {}

func waitInt32(t *testing.T, what string, v *atomic.Int32, want int32) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if v.Load() >= want {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s (got %d want %d)", what, v.Load(), want)
}

func TestSSESlowConsumerDisconnect(t *testing.T) {
	fb := &fakeBus{ch: make(chan app.StreamMessage, 1)}
	env := newTestEnv(t, func(o *envOptions) {
		o.bus = fb
		o.deps = func(d *Deps) { d.PingInterval = 5 * time.Second }
	})
	sc := openStream(t, env, "/api/v1/stream?channels=events", map[string]string{"Last-Event-ID": "7"})
	waitInt32(t, "subscribe", &fb.subs, 1)
	if got := fb.lastID.Load(); got != 7 {
		t.Fatalf("Last-Event-ID passed to bus = %d, want 7", got)
	}
	// Simulate the hub dropping a slow consumer by closing its channel.
	close(fb.ch)
	deadline := time.Now().Add(2 * time.Second)
	done := make(chan struct{})
	go func() {
		_, _ = sc.reader.ReadByte()
		done <- struct{}{}
	}()
	select {
	case <-done:
	case <-time.After(time.Until(deadline)):
		t.Fatal("stream handler did not return after the subscriber channel closed")
	}
	waitInt32(t, "unsubscribe", &fb.unsubs, 1)
}

func TestSSEClientDisconnectUnsubscribes(t *testing.T) {
	fb := &fakeBus{ch: make(chan app.StreamMessage, 1)}
	env := newTestEnv(t, func(o *envOptions) {
		o.bus = fb
		o.deps = func(d *Deps) { d.PingInterval = 5 * time.Second }
	})
	sc := openStream(t, env, "/api/v1/stream", nil)
	waitInt32(t, "subscribe", &fb.subs, 1)
	fb.mu.Lock()
	channels := append([]string(nil), fb.channels...)
	fb.mu.Unlock()
	if len(channels) != 2 || channels[0] != "events" || channels[1] != "operations" {
		t.Fatalf("default channels = %v, want [events operations]", channels)
	}
	sc.cancel()
	waitInt32(t, "unsubscribe", &fb.unsubs, 1)
}

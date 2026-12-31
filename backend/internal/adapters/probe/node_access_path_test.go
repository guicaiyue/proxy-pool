package probe

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
)

type recordingTagDialer struct {
	tag   string
	calls int
}

func (d *recordingTagDialer) DialTag(ctx context.Context, tag, network, host string, port uint16) (net.Conn, error) {
	d.tag = tag
	d.calls++
	return (&net.Dialer{Timeout: 2 * time.Second}).DialContext(ctx, network, net.JoinHostPort(host, strconv.Itoa(int(port))))
}

func TestProbeNodeAccessPathUsesTagDialer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	dialer := &recordingTagDialer{}
	p := &Prober{Dialers: &RuntimeDialers{Tags: dialer}}
	tag := "p:nk_a/nk_l"
	out, err := p.Probe(context.Background(), app.ProbeTarget{Kind: app.ProbeTargetNodeAccessPath, NodeKey: "nk_l", Tag: tag}, app.ProbeOptions{
		LatencyURLs: []string{srv.URL + "/generate_204"}, TimeoutMS: 3000, Source: "active",
	})
	if err != nil {
		t.Fatalf("Probe node access path: %v", err)
	}
	if !out.OK || out.ExitProfile != nil {
		t.Fatalf("outcome = %+v", out)
	}
	if dialer.tag != tag || dialer.calls != 1 {
		t.Fatalf("tag dialer = %+v, want tag %q once", dialer, tag)
	}

	// A path target without a tag is rejected by the runtime dialer.
	out, err = p.Probe(context.Background(), app.ProbeTarget{Kind: app.ProbeTargetNodeAccessPath}, app.ProbeOptions{
		LatencyURLs: []string{srv.URL + "/generate_204"}, TimeoutMS: 1000,
	})
	if err != nil || out.OK || !strings.Contains(out.Error, "probe: node access path tag is empty") {
		t.Fatalf("empty node access path tag outcome = %+v, err=%v", out, err)
	}
}

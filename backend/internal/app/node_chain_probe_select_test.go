package app

import (
	"slices"
	"testing"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestNodeAccessKeepaliveProbesSingleCurrentPath pins the simplified keepalive:
// a landing has exactly one active path and the keepalive dials it once. The
// ready/attempts counters only report a real sampled probe.
func TestNodeAccessKeepaliveProbesSingleCurrentPath(t *testing.T) {
	path := testPath("nk_l", "nk_r", "nk_l")
	cases := []struct {
		name         string
		dialOK       bool
		sampled      bool
		wantReady    int
		wantAttempts int
	}{
		{name: "ok", dialOK: true, sampled: true, wantReady: 1, wantAttempts: 1},
		{name: "failure", dialOK: false, sampled: true, wantReady: 0, wantAttempts: 1},
		{name: "infra failure", dialOK: false, sampled: false, wantReady: 0, wantAttempts: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got []string
			ready, attempts := nodeAccessKeepalive(path, func(p domain.NodeAccessPath) (bool, bool) {
				got = append(got, p.Tag)
				return tc.dialOK, tc.sampled
			})
			if ready != tc.wantReady || attempts != tc.wantAttempts {
				t.Fatalf("ready=%d attempts=%d, want %d/%d", ready, attempts, tc.wantReady, tc.wantAttempts)
			}
			if !slices.Equal(got, []string{path.Tag}) {
				t.Fatalf("dialed paths = %v, want only the current path %s", got, path.Tag)
			}
		})
	}
}

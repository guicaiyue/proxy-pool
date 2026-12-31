package store

import (
	"context"
	"errors"
	"testing"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestNodeAccessLandingUniqueAndNoSourceProtection covers the two store
// invariants of node-access landings: the landing key is the primary key (at
// most one landing per landing node, a duplicate create conflicts), and
// landings never protect their landing/hops nodes from source-refresh
// deletion.
func TestNodeAccessLandingUniqueAndNoSourceProtection(t *testing.T) {
	st, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	ctx := context.Background()

	landing, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: "nk_l"})
	if err != nil {
		t.Fatalf("create landing: %v", err)
	}
	if landing.LandingNodeKey != "nk_l" || landing.Revision != "1" {
		t.Fatalf("created landing = %+v", landing)
	}
	if _, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: "nk_l"}); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("second landing for the same landing node err = %v, want ErrConflict", err)
	}
	if _, err := st.ReplaceNodeAccessPaths(ctx, "nk_l", landing.Revision, []domain.NodeAccessPath{naTestPath("nk_l", "nk_a")}, nil); err != nil {
		t.Fatalf("add relay path: %v", err)
	}
	// Landings never pin nodes: neither the landing nor any path hop is a
	// hard node reference, so a source refresh can drop the node and the next
	// reconcile cleans up the landing.
	refs, err := st.nodeReferences(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if refs.any() {
		t.Fatalf("landing protected node: %+v", refs)
	}
	refsHop, err := st.nodeReferences(ctx, "nk_a")
	if err != nil {
		t.Fatal(err)
	}
	if refsHop.any() {
		t.Fatalf("landing path hop protected node: %+v", refsHop)
	}
}

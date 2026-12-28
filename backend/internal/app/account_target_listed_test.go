package app

import (
	"context"
	"testing"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// Without a failover policy, saving an account target follows the candidate
// list: a listed node with a source is accepted even when the engine has not
// published its outbound yet; a node without a source is refused.
func TestAdmitNodeTargetWithoutFailoverFollowsCandidateList(t *testing.T) {
	f := newFailoverFixture(t, domain.Entry{}, nil, func(v *RoutingView, st *failoverTestStore) {
		v.Loaded = false
		v.Outbounds = nil
		st.configs[2].SourceIDs = nil
	})
	ctx := context.Background()
	if err := f.svc.admitNodeTarget(ctx, f.entry, nil, "nk_a"); err != nil {
		t.Fatalf("listed node rejected: %v", err)
	}
	if err := f.svc.admitNodeTarget(ctx, f.entry, nil, "nk_c"); err == nil {
		t.Fatal("node without a source accepted")
	}
}

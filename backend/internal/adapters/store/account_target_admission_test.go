package store

import (
	"context"
	"testing"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestPortPoolAdmissionRechecksSourcesAndCountryAtCommit covers P1 #3: the
// target node still exists when the account write runs, but a concurrent
// source snapshot or node edit removed it from the port's configured pool
// (another present source keeps it "present", or its effective country
// changed). The write transaction must reject it against the latest durable
// node facts; automatic selection retries and lands the surviving eligible
// target.
func TestPortPoolAdmissionRechecksSourcesAndCountryAtCommit(t *testing.T) {
	for _, cause := range []string{"source", "country", "drop"} {
		for _, mode := range []string{"manual", "auto"} {
			if cause == "drop" && mode == "manual" {
				continue
			}
			t.Run(cause+"_"+mode, func(t *testing.T) {
				ctx := context.Background()
				st, e, src, nodes := portPoolGuardFixture(t)
				second := mustCreateSource(t, st, tsrc("second", 2))
				if cause == "source" {
					applySnapshot(t, st, second.ID, []domain.NodeRecord{nodes[1]}, domain.SourceRunApplied)
				}
				e, err := st.UpdateEntry(ctx, e.ID, e.Revision, func(x *domain.Entry) error {
					x.Failover = nil
					x.Filter.SourceIDs = []int64{src.ID}
					x.Filter.Countries = []string{"us"}
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
				w := &accountTargetRaceStore{Store: st}
				w.onCreate = func(ctx context.Context, a domain.Account, call int) {
					if call != 1 {
						return
					}
					if a.Target.NodeKey != "nk_new" {
						t.Fatal(a.Target.NodeKey)
					}
					if cause == "country" {
						if _, err := st.UpdateNode(ctx, "nk_new", func(n *domain.Node) error { n.Country = "JP"; return nil }); err != nil {
							t.Fatal(err)
						}
					} else {
						applySnapshot(t, st, src.ID, []domain.NodeRecord{nodes[0], nodes[2]}, domain.SourceRunApplied)
					}
				}
				a := accountGuardApp(t, w)
				in := app.AccountInput{Username: "alice", Enabled: true, AutoAssign: mode == "auto"}
				if !in.AutoAssign {
					in.Target = nodeTarget("nk_new")
				}
				_, createErr := a.Accounts.Create(ctx, e.ID, in)
				if w.createCalls == 0 {
					t.Fatalf("fixture not reached: %v", createErr)
				}
				rows, err := st.ListAccounts(ctx, e.ID)
				if err != nil {
					t.Fatal(err)
				}
				key := domain.NodeKey("")
				if len(rows) > 0 {
					key = rows[0].Target.NodeKey
				}
				pick, err := a.Failover.AutoPickTarget(ctx, e.ID, 0)
				if err != nil || pick != "nk_spare" {
					t.Fatalf("unexpected pick=%s err=%v", pick, err)
				}
				t.Logf("entry countries=%v sources=%v calls=%d err=%v committed=%s eligible=%s", e.Filter.Countries, e.Filter.SourceIDs, w.createCalls, createErr, key, pick)
				if key == "nk_new" {
					t.Error("persisted node outside configured pool")
				}
				if mode == "auto" && key != pick {
					t.Error("expected automatic pick to recompute surviving target")
				}
			})
		}
	}
}

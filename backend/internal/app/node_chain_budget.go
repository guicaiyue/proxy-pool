package app

import (
	"context"
	"fmt"
	"sync"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// nodeChainBudgetGate serializes every write that can change the node-chain
// outbound budget: chain create/update, entry/account writes that add or move
// an explicit chain reference, and NodeAccessService.Reconcile. A plain mutex
// is the equivalent serialization boundary for the store's short check+write
// transactions: the check and the commit happen while no other budget-changing
// writer can interleave, so a write that would exceed the cap is never
// committed. Services constructed directly without an App (unit tests) may
// leave it nil, which behaves as an unserialized single-process writer.
type nodeChainBudgetGate struct {
	mu sync.Mutex
}

func (g *nodeChainBudgetGate) lock() func() {
	if g == nil {
		return func() {}
	}
	g.mu.Lock()
	return g.mu.Unlock
}

// referenceExclusion identifies the row being updated so budget accounting can
// remove that row's old references before adding its new ones. Skipping the
// row (rather than blindly deleting its old chain from the reference set)
// keeps another row's reference to the same chain counted.
type referenceExclusion struct {
	entryID   int64
	accountID int64
}

func entryChainReference(e domain.Entry) (int64, bool) {
	if e.Mode != domain.EntryModeChain || e.ChainID == nil || *e.ChainID <= 0 {
		return 0, false
	}
	return *e.ChainID, true
}

func accountChainReference(a domain.Account) (int64, bool) {
	if a.Target == nil || a.Target.Kind != domain.TargetKindChain || a.Target.ChainID == nil || *a.Target.ChainID <= 0 {
		return 0, false
	}
	return *a.Target.ChainID, true
}

// referenceChainSets rebuilds the explicit chain-reference sets in one pass:
// full is the current committed set (including the updated row's previous
// references), after omits the updated row's references. A chain referenced by
// several entries/accounts is present once in each set; duplicates never count
// more than once. Both sets are needed to compare a write's budget before and
// after, including legacy databases that already exceed the cap.
func referenceChainSets(ctx context.Context, st Store, ex referenceExclusion) (full, after map[int64]bool, err error) {
	full = map[int64]bool{}
	after = map[int64]bool{}
	entries, err := st.ListEntries(ctx)
	if err != nil {
		return nil, nil, mapStoreErr(err)
	}
	for _, e := range entries {
		if id, ok := entryChainReference(e); ok {
			full[id] = true
			if ex.entryID == 0 || e.ID != ex.entryID {
				after[id] = true
			}
		}
		accounts, err := st.ListAccounts(ctx, e.ID)
		if err != nil {
			return nil, nil, mapStoreErr(err)
		}
		for _, a := range accounts {
			if id, ok := accountChainReference(a); ok {
				full[id] = true
				if ex.accountID == 0 || a.ID != ex.accountID {
					after[id] = true
				}
			}
		}
	}
	return full, after, nil
}

// nodeChainBudgetTotal computes the shared candidate-outbound total over
// enabled node chains that are managed, explicitly referenced, newly added, or
// the target of a chain write (target replaces the stored row's contribution).
func nodeChainBudgetTotal(chains []domain.Chain, refs map[int64]bool, target *domain.Chain, added []int64) int {
	addSet := make(map[int64]bool, len(added))
	for _, id := range added {
		if id > 0 {
			addSet[id] = true
		}
	}
	total := 0
	foundTarget := false
	count := func(c domain.Chain) {
		if c.Mode != domain.ChainModeNode || !c.Enabled {
			return
		}
		total += nodeChainOutboundCost(c)
	}
	for _, c := range chains {
		if target != nil && c.ID == target.ID {
			c = *target
			foundTarget = true
		}
		if !c.Managed && !refs[c.ID] && !addSet[c.ID] && (target == nil || c.ID != target.ID) {
			continue
		}
		count(c)
	}
	if target != nil && !foundTarget {
		count(*target)
	}
	return total
}

func nodeChainBudgetError(total int) error {
	if total <= NodeChainOutboundBudget {
		return nil
	}
	return ConflictError(fmt.Sprintf("node chain outbound budget exceeded: %d of %d (sum of candidate_limit x max_hops over enabled referenced/managed node chains)", total, NodeChainOutboundBudget))
}

// nodeChainBudgetChangeError validates a write by comparing the committed
// total (oldTotal) with the total after the write (newTotal). A legacy
// database may already exceed the cap (for example data written by an earlier
// build with a larger limit): in that state only non-increasing changes are
// allowed, so an operator can disable or shrink chains back within the cap;
// any increase is still rejected. Once oldTotal is within the cap the normal
// absolute check applies.
func nodeChainBudgetChangeError(oldTotal, newTotal int) error {
	if oldTotal > NodeChainOutboundBudget {
		if newTotal > oldTotal {
			return nodeChainBudgetError(newTotal)
		}
		return nil
	}
	return nodeChainBudgetError(newTotal)
}

// checkReferenceBudget validates that changing the updated row's explicit
// references to addedChainIDs stays within the shared budget (or, on a legacy
// over-limit database, does not increase it). Callers must hold the budget
// gate across this check and the store write.
func checkReferenceBudget(ctx context.Context, st Store, ex referenceExclusion, added []int64) error {
	if len(added) == 0 {
		return nil
	}
	chains, err := st.ListChains(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	fullRefs, afterRefs, err := referenceChainSets(ctx, st, ex)
	if err != nil {
		return err
	}
	oldTotal := nodeChainBudgetTotal(chains, fullRefs, nil, nil)
	newTotal := nodeChainBudgetTotal(chains, afterRefs, nil, added)
	return nodeChainBudgetChangeError(oldTotal, newTotal)
}

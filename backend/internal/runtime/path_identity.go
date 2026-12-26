package runtime

import (
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// outboundView is the routing view of one active engine generation. Besides
// asking whether a tag exists, it verifies that the generation's tag still
// carries the path identity the caller expects. A rebuild can reuse a
// candidate slot (ac:<chain>:<slot>:<hop>) or a fixed-chain hop tag
// (c:<chain>:<hop>) for a different path while the old generation is still
// active and draining; tag presence alone would then dial the old path while
// the policy/health describes the new one. Every consumer (routing,
// reachability, candidate probing, DialNodeAccess and the node-access runtime
// view) goes through these helpers.
type outboundView struct {
	h *EngineHandle
}

func newOutboundView(h *EngineHandle) outboundView { return outboundView{h: h} }

func (v outboundView) valid() bool { return v.h != nil && v.h.engine != nil }

func (v outboundView) hasTag(tag string) bool {
	return v.valid() && tag != "" && v.h.engine.HasTag(tag)
}

// tagMatches reports whether tag exists in the generation and carries the
// expected path identity. Specs built by BuildSpec always record an identity
// for candidate/fixed-chain tags; a tag with no recorded identity (legacy or
// hand-built specs) falls back to presence so old generations keep working.
func (v outboundView) tagMatches(tag, identity string) bool {
	if !v.hasTag(tag) {
		return false
	}
	if identity == "" || v.h.spec.CandidatePaths == nil {
		return true
	}
	got, ok := v.h.spec.CandidatePaths[tag]
	if !ok {
		return true
	}
	return got == identity
}

// candidateReady reports whether every hop of cand is present in the active
// generation at the expected path identity.
func (v outboundView) candidateReady(chainID int64, cand domain.ChainCandidate) bool {
	if len(cand.Hops) == 0 || cand.Slot < 0 {
		return false
	}
	for i := range cand.Hops {
		if !v.tagMatches(domain.AutoChainTag(chainID, cand.Slot, i), cand.PathKey) {
			return false
		}
	}
	return true
}

// fixedChainReady reports whether every hop of a fixed chain is present in the
// active generation at the chain's current hop sequence.
func (v outboundView) fixedChainReady(chain domain.Chain) bool {
	if len(chain.Hops) == 0 {
		return false
	}
	identity := domain.FixedChainPathIdentity(chain.ID, chain.Hops)
	for i := range chain.Hops {
		if !v.tagMatches(domain.ChainTag(chain.ID, i), identity) {
			return false
		}
	}
	return true
}

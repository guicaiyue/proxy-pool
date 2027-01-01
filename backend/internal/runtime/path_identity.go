package runtime

import (
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// outboundView is the routing view of one active engine generation. Candidate
// outbound tags are derived from path content (n:<h0> for hop 0 and
// p:<h0>/.../<hi> for hops i>=1), so a tag present in a generation always
// routes to that exact node sequence: reusing a candidate slot for a different
// path produces a different tag, which is absent from the old generation until
// rebuilt. Candidate readiness is therefore pure tag presence. Every consumer
// (routing, reachability, candidate probing, DialNodeAccess and the node-access
// runtime view) goes through these helpers.
type outboundView struct {
	h *EngineHandle
}

func newOutboundView(h *EngineHandle) outboundView { return outboundView{h: h} }

func (v outboundView) valid() bool { return v.h != nil && v.h.engine != nil }

func (v outboundView) hasTag(tag string) bool {
	return v.valid() && tag != "" && v.h.engine.HasTag(tag)
}

// candidateReadyWithTags checks every hop against the active generation,
// deriving tags from the path when a complete precomputed list is unavailable.
func (v outboundView) candidateReadyWithTags(cand domain.NodeAccessPath, hopTags []string) bool {
	if len(cand.Hops) == 0 {
		return false
	}
	cached := len(hopTags) == len(cand.Hops)
	for i := range cand.Hops {
		tag := ""
		if cached {
			tag = hopTags[i]
		} else {
			tag = domain.PathHopTag(cand.Hops, i)
		}
		if !v.hasTag(tag) {
			return false
		}
	}
	return true
}

package app

import "github.com/guicaiyue/proxy-pool/backend/internal/domain"

// testPath builds a NodeAccessPath whose Tag and RelayNodeKey are always
// derived from Hops so fixtures can never drift into inconsistent tags.
func testPath(landing domain.NodeKey, hops ...domain.NodeKey) domain.NodeAccessPath {
	var relay domain.NodeKey
	if len(hops) == 2 {
		relay = hops[0]
	}
	return domain.NodeAccessPath{
		LandingNodeKey: landing,
		RelayNodeKey:   relay,
		Hops:           append([]domain.NodeKey(nil), hops...),
		Tag:            domain.PathTerminalTag(hops),
		Active:         true,
	}
}

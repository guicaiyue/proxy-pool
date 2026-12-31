package domain

// testPath builds a NodeAccessPath fixture from a landing and its hop sequence.
// The content tag and relay key are always derived from hops, so a fixture can
// never drift from PathTerminalTag / ValidateNodeAccessPath. Domain tests must
// never hand-craft tag strings on path fixtures.
func testPath(landing NodeKey, hops ...NodeKey) NodeAccessPath {
	relay := NodeKey("")
	if len(hops) > 1 {
		relay = hops[0]
	}
	return NodeAccessPath{
		LandingNodeKey: landing,
		RelayNodeKey:   relay,
		Hops:           append([]NodeKey(nil), hops...),
		Tag:            PathTerminalTag(hops),
		Active:         true,
	}
}

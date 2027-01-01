package domain

import "time"

// Zone assigns a country to a routing zone group.
type Zone struct {
	Country   string    `json:"country"`
	Zone      string    `json:"zone"`
	UpdatedAt time.Time `json:"updated_at"`
}

// PolicySnapshot is the cheap control-plane snapshot. Policy changes replace
// it atomically; they never require rebuilding the engine box.
type PolicySnapshot struct {
	Revision    string    `json:"revision"`
	GeneratedAt time.Time `json:"generated_at"`
	// NodeAccessSampleTTL is the optional path-sample age limit; <=0 means
	// samples never expire by age and stay valid until the next measurement.
	NodeAccessSampleTTL time.Duration       `json:"node_access_sample_ttl"`
	Entries             []Entry             `json:"entries"`
	Accounts            []Account           `json:"accounts"`
	NodeAccessLandings  []NodeAccessLanding `json:"node_access_landings"`
	Zones               []Zone              `json:"zones"`
	Nodes               []NodeRoute         `json:"nodes"`
}

// EntryByID looks up an entry in the snapshot.
func (p PolicySnapshot) EntryByID(id int64) (Entry, bool) {
	for _, e := range p.Entries {
		if e.ID == id {
			return e, true
		}
	}
	return Entry{}, false
}

// NodeAccessLandingByKey looks up a landing in the snapshot by its node key.
func (p PolicySnapshot) NodeAccessLandingByKey(landing NodeKey) (NodeAccessLanding, bool) {
	for _, l := range p.NodeAccessLandings {
		if l.LandingNodeKey != "" && l.LandingNodeKey == landing {
			return l, true
		}
	}
	return NodeAccessLanding{}, false
}

// AccountsForEntry returns the accounts of one entry.
func (p PolicySnapshot) AccountsForEntry(entryID int64) []Account {
	out := make([]Account, 0)
	for _, a := range p.Accounts {
		if a.EntryID == entryID {
			out = append(out, a)
		}
	}
	return out
}

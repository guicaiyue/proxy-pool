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
	Revision    string      `json:"revision"`
	GeneratedAt time.Time   `json:"generated_at"`
	Entries     []Entry     `json:"entries"`
	Accounts    []Account   `json:"accounts"`
	Chains      []Chain     `json:"chains"`
	Zones       []Zone      `json:"zones"`
	Nodes       []NodeRoute `json:"nodes"`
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

// ChainByID looks up a chain in the snapshot.
func (p PolicySnapshot) ChainByID(id int64) (Chain, bool) {
	for _, c := range p.Chains {
		if c.ID == id {
			return c, true
		}
	}
	return Chain{}, false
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

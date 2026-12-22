package domain

// NodeConfig is the full normalized node configuration used to build engine
// outbounds. Config holds the sing-box outbound options without the tag (the
// engine assigns tags).
type NodeConfig struct {
	Key       NodeKey
	Name      string
	Protocol  string
	Server    string
	Port      int
	Transport Transport
	Security  Security
	Country   string
	// ExitCountry and ExitIP come from the node's last measured exit profile.
	// They are read-only routing inputs: country filters fall back to
	// ExitCountry when Country is empty, and IP-family filters read ExitIP.
	ExitCountry string
	ExitIP      string
	Tags        []string
	Disabled    bool
	// DNSServers is the effective DNS server list for this node (node
	// override, else the first present source with a non-empty list, else
	// empty to inherit the global setting).
	DNSServers []string `json:"-"`
	// SourceIDs lists the sources that currently provide this node.
	SourceIDs []int64
	Config    map[string]any
}

// NodeRecord is a node contribution staged by one source run.
type NodeRecord struct {
	NodeConfig
	SourceID int64
}

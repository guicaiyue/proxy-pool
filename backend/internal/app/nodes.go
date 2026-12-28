package app

import (
	"context"
	"sort"
	"strings"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// NodePatch is a partial node update. Nil fields are unchanged.
type NodePatch struct {
	Disabled *bool
	Tags     *[]string
	Note     *string
	Country  *string
	// DNSServers replaces the node-level DNS override when non-nil. An empty
	// slice clears the override so the node inherits from its source/global
	// settings again.
	DNSServers *[]string
}

// NodeService implements the node catalog endpoints.
type NodeService struct {
	clock   Clock
	store   Store
	bus     EventBus
	catalog *CatalogService
}

// List returns one page of nodes.
func (s *NodeService) List(ctx context.Context, filter NodeFilter, page Page) ([]domain.Node, string, error) {
	p, err := normalizePage(page)
	if err != nil {
		return nil, "", err
	}
	items, next, err := s.store.ListNodes(ctx, filter, p)
	if err != nil {
		return nil, "", mapStoreErr(err)
	}
	if err := s.populateNodeQuality(ctx, items); err != nil {
		return nil, "", err
	}
	return items, next, nil
}

// Get returns one node.
func (s *NodeService) Get(ctx context.Context, key domain.NodeKey) (domain.Node, error) {
	n, err := s.store.GetNode(ctx, key)
	if err != nil {
		return domain.Node{}, mapStoreErr(err)
	}
	items := []domain.Node{n}
	if err := s.populateNodeQuality(ctx, items); err != nil {
		return domain.Node{}, err
	}
	n = items[0]
	return n, nil
}

// populateNodeQuality attaches the read-only tier/quality view maintained by
// the node probe/tier scheduler. Quality rows are keyed by node_key and are
// absent for nodes that have not been evaluated yet.
func (s *NodeService) populateNodeQuality(ctx context.Context, nodes []domain.Node) error {
	if len(nodes) == 0 {
		return nil
	}
	states, err := s.store.ListNodeQualityStates(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	byKey := make(map[domain.NodeKey]domain.NodeQualityState, len(states))
	for _, state := range states {
		byKey[state.NodeKey] = state
	}
	for i := range nodes {
		state, ok := byKey[nodes[i].Key]
		if !ok {
			continue
		}
		tier := state.Tier
		score := state.QualityScore
		updated := state.UpdatedAt
		nodes[i].QualityTier = &tier
		nodes[i].QualityScore = &score
		nodes[i].QualityReason = state.Reason
		nodes[i].QualityUpdatedAt = &updated
	}
	return nil
}

// Update applies a partial update to one node with If-Match semantics.
func (s *NodeService) Update(ctx context.Context, key domain.NodeKey, expectRevision string, patch NodePatch) (domain.Node, error) {
	cur, err := s.store.GetNode(ctx, key)
	if err != nil {
		return domain.Node{}, mapStoreErr(err)
	}
	if expectRevision == "" {
		return domain.Node{}, PreconditionError("If-Match revision is required", cur.Revision)
	}
	if expectRevision != cur.Revision {
		return domain.Node{}, PreconditionError("revision does not match", cur.Revision)
	}
	if err := validateNodePatch(patch); err != nil {
		return domain.Node{}, err
	}
	n, err := s.store.UpdateNode(ctx, key, func(n *domain.Node) error {
		applyNodePatch(n, patch)
		return nil
	})
	if err != nil {
		return domain.Node{}, mapStoreErr(err)
	}
	if s.catalog != nil {
		if err := s.catalog.Refresh(ctx); err != nil {
			return n, err
		}
		s.catalog.wakeNodeAccess()
	}
	publish(ctx, s.bus, s.clock, domain.EventNodeCatalogChanged, map[string]any{"node_key": string(key)})
	return n, nil
}

// Bulk applies the same patch to many nodes.
func (s *NodeService) Bulk(ctx context.Context, keys []domain.NodeKey, patch NodePatch) ([]domain.Node, error) {
	if len(keys) == 0 {
		return nil, ValidationErrorf("keys", "at least one node key is required")
	}
	if err := validateNodePatch(patch); err != nil {
		return nil, err
	}
	items, err := s.store.UpdateNodesBulk(ctx, keys, func(n *domain.Node) {
		applyNodePatch(n, patch)
	})
	if err != nil {
		return nil, mapStoreErr(err)
	}
	if s.catalog != nil {
		if err := s.catalog.Refresh(ctx); err != nil {
			return items, err
		}
		s.catalog.wakeNodeAccess()
	}
	publish(ctx, s.bus, s.clock, domain.EventNodeCatalogChanged, map[string]any{"count": len(items)})
	return items, nil
}

// Profile returns a node's exit profile.
func (s *NodeService) Profile(ctx context.Context, key domain.NodeKey) (domain.NodeProfile, bool, error) {
	p, ok, err := s.store.GetNodeProfile(ctx, key)
	if err != nil {
		return domain.NodeProfile{}, false, mapStoreErr(err)
	}
	if !ok {
		if _, err := s.store.GetNode(ctx, key); err != nil {
			return domain.NodeProfile{}, false, mapStoreErr(err)
		}
	}
	return p, ok, nil
}

func validateNodePatch(patch NodePatch) error {
	if patch.Country != nil {
		c := strings.TrimSpace(*patch.Country)
		if c != "" && len(c) != 2 {
			return ValidationErrorf("country", "must be an ISO 3166 alpha-2 code or empty")
		}
	}
	if patch.Note != nil && len(*patch.Note) > 2000 {
		return ValidationErrorf("note", "must be at most 2000 characters")
	}
	if patch.Tags != nil && len(*patch.Tags) > 32 {
		return ValidationErrorf("tags", "at most 32 tags are allowed")
	}
	if patch.DNSServers != nil {
		if len(*patch.DNSServers) > 16 {
			return ValidationErrorf("dns_servers", "at most 16 dns servers are allowed")
		}
		for _, srv := range *patch.DNSServers {
			if err := domain.ValidateDNSServer(srv); err != nil {
				return ValidationErrorf("dns_servers", "%v", err)
			}
		}
	}
	return nil
}

func applyNodePatch(n *domain.Node, patch NodePatch) {
	if patch.Disabled != nil {
		n.Disabled = *patch.Disabled
	}
	if patch.Country != nil {
		n.Country = strings.ToUpper(strings.TrimSpace(*patch.Country))
		if n.Country == "" {
			n.CountrySource = ""
		} else {
			n.CountrySource = "manual"
		}
	}
	if patch.Note != nil {
		n.Note = *patch.Note
	}
	if patch.Tags != nil {
		tags := make([]string, 0, len(*patch.Tags))
		seen := make(map[string]bool, len(*patch.Tags))
		for _, t := range *patch.Tags {
			t = strings.TrimSpace(t)
			if t == "" || seen[t] {
				continue
			}
			seen[t] = true
			tags = append(tags, t)
		}
		sort.Strings(tags)
		n.Tags = tags
	}
	if patch.DNSServers != nil {
		servers := make([]string, 0, len(*patch.DNSServers))
		seen := make(map[string]bool, len(*patch.DNSServers))
		for _, srv := range *patch.DNSServers {
			s := strings.TrimSpace(srv)
			if s == "" || seen[s] {
				continue
			}
			seen[s] = true
			servers = append(servers, s)
		}
		n.DNSServers = servers
	}
}

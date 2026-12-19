package app

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// NodeChainOutboundBudget caps the total candidate outbound count of enabled
// referenced node chains: Σ(candidate_limit × hops). It is named so the
// default (4096 after the 300-node load-test calibration) has one source of
// truth and can be recalibrated later.
const NodeChainOutboundBudget = 4096

// ChainInput creates a chain.
type ChainInput struct {
	Name           string
	Enabled        bool
	Hops           []domain.NodeKey
	Mode           domain.ChainMode
	Filter         domain.Filter
	MinHops        int
	MaxHops        int
	CandidateLimit int
	ProbeURL       string
	LandingNodeKey domain.NodeKey
}

// ChainPatch partially updates a chain. LandingNodeKey is intentionally not
// patchable: the landing node is immutable after creation.
type ChainPatch struct {
	Name           *string
	Enabled        *bool
	Hops           *[]domain.NodeKey
	Mode           *domain.ChainMode
	Filter         *domain.Filter
	MinHops        *int
	MaxHops        *int
	CandidateLimit *int
	ProbeURL       *string
}

// ChainService manages chains.
type ChainService struct {
	clock       Clock
	store       Store
	bus         EventBus
	catalog     *CatalogService
	nodeFlights *nodeChainProbeCoordinator
}

// List returns all chains.
func (s *ChainService) List(ctx context.Context) ([]domain.Chain, error) {
	return s.ListFiltered(ctx, "", "")
}

// ListFiltered returns chains optionally narrowed by mode and landing node
// key. Both filters are exact matches; an empty value disables that filter.
func (s *ChainService) ListFiltered(ctx context.Context, mode domain.ChainMode, landingNodeKey string) ([]domain.Chain, error) {
	m := domain.ChainMode(strings.ToLower(strings.TrimSpace(string(mode))))
	if m != "" && !m.Valid() {
		return nil, ValidationErrorf("mode", "mode must be fixed, auto or node")
	}
	landing := strings.TrimSpace(landingNodeKey)
	chains, err := s.store.ListChains(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	if m != "" || landing != "" {
		filtered := make([]domain.Chain, 0, len(chains))
		for _, c := range chains {
			if m != "" && c.Mode != m {
				continue
			}
			if landing != "" && string(c.LandingNodeKey) != landing {
				continue
			}
			filtered = append(filtered, c)
		}
		chains = filtered
	}
	if err := s.populateAutoChainHops(ctx, chains); err != nil {
		return nil, err
	}
	return chains, nil
}

// Get returns one chain.
func (s *ChainService) Get(ctx context.Context, id int64) (domain.Chain, error) {
	c, err := s.store.GetChain(ctx, id)
	if err != nil {
		return domain.Chain{}, mapStoreErr(err)
	}
	chains := []domain.Chain{c}
	if err := s.populateAutoChainHops(ctx, chains); err != nil {
		return domain.Chain{}, err
	}
	c = chains[0]
	return c, nil
}

// populateAutoChainHops fills the read-only Hops view of auto and node chains
// with the currently selected candidate path. Fixed chains are left untouched.
func (s *ChainService) populateAutoChainHops(ctx context.Context, chains []domain.Chain) error {
	hasAuto, hasNode := false, false
	for _, c := range chains {
		switch c.Mode {
		case domain.ChainModeAuto:
			hasAuto = true
		case domain.ChainModeNode:
			hasNode = true
		}
	}
	if !hasAuto && !hasNode {
		return nil
	}
	configs, err := s.store.ListNodeConfigs(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	health, err := s.store.GetHealthIndex(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	settings, err := s.store.GetSettings(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	routes := nodeRoutesFromConfigs(configs)
	for i := range chains {
		switch chains[i].Mode {
		case domain.ChainModeAuto:
			candidates, err := s.store.ListChainCandidates(ctx, chains[i].ID)
			if err != nil {
				return mapStoreErr(err)
			}
			chains[i].Candidates = candidates
			chains[i].Hops = selectAutoChainHops(candidates, pathHealthFromCandidates(candidates), routes, health, settings.AutoChainToleranceMS)
		case domain.ChainModeNode:
			candidates, err := s.store.ListChainCandidates(ctx, chains[i].ID)
			if err != nil {
				return mapStoreErr(err)
			}
			chains[i].Candidates = candidates
			chains[i].Hops = selectNodeChainHops(candidates, pathHealthFromCandidates(candidates), routes, health, settings.AutoChainToleranceMS)
		}
	}
	return nil
}

// ListCandidates returns the active candidate paths and their rolling health.
func (s *ChainService) ListCandidates(ctx context.Context, id int64) ([]domain.ChainCandidate, error) {
	items, err := s.store.ListChainCandidates(ctx, id)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	return items, nil
}

// RefreshCandidates regenerates the candidate paths for one auto or node chain
// and refreshes the catalog/engine only when the active candidate set changed.
func (s *ChainService) RefreshCandidates(ctx context.Context, id int64) (bool, error) {
	unlock := lockNodeChain(id)
	defer unlock()
	chain, err := s.store.GetChain(ctx, id)
	if err != nil {
		return false, mapStoreErr(err)
	}
	switch chain.Mode {
	case domain.ChainModeAuto:
		changed, err := replaceAutoChainCandidates(ctx, s.store, chain)
		if err != nil {
			return false, err
		}
		if changed && s.catalog != nil {
			_ = s.catalog.Refresh(ctx)
		}
		return changed, nil
	case domain.ChainModeNode:
		changed, err := replaceNodeChainCandidates(ctx, s.store, chain)
		if err != nil {
			return false, mapStoreErr(err)
		}
		if err := s.store.SetChainCandidatesUpdatedAt(ctx, chain.ID, s.clock.Now()); err != nil {
			return false, mapStoreErr(err)
		}
		s.nodeFlights.forget(chain.ID)
		if changed && s.catalog != nil {
			_ = s.catalog.Refresh(ctx)
		}
		return changed, nil
	default:
		return false, WrapInvalid("chain", domain.ErrInvalid)
	}
}

// Create validates hops and creates a chain.
func (s *ChainService) Create(ctx context.Context, in ChainInput) (domain.Chain, error) {
	c := domain.Chain{
		Name:           strings.TrimSpace(in.Name),
		Enabled:        in.Enabled,
		Hops:           normalizeHops(in.Hops),
		Mode:           in.Mode,
		Filter:         in.Filter,
		MinHops:        in.MinHops,
		MaxHops:        in.MaxHops,
		CandidateLimit: in.CandidateLimit,
		ProbeURL:       in.ProbeURL,
		LandingNodeKey: in.LandingNodeKey,
	}
	c = c.Normalize()
	if err := c.Validate(); err != nil {
		return domain.Chain{}, WrapInvalid("chain", err)
	}
	switch c.Mode {
	case domain.ChainModeFixed:
		if err := s.validateHops(ctx, c.Hops); err != nil {
			return domain.Chain{}, err
		}
	case domain.ChainModeNode:
		if err := s.validateLandingNode(ctx, c.LandingNodeKey); err != nil {
			return domain.Chain{}, err
		}
		if err := s.checkNodeChainBudget(ctx, c); err != nil {
			return domain.Chain{}, err
		}
	}
	created, err := s.store.CreateChain(ctx, c)
	if err != nil {
		return domain.Chain{}, mapStoreErr(err)
	}
	switch created.Mode {
	case domain.ChainModeAuto:
		if _, err := replaceAutoChainCandidates(ctx, s.store, created); err != nil {
			return domain.Chain{}, mapStoreErr(err)
		}
	case domain.ChainModeNode:
		if _, err := replaceNodeChainCandidates(ctx, s.store, created); err != nil {
			return domain.Chain{}, mapStoreErr(err)
		}
		if err := s.store.SetChainCandidatesUpdatedAt(ctx, created.ID, s.clock.Now()); err != nil {
			return domain.Chain{}, mapStoreErr(err)
		}
		reloaded, err := s.store.GetChain(ctx, created.ID)
		if err != nil {
			return domain.Chain{}, mapStoreErr(err)
		}
		created = reloaded
	}
	if s.catalog != nil {
		_ = s.catalog.Refresh(ctx)
	}
	if created.Mode == domain.ChainModeAuto || created.Mode == domain.ChainModeNode {
		chains := []domain.Chain{created}
		if err := s.populateAutoChainHops(ctx, chains); err != nil {
			return domain.Chain{}, err
		}
		created = chains[0]
	}
	return created, nil
}

// Update applies a partial update with If-Match semantics.
func (s *ChainService) Update(ctx context.Context, id int64, expectRevision string, patch ChainPatch) (domain.Chain, error) {
	// Share the per-chain lock with ProbeService so a concurrent probe cannot
	// write candidate health while candidates are being replaced.
	unlock := lockNodeChain(id)
	defer unlock()
	cur, err := s.store.GetChain(ctx, id)
	if err != nil {
		return domain.Chain{}, mapStoreErr(err)
	}
	if expectRevision == "" {
		return domain.Chain{}, PreconditionError("If-Match revision is required", cur.Revision)
	}
	next := applyChainPatch(cur, patch)
	next = next.Normalize()
	if cur.Mode != next.Mode && (cur.Mode == domain.ChainModeNode || next.Mode == domain.ChainModeNode) {
		return domain.Chain{}, ConflictError("chain mode cannot be changed when node chains are involved; create a new chain instead")
	}
	if err := next.Validate(); err != nil {
		return domain.Chain{}, WrapInvalid("chain", err)
	}
	switch next.Mode {
	case domain.ChainModeFixed:
		if err := s.validateHops(ctx, next.Hops); err != nil {
			return domain.Chain{}, err
		}
	case domain.ChainModeNode:
		if err := s.checkNodeChainBudget(ctx, next); err != nil {
			return domain.Chain{}, err
		}
	}
	updated, err := s.store.UpdateChain(ctx, id, expectRevision, func(c *domain.Chain) error {
		*c = next
		return nil
	})
	if err != nil {
		return domain.Chain{}, mapStoreErr(err)
	}
	switch {
	case updated.Mode == domain.ChainModeAuto:
		if _, err := replaceAutoChainCandidates(ctx, s.store, updated); err != nil {
			return domain.Chain{}, mapStoreErr(err)
		}
	case updated.Mode == domain.ChainModeNode:
		if _, err := replaceNodeChainCandidates(ctx, s.store, updated); err != nil {
			return domain.Chain{}, mapStoreErr(err)
		}
		if err := s.store.SetChainCandidatesUpdatedAt(ctx, updated.ID, s.clock.Now()); err != nil {
			return domain.Chain{}, mapStoreErr(err)
		}
		reloaded, err := s.store.GetChain(ctx, updated.ID)
		if err != nil {
			return domain.Chain{}, mapStoreErr(err)
		}
		updated = reloaded
	case cur.Mode == domain.ChainModeAuto:
		// Fixed chains never carry candidate rows; clear rows left over from
		// an auto -> fixed transition.
		if err := s.store.ReplaceChainCandidates(ctx, id, []domain.ChainCandidate{}); err != nil {
			return domain.Chain{}, mapStoreErr(err)
		}
	}
	s.nodeFlights.forget(id)
	if s.catalog != nil {
		_ = s.catalog.Refresh(ctx)
	}
	if updated.Mode == domain.ChainModeAuto || updated.Mode == domain.ChainModeNode {
		chains := []domain.Chain{updated}
		if err := s.populateAutoChainHops(ctx, chains); err != nil {
			return domain.Chain{}, err
		}
		updated = chains[0]
	}
	return updated, nil
}

// Delete removes a chain that is not referenced by an entry or account.
func (s *ChainService) Delete(ctx context.Context, id int64, expectRevision string) error {
	cur, err := s.store.GetChain(ctx, id)
	if err != nil {
		return mapStoreErr(err)
	}
	if expectRevision == "" {
		// If-Match is optional on DELETE; validate only when present.
		expectRevision = cur.Revision
	}
	entries, err := s.store.ListEntries(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	for _, e := range entries {
		if e.ChainID != nil && *e.ChainID == id {
			return ConflictError("chain is referenced by an entry")
		}
		accounts, err := s.store.ListAccounts(ctx, e.ID)
		if err != nil {
			return mapStoreErr(err)
		}
		for _, a := range accounts {
			if a.Target != nil && a.Target.Kind == domain.TargetKindChain && a.Target.ChainID != nil && *a.Target.ChainID == id {
				return ConflictError("chain is referenced by an account")
			}
		}
	}
	if err := s.store.DeleteChain(ctx, id, expectRevision); err != nil {
		return mapStoreErr(err)
	}
	s.nodeFlights.forget(id)
	if s.catalog != nil {
		_ = s.catalog.Refresh(ctx)
	}
	return nil
}

// validateLandingNode ensures a node chain's landing node exists and is not
// disabled. A missing node is validation_failed; a disabled node is
// target_unavailable.
func (s *ChainService) validateLandingNode(ctx context.Context, landing domain.NodeKey) error {
	cfg, err := s.store.GetNodeConfig(ctx, landing)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return ValidationErrorf("landing_node_key", "landing node %s does not exist", landing)
		}
		return mapStoreErr(err)
	}
	if cfg.Disabled {
		return &Error{Code: CodeTargetUnavailable, Detail: "landing node is disabled: " + string(landing)}
	}
	return nil
}

// checkNodeChainBudget enforces the node-chain candidate outbound budget over
// all enabled referenced node chains. The chain being created/updated is always
// counted (replacing its previous row on update), so an update cannot hide its
// new contribution.
func (s *ChainService) checkNodeChainBudget(ctx context.Context, target domain.Chain) error {
	chains, err := s.store.ListChains(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	referenced := map[int64]bool{}
	entries, err := s.store.ListEntries(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	for _, e := range entries {
		if e.Mode == domain.EntryModeChain && e.ChainID != nil {
			referenced[*e.ChainID] = true
		}
		accounts, err := s.store.ListAccounts(ctx, e.ID)
		if err != nil {
			return mapStoreErr(err)
		}
		for _, a := range accounts {
			if a.Target != nil && a.Target.Kind == domain.TargetKindChain && a.Target.ChainID != nil {
				referenced[*a.Target.ChainID] = true
			}
		}
	}
	total := 0
	foundTarget := false
	count := func(c domain.Chain) {
		if c.Mode != domain.ChainModeNode || !c.Enabled {
			return
		}
		hops := len(c.Hops)
		if hops == 0 {
			hops = c.MaxHops
		}
		if hops <= 0 {
			hops = 1
		}
		limit := c.CandidateLimit
		if limit < 2 {
			limit = 2
		}
		total += limit * hops
	}
	for _, c := range chains {
		if c.ID == target.ID {
			c = target
			foundTarget = true
		}
		if c.ID != target.ID && !referenced[c.ID] {
			continue
		}
		count(c)
	}
	if !foundTarget {
		count(target)
	}
	if total > NodeChainOutboundBudget {
		return ConflictError(fmt.Sprintf("node chain outbound budget exceeded: %d of %d (sum of candidate_limit x hops over enabled referenced node chains)", total, NodeChainOutboundBudget))
	}
	return nil
}

func normalizeHops(hops []domain.NodeKey) []domain.NodeKey {
	out := make([]domain.NodeKey, len(hops))
	for i, h := range hops {
		out[i] = domain.NodeKey(strings.TrimSpace(string(h)))
	}
	return out
}

func applyChainPatch(cur domain.Chain, patch ChainPatch) domain.Chain {
	next := cur
	if patch.Name != nil {
		next.Name = strings.TrimSpace(*patch.Name)
	}
	if patch.Enabled != nil {
		next.Enabled = *patch.Enabled
	}
	if patch.Hops != nil {
		next.Hops = normalizeHops(*patch.Hops)
	}
	if patch.Mode != nil {
		next.Mode = *patch.Mode
	}
	if patch.Filter != nil {
		next.Filter = *patch.Filter
	}
	if patch.MinHops != nil {
		next.MinHops = *patch.MinHops
	}
	if patch.MaxHops != nil {
		next.MaxHops = *patch.MaxHops
	}
	if patch.CandidateLimit != nil {
		next.CandidateLimit = *patch.CandidateLimit
	}
	if patch.ProbeURL != nil {
		next.ProbeURL = *patch.ProbeURL
	}
	return next
}

func (s *ChainService) validateHops(ctx context.Context, hops []domain.NodeKey) error {
	configs, err := s.store.ListNodeConfigs(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	byKey := make(map[domain.NodeKey]domain.NodeConfig, len(configs))
	for _, cfg := range configs {
		byKey[cfg.Key] = cfg
	}
	for _, h := range hops {
		cfg, ok := byKey[h]
		if !ok {
			return ValidationErrorf("hops", "node %s does not exist", h)
		}
		if cfg.Disabled {
			return &Error{Code: CodeTargetUnavailable, Detail: "chain hop node is disabled: " + string(h)}
		}
	}
	return nil
}

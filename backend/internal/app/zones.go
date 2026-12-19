package app

import (
	"context"
	"sort"
	"strings"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// ZoneService implements /zones.
type ZoneService struct {
	clock   Clock
	store   Store
	bus     EventBus
	catalog *CatalogService
}

// List returns all zones sorted by country.
func (s *ZoneService) List(ctx context.Context) ([]domain.Zone, error) {
	zones, err := s.store.ListZones(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	sort.Slice(zones, func(i, j int) bool { return zones[i].Country < zones[j].Country })
	return zones, nil
}

// Update sets one country's zone.
func (s *ZoneService) Update(ctx context.Context, country, zone string) (domain.Zone, error) {
	country = strings.ToUpper(strings.TrimSpace(country))
	zone = strings.TrimSpace(zone)
	if len(country) != 2 {
		return domain.Zone{}, ValidationErrorf("country", "must be an ISO 3166 alpha-2 code")
	}
	if zone == "" || len(zone) > 64 {
		return domain.Zone{}, ValidationErrorf("zone", "must be 1..64 characters")
	}
	zones, err := s.store.ListZones(ctx)
	if err != nil {
		return domain.Zone{}, mapStoreErr(err)
	}
	now := s.clock.Now()
	updated := domain.Zone{Country: country, Zone: zone, UpdatedAt: now}
	replaced := false
	for i := range zones {
		if zones[i].Country == country {
			zones[i] = updated
			replaced = true
			break
		}
	}
	if !replaced {
		zones = append(zones, updated)
	}
	sort.Slice(zones, func(i, j int) bool { return zones[i].Country < zones[j].Country })
	if err := s.store.PutZones(ctx, zones); err != nil {
		return domain.Zone{}, mapStoreErr(err)
	}
	if s.catalog != nil {
		_ = s.catalog.PublishPolicy(ctx)
	}
	return updated, nil
}

// Sync fills zones for countries present in the catalog that have no explicit
// zone yet, using the "auto" zone. Existing zones are preserved.
func (s *ZoneService) Sync(ctx context.Context) ([]domain.Zone, error) {
	zones, err := s.store.ListZones(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	configs, err := s.store.ListNodeConfigs(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	have := make(map[string]bool, len(zones))
	for _, z := range zones {
		have[z.Country] = true
	}
	now := s.clock.Now()
	changed := false
	for _, cfg := range configs {
		if cfg.Disabled {
			continue
		}
		country := strings.ToUpper(strings.TrimSpace(cfg.Country))
		if len(country) != 2 || have[country] {
			continue
		}
		have[country] = true
		zones = append(zones, domain.Zone{Country: country, Zone: "auto", UpdatedAt: now})
		changed = true
	}
	sort.Slice(zones, func(i, j int) bool { return zones[i].Country < zones[j].Country })
	if changed {
		if err := s.store.PutZones(ctx, zones); err != nil {
			return nil, mapStoreErr(err)
		}
		if s.catalog != nil {
			_ = s.catalog.PublishPolicy(ctx)
		}
	}
	return zones, nil
}

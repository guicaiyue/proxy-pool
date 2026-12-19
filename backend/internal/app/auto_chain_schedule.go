package app

import "context"

// ProbeAllAutoChains refreshes candidates for every enabled auto chain and
// probes each candidate using the current settings. It is the entry point for
// the independent auto-chain schedule. With no enabled auto chains it only
// reads the settings and chain list, leaving state untouched.
//
// probeAutoChains owns the autoMu lock, so this method must not take it.
func (s *ProbeService) ProbeAllAutoChains(ctx context.Context) error {
	settings, err := s.store.GetSettings(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	return s.probeAutoChains(ctx, settings)
}

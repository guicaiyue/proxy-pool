package domain

import "testing"

// TestSystemSlotsReturnsDeepCopy pins that editing a returned slot cannot
// corrupt the seeding table: the inner country and quality-tier slices must be
// copies too, not views into the package-level definitions.
func TestSystemSlotsReturnsDeepCopy(t *testing.T) {
	before := make([]SystemSlot, len(SystemEntrySlots))
	for i, slot := range SystemEntrySlots {
		before[i] = SystemSlot{
			Key:              slot.Key,
			Name:             slot.Name,
			Countries:        append([]string(nil), slot.Countries...),
			ExcludeCountries: append([]string(nil), slot.ExcludeCountries...),
			LatencyMS:        slot.LatencyMS,
			QualityTiers:     append([]NodeTier(nil), slot.QualityTiers...),
		}
	}

	slots := SystemSlots()
	slots[0].Name = "mutated"
	slots[0].LatencyMS = 1
	for i := range slots {
		if len(slots[i].Countries) > 0 {
			slots[i].Countries[0] = "zz"
		}
		if len(slots[i].ExcludeCountries) > 0 {
			slots[i].ExcludeCountries[0] = "zz"
		}
		if len(slots[i].QualityTiers) > 0 {
			slots[i].QualityTiers[0] = NodeTierBad
		}
	}

	again := SystemSlots()
	if len(again) != len(before) {
		t.Fatalf("slot count = %d, want %d", len(again), len(before))
	}
	for i := range before {
		got, want := again[i], before[i]
		if got.Key != want.Key || got.Name != want.Name || got.LatencyMS != want.LatencyMS {
			t.Fatalf("slot %d = %+v, want %+v", i, got, want)
		}
		if len(got.Countries) != len(want.Countries) {
			t.Fatalf("slot %d countries = %v, want %v", i, got.Countries, want.Countries)
		}
		for j := range want.Countries {
			if got.Countries[j] != want.Countries[j] {
				t.Fatalf("slot %d countries = %v, want %v", i, got.Countries, want.Countries)
			}
		}
		if len(got.ExcludeCountries) != len(want.ExcludeCountries) {
			t.Fatalf("slot %d exclude_countries = %v, want %v", i, got.ExcludeCountries, want.ExcludeCountries)
		}
		for j := range want.ExcludeCountries {
			if got.ExcludeCountries[j] != want.ExcludeCountries[j] {
				t.Fatalf("slot %d exclude_countries = %v, want %v", i, got.ExcludeCountries, want.ExcludeCountries)
			}
		}
		if len(got.QualityTiers) != len(want.QualityTiers) {
			t.Fatalf("slot %d quality_tiers = %v, want %v", i, got.QualityTiers, want.QualityTiers)
		}
		for j := range want.QualityTiers {
			if got.QualityTiers[j] != want.QualityTiers[j] {
				t.Fatalf("slot %d quality_tiers = %v, want %v", i, got.QualityTiers, want.QualityTiers)
			}
		}
	}
}

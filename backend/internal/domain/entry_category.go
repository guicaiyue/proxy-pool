package domain

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// SystemCategoryLowLatencyName is the seeded name of the system category that
// groups the permanent system ports (low latency, high quality and the region
// ports). The name is only a default: the category is identified by System, not
// by this string.
const SystemCategoryLowLatencyName = "低延迟"

// SystemCategoryLowLatencyMS is the latency ceiling of the low-latency port and
// the region ports: nodes measured at or below it are candidates.
const SystemCategoryLowLatencyMS int64 = 500

// SystemCategoryHighQualityMS is the latency ceiling of the high-quality port.
// It is wider than the low-latency ceiling because the tier gate is what makes
// the port "high quality"; the latency gate only drops slow T1 nodes.
const SystemCategoryHighQualityMS int64 = 1000

// System slot keys identify the permanent port entries seeded in the system
// category. A slot is a stable identity: renaming or re-filtering an entry does
// not make the server seed a duplicate, and a slot never moves to another
// category. Region slots are the coarse country buckets handed to programs that
// need one exit per region.
const (
	SystemSlotLowLatency   = "low_latency"
	SystemSlotHongKong     = "hk"
	SystemSlotSingapore    = "sg"
	SystemSlotTaiwan       = "tw"
	SystemSlotUnitedStates = "us"
	SystemSlotJapan        = "jp"
	SystemSlotOther        = "other"
	SystemSlotHighQuality  = "high_quality"
)

// SystemSlot is one permanent system port: its stable key, its display name
// fragment and the filter it seeds. Countries is an allow list; when empty,
// ExcludeCountries removes the region slots from the catch-all bucket instead.
// QualityTiers restricts the slot to nodes evaluated at those quality tiers
// (empty means no tier gate).
type SystemSlot struct {
	Key              string
	Name             string
	Countries        []string
	ExcludeCountries []string
	LatencyMS        int64
	QualityTiers     []NodeTier
}

// SystemEntrySlots lists every permanent system port in seeding order. The
// order also fixes the port allocation order on a fresh installation (the
// lowest free port in the system window goes to the first missing slot).
var SystemEntrySlots = []SystemSlot{
	{Key: SystemSlotLowLatency, Name: SystemCategoryLowLatencyName, LatencyMS: SystemCategoryLowLatencyMS},
	{Key: SystemSlotHongKong, Name: "香港", Countries: []string{"hk"}, LatencyMS: SystemCategoryLowLatencyMS},
	{Key: SystemSlotSingapore, Name: "新加坡", Countries: []string{"sg"}, LatencyMS: SystemCategoryLowLatencyMS},
	{Key: SystemSlotTaiwan, Name: "台湾", Countries: []string{"tw"}, LatencyMS: SystemCategoryLowLatencyMS},
	{Key: SystemSlotUnitedStates, Name: "美国", Countries: []string{"us"}, LatencyMS: SystemCategoryLowLatencyMS},
	{Key: SystemSlotJapan, Name: "日本", Countries: []string{"jp"}, LatencyMS: SystemCategoryLowLatencyMS},
	{Key: SystemSlotOther, Name: "其它", ExcludeCountries: []string{"hk", "sg", "tw", "us", "jp"}, LatencyMS: SystemCategoryLowLatencyMS},
	{Key: SystemSlotHighQuality, Name: "高质量 T1", LatencyMS: SystemCategoryHighQualityMS, QualityTiers: []NodeTier{NodeTierHigh}},
}

// SystemSlots returns the permanent system port definitions in seeding order.
// The result is a deep copy: a caller may reorder the slice or edit a slot's
// countries and quality tiers without corrupting the seeding table every other
// call reads.
func SystemSlots() []SystemSlot {
	out := make([]SystemSlot, len(SystemEntrySlots))
	for i, slot := range SystemEntrySlots {
		slot.Countries = append([]string(nil), slot.Countries...)
		slot.ExcludeCountries = append([]string(nil), slot.ExcludeCountries...)
		slot.QualityTiers = append([]NodeTier(nil), slot.QualityTiers...)
		out[i] = slot
	}
	return out
}

// ValidSystemSlotKey reports whether key names a permanent system slot.
func ValidSystemSlotKey(key string) bool {
	if key == "" {
		return true
	}
	for _, slot := range SystemEntrySlots {
		if slot.Key == key {
			return true
		}
	}
	return false
}

// MaxEntryCategoryNameLen bounds a category name in characters.
const MaxEntryCategoryNameLen = 64

// EntryCategory groups port entries for the panel. Categories are labels, not
// routing scopes: an entry's candidates come from its own filter.
type EntryCategory struct {
	ID        int64     `json:"id"`
	Name      string    `json:"name"`
	System    bool      `json:"system"`
	SortOrder int       `json:"sort_order"`
	Revision  string    `json:"revision"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Validate checks invariants that do not depend on stored state.
func (c EntryCategory) Validate() error {
	name := strings.TrimSpace(c.Name)
	if name == "" {
		return fmt.Errorf("%w: category name is required", ErrInvalid)
	}
	if len([]rune(name)) > MaxEntryCategoryNameLen {
		return fmt.Errorf("%w: category name must be at most %d characters", ErrInvalid, MaxEntryCategoryNameLen)
	}
	if c.SortOrder < 0 {
		return fmt.Errorf("%w: sort_order must not be negative", ErrInvalid)
	}
	return nil
}

// ErrSystemCategory is returned when a caller tries to remove the system
// category or move its port entry out of it. The system category is seeded and
// permanent so that the low-latency port always has a home.
var ErrSystemCategory = errors.New("system category is immutable")

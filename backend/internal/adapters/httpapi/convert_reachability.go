package httpapi

import (
	gen "github.com/guicaiyue/proxy-pool/backend/api/gen"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// reachabilityToGen converts the persisted domain result into the API shape.
// Nullable response fields stay pointers: http_status and latency_ms are null
// when no response arrived, and cf_ray is null when the response carried none.
func reachabilityToGen(rec domain.NodeReachability) gen.NodeReachability {
	items := make([]gen.ReachabilityItem, 0, len(rec.Items))
	for _, item := range rec.Items {
		items = append(items, reachabilityItemToGen(item))
	}
	out := gen.NodeReachability{
		NodeKey:   string(rec.NodeKey),
		CheckedAt: rec.CheckedAt,
		Status:    gen.ReachabilityStatus(rec.Status),
		Items:     items,
		Stale:     rec.Stale,
	}
	if rec.StaleReason != "" {
		reason := rec.StaleReason
		out.StaleReason = &reason
	}
	return out
}

// reachabilityItemToGen converts one target result. Pointer fields are copied
// so the response never aliases the stored record.
func reachabilityItemToGen(item domain.ReachabilityItem) gen.ReachabilityItem {
	out := gen.ReachabilityItem{
		Target:  item.Target,
		Name:    item.Name,
		Status:  gen.ReachabilityStatus(item.Status),
		Message: item.Message,
	}
	if item.HTTPStatus != nil {
		v := *item.HTTPStatus
		out.HttpStatus = &v
	}
	if item.LatencyMS != nil {
		v := *item.LatencyMS
		out.LatencyMs = &v
	}
	if item.CFRay != "" {
		v := item.CFRay
		out.CfRay = &v
	}
	return out
}

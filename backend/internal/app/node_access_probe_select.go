package app

import (
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func findUsableNodeAccessPath(usable []domain.NodeAccessPath, tag string) (domain.NodeAccessPath, bool) {
	if tag == "" {
		return domain.NodeAccessPath{}, false
	}
	for _, c := range usable {
		if c.Tag == tag {
			return c, true
		}
	}
	return domain.NodeAccessPath{}, false
}

func nodeAccessKeepaliveLimit(landing domain.NodeKey, tier domain.NodeTier, routes []domain.NodeRoute, entries []domain.Entry) int64 {
	for _, route := range routes {
		if route.Key == landing {
			return domain.NodeAccessLatencyLimit(entries, route, tier)
		}
	}
	return 0
}

// nodeAccessKeepalive probes the single current path of a landing. It returns
// ready=1 when the probe succeeded and attempts=1 when a probe was sent.
// Infrastructure failures (sampled=false) do not report a ready path.
func nodeAccessKeepalive(path domain.NodeAccessPath, probe func(domain.NodeAccessPath) (ok, sampled bool)) (ready, attempts int) {
	attempts++
	ok, sampled := probe(path)
	if !sampled {
		return 0, 0
	}
	if ok {
		return 1, attempts
	}
	return 0, attempts
}

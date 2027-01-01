package runtime

import (
	"sync"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// relayUsageCounters belongs to the manager, not an engine generation: old
// connections can still be alive after an engine replacement.
type relayUsageCounters struct {
	mu      sync.Mutex
	byRelay map[domain.NodeKey]app.RelayUsage
}

func (c *relayUsageCounters) dialSucceeded(key domain.NodeKey) {
	if key == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.byRelay == nil {
		c.byRelay = make(map[domain.NodeKey]app.RelayUsage)
	}
	usage := c.byRelay[key]
	usage.UsageCount++
	usage.ActiveConnections++
	c.byRelay[key] = usage
}

func (c *relayUsageCounters) connectionClosed(key domain.NodeKey) {
	if key == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	usage := c.byRelay[key]
	usage.ActiveConnections--
	c.byRelay[key] = usage
}

// RelayUsage reports process-local business dial counts for the requested keys.
func (m *Manager) RelayUsage(keys []domain.NodeKey) map[domain.NodeKey]app.RelayUsage {
	c := &m.relayUsage
	c.mu.Lock()
	defer c.mu.Unlock()
	result := make(map[domain.NodeKey]app.RelayUsage, len(keys))
	for _, key := range keys {
		result[key] = c.byRelay[key]
	}
	return result
}

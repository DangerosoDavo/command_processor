package eligibility

import (
	"sync"
	"time"
)

// MemoryCooldown stores cooldown deadlines in memory.
type MemoryCooldown struct {
	mu    sync.RWMutex
	store map[string]time.Time
}

// NewMemoryCooldown creates a new MemoryCooldown.
func NewMemoryCooldown() *MemoryCooldown {
	return &MemoryCooldown{
		store: make(map[string]time.Time),
	}
}

// NextAllowed returns the next allowed time.
func (m *MemoryCooldown) NextAllowed(userID string) time.Time {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.store[userID]
}

// SetNext sets the cooldown deadline.
func (m *MemoryCooldown) SetNext(userID string, t time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.store[userID] = t
}

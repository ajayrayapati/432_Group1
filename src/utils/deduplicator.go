package utils

import (
	"sync"
)

// LRUDeduplicator tracks event IDs to prevent duplicates within a time window
type LRUDeduplicator struct {
	mu    sync.RWMutex
	cache map[string]bool
	queue []string
	maxSize int
}

// NewLRUDeduplicator creates a new deduplicator with max capacity
func NewLRUDeduplicator(maxSize int) *LRUDeduplicator {
	return &LRUDeduplicator{
		cache:   make(map[string]bool, maxSize),
		queue:   make([]string, 0, maxSize),
		maxSize: maxSize,
	}
}

// IsDuplicate checks if event_id was seen before; adds if new
func (d *LRUDeduplicator) IsDuplicate(eventID string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.cache[eventID] {
		return true // Already seen
	}

	// Add to cache
	d.cache[eventID] = true
	d.queue = append(d.queue, eventID)

	// Evict oldest if at capacity
	if len(d.queue) > d.maxSize {
		oldest := d.queue[0]
		d.queue = d.queue[1:]
		delete(d.cache, oldest)
	}

	return false // First time seeing this event
}

// Clear resets the deduplicator
func (d *LRUDeduplicator) Clear() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.cache = make(map[string]bool, d.maxSize)
	d.queue = make([]string, 0, d.maxSize)
}

// Size returns current cache size
func (d *LRUDeduplicator) Size() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return len(d.cache)
}

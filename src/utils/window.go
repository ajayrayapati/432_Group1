package main

import (
	"sync"
	"time"
)

// WindowedMetric holds aggregated stats for a product in a time window
type WindowedMetric struct {
	ProductID      string
	Category       string
	EventCount     uint32
	TotalRevenue   float64
	TotalQuantity  int32
	UniqueUsers    map[string]bool // track unique user IDs
	MinPrice       float64
	MaxPrice       float64
	WindowStart    time.Time
	WindowEnd      time.Time
}

// TumblingWindow aggregates metrics over fixed time intervals
type TumblingWindow struct {
	mu         sync.RWMutex
	windowSize time.Duration
	metrics    map[string]*WindowedMetric // key: product_id
	lastFlush  time.Time
}

// NewTumblingWindow creates a new tumbling window (e.g., 60 seconds)
func NewTumblingWindow(windowSize time.Duration) *TumblingWindow {
	return &TumblingWindow{
		windowSize: windowSize,
		metrics:    make(map[string]*WindowedMetric),
		lastFlush:  time.Now(),
	}
}

// AddEvent adds a purchase event to the current window
func (tw *TumblingWindow) AddEvent(productID, category, userID string, price float64, quantity int32) {
	tw.mu.Lock()
	defer tw.mu.Unlock()

	if _, exists := tw.metrics[productID]; !exists {
		tw.metrics[productID] = &WindowedMetric{
			ProductID:    productID,
			Category:     category,
			EventCount:   0,
			TotalRevenue: 0,
			TotalQuantity: 0,
			UniqueUsers:  make(map[string]bool),
			MinPrice:     price,
			MaxPrice:     price,
			WindowStart:  tw.lastFlush,
			WindowEnd:    tw.lastFlush.Add(tw.windowSize),
		}
	}

	m := tw.metrics[productID]
	m.EventCount++
	m.TotalRevenue += price * float64(quantity)
	m.TotalQuantity += quantity
	m.UniqueUsers[userID] = true
	if price < m.MinPrice {
		m.MinPrice = price
	}
	if price > m.MaxPrice {
		m.MaxPrice = price
	}
}

// GetMetrics returns current window metrics and checks if window should close
func (tw *TumblingWindow) GetMetrics() ([]WindowedMetric, bool) {
	tw.mu.RLock()
	defer tw.mu.RUnlock()

	results := make([]WindowedMetric, 0, len(tw.metrics))
	for _, m := range tw.metrics {
		results = append(results, *m)
	}

	// Check if window has expired
	windowExpired := time.Now().After(tw.lastFlush.Add(tw.windowSize))
	return results, windowExpired
}

// Flush resets the window and returns all metrics
func (tw *TumblingWindow) Flush() []WindowedMetric {
	tw.mu.Lock()
	defer tw.mu.Unlock()

	results := make([]WindowedMetric, 0, len(tw.metrics))
	for _, m := range tw.metrics {
		results = append(results, *m)
	}

	// Reset for next window
	tw.metrics = make(map[string]*WindowedMetric)
	tw.lastFlush = time.Now()

	return results
}

// RingBuffer maintains multiple windows (for sliding window behavior)
type RingBuffer struct {
	mu       sync.RWMutex
	windows  []*TumblingWindow
	index    int
	size     int
}

// NewRingBuffer creates a ring of windows for sliding window aggregation
func NewRingBuffer(numWindows int, windowSize time.Duration) *RingBuffer {
	rb := &RingBuffer{
		windows: make([]*TumblingWindow, numWindows),
		size:    numWindows,
		index:   0,
	}
	for i := range numWindows {
		rb.windows[i] = NewTumblingWindow(windowSize)
	}
	return rb
}

// AddEvent adds to all active windows
func (rb *RingBuffer) AddEvent(productID, category, userID string, price float64, quantity int32) {
	rb.mu.RLock()
	defer rb.mu.RUnlock()

	for _, w := range rb.windows {
		w.AddEvent(productID, category, userID, price, quantity)
	}
}

// GetAggregated returns metrics across all windows (for trend detection)
func (rb *RingBuffer) GetAggregated() map[string]WindowedMetric {
	rb.mu.RLock()
	defer rb.mu.RUnlock()

	aggregated := make(map[string]WindowedMetric)

	for _, w := range rb.windows {
		metrics, _ := w.GetMetrics()
		for _, m := range metrics {
			if existing, ok := aggregated[m.ProductID]; ok {
				existing.EventCount += m.EventCount
				existing.TotalRevenue += m.TotalRevenue
				existing.TotalQuantity += m.TotalQuantity
				for uid := range m.UniqueUsers {
					existing.UniqueUsers[uid] = true
				}
				aggregated[m.ProductID] = existing
			} else {
				m.UniqueUsers = make(map[string]bool)
				for uid := range m.UniqueUsers {
					m.UniqueUsers[uid] = true
				}
				aggregated[m.ProductID] = m
			}
		}
	}

	return aggregated
}

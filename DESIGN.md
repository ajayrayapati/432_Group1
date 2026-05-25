# Real-Time Retail Flash Sale Analytics - System Design Document

**Version:** 1.0  
**Date:** 2025-05-07  
**Project:** MSDS 432 - Real-Time Retail Flash Sale Analytics  
**Language:** Go  
**Target Throughput:** 5,000+ events/second  
**Latency SLA:** Sub-second query response times

---

## Table of Contents
1. [Executive Summary](#executive-summary)
2. [System Architecture](#system-architecture)
3. [Data Model & Schema](#data-model--schema)
4. [Real-Time Processing Strategy](#real-time-processing-strategy)
5. [Concurrency Model](#concurrency-model)
6. [State Management & Storage](#state-management--storage)
7. [Late-Arriving Data Handling](#late-arriving-data-handling)
8. [Memory Management](#memory-management)
9. [Performance Optimization](#performance-optimization)
10. [Scalability & Kubernetes](#scalability--kubernetes)
11. [Edge Cases & Failure Scenarios](#edge-cases--failure-scenarios)
12. [Monitoring & Observability](#monitoring--observability)
13. [API & Query Endpoints](#api--query-endpoints)
14. [Testing Strategy](#testing-strategy)

---

## Executive Summary

This system provides a "speed layer" for real-time retail analytics, enabling sub-second insights into:
- **Sales Velocity**: Events per second by product, category, region
- **Inventory Tracking**: Real-time stock levels and depletion rates
- **Anomaly Detection**: Traffic spikes, trending products, stockouts
- **Dashboard Freshness**: Latest aggregations within 100-500ms

### Core Challenge
Process 5,000+ events/second with sub-second query latency while handling:
- Out-of-order events (late arrivals up to 60 seconds)
- High cardinality dimensions (millions of products × regions × categories)
- Bursty traffic (10x surge scenarios)
- Memory constraints on edge deployments

---

## System Architecture

### High-Level Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────┐
│                    REAL-TIME DATA SOURCES                        │
│  Wikimedia Stream / Retail APIs / IoT / Point-of-Sale Systems   │
└──────────────────────────┬──────────────────────────────────────┘
                           │
                    ┌──────▼──────┐
                    │   Kafka/    │
                    │  PubSub     │ (Distributed Message Queue)
                    │ (Optional)  │
                    └──────┬──────┘
                           │
        ┌──────────────────┼──────────────────┐
        │                  │                  │
┌───────▼────────┐ ┌───────▼────────┐ ┌──────▼──────────┐
│ Ingest Layer   │ │ Ingest Layer   │ │  Ingest Layer   │
│   (Go App)     │ │   (Go App)     │ │   (Go App)      │
│   Instance 1   │ │   Instance 2   │ │   Instance N    │
└────────┬───────┘ └────────┬───────┘ └────────┬────────┘
         │                  │                   │
         └──────────────────┼───────────────────┘
                            │
                  ┌─────────▼─────────┐
                  │ Distributed State │
                  │ Management Layer  │
                  └─────────┬─────────┘
                            │
        ┌───────────────────┼───────────────────┐
        │                   │                   │
   ┌────▼────┐      ┌──────▼──────┐      ┌────▼──────┐
   │ Time-    │      │   Query     │      │ Persistent│
   │ Series   │      │   Cache     │      │  Storage  │
   │  State   │      │  (Redis)    │      │(ClickHouse│
   │  Store   │      │             │      │ or Druid) │
   └──────────┘      └─────────────┘      └───────────┘
        │                   │                     │
        └───────────────────┼─────────────────────┘
                            │
                  ┌─────────▼─────────┐
                  │  Query Engine     │
                  │  (REST API)       │
                  └─────────┬─────────┘
                            │
        ┌───────────────────┼───────────────────┐
        │                   │                   │
   ┌────▼────┐      ┌──────▼──────┐      ┌────▼──────┐
   │ Dashboard│      │  Alerting   │      │ Analytics │
   │          │      │  Service    │      │ Consumers │
   └──────────┘      └─────────────┘      └───────────┘
```

### Components

1. **Ingest Layer (Go)** - Multi-instance, parallel processing
2. **Stream Queue (Kafka/Cloud Pub/Sub)** - Optional buffering
3. **Distributed State Manager** - Coordinates windowed state across instances
4. **Time-Series State Store** - In-memory aggregations
5. **Query Cache** - Redis for hot data
6. **Persistent Storage** - ClickHouse/Druid for historical queries
7. **Query Engine** - REST API for dashboard/analytics

---

## Data Model & Schema

### Event Schema (Incoming)

```go
type SalesEvent struct {
    // Core identifiers
    EventID       string        `json:"event_id"`        // Unique event ID (idempotency)
    EventTime     int64         `json:"event_time"`      // Unix milliseconds (primary time)
    IngestionTime int64         `json:"ingestion_time"`  // Server time (watermark)
    
    // Product & inventory
    ProductID     string        `json:"product_id"`      // SKU or product identifier
    ProductName   string        `json:"product_name"`    // Cached product name
    Category      string        `json:"category"`        // Product category
    Quantity      int32         `json:"quantity"`        // Units sold
    UnitPrice     float64       `json:"unit_price"`      // Price at event time
    Revenue       float64       `json:"revenue"`         // quantity * unit_price
    
    // Location & metadata
    StoreID       string        `json:"store_id"`        // Physical or logical store
    Region        string        `json:"region"`          // Geographic region
    Country       string        `json:"country"`         // Country code
    
    // Event classification
    EventType     string        `json:"event_type"`      // "sale", "return", "restock", "adjustment"
    
    // Optional inventory state
    InventoryBefore int32       `json:"inventory_before"`
    InventoryAfter  int32       `json:"inventory_after"`
    
    // Source tracking
    Source        string        `json:"source"`          // "pos", "ecommerce", "api", etc.
    Version       string        `json:"version"`         // Schema version
}
```

### Aggregation Targets

#### 1. Product Sales Velocity (1-minute windows)
```
Key: {ProductID, Region, Window}
Values:
  - total_quantity (sum)
  - total_revenue (sum)
  - avg_unit_price (avg)
  - event_count (count)
  - velocity (events/second)
  - trend (slope of last 3 windows)
```

#### 2. Category Performance (5-minute windows)
```
Key: {Category, Region, Window}
Values:
  - total_revenue
  - unique_products_sold
  - top_10_products (by revenue)
  - growth_rate_vs_previous_window
```

#### 3. Inventory State
```
Key: {ProductID, StoreID}
Values:
  - current_level (latest state)
  - last_updated (timestamp)
  - depletion_rate (units/minute)
  - days_to_stockout (estimate)
  - alert_status (critical, warning, normal)
```

#### 4. Traffic Surge Metrics (10-second windows)
```
Key: {Region, Window}
Values:
  - total_events
  - unique_products
  - unique_customers
  - peak_events_per_second
  - p99_latency (ms)
```

---

## Real-Time Processing Strategy

### Windowing Strategy: Sliding Windows + Tumbling Windows

#### Tumbling Windows (Non-overlapping, periodic emission)
- **1-minute windows**: Product velocity, hourly aggregates
- **5-minute windows**: Category trends, sustained metrics
- **1-hour windows**: Daily revenue, historical snapshots
- **1-day windows**: Dashboard baseline metrics

#### Sliding Windows (For trending)
- **3-window sliding**: Momentum detection (trending up/down)
- **Calculation**: Slope of last 3 window values

#### Session Windows (Burst detection)
- **Inactivity gap**: 30 seconds
- **Session timeout**: 5 minutes
- **Use case**: Detect coordinated attack patterns or flash mob sales

### Window Emission Strategy

```
Window Close Time = EventTime + AllowedLateness
AllowedLateness = 60 seconds (configurable)

Watermark = Max(EventTime) - 5 seconds (grace period)

Event Processing Timeline:
  1. Event arrives at time T
  2. Assign to windows: [T, T+1min), [T, T+5min), etc.
  3. If T > Watermark: Process and update state
  4. If T < Watermark - 60s: DROP (too late)
  5. Otherwise: HOLD and merge when watermark advances

Window Emission:
  - Emit when: EventTime >= Window.EndTime + AllowedLateness
  - Keep state for: 2 × AllowedLateness (for late corrections)
  - Archive after: 24 hours
```

### Processing Logic Flow

```
┌─────────────────────────────┐
│   Event Arrives             │
└──────────┬──────────────────┘
           │
┌──────────▼──────────────────┐
│ 1. Deduplication            │
│    (EventID in cache)       │
└──────────┬──────────────────┘
           │
        ┌──┴──┐
        │ DUP?│
        ├──┬──┘
        │Yes→ Log & Skip
        │
        │No
        │
┌───────▼──────────────────────┐
│ 2. Schema Validation         │
│    + Type Casting            │
└──────────┬──────────────────┘
           │
        ┌──┴──────────────┐
        │ Valid?          │
        ├──┬──────────────┘
        │No→ Dead Letter Queue
        │
        │Yes
        │
┌───────▼──────────────────────┐
│ 3. Timestamp Validation      │
│    + Watermark Check         │
└──────────┬──────────────────┘
           │
        ┌──┴──────────────────────┐
        │ Within Grace Period?    │
        ├──┬──────────────────────┘
        │No→ Archive/Discard
        │
        │Yes
        │
┌───────▼──────────────────────┐
│ 4. Window Assignment         │
│    (Determine buckets)       │
└──────────┬──────────────────┘
           │
┌──────────▼──────────────────┐
│ 5. State Lookup/Update      │
│    (Locked per key)         │
└──────────┬──────────────────┘
           │
        ┌──┴──────────────────────┐
        │ Window Ready to Emit?   │
        ├──┬──────────────────────┘
        │Yes→ Emit Final Result
        │    Update Cache
        │    Archive to Storage
        │
        │No→ Queue for Later
           │    (merge on watermark)
           │
└──────────▴──────────────────┘
```

---

## Concurrency Model

### Go Goroutine Architecture

#### Thread-Safe Components

```go
// Lock-Free Data Structures Where Possible
type ConcurrentStateStore struct {
    // Sharded map to reduce lock contention
    shards []*StateShardmap // 256 shards
    
    // For each shard:
    mu      sync.RWMutex
    windows map[string]*WindowAgg  // key = "{dimension1}_{dimension2}_{windowID}"
    
    // Bloom filter for dedup (lock-free)
    dedup   *BloomFilter
}

type WindowAgg struct {
    // Atomic operations where possible
    TotalQuantity  atomic.Int64
    TotalRevenue   atomic.Float64 // Use Int64 + convert
    EventCount     atomic.Int64
    LastUpdate     atomic.Int64
}
```

#### Goroutine Allocation Strategy

```
Main Process
├── 1x Event Reader Goroutine (Kafka/Stream)
│   └── Reads events, fan-outs to worker pool
│
├── N Worker Goroutines (N = CPU cores × 2)
│   └── Each processes events from buffered channel
│       └── Locks only shard for specific key
│
├── 1x Watermark Manager Goroutine
│   └── Tracks max event time, emits windows
│
├── 1x Cache Sync Goroutine
│   └── Syncs hot aggregations to Redis
│
├── 1x Persistence Goroutine
│   └── Writes closed windows to ClickHouse
│
└── 1x Metrics Goroutine
    └── Emits prometheus metrics every 10s

Total: CPU cores × 2 + 5 goroutines
```

#### Channel Architecture

```go
// Buffered channels to decouple readers/writers
type ProcessingPipeline struct {
    // Input: events from Kafka
    eventChan chan *SalesEvent        // buffer = 10,000
    
    // Internal work distribution
    workerChans []chan *SalesEvent   // 1 per worker, buffer = 1,000
    
    // Output: ready to emit windows
    emitChan chan *WindowResult      // buffer = 5,000
    
    // Persistence
    persistChan chan *WindowResult   // buffer = 5,000
}

// Worker function
func (p *ProcessingPipeline) worker(id int) {
    for event := range p.workerChans[id] {
        p.processEvent(event)
    }
}
```

#### Lock Contention Reduction

```
Strategy 1: Sharding
- Hash key to shard (0-255)
- Each shard has independent RWMutex
- 256 independent locks vs 1 global lock
- Reduces contention from O(n) to O(n/256)

Strategy 2: Lock-Free Reads (RWMutex)
- Use RLock() for reads (multiple concurrent readers)
- Use Lock() only for writes
- Readers don't block each other

Strategy 3: Atomic Values
- For simple counters: use atomic.Int64
- Avoids mutex overhead for simple increments
- Trades precision for speed (eventual consistency OK)

Strategy 4: Batch Commits
- Accumulate updates for 10ms
- Single lock acquisition for batch
- Reduces lock operations by 10x

Benchmark Target:
  - At 5,000 evt/sec, 10,000 unique keys
  - P99 lock wait time: < 1ms
  - Lock contention overhead: < 5%
```

### Performance Comparison: Goroutines vs. Single-Threaded

**Single-Threaded Batch (Baseline)**
- Throughput: 500 evt/sec
- Latency: 5,000ms (batch every 10 seconds)
- Memory: 100 MB
- Scalability: Linear growth with data volume

**Multi-Goroutine Streaming (Proposed)**
- Throughput: 5,000+ evt/sec (10x improvement)
- Latency: 100-500ms (50x improvement)
- Memory: 500 MB (5x increase, but acceptable)
- Scalability: Near-linear with CPU cores

**Key Advantage Factors**
1. **Parallelism**: Process 8-16 events simultaneously
2. **I/O Overlap**: While one goroutine writes to DB, others continue processing
3. **Adaptive Backpressure**: Buffered channels prevent memory overflow
4. **Cache Locality**: Each shard fits in CPU L3 cache (no false sharing)

---

## State Management & Storage

### In-Memory State Store (Primary)

#### Time-Series State Structure

```go
type TimeSeriesStore struct {
    // Mutex-protected access
    mu       sync.RWMutex
    
    // Main state: windows by key and time
    state    map[string]*TimeSeriesData  // key = "{dim1}_{dim2}"
    
    // For each dimension key:
    windows  []*WindowState              // Ordered by time
    metadata *DimensionMetadata
}

type TimeSeriesData struct {
    // Current active windows (last 24 hours)
    currentWindows []*WindowState       // Fixed size array, circular
    
    // Aggregates
    aggregates map[int64]*AggResult    // window_id -> result
    
    // Metadata
    firstSeen    int64
    lastUpdated  int64
    cardinality  int32                 // Event count
}

type WindowState struct {
    WindowID    int64       // Unix milliseconds (window start time)
    Duration    int32       // Duration in seconds (60, 300, 3600)
    
    // Quantities (use atomic for lock-free updates)
    quantity    atomic.Int64
    revenue     atomic.Float64
    
    // Derived metrics
    velocity    float64     // events/sec (computed at emission)
    trend       float64     // slope (computed at emission)
    
    // Timestamps
    createdAt   int64
    closedAt    int64       // When window was finalized
    archived    bool        // Moved to persistent storage
}
```

#### State Lifecycle

```
Window Lifecycle (1-minute example):

T=0:00s    Window created
           state = {quantity: 0, revenue: 0, events: []}
           
T=0:30s    Mid-window (optimistic reads for dashboard)
           state = {quantity: 50, revenue: 1,500, ...}
           (May return preliminary result)
           
T=1:00s    Window close time reached
           No more incoming events for this window
           
T=1:00s - T=1:60s    Late arrival grace period
           Events up to 60s late can still update
           (Marked as "corrected" in result)
           
T=2:00s    Watermark passes (max event time > 2:00s)
           Window emitted as FINAL
           Moved to archive
           
T=24:00h   Window aged out
           Removed from hot state store
           Only available in ClickHouse
```

### Memory Management for State

#### Segment Count Explosion Prevention

**Problem**: With high cardinality (millions of products × regions), number of active segments explodes, consuming unbounded memory.

**Solutions**:

**1. Cardinality Limiting**
```go
// Limit total unique keys in store
const MaxActiveKeys = 100_000

type CardinalityManager struct {
    mu       sync.RWMutex
    keys     map[string]bool
    keyCount int
    
    // LRU for eviction
    lru      *LRUCache[string, *TimeSeriesData]
}

func (c *CardinalityManager) addKey(key string) error {
    c.mu.Lock()
    defer c.mu.Unlock()
    
    if _, exists := c.keys[key]; exists {
        return nil  // Already exists
    }
    
    if len(c.keys) >= MaxActiveKeys {
        // Evict LRU item
        evicted := c.lru.EvictOldest()
        delete(c.keys, evicted)
    }
    
    c.keys[key] = true
    c.lru.Put(key, data)
    return nil
}
```

**2. Segment Aggregation Hierarchy**
```
Granularity 1 (Hot): {ProductID, Region, StoreID}
  └─ Kept in memory for 1 hour
  └─ Used for real-time dashboards
  └─ 100,000 segments max

Granularity 2 (Warm): {ProductID, Region}
  └─ Rolled up from Granularity 1 every 5 min
  └─ Kept in memory for 24 hours
  └─ 10,000 segments max

Granularity 3 (Cold): {Category, Region}
  └─ Rolled up from Granularity 2
  └─ Kept in memory for 7 days
  └─ 1,000 segments

Granularity 4 (Archive): {Category}
  └─ Persisted to ClickHouse
  └─ Queryable forever
  └─ 100 segments
```

**3. TTL-Based Eviction**
```go
type TTLManager struct {
    store      *TimeSeriesStore
    ticker     *time.Ticker  // Every 30 seconds
}

func (t *TTLManager) evictStaleSegments() {
    now := timeutil.NowMillis()
    
    for key, data := range t.store.state {
        lastAccess := data.lastUpdated
        age := now - lastAccess
        
        // Evict based on granularity
        ttl := t.getTTL(key)
        if age > ttl {
            delete(t.store.state, key)
        }
    }
}

// TTL depends on cardinality of key
func (t *TTLManager) getTTL(key string) int64 {
    dimensionCount := strings.Count(key, "_")
    
    switch dimensionCount {
    case 2: return 1_000 * 3600       // 1 hour (detailed)
    case 1: return 24 * 1_000 * 3600  // 24 hours (aggregated)
    default: return 7 * 24 * 1_000 * 3600  // 7 days (minimal)
    }
}
```

**4. Bloom Filter for Quick Cardinality Checks**
```go
type CardinalityBloom struct {
    filter *bloom.BloomFilter  // False positive OK, false negative NOT OK
}

// Can add 1M items with 1% false positive rate in ~125KB
func (c *CardinalityBloom) mightExist(key string) bool {
    return c.filter.TestString(key)
}

// Uses: Quick check before expensive map lookup
// Result: Reduce lock contention on high-cardinality scenarios
```

### Query Cache (Redis)

```go
type QueryCache struct {
    client *redis.Client
    ttl    time.Duration  // 5 minutes
}

// Hot aggregations cached in Redis
func (c *QueryCache) cacheResult(key string, result *AggResult) error {
    serialized := json.Marshal(result)
    return c.client.Set(ctx, key, serialized, c.ttl).Err()
}

// Key format: "{aggregation_type}:{dimensions}:{window_id}"
// Example: "product_velocity:prod123:us-west:1620000000"

// Cache patterns:
// - Recent windows (last 24h): Always cached
// - Cold queries: Cache for 30 minutes
// - Frequent queries: Pre-compute and keep warm
```

### Persistent Storage (ClickHouse)

```sql
-- Optimized for time-series analytics
CREATE TABLE retail_aggregates (
    event_time DateTime,
    window_start DateTime,
    window_duration UInt16,
    
    -- Dimensions (for GROUP BY)
    product_id String,
    category String,
    region String,
    store_id String,
    
    -- Metrics
    total_quantity Int64,
    total_revenue Float64,
    event_count Int64,
    avg_unit_price Float64,
    velocity Float64,  -- events/sec
    
    -- Metadata
    is_final UInt8,  -- 1 = final, 0 = intermediate
    correction_count UInt16,
    last_updated DateTime
)
ENGINE = MergeTree()
ORDER BY (window_start, region, product_id)
PARTITION BY toYYYYMM(window_start)
TTL event_time + INTERVAL 2 YEAR DELETE;

-- For dedup
CREATE TABLE events_dedup (
    event_id String,
    ingested_at DateTime
)
ENGINE = ReplacingMergeTree()
ORDER BY event_id
TTL ingested_at + INTERVAL 24 HOUR DELETE;
```

---

## Late-Arriving Data Handling

### Challenge: Out-of-Order Events

**Scenario 1: Network Delay**
- Event occurred at T=10:00:00
- Arrives at processor at T=10:00:45
- Current watermark: T=10:01:00
- Status: LATE (but within grace period)

**Scenario 2: Multi-Region Sourcing**
- Retail transaction in Europe at T=10:00:00
- Travel through edge nodes, CDN
- Arrives at US processing center at T=10:05:00
- Current watermark: T=10:01:00
- Status: VERY LATE (outside grace period)

**Scenario 3: Mobile App (Intermittent Connectivity)**
- Customer in area with spotty connectivity
- Transaction at T=10:00:00
- Connection restored at T=10:10:00
- Batch of events arrives
- Status: VERY LATE

### Handling Strategy

#### 1. Grace Period (Allowed Lateness)

```go
const (
    AllowedLateness = 60 * time.Second  // 60 second grace period
    GracePeriod     = 5 * time.Second   // Watermark grace before closing
)

type WatermarkManager struct {
    maxEventTime atomic.Int64  // Highest event time seen
    currentWatermark atomic.Int64
}

func (w *WatermarkManager) updateWatermark() {
    maxTime := w.maxEventTime.Load()
    newWatermark := maxTime - int64(GracePeriod.Milliseconds())
    w.currentWatermark.Store(newWatermark)
}

// Processing decision
func (w *WatermarkManager) shouldProcessEvent(eventTime int64) bool {
    watermark := w.currentWatermark.Load()
    
    if eventTime >= watermark {
        return true  // On-time or early
    }
    
    if eventTime >= watermark - int64(AllowedLateness.Milliseconds()) {
        return true  // Late but within grace
    }
    
    return false  // Too late, discard or archive
}
```

#### 2. Windowed State Versioning

```go
// Track multiple versions of window result
type WindowResultVersion struct {
    Version         int       // 0 = first version, 1 = correction, etc.
    ClosedAt        int64     // When window was closed
    Result          *AggResult
    CorrectionDelta *AggResult  // Changes from previous version
    IsFinalized     bool
}

type WindowVersionHistory struct {
    mu       sync.RWMutex
    versions map[string][]*WindowResultVersion  // key -> sorted versions
}

// When late event arrives
func (h *WindowVersionHistory) updateWithLateEvent(key string, windowID int64, delta *AggResult) {
    h.mu.Lock()
    defer h.mu.Unlock()
    
    versions := h.versions[key]
    
    // Find latest version
    latest := versions[len(versions)-1]
    
    // Create new version with correction
    newVersion := &WindowResultVersion{
        Version: latest.Version + 1,
        Result: &AggResult{
            Quantity: latest.Result.Quantity + delta.Quantity,
            Revenue: latest.Result.Revenue + delta.Revenue,
            // ... other fields
        },
        CorrectionDelta: delta,
        IsFinalized: false,
    }
    
    versions = append(versions, newVersion)
    h.versions[key] = versions
}
```

#### 3. Delta Propagation to Consumers

```go
// When window receives correction
type CorrectionNotification struct {
    WindowID         int64
    DimensionKey     string
    OriginalVersion  int
    NewVersion       int
    
    // Changes from previous version
    DeltaQuantity    int64
    DeltaRevenue     float64
    
    // Full result for clients who want to re-aggregate
    FullResult       *AggResult
    
    Timestamp        int64
}

// Emit to change stream
func (p *Processor) emitCorrection(notif *CorrectionNotification) {
    p.correctionStream <- notif
}

// Dashboard subscribes to corrections
// Client logic:
// 1. Show provisional result immediately
// 2. Apply delta when correction arrives
// 3. Or reload full result from API
```

#### 4. Two-Phase Commit for Window Closure

```go
// Phase 1: Window ready to close
// (watermark has passed window end + grace)
state := WindowState_ReadyToClose  // Not yet finalized

// Store in persistent storage with is_final = 0
writeToClickHouse(&AggResult{
    IsFinal: false,
    WindowID: windowID,
    Data: preliminaryResult,
})

// Emit preliminary result to subscribers
emitPreliminaryResult(preliminaryResult)

// Phase 2: Grace period fully expired
// (no more late events can arrive)
state := WindowState_Finalized
updateClickHouse(windowID, &AggResult{
    IsFinal: true,
    Data: finalizedResult,
})

// Emit final result to subscribers
emitFinalizedResult(finalizedResult)
```

#### 5. Discarding Very Late Events

```go
const DiscardBefore = AllowedLateness * 5  // 300 seconds

// If event is more than 5 minutes late, send to dead letter queue
func (p *Processor) handleVeryLateEvent(event *SalesEvent) {
    watermark := p.watermark.getWatermark()
    lateness := watermark - event.EventTime
    
    if lateness > int64(DiscardBefore.Milliseconds()) {
        // Dead letter queue
        p.deadLetterQueue.Put(event)
        p.metrics.VeryLateEventCount.Inc()
        
        // Alert if rate too high
        if p.metrics.VeryLateEventRate > 0.1 {  // > 10%
            p.alerting.SendAlert("High late event rate detected")
        }
        return
    }
    
    // Otherwise process normally
    p.processEvent(event)
}
```

### Late Arrival Metrics

```go
type LateArrivalMetrics struct {
    OnTimeEvents       atomic.Int64  // Within grace period
    LateEvents         atomic.Int64  // Outside grace, but < 5 min
    VeryLateEvents     atomic.Int64  // > 5 min, discarded
    
    // Lateness distribution
    LatencyP50         atomic.Int64  // Median lateness (ms)
    LatencyP99         atomic.Int64  // 99th percentile
    LatencyP9999       atomic.Int64  // 99.99th percentile
    
    // Corrected aggregates (how many times each window was corrected)
    CorrectedAggregates atomic.Int64
}

// Monitor dashboard
// Alert if: VeryLateEvents/TotalEvents > 5%
//       or LatencyP99 > 120 seconds
```

---

## Performance Optimization

### Sub-Second Query Response Strategy

#### 1. Query Path Optimization

```
Query Request → Cache Lookup (< 1ms)
              → If miss: In-Memory Lookup (1-5ms)
              → If miss: Redis Query (10-50ms)
              → If miss: ClickHouse Query (100-500ms)
              → Response cached (TTL=5min)
```

#### 2. Index Strategy for In-Memory Store

```go
// Primary index: {dimension_key}
type DimensionIndex struct {
    mu    sync.RWMutex
    index map[string]*TimeSeriesData  // Fast O(1) lookup
}

// Secondary index: {product_id}
type ProductIndex struct {
    mu    sync.RWMutex
    index map[string][]*TimeSeriesData  // For product-wide queries
}

// Tertiary index: {region}
type RegionIndex struct {
    mu    sync.RWMutex
    index map[string][]*TimeSeriesData  // For region-wide queries
}

// Query: "Top 10 products in US West"
func (q *QueryEngine) topProductsInRegion(region string, limit int) {
    regionIdx := q.regionIndex.Get(region)  // O(1)
    sort.Sort(regionIdx, by.Revenue)        // O(n log n)
    return regionIdx[:limit]                // O(1)
}
```

#### 3. Materialized Views (Pre-Computed)

```go
// Instead of computing on every query, pre-compute hourly
type MaterializedViews struct {
    topProductsByRevenue       []*AggResult  // Hourly
    topProductsByVelocity      []*AggResult
    trendingProductsLastHour   []*AggResult
    stockoutAlerts             []*AggResult
    
    refreshTime                time.Time
}

// Refresh every 10 seconds (async)
func (m *MaterializedViews) refresh() {
    m.topProductsByRevenue = q.computeTop100ProductsByRevenue()
    m.topProductsByVelocity = q.computeTop100ProductsByVelocity()
    // ... others
    m.refreshTime = time.Now()
}

// Query just returns pre-computed results
func (q *QueryEngine) getTopProducts() {
    return q.views.topProductsByRevenue  // O(1) lookup + return
}
```

#### 4. Bloom Filter for Negative Queries

```go
// "Does product XYZ have any sales in last hour?"
// Bloom filter can quickly answer NO
// But slow down YES (need to verify)

type QuickExistenceFilter struct {
    filter *bloom.BloomFilter  // 1MB for 1M items
}

func (q *QueryEngine) productHasSalesLastHour(productID string) bool {
    // Bloom filter check: O(k) hash operations (~10)
    if !q.bloomFilter.TestString(productID) {
        return false  // Definitely no sales
    }
    
    // Might have sales, need to check actual data
    return q.doubleCheck(productID)  // O(log n) with index
}
```

#### 5. Connection Pooling & HTTP/2

```go
// Maximize throughput with connection reuse
type APIServer struct {
    server *http.Server
    
    // HTTP/2 multiplexing
    // Keep-Alive enabled
    // Connection pool size = CPU cores
}

// Handler optimization
func (s *APIServer) handleQuery(w http.ResponseWriter, r *http.Request) {
    // No blocking I/O in handler
    // Use channels to decouple from query execution
    
    result := make(chan *Result, 1)
    go func() {
        result <- s.executeQuery(r)
    }()
    
    select {
    case res := <-result:
        w.Header().Set("Content-Type", "application/json")
        json.NewEncoder(w).Encode(res)
        
    case <-time.After(500 * time.Millisecond):
        w.WriteHeader(http.StatusGatewayTimeout)
    }
}
```

### Latency Distribution Target

```
P50:   50 ms   (cache hit)
P90:  150 ms   (in-memory hit)
P99:  300 ms   (redis hit)
P9999: 500 ms  (ClickHouse hit)
```

---

## Scalability & Kubernetes

### Horizontal Scaling Strategy

#### Problem: 10x Traffic Surge (50,000 events/sec)

**Symptoms**:
- Single instance CPU: 100%
- Memory: 80% utilized
- Query latency: 5,000ms (timeout)
- Events queued: 100,000+ (backlog growing)

#### Solution: Kubernetes Horizontal Pod Autoscaler (HPA)

```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: retail-analytics-hpa
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: retail-analytics
  
  minReplicas: 3
  maxReplicas: 50
  
  metrics:
  # Metric 1: CPU utilization
  - type: Resource
    resource:
      name: cpu
      target:
        type: Utilization
        averageUtilization: 70  # Scale up at 70%
  
  # Metric 2: Memory utilization
  - type: Resource
    resource:
      name: memory
      target:
        type: Utilization
        averageUtilization: 80
  
  # Metric 3: Event queue depth (custom metric)
  - type: Pods
    pods:
      metric:
        name: event_queue_depth
      target:
        type: AverageValue
        averageValue: "5000"  # Keep queue < 5k items per pod
  
  # Metric 4: Query latency (custom metric)
  - type: Pods
    pods:
      metric:
        name: query_p99_latency_ms
      target:
        type: AverageValue
        averageValue: "300"  # Keep P99 < 300ms
  
  behavior:
    scaleDown:
      stabilizationWindowSeconds: 300  # Wait 5 min before scaling down
      policies:
      - type: Percent
        value: 50  # Remove 50% of excess pods
        periodSeconds: 60
    
    scaleUp:
      stabilizationWindowSeconds: 30   # Scale up quickly
      policies:
      - type: Percent
        value: 100  # Double number of pods
        periodSeconds: 30
      - type: Pods
        value: 10   # Or add 10 pods
        periodSeconds: 30
      selectPolicy: Max  # Use whichever scales up faster
```

#### Cascade of Scaling Decisions

```
Scenario: Traffic ramps from 5K to 50K events/sec

Time T=0:00
  - 3 pods running
  - 5K evt/sec ÷ 3 = 1.67K evt/sec per pod
  - CPU per pod: 70%
  - Query latency P99: 200ms

Time T=0:15 (Traffic jumps to 25K)
  - 3 pods running
  - 25K evt/sec ÷ 3 = 8.33K evt/sec per pod
  - CPU per pod: 95% 🚨
  - Event queue: 15,000 items 🚨
  - Query latency P99: 1,000ms 🚨
  
  HPA triggers:
  - CPU > 70%: Scale up
  - Queue depth > 5K: Scale up
  - latency > 300ms: Scale up
  
  Action: Scale up 100% (3 → 6 pods)

Time T=0:45 (Still at 25K)
  - 6 pods running
  - 25K evt/sec ÷ 6 = 4.17K evt/sec per pod
  - CPU per pod: 85% 🔴
  - Event queue: 5,000 items (stable)
  - Query latency P99: 350ms (improved)
  
  HPA triggers again:
  - CPU still > 70%
  - Action: Scale up 50% (6 → 9 pods)

Time T=1:15 (Still at 25K)
  - 9 pods running
  - 25K evt/sec ÷ 9 = 2.78K evt/sec per pod
  - CPU per pod: 60%
  - Event queue: 2,000 items
  - Query latency P99: 180ms ✓
  
  HPA stabilizes:
  - All metrics healthy
  - No further scaling
  - Stay at 9 pods

Time T=5:00 (Traffic drops to 5K)
  - 9 pods running
  - 5K evt/sec ÷ 9 = 556 evt/sec per pod
  - CPU per pod: 15%
  - Over-provisioned 🔴
  
  HPA waits 5 minutes (stabilization window)
  
Time T=5:05
  - Scale down 50% (9 → 4-5 pods)
  - Monitor for 5 minutes
  - Eventually stabilize at 3 pods
```

### State Coordination Across Instances

#### Problem: Multiple Pods Processing Same Stream

```
Scenario: Product ABC has 2 instances processing:

Instance 1          Instance 2
━━━━━━━━━          ━━━━━━━━━
- Processes Event 1 - Processes Event 2
- quantity += 10    - quantity += 5
- State: qty=10     - State: qty=5

Final state: qty=15 (correct, but needs synchronization)
```

#### Solution 1: Shared Distributed State (Redis)

```go
type DistributedStateCoordinator struct {
    redis *redis.Client
    
    // Each pod holds a partition
    podID         string
    partitionKeys []string
}

// When event arrives, lock window state
func (d *DistributedStateCoordinator) updateWindow(key string, delta *AggResult) {
    // Distributed lock using Redis
    lock := d.redis.SetNX(
        ctx,
        fmt.Sprintf("lock:%s", key),
        d.podID,
        100 * time.Millisecond,  // Auto-unlock after 100ms
    )
    
    if !lock.Val() {
        // Another instance has lock, retry later
        d.retryQueue <- key
        return
    }
    
    // Read-modify-write
    current := d.redis.Get(ctx, fmt.Sprintf("agg:%s", key))
    updated := current.Apply(delta)
    d.redis.Set(ctx, fmt.Sprintf("agg:%s", key), updated, 0)
    
    // Release lock
    d.redis.Del(ctx, fmt.Sprintf("lock:%s", key))
}
```

#### Solution 2: Partition-Based Scaling (Kafka)

```
Instead of all instances processing all events,
partition by dimension key:

Kafka Topic: retail_events (16 partitions)
Partition 0 → Instance Pod-1  (products A-F)
Partition 1 → Instance Pod-2  (products G-L)
...
Partition 15 → Instance Pod-16 (products...)

Scaling strategy:
- Add pod → Kafka rebalances → new pod gets partitions
- Remove pod → Kafka rebalances → other pods take partitions

Advantages:
- No need for distributed locks
- Perfect horizontal scaling
- Each pod has exclusive key ranges

Disadvantage:
- Hot partitions (trending products) can't be split
```

### Dashboard Responsiveness During Surge

#### Strategy: Caching + Pre-Computation

```go
type DashboardOptimization struct {
    // Cache dashboard queries aggressively
    dashboardCache map[string]*DashboardData
    
    // Pre-compute common dashboards every 10 seconds
    computeTicket *time.Ticker
    
    // Asynchronous computation (don't block requests)
    computeQueue chan DashboardQuery
}

// When dashboard requests data during surge
func (d *DashboardOptimization) getDashboard(name string) *DashboardData {
    // Check cache first (always < 1ms)
    if cached, ok := d.dashboardCache[name]; ok {
        if time.Since(cached.computedAt) < 10*time.Second {
            return cached
        }
    }
    
    // Cache miss, but don't recompute synchronously
    // Return slightly stale data instead
    if stale, ok := d.dashboardCache[name]; ok {
        return stale  // OK, dashboard will refresh in 10s
    }
    
    // Fallback: empty dashboard
    return &DashboardData{UpdatedAt: time.Now()}
}

// Async pre-computation (never blocks request path)
func (d *DashboardOptimization) precomputeDashboards() {
    ticker := time.NewTicker(10 * time.Second)
    
    for range ticker.C {
        // Compute in background
        go func() {
            // Top products (from materialized view)
            d.dashboardCache["top_products"] = d.computeTopProducts()
            
            // Trending products
            d.dashboardCache["trending"] = d.computeTrending()
            
            // Stockouts (from alerting system)
            d.dashboardCache["stockouts"] = d.getStockoutAlerts()
            
            // Traffic surge metrics
            d.dashboardCache["traffic"] = d.getTrafficMetrics()
        }()
    }
}
```

#### Result: 10x Surge Dashboard Performance

```
Before (Single Instance):
  GET /api/dashboard/top-products
  └─ Query ClickHouse: 2,000ms
  └─ Aggregate results: 500ms
  └─ Total: 2,500ms ❌ (Timeout after 500ms)

After (With Caching + Pre-computation):
  GET /api/dashboard/top-products
  └─ Cache hit: 1ms ✓
  └─ Total: 1ms (10-second freshness)

HPA Scaling:
  - Traffic surge detected
  - Scale up to 10 pods
  - Each pod pre-computes dashboards (10s cadence)
  - Cache in local memory
  - Combined cache hit rate: 99%
  - Dashboard latency: < 5ms
```

---

## Edge Cases & Failure Scenarios

### Edge Case 1: Duplicate Events (Network Retry)

**Scenario**: Event sent to Kafka, broker crashes, client retries
- Same event added twice
- Inventory counts inflated

**Detection & Resolution**:
```go
func (p *Processor) deduplicateEvent(event *SalesEvent) bool {
    // Use bloom filter for quick negative check
    if !p.bloomFilter.TestString(event.EventID) {
        p.bloomFilter.AddString(event.EventID)
        return false  // New event
    }
    
    // Might be duplicate, check persistent storage
    stored, err := p.dedup.Get(event.EventID)
    if err == nil && stored != nil {
        // Definitely duplicate
        p.metrics.DuplicateEventCount.Inc()
        return true
    }
    
    return false  // New event
}

// Persist deduplicated event ID
func (p *Processor) recordEvent(event *SalesEvent) {
    p.dedup.Put(event.EventID, event, 24*time.Hour)
}
```

### Edge Case 2: Clock Skew (Multi-Region Events)

**Scenario**: Event from European store has timestamp in future (clock not synced)
- Causes watermark to jump
- Prematurely closes windows

**Mitigation**:
```go
const MaxClockSkew = 60 * time.Second

func (p *Processor) validateEventTime(eventTime, serverTime int64) bool {
    skew := eventTime - serverTime
    
    if skew > int64(MaxClockSkew.Milliseconds()) {
        // Event timestamp is too far in future
        // Likely clock skew
        
        // Option 1: Use server time instead
        eventTime = serverTime
        
        // Option 2: Emit warning
        p.logger.Warn("Clock skew detected", 
            zap.Int64("skew_ms", skew))
        
        // Option 3: Apply correction
        // Use NTP-synced server time with safety margin
    }
    
    return true
}
```

### Edge Case 3: Thundering Herd (Millions of Unique Keys)

**Scenario**: Black Friday sale with 10M products across 500 regions
- Result: 5B unique dimension keys
- Memory explosion: 500GB+

**Prevention**:
```go
// Cardinality limit + sampling
type SamplingProcessor struct {
    maxKeys    int  // 100K
    keyCount   atomic.Int32
    sampler    *reservoir.Sampler
}

func (s *SamplingProcessor) shouldProcessKey(key string) bool {
    s.keyCount.Store(int32(s.sampler.Count()))
    
    if s.keyCount.Load() >= int32(s.maxKeys) {
        // At capacity, randomly sample incoming
        if !s.sampler.Add(key) {
            // Not selected, skip
            return false
        }
    }
    
    return true
}

// Result: Only process top 100K keys by frequency
// Lose accuracy on tail products (OK for dashboard)
// But maintain sub-second latency
```

### Edge Case 4: Network Partition (Multi-Region)

**Scenario**: US region isolated from Europe
- Events from Europe can't reach processor
- Metrics show zero sales (actually lost data)

**Detection & Recovery**:
```go
type HealthCheck struct {
    sources map[string]*SourceHealth
    
    alertThreshold = 30 * time.Second  // No events for 30s
}

type SourceHealth struct {
    lastEventTime atomic.Int64
    eventCount    atomic.Int64
    status        atomic.Value  // "healthy" | "stale" | "dead"
}

func (h *HealthCheck) monitorSources() {
    ticker := time.NewTicker(10 * time.Second)
    
    for range ticker.C {
        now := time.Now().UnixMilli()
        
        for source, health := range h.sources {
            lastSeen := health.lastEventTime.Load()
            age := now - lastSeen
            
            if age > int64(h.alertThreshold.Milliseconds()) {
                health.status.Store("stale")
                p.alerting.SendAlert(fmt.Sprintf(
                    "No events from %s for %dms",
                    source, age,
                ))
            } else {
                health.status.Store("healthy")
            }
        }
    }
}

// Recovery: Retry from backup source or cached data
```

### Edge Case 5: Malformed Events

**Scenario**: Event missing required fields
- JSON parsing fails
- Null pointer dereference

**Handling**:
```go
func (p *Processor) parseEvent(raw []byte) (*SalesEvent, error) {
    var event SalesEvent
    
    if err := json.Unmarshal(raw, &event); err != nil {
        // Send to dead letter queue
        p.deadLetterQueue.Put(&DeadLetter{
            RawData: raw,
            Error: err.Error(),
            Timestamp: time.Now(),
        })
        p.metrics.MalformedEventCount.Inc()
        return nil, err
    }
    
    // Validate required fields
    if event.EventID == "" || event.ProductID == "" {
        return nil, fmt.Errorf("missing required fields")
    }
    
    // Validate field types
    if event.Quantity < 0 {
        return nil, fmt.Errorf("quantity must be positive")
    }
    
    return &event, nil
}
```

### Edge Case 6: Cascading Failures (Downstream System Down)

**Scenario**: ClickHouse becomes unavailable
- Can't persist closed windows
- Memory fills with archived windows
- System crashes

**Resilience**:
```go
type ResilientPersistence struct {
    primary   *ClickHouseWriter
    fallback  *LocalDiskWriter  // Writes to local disk
    
    circuitBreaker *CircuitBreaker
}

func (r *ResilientPersistence) persist(result *AggResult) error {
    // Try primary first
    if r.circuitBreaker.IsHealthy() {
        if err := r.primary.Write(result); err == nil {
            return nil
        }
        // Primary failed, open circuit breaker
        r.circuitBreaker.RecordFailure()
    }
    
    // Fall back to local disk
    if err := r.fallback.Write(result); err != nil {
        p.logger.Error("Persistence failed", zap.Error(err))
        return err
    }
    
    // Return to primary periodically
    if r.circuitBreaker.ShouldRetry() {
        r.circuitBreaker.AttemptReset()
    }
    
    return nil
}

// Circuit breaker states
type CircuitBreaker struct {
    state        atomic.Value  // "closed" | "open" | "half-open"
    failureCount atomic.Int32
    lastError    time.Time
    
    failureThreshold = 5
    resetTimeout     = 30 * time.Second
}
```

### Edge Case 7: Memory Leak Under Load

**Scenario**: Goroutine creates unbounded channel
- Goroutine goroutine leak (not GC'd)
- Channels accumulate in memory
- Eventually OOM

**Prevention**:
```go
// BAD ❌
func (p *Processor) handleEvent(event *SalesEvent) {
    go func() {  // Unbounded goroutine creation
        result := p.processEvent(event)
        p.emit(result)
    }()
}

// GOOD ✓
func (p *Processor) handleEvent(event *SalesEvent) {
    // Reuse worker goroutines from pool
    p.workerPool.Submit(func() {
        result := p.processEvent(event)
        p.emit(result)
    })
}

// Monitor goroutine count
func (p *Processor) monitorGoroutines() {
    ticker := time.NewTicker(10 * time.Second)
    
    for range ticker.C {
        count := runtime.NumGoroutine()
        p.metrics.GoroutineCount.Set(int64(count))
        
        if count > 100_000 {  // Alert if > 100k
            p.alerting.SendAlert("High goroutine count")
        }
    }
}
```

### Edge Case 8: Unbalanced Load (Hot Keys)

**Scenario**: One product (e.g., iPhone) receives 50% of traffic
- Single shard becomes bottleneck
- Other shards underutilized

**Solution**:
```go
// Detect hot keys
type HotKeyDetector struct {
    keyFrequency map[string]atomic.Int64
    totalEvents  atomic.Int64
    
    hotKeyThreshold = 0.05  // 5% of traffic
}

func (h *HotKeyDetector) detectHotKeys() []string {
    total := h.totalEvents.Load()
    hotKeys := []string{}
    
    for key, freq := range h.keyFrequency {
        ratio := float64(freq.Load()) / float64(total)
        if ratio > h.hotKeyThreshold {
            hotKeys = append(hotKeys, key)
        }
    }
    
    return hotKeys
}

// Mitigation: Split hot key across multiple shards
// OR: Use request routing to bypass shard locks
func (p *Processor) routeHotKey(key string) *TimeSeriesData {
    if p.hotKeyDetector.isHot(key) {
        // Use replica shard (load-balanced)
        return p.getReplicaShard(key)
    }
    
    // Normal shard routing
    return p.getShardForKey(key)
}
```

---

## Monitoring & Observability

### Metrics Collection

```go
type MetricsCollector struct {
    // Input metrics
    IncomingEventRate       prometheus.Counter  // events/sec
    IncomingEventSize       prometheus.Histogram // bytes
    IncomingEventLateness   prometheus.Histogram // duration from event time
    
    // Processing metrics
    ProcessedEventCount     prometheus.Counter
    ProcessingDuration      prometheus.Histogram  // ms per event
    DeduplicatedEventCount  prometheus.Counter
    MalformedEventCount     prometheus.Counter
    VeryLateEventCount      prometheus.Counter
    
    // Storage metrics
    ActiveWindowCount       prometheus.Gauge  // Currently open windows
    ClosedWindowCount       prometheus.Counter
    WindowCorrectionCount   prometheus.Counter
    SegmentCountPerShard    prometheus.Histogram
    
    // State metrics
    StateStoreSize          prometheus.Gauge  // Bytes
    RedisMemoryUsage        prometheus.Gauge
    ClickHouseDataSize      prometheus.Gauge
    CardinalityPerDimension prometheus.Histogram
    
    // Query metrics
    QueryCount              prometheus.Counter
    QueryDuration           prometheus.Histogram  // ms per query
    QueryP99Latency         prometheus.Gauge
    CacheHitRate            prometheus.Gauge
    
    // System metrics
    GoroutineCount          prometheus.Gauge
    MemoryAlloc             prometheus.Gauge  // RSS
    GarbageCollectionTime   prometheus.Histogram
    
    // Business metrics
    TotalRevenue            prometheus.Counter  // $
    TotalQuantity           prometheus.Counter
    StockoutCount           prometheus.Counter
    TrendingProductCount    prometheus.Gauge
}
```

### Log Levels & Sampling

```go
// High-volume debug logs: sample at 0.1%
// Production deployments: error + warn only

type SampledLogger struct {
    rate      float64  // 0.001 = 1 in 1000
    rand      *rand.Rand
}

func (s *SampledLogger) Debugf(msg string, args ...interface{}) {
    if s.rand.Float64() > s.rate {
        return  // Don't log this one
    }
    
    s.logger.Debugf(msg, args...)
}

// Structured logging
p.logger.Info("window_closed",
    zap.String("window_id", windowID),
    zap.String("product_id", productID),
    zap.Int64("total_quantity", totalQty),
    zap.Float64("total_revenue", totalRev),
    zap.Bool("is_final", isFinal),
    zap.Duration("latency", duration),
)
```

### Alerting Rules

```yaml
# Prometheus alert rules
groups:
- name: retail_analytics
  rules:
  
  # Alert on high lateness
  - alert: HighEventLateness
    expr: histogram_quantile(0.99, event_lateness_ms) > 120000
    for: 5m
    annotations:
      summary: "99th percentile event lateness > 2 minutes"
      
  # Alert on cardinality explosion
  - alert: CardinalityExplosion
    expr: segment_count_per_shard > 50000
    for: 2m
    annotations:
      summary: "Segment count exceeding safe limit"
      
  # Alert on query latency
  - alert: SlowQueries
    expr: histogram_quantile(0.99, query_duration_ms) > 500
    for: 5m
    annotations:
      summary: "99th percentile query latency > 500ms"
      
  # Alert on cache miss rate
  - alert: LowCacheHitRate
    expr: cache_hit_rate < 0.80
    for: 10m
    annotations:
      summary: "Cache hit rate dropping below 80%"
      
  # Alert on downstream failures
  - alert: ClickHousePersistenceFailing
    expr: persistence_error_rate > 0.05
    for: 1m
    annotations:
      summary: "ClickHouse persistence errors > 5%"
```

---

## API & Query Endpoints

### REST API Endpoints

#### 1. Real-Time Metrics Endpoints

```
GET /api/v1/metrics/product/{productID}
├─ Window: 1-minute (default)
├─ Fields: quantity, revenue, velocity, trend
├─ Freshness: < 100ms
└─ Cache: 10 seconds

Response:
{
  "product_id": "SKU123",
  "window_start": "2025-05-07T14:23:00Z",
  "total_quantity": 450,
  "total_revenue": 22500.00,
  "velocity_events_per_sec": 7.5,
  "trend": 1.2,  // increasing
  "is_preliminary": false,
  "updated_at": "2025-05-07T14:24:15.123Z"
}
```

#### 2. Aggregation Endpoints

```
GET /api/v1/aggregates/top-products
├─ Parameters:
│  ├─ region (optional): "us-west"
│  ├─ category (optional): "electronics"
│  ├─ window (optional): "5m", "1h", "1d"
│  ├─ limit (optional, default=100): 10-1000
│  └─ by (optional, default="revenue"): "revenue"|"velocity"|"quantity"
├─ Freshness: < 500ms (pre-computed)
└─ Cache: 10 seconds

Response:
{
  "products": [
    {
      "rank": 1,
      "product_id": "SKU001",
      "revenue": 150000.00,
      "quantity": 3000,
      "events": 1500
    },
    ...
  ],
  "computed_at": "2025-05-07T14:24:10Z"
}
```

#### 3. Inventory Status Endpoint

```
GET /api/v1/inventory/product/{productID}/store/{storeID}
├─ Fields: current_level, depletion_rate, days_to_stockout
├─ Freshness: Real-time (< 10ms)
└─ Cache: Not cached (critical data)

Response:
{
  "product_id": "SKU123",
  "store_id": "STORE_NYC_001",
  "current_inventory": 45,
  "depletion_rate_per_minute": 2.3,
  "days_to_stockout_estimate": 0.31,  // ~7 hours
  "alert_status": "CRITICAL",
  "last_updated": "2025-05-07T14:24:15.800Z"
}
```

#### 4. Historical Queries

```
GET /api/v1/history/product/{productID}/metrics
├─ Parameters:
│  ├─ start_time: ISO8601
│  ├─ end_time: ISO8601
│  └─ granularity: "1m"|"5m"|"1h"|"1d"
├─ Source: ClickHouse (slow but comprehensive)
├─ Freshness: 5 minutes
└─ Cache: 30 minutes

Response:
{
  "product_id": "SKU123",
  "interval_length_seconds": 300,
  "data_points": [
    {
      "window_start": "2025-05-07T14:00:00Z",
      "total_quantity": 500,
      "total_revenue": 25000,
      "avg_price": 50
    },
    ...
  ]
}
```

#### 5. Anomaly/Alert Endpoint

```
GET /api/v1/alerts/active
├─ Returns current stockouts, spikes, anomalies
├─ Freshness: < 500ms
└─ Cache: 5 seconds

Response:
{
  "alerts": [
    {
      "type": "STOCKOUT",
      "severity": "CRITICAL",
      "product_id": "SKU001",
      "store_id": "STORE_LA_005",
      "message": "Product out of stock, velocity 15 evt/sec"
    },
    {
      "type": "SPIKE",
      "severity": "INFO",
      "region": "us-west",
      "message": "Traffic spike detected, +500% vs baseline"
    }
  ]
}
```

---

## Testing Strategy

### Unit Tests

```go
// Test windowing logic
func TestWindowAssignment(t *testing.T) {
    processor := NewEventProcessor()
    
    event := &SalesEvent{
        EventTime: 1620000000000,  // Milliseconds
        Quantity: 10,
    }
    
    windows := processor.assignWindows(event)
    
    assert.Equal(t, 4, len(windows))  // 1m, 5m, 1h, 1d windows
    assert.Equal(t, 1620000000000, windows[0].StartTime)
    assert.Equal(t, 1620000060000, windows[0].EndTime)
}

// Test late arrival handling
func TestLateArrivalProcessing(t *testing.T) {
    processor := NewEventProcessor()
    
    // Event within grace period
    event := &SalesEvent{EventTime: time.Now().UnixMilli() - 30*1000}
    assert.NoError(t, processor.Process(event))
    
    // Event outside grace period
    lateEvent := &SalesEvent{EventTime: time.Now().UnixMilli() - 120*1000}
    err := processor.Process(lateEvent)
    assert.Error(t, err)
}

// Test deduplication
func TestDeduplication(t *testing.T) {
    processor := NewEventProcessor()
    
    event := &SalesEvent{EventID: "evt123", Quantity: 10}
    
    // First time should succeed
    assert.NoError(t, processor.Process(event))
    
    // Duplicate should be rejected
    assert.Error(t, processor.Process(event))
}
```

### Load Tests

```go
// Simulates 5,000 events/sec for 5 minutes
func BenchmarkEventProcessing(b *testing.B) {
    processor := NewEventProcessor()
    eventChan := make(chan *SalesEvent, 10000)
    
    // Ramp up to target throughput
    go func() {
        for i := 0; i < b.N; i++ {
            event := generateRandomEvent()
            eventChan <- event
            
            // 5,000 evt/sec = 1 event every 200 microseconds
            time.Sleep(200 * time.Microsecond)
        }
        close(eventChan)
    }()
    
    start := time.Now()
    processed := 0
    
    for event := range eventChan {
        processor.Process(event)
        processed++
    }
    
    duration := time.Since(start)
    throughput := float64(processed) / duration.Seconds()
    
    b.Logf("Throughput: %.0f evt/sec", throughput)
    b.Logf("Memory: %v MB", getMemoryUsageMB())
}
```

### Chaos Testing (Failure Scenarios)

```go
// Test behavior under network failures
func TestNetworkPartition(t *testing.T) {
    processor := NewEventProcessor()
    kafka := startTestKafkaCluster()
    
    // Normal operation
    assert.True(t, kafka.IsHealthy())
    
    // Simulate partition
    kafka.SimulatePartition(true)
    assert.False(t, kafka.IsHealthy())
    
    // System should handle gracefully
    events := generateEvents(1000)
    for _, e := range events {
        processor.Process(e)  // Should not crash
    }
    
    // Recover from partition
    kafka.SimulatePartition(false)
    assert.True(t, kafka.IsHealthy())
    
    // Should resume normally
    newEvent := generateRandomEvent()
    assert.NoError(t, processor.Process(newEvent))
}

// Test cascading failures
func TestDownstreamFailure(t *testing.T) {
    processor := NewEventProcessor()
    clickhouse := startTestClickHouseInstance()
    
    // Shut down ClickHouse
    clickhouse.Shutdown()
    
    // System should fall back to disk
    events := generateEvents(1000)
    for _, e := range events {
        err := processor.Process(e)
        assert.NoError(t, err)  // Should not return error
    }
    
    // Verify fallback storage was used
    assert.True(t, processor.FallbackStorageHasData())
}
```

---

## Technology Stack Recommendations

### Core Components

| Component | Technology | Justification |
|-----------|-----------|---|
| Ingestion | Go + Kafka | High throughput, low latency, concurrent processing |
| Stream Processing | Custom Go implementation | Sub-second latency, precise window control |
| State Store | In-memory (sharded) | Sub-millisecond lookups |
| Query Cache | Redis | Fast distributed cache, TTL support |
| Persistent Storage | ClickHouse | Optimized for time-series analytics at scale |
| Orchestration | Kubernetes | Auto-scaling, resilience |
| Monitoring | Prometheus + Grafana | Standard for metrics, excellent Kubernetes integration |
| Logging | ELK (Elasticsearch) | Distributed logging, full-text search |

### Deployment

```yaml
# Kubernetes Deployment
apiVersion: apps/v1
kind: Deployment
metadata:
  name: retail-analytics
spec:
  replicas: 3  # Starting replicas, HPA adjusts
  selector:
    matchLabels:
      app: retail-analytics
  template:
    metadata:
      labels:
        app: retail-analytics
    spec:
      containers:
      - name: processor
        image: retail-analytics:v1
        resources:
          requests:
            cpu: 2
            memory: 2Gi
          limits:
            cpu: 4
            memory: 4Gi
        env:
        - name: KAFKA_BROKERS
          value: "kafka-0.kafka:9092,kafka-1.kafka:9092"
        - name: REDIS_HOST
          value: "redis-master"
        - name: CLICKHOUSE_ENDPOINT
          value: "clickhouse-service:8123"
        - name: MAX_CARDINALITY
          value: "100000"
        - name: ALLOWED_LATENESS_MS
          value: "60000"
        livenessProbe:
          httpGet:
            path: /health
            port: 8080
          initialDelaySeconds: 30
          periodSeconds: 10
        readinessProbe:
          httpGet:
            path: /ready
            port: 8080
          initialDelaySeconds: 10
          periodSeconds: 5
```

---

## Summary: Key Design Decisions

1. **Concurrency**: Goroutine-based event processing with sharded state (256 shards)
2. **Windowing**: Tumbling (1m, 5m, 1h, 1d) + sliding (trending) + session (spike detection)
3. **Late Handling**: 60-second grace period with version tracking and delta correction
4. **State Management**: In-memory hot store + Redis cache + ClickHouse archive
5. **Scalability**: Kubernetes HPA with custom metrics + partition-based load distribution
6. **Reliability**: Circuit breakers, fallback storage, distributed coordination
7. **Performance**: Materialized views, bloom filters, lock-free reads, connection pooling
8. **Cardinality Control**: LRU eviction, TTL-based cleanup, dimension aggregation

---

## Success Criteria

| Metric | Target | Status |
|--------|--------|--------|
| Throughput | 5,000+ evt/sec | Design supports 10,000+ |
| Query Latency P99 | < 300ms | Achievable with caching |
| Memory Per Pod | < 4GB | With 100K max keys |
| Availability | 99.99% | Multi-region with failover |
| Data Accuracy | 99.9% | With late-arrival corrections |
| Recovery Time | < 5 minutes | Disk fallback + K8s restart |


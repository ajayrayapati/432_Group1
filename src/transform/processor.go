package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	_ "github.com/ClickHouse/clickhouse-go/v2"
)

// LRUDeduplicator tracks event IDs to prevent duplicates
type LRUDeduplicator struct {
	mu      sync.RWMutex
	cache   map[string]bool
	queue   []string
	maxSize int
}

// NewLRUDeduplicator creates a new deduplicator
func NewLRUDeduplicator(maxSize int) *LRUDeduplicator {
	return &LRUDeduplicator{
		cache:   make(map[string]bool, maxSize),
		queue:   make([]string, 0, maxSize),
		maxSize: maxSize,
	}
}

// IsDuplicate checks if event_id was seen before
func (d *LRUDeduplicator) IsDuplicate(eventID string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.cache[eventID] {
		return true
	}

	d.cache[eventID] = true
	d.queue = append(d.queue, eventID)

	if len(d.queue) > d.maxSize {
		oldest := d.queue[0]
		d.queue = d.queue[1:]
		delete(d.cache, oldest)
	}

	return false
}

// Size returns cache size
func (d *LRUDeduplicator) Size() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return len(d.cache)
}

// PurchaseEvent matches the Kafka message structure
type PurchaseEvent struct {
	EventID   string  `json:"event_id"`
	Timestamp int64   `json:"timestamp_ms"`
	ProductID string  `json:"product_id"`
	Category  string  `json:"category"`
	Price     float64 `json:"price_usd"`
	Quantity  int32   `json:"quantity"`
	UserID    string  `json:"user_id"`
	SessionID string  `json:"session_id"`
	Region    string  `json:"region"`
}

// Processor handles the stream processing logic
type Processor struct {
	reader       *kafka.Reader
	redisClient  *redis.Client
	chConn       *sql.DB
	deduplicator *LRUDeduplicator
	window1min   *TumblingWindow
	ringBuffer   *RingBuffer
	batchBuffer  []*PurchaseEvent
	batchSize    int
	batchTimeout time.Duration
	lastFlush    time.Time
	mu           sync.RWMutex
	metricsCount int64
	errorCount   int64
	dedupeCount  int64
}

// NewProcessor creates a new stream processor
func NewProcessor(kafkaBroker, redisAddr, clickhouseAddr string) (*Processor, error) {
	// Kafka consumer
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:         []string{kafkaBroker},
		Topic:           "purchase_events",
		GroupID:         "purchase-processor-group",
		StartOffset:     kafka.LastOffset,
		MaxBytes:        10e6, // 10MB
		CommitInterval:  time.Second,
	})

	// Redis client
	redisClient := redis.NewClient(&redis.Options{
		Addr: redisAddr,
	})
	if err := redisClient.Ping(context.Background()).Err(); err != nil {
		return nil, fmt.Errorf("redis connection error: %w", err)
	}

	// ClickHouse connection
	dsn := fmt.Sprintf("clickhouse://default:@%s/default", clickhouseAddr)
	chConn, err := sql.Open("clickhouse", dsn)
	if err != nil {
		return nil, fmt.Errorf("clickhouse connection error: %w", err)
	}
	if err := chConn.Ping(); err != nil {
		return nil, fmt.Errorf("clickhouse ping error: %w", err)
	}

	return &Processor{
		reader:       reader,
		redisClient:  redisClient,
		chConn:       chConn,
		deduplicator: NewLRUDeduplicator(100000),
		window1min:   NewTumblingWindow(60 * time.Second),
		ringBuffer:   NewRingBuffer(5, 60*time.Second),
		batchBuffer:  make([]*PurchaseEvent, 0, 1000),
		batchSize:    1000,
		batchTimeout: 1 * time.Second,
		lastFlush:    time.Now(),
	}, nil
}

// ProcessEvent handles a single purchase event
func (p *Processor) ProcessEvent(event *PurchaseEvent) error {
	// 1. Deduplication check
	if p.deduplicator.IsDuplicate(event.EventID) {
		atomic.AddInt64(&p.dedupeCount, 1)
		return nil // Skip duplicate
	}

	// 2. Validation
	if event.ProductID == "" || event.UserID == "" {
		atomic.AddInt64(&p.errorCount, 1)
		return fmt.Errorf("invalid event: missing required fields")
	}

	// 3. Add to windows for aggregation
	p.window1min.AddEvent(event.ProductID, event.Category, event.UserID, event.Price, event.Quantity)
	p.ringBuffer.AddEvent(event.ProductID, event.Category, event.UserID, event.Price, event.Quantity)

	// 4. Buffer for batch write to ClickHouse
	p.mu.Lock()
	p.batchBuffer = append(p.batchBuffer, event)
	shouldFlush := len(p.batchBuffer) >= p.batchSize || time.Since(p.lastFlush) > p.batchTimeout
	p.mu.Unlock()

	if shouldFlush {
		if err := p.FlushBatch(); err != nil {
			atomic.AddInt64(&p.errorCount, 1)
			return fmt.Errorf("batch flush error: %w", err)
		}
	}

	// 5. Update Redis with trending metrics (every 10 events)
	if atomic.AddInt64(&p.metricsCount, 1)%10 == 0 {
		p.UpdateTrendingMetrics()
	}

	return nil
}

// UpdateTrendingMetrics writes aggregated metrics to Redis
func (p *Processor) UpdateTrendingMetrics() {
	ctx := context.Background()
	metrics, _ := p.window1min.GetMetrics()

	for _, m := range metrics {
		// Calculate velocity score (events per second)
		velocity := float64(m.EventCount) / 60.0

		// Store in Redis sorted set (trending products)
		key := "trending:1min"
		score := float64(m.EventCount)
		member := m.ProductID

		p.redisClient.ZAdd(ctx, key, redis.Z{
			Score:  score,
			Member: member,
		})

		// Store detailed metrics in hash
		metricsKey := fmt.Sprintf("product:%s:metrics", m.ProductID)
		p.redisClient.HSet(ctx, metricsKey,
			"category", m.Category,
			"revenue", fmt.Sprintf("%.2f", m.TotalRevenue),
			"quantity", m.TotalQuantity,
			"unique_users", len(m.UniqueUsers),
			"velocity", fmt.Sprintf("%.2f", velocity),
			"last_updated", time.Now().Unix(),
		)

		// Set expiry
		p.redisClient.Expire(ctx, key, 5*time.Minute)
		p.redisClient.Expire(ctx, metricsKey, 5*time.Minute)
	}
}

// FlushBatch writes buffered events to ClickHouse
func (p *Processor) FlushBatch() error {
	p.mu.Lock()
	if len(p.batchBuffer) == 0 {
		p.mu.Unlock()
		return nil
	}
	batch := make([]*PurchaseEvent, len(p.batchBuffer))
	copy(batch, p.batchBuffer)
	batchSize := len(p.batchBuffer)
	p.batchBuffer = make([]*PurchaseEvent, 0, p.batchSize)
	p.lastFlush = time.Now()
	p.mu.Unlock()

	// Write to ClickHouse bronze zone
	stmt := `INSERT INTO bronze_db.purchase_events_raw (
		event_id, timestamp_ms, product_id, category, price_usd, quantity,
		user_id, session_id, region, kafka_partition, kafka_offset
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

	for _, event := range batch {
		_, err := p.chConn.ExecContext(context.Background(), stmt,
			event.EventID,
			event.Timestamp,
			event.ProductID,
			event.Category,
			event.Price,
			event.Quantity,
			event.UserID,
			event.SessionID,
			event.Region,
			0, // kafka_partition
			0, // kafka_offset
		)
		if err != nil {
			atomic.AddInt64(&p.errorCount, 1)
			return fmt.Errorf("clickhouse insert error: %w", err)
		}
	}

	log.Printf("Flushed %d events to ClickHouse bronze_db.purchase_events_raw", batchSize)
	return nil
}

// Run starts the consumer loop
func (p *Processor) Run() {
	log.Println("Starting purchase event processor...")
	log.Println("Consuming from purchase_events topic...")

	// Stats ticker
	statsTicker := time.NewTicker(5 * time.Second)
	defer statsTicker.Stop()

	// Batch flush ticker
	flushTicker := time.NewTicker(1 * time.Second)
	defer flushTicker.Stop()

	// Window refresh ticker
	windowTicker := time.NewTicker(60 * time.Second)
	defer windowTicker.Stop()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	for {
		select {
		case <-statsTicker.C:
			count := atomic.LoadInt64(&p.metricsCount)
			errors := atomic.LoadInt64(&p.errorCount)
			dupes := atomic.LoadInt64(&p.dedupeCount)
			log.Printf("Processed: %d events | Errors: %d | Duplicates: %d | Dedup cache: %d",
				count, errors, dupes, p.deduplicator.Size())

		case <-flushTicker.C:
			if err := p.FlushBatch(); err != nil {
				log.Printf("Batch flush error: %v", err)
			}

		case <-windowTicker.C:
			// Refresh trending metrics
			p.UpdateTrendingMetrics()

		case <-sigChan:
			log.Println("Shutdown signal received")
			goto shutdown

		default:
			// Non-blocking read from Kafka
			msg, err := p.reader.FetchMessage(context.Background())
			if err != nil {
				if err != context.Canceled {
					log.Printf("Kafka read error: %v", err)
					atomic.AddInt64(&p.errorCount, 1)
				}
				continue
			}

			// Parse JSON event
			var event PurchaseEvent
			if err := json.Unmarshal(msg.Value, &event); err != nil {
				log.Printf("Parse error: %v", err)
				atomic.AddInt64(&p.errorCount, 1)
				continue
			}

			// Process event
			if err := p.ProcessEvent(&event); err != nil {
				log.Printf("Process error: %v", err)
			}

			// Commit offset
			if err := p.reader.CommitMessages(context.Background(), msg); err != nil {
				log.Printf("Commit error: %v", err)
			}
		}
	}

shutdown:
	log.Println("Flushing final batch...")
	p.FlushBatch()

	log.Println("Closing connections...")
	p.reader.Close()
	p.redisClient.Close()
	p.chConn.Close()

	log.Printf("Shutdown complete. Final count: %d events processed",
		atomic.LoadInt64(&p.metricsCount))
}

func main() {
	kafkaBroker := "localhost:9092"
	redisAddr := "localhost:6379"
	clickhouseAddr := "localhost:9000"

	log.Printf("Initializing processor...")
	log.Printf("Kafka: %s | Redis: %s | ClickHouse: %s", kafkaBroker, redisAddr, clickhouseAddr)

	processor, err := NewProcessor(kafkaBroker, redisAddr, clickhouseAddr)
	if err != nil {
		log.Fatalf("Processor initialization failed: %v", err)
	}

	processor.Run()
}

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

type HourlyMetrics struct {
	Revenue        float64
	Units          int64
	Count          int64
	TargetRevenue  float64
	TargetUnits    int64
	Conversions    int64
	Sessions       int64
}

type FraudBaseline struct {
	CategoryAvgPrice map[string]float64
	FraudRate        map[string]float64
	UpdatedAt        time.Time
}

type MultiProcessor struct {
	purchaseReader *kafka.Reader
	cartReader     *kafka.Reader
	stockReader    *kafka.Reader
	redisClient    *redis.Client
	chConn         *sql.DB
	deduplicator   *LRUDeduplicator

	metricsCount int64
	errorCount   int64

	// Event counters
	purchaseCount int64
	cartCount     int64
	stockCount    int64

	// Hourly metrics aggregation
	hourlyMetrics map[string]*HourlyMetrics
	currentHour   string

	// Session tracking for conversion rate
	hourlySessionIDs map[string]map[string]bool // hour -> set of session IDs
	hourlyPurchases  map[string]map[string]bool // hour -> set of purchase session IDs

	// Fraud detection baseline
	fraudBaseline *FraudBaseline
	userActivity  map[string][]time.Time // user_id -> timestamps of recent purchases

	// Inventory tracking
	currentInventory map[string]int32 // product_id:warehouse_id -> quantity

	mu sync.RWMutex
}

func NewMultiProcessor(kafkaBroker, redisAddr, clickhouseAddr string) (*MultiProcessor, error) {
	// Purchase events reader
	purchaseReader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{kafkaBroker},
		Topic:          "purchase_events",
		GroupID:        "multi-processor-group",
		StartOffset:    kafka.LastOffset,
		MaxBytes:       10e6,
		CommitInterval: time.Second,
	})

	// Cart events reader
	cartReader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{kafkaBroker},
		Topic:          "cart_events",
		GroupID:        "multi-processor-group",
		StartOffset:    kafka.LastOffset,
		MaxBytes:       10e6,
		CommitInterval: time.Second,
	})

	// Stock events reader
	stockReader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{kafkaBroker},
		Topic:          "stock_events",
		GroupID:        "multi-processor-group",
		StartOffset:    kafka.LastOffset,
		MaxBytes:       10e6,
		CommitInterval: time.Second,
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

	return &MultiProcessor{
		purchaseReader:   purchaseReader,
		cartReader:       cartReader,
		stockReader:      stockReader,
		redisClient:      redisClient,
		chConn:           chConn,
		deduplicator:     NewLRUDeduplicator(100000),
		hourlyMetrics:    make(map[string]*HourlyMetrics),
		currentHour:      time.Now().UTC().Format("2006-01-02-15"),
		hourlySessionIDs: make(map[string]map[string]bool),
		hourlyPurchases:  make(map[string]map[string]bool),
		userActivity:     make(map[string][]time.Time),
		currentInventory: make(map[string]int32),
		fraudBaseline: &FraudBaseline{
			CategoryAvgPrice: make(map[string]float64),
			FraudRate:        make(map[string]float64),
			UpdatedAt:        time.Now(),
		},
	}, nil
}

func (p *MultiProcessor) ProcessPurchaseEvent(event map[string]interface{}) error {
	eventID := event["event_id"].(string)

	// Deduplication check
	if p.deduplicator.IsDuplicate(eventID) {
		return nil
	}

	// Detect fraud
	riskScore, _ := p.DetectFraud(event)

	// Aggregate hourly metrics
	p.AggregateHourlyMetrics(event)

	// Track conversion
	p.TrackConversion(event)

	// Insert into ClickHouse with fraud detection
	stmt := `INSERT INTO bronze_db.purchase_events_raw (
		event_id, timestamp_ms, product_id, category, price_usd, quantity,
		user_id, session_id, region, kafka_partition, kafka_offset
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

	_, err := p.chConn.ExecContext(context.Background(), stmt,
		event["event_id"],
		event["timestamp_ms"],
		event["product_id"],
		event["category"],
		event["price_usd"],
		event["quantity"],
		event["user_id"],
		event["session_id"],
		event["region"],
		0, 0,
	)
	if err != nil {
		atomic.AddInt64(&p.errorCount, 1)
		return fmt.Errorf("purchase insert error: %w", err)
	}

	// Log fraud detection if high risk
	if riskScore >= 3 {
		ctx := context.Background()
		p.redisClient.ZAdd(ctx, "fraud:alerts:high_risk", redis.Z{
			Score:  float64(time.Now().UnixMilli()),
			Member: eventID,
		})

		fraudStmt := `INSERT INTO bronze_db.fraud_alerts (
			event_id, timestamp_ms, user_id, price, quantity, risk_score, region, category
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`

		p.chConn.ExecContext(ctx, fraudStmt,
			eventID,
			event["timestamp_ms"],
			event["user_id"],
			event["price_usd"],
			event["quantity"],
			riskScore,
			event["region"],
			event["category"],
		)
	}

	atomic.AddInt64(&p.purchaseCount, 1)
	return nil
}

func (p *MultiProcessor) ProcessCartEvent(event map[string]interface{}) error {
	eventID := event["event_id"].(string)

	if p.deduplicator.IsDuplicate(eventID) {
		return nil
	}

	// Track session for conversion rate
	p.TrackSession(event)

	stmt := `INSERT INTO bronze_db.cart_events_raw (
		event_id, timestamp_ms, user_id, session_id, action, product_id, quantity,
		price_usd, cart_value_usd, cart_items, region, device_type
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

	_, err := p.chConn.ExecContext(context.Background(), stmt,
		event["event_id"],
		event["timestamp_ms"],
		event["user_id"],
		event["session_id"],
		event["action"],
		event["product_id"],
		event["quantity"],
		event["price_usd"],
		event["cart_value_usd"],
		event["cart_items"],
		event["region"],
		event["device_type"],
	)
	if err != nil {
		atomic.AddInt64(&p.errorCount, 1)
		return fmt.Errorf("cart insert error: %w", err)
	}

	atomic.AddInt64(&p.cartCount, 1)
	return nil
}

func (p *MultiProcessor) ProcessStockEvent(event map[string]interface{}) error {
	eventID := event["event_id"].(string)

	if p.deduplicator.IsDuplicate(eventID) {
		return nil
	}

	stmt := `INSERT INTO bronze_db.stock_events_raw (
		event_id, timestamp_ms, product_id, category, warehouse_id, event_type,
		previous_quantity, current_quantity, quantity_change, reorder_point,
		max_capacity, reason, price_usd, region
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

	_, err := p.chConn.ExecContext(context.Background(), stmt,
		event["event_id"],
		event["timestamp_ms"],
		event["product_id"],
		event["category"],
		event["warehouse_id"],
		event["event_type"],
		event["previous_quantity"],
		event["current_quantity"],
		event["quantity_change"],
		event["reorder_point"],
		event["max_capacity"],
		event["reason"],
		event["price_usd"],
		event["region"],
	)
	if err != nil {
		atomic.AddInt64(&p.errorCount, 1)
		return fmt.Errorf("stock insert error: %w", err)
	}

	// Update Redis with stock alerts
	if event["event_type"].(string) == "low_inventory" || event["event_type"].(string) == "out_of_stock" {
		productID := event["product_id"].(string)
		ctx := context.Background()
		p.redisClient.ZAdd(ctx, "stock:alerts", redis.Z{
			Score:  float64(time.Now().UnixMilli()),
			Member: productID,
		})
		p.redisClient.Expire(ctx, "stock:alerts", 1*time.Hour)
	}

	// Track inventory for alerts
	key := fmt.Sprintf("%s:%s", event["product_id"].(string), event["warehouse_id"].(string))
	var currentQty int32
	switch qty := event["current_quantity"].(type) {
	case float64:
		currentQty = int32(qty)
	case int32:
		currentQty = qty
	case int64:
		currentQty = int32(qty)
	default:
		currentQty = 0
	}
	p.currentInventory[key] = currentQty

	atomic.AddInt64(&p.stockCount, 1)
	return nil
}

func (p *MultiProcessor) DetectFraud(event map[string]interface{}) (int32, error) {
	riskScore := int32(0)
	price := event["price_usd"].(float64)
	var quantity int64
	switch q := event["quantity"].(type) {
	case float64:
		quantity = int64(q)
	case int64:
		quantity = q
	default:
		quantity = 0
	}
	userID := event["user_id"].(string)
	region := event["region"].(string)
	category := event["category"].(string)
	var timestamp int64
	switch ts := event["timestamp_ms"].(type) {
	case float64:
		timestamp = int64(ts)
	case int64:
		timestamp = ts
	default:
		timestamp = 0
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	// Rule 1: Unusual price (2x category average)
	if avgPrice, exists := p.fraudBaseline.CategoryAvgPrice[category]; exists && price > avgPrice*2 {
		riskScore += 1
	}

	// Rule 2: Rapid purchases (5+ in last 5 minutes)
	now := time.UnixMilli(timestamp)
	fiveMinutesAgo := now.Add(-5 * time.Minute)
	recentCount := 0
	if userActivity, exists := p.userActivity[userID]; exists {
		for _, t := range userActivity {
			if t.After(fiveMinutesAgo) {
				recentCount++
			}
		}
	}
	if recentCount >= 5 {
		riskScore += 2
	}

	// Rule 3: High quantity (>50 units)
	if quantity > 50 {
		riskScore += 1
	}

	// Rule 4: New user + high-fraud region
	isNewUser := len(p.userActivity[userID]) == 0
	fraudRate := p.fraudBaseline.FraudRate[region]
	if isNewUser && fraudRate > 0.05 {
		riskScore += 2
	}

	// Update user activity
	if _, exists := p.userActivity[userID]; !exists {
		p.userActivity[userID] = make([]time.Time, 0)
	}
	p.userActivity[userID] = append(p.userActivity[userID], now)
	if len(p.userActivity[userID]) > 100 {
		p.userActivity[userID] = p.userActivity[userID][1:]
	}

	return riskScore, nil
}

func (p *MultiProcessor) AggregateHourlyMetrics(event map[string]interface{}) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	var timestamp int64
	switch ts := event["timestamp_ms"].(type) {
	case float64:
		timestamp = int64(ts)
	case int64:
		timestamp = ts
	default:
		timestamp = 0
	}
	hour := time.UnixMilli(timestamp).UTC().Format("2006-01-02-15")

	if _, exists := p.hourlyMetrics[hour]; !exists {
		p.hourlyMetrics[hour] = &HourlyMetrics{
			TargetRevenue: 20000,
			TargetUnits:   600,
		}
	}

	metrics := p.hourlyMetrics[hour]
	var quantity int64
	switch q := event["quantity"].(type) {
	case float64:
		quantity = int64(q)
	case int64:
		quantity = q
	default:
		quantity = 0
	}
	metrics.Revenue += event["price_usd"].(float64) * float64(quantity)
	metrics.Units += quantity
	metrics.Count++

	return nil
}

func (p *MultiProcessor) TrackConversion(purchaseEvent map[string]interface{}) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	var timestamp int64
	switch ts := purchaseEvent["timestamp_ms"].(type) {
	case float64:
		timestamp = int64(ts)
	case int64:
		timestamp = ts
	default:
		timestamp = 0
	}
	hour := time.UnixMilli(timestamp).UTC().Format("2006-01-02-15")
	sessionID := purchaseEvent["session_id"].(string)

	if _, exists := p.hourlyPurchases[hour]; !exists {
		p.hourlyPurchases[hour] = make(map[string]bool)
	}

	p.hourlyPurchases[hour][sessionID] = true

	// Track conversion in metrics
	if _, exists := p.hourlyMetrics[hour]; !exists {
		p.hourlyMetrics[hour] = &HourlyMetrics{
			TargetRevenue: 20000,
			TargetUnits:   600,
		}
	}
	p.hourlyMetrics[hour].Conversions++

	return nil
}

func (p *MultiProcessor) TrackSession(cartEvent map[string]interface{}) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	var timestamp int64
	switch ts := cartEvent["timestamp_ms"].(type) {
	case float64:
		timestamp = int64(ts)
	case int64:
		timestamp = ts
	default:
		timestamp = 0
	}
	hour := time.UnixMilli(timestamp).UTC().Format("2006-01-02-15")
	sessionID := cartEvent["session_id"].(string)

	if _, exists := p.hourlySessionIDs[hour]; !exists {
		p.hourlySessionIDs[hour] = make(map[string]bool)
	}

	p.hourlySessionIDs[hour][sessionID] = true

	// Track sessions in metrics
	if _, exists := p.hourlyMetrics[hour]; !exists {
		p.hourlyMetrics[hour] = &HourlyMetrics{
			TargetRevenue: 20000,
			TargetUnits:   600,
		}
	}
	p.hourlyMetrics[hour].Sessions = int64(len(p.hourlySessionIDs[hour]))

	return nil
}

func (p *MultiProcessor) FlushMetrics() error {
	p.mu.Lock()
	metrics := p.hourlyMetrics
	inventory := p.currentInventory
	p.mu.Unlock()

	ctx := context.Background()

	// Flush hourly metrics to Redis
	for hour, m := range metrics {
		conversionRate := 0.0
		if m.Sessions > 0 {
			conversionRate = (float64(m.Conversions) / float64(m.Sessions)) * 100
		}

		key := fmt.Sprintf("metrics:hourly:%s", hour)
		p.redisClient.HSet(ctx, key,
			"revenue", m.Revenue,
			"units", m.Units,
			"count", m.Count,
			"target_revenue", m.TargetRevenue,
			"target_units", m.TargetUnits,
			"revenue_pct", (m.Revenue/m.TargetRevenue)*100,
			"units_pct", (float64(m.Units)/float64(m.TargetUnits))*100,
			"sessions", m.Sessions,
			"conversions", m.Conversions,
			"conversion_rate", conversionRate,
		)
		p.redisClient.Expire(ctx, key, 24*time.Hour)

		// Insert to ClickHouse
		stmt := `INSERT INTO bronze_db.hourly_metrics (
			hour, total_revenue, total_units, target_revenue, target_units,
			revenue_achievement_pct, units_achievement_pct, conversion_rate
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`

		_, err := p.chConn.ExecContext(ctx, stmt,
			hour,
			m.Revenue,
			m.Units,
			m.TargetRevenue,
			m.TargetUnits,
			(m.Revenue/m.TargetRevenue)*100,
			(float64(m.Units)/float64(m.TargetUnits))*100,
			conversionRate,
		)
		if err != nil {
			log.Printf("Error inserting hourly metrics: %v", err)
		}
	}

	// Flush inventory alerts to Redis
	for key, qty := range inventory {
		parts := make([]string, 2)
		for i, p := range parts {
			parts[i] = string(p)
		}
		p.redisClient.HSet(ctx, fmt.Sprintf("inventory:%s", key), "current_qty", qty)
		p.redisClient.Expire(ctx, fmt.Sprintf("inventory:%s", key), 1*time.Hour)
	}

	return nil
}

func (p *MultiProcessor) Run() {
	log.Println("Starting multi-stream processor...")
	log.Println("Consuming from: purchase_events, cart_events, stock_events")

	statsTicker := time.NewTicker(5 * time.Second)
	metricsTicker := time.NewTicker(30 * time.Second)
	defer statsTicker.Stop()
	defer metricsTicker.Stop()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	ctx := context.Background()

	for {
		select {
		case <-statsTicker.C:
			pCount := atomic.LoadInt64(&p.purchaseCount)
			cCount := atomic.LoadInt64(&p.cartCount)
			sCount := atomic.LoadInt64(&p.stockCount)
			errors := atomic.LoadInt64(&p.errorCount)
			log.Printf("Processed - Purchase: %d | Cart: %d | Stock: %d | Errors: %d",
				pCount, cCount, sCount, errors)

		case <-metricsTicker.C:
			p.FlushMetrics()

		case <-sigChan:
			log.Println("Shutdown signal received")
			goto shutdown

		default:
			// Non-blocking reads from all three topics
			// Try purchase events
			msg, err := p.purchaseReader.FetchMessage(ctx)
			if err == nil {
				var event map[string]interface{}
				if err := json.Unmarshal(msg.Value, &event); err == nil {
					p.ProcessPurchaseEvent(event)
					p.purchaseReader.CommitMessages(ctx, msg)
				}
			}

			// Try cart events
			msg, err = p.cartReader.FetchMessage(ctx)
			if err == nil {
				var event map[string]interface{}
				if err := json.Unmarshal(msg.Value, &event); err == nil {
					p.ProcessCartEvent(event)
					p.cartReader.CommitMessages(ctx, msg)
				}
			}

			// Try stock events
			msg, err = p.stockReader.FetchMessage(ctx)
			if err == nil {
				var event map[string]interface{}
				if err := json.Unmarshal(msg.Value, &event); err == nil {
					p.ProcessStockEvent(event)
					p.stockReader.CommitMessages(ctx, msg)
				}
			}

			time.Sleep(10 * time.Millisecond)
		}
	}

shutdown:
	log.Println("Flushing final metrics...")
	p.FlushMetrics()

	log.Println("Closing connections...")
	p.purchaseReader.Close()
	p.cartReader.Close()
	p.stockReader.Close()
	p.redisClient.Close()
	p.chConn.Close()

	log.Printf("Shutdown complete. Final counts - Purchase: %d | Cart: %d | Stock: %d",
		atomic.LoadInt64(&p.purchaseCount),
		atomic.LoadInt64(&p.cartCount),
		atomic.LoadInt64(&p.stockCount))
}

func main() {
	kafkaBroker := "localhost:9092"
	redisAddr := "localhost:6379"
	clickhouseAddr := "localhost:9000"

	log.Printf("Initializing multi-processor...")
	log.Printf("Kafka: %s | Redis: %s | ClickHouse: %s", kafkaBroker, redisAddr, clickhouseAddr)

	processor, err := NewMultiProcessor(kafkaBroker, redisAddr, clickhouseAddr)
	if err != nil {
		log.Fatalf("Processor initialization failed: %v", err)
	}

	processor.Run()
}

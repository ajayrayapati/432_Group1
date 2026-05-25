package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
)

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

var (
	products = []struct {
		id       string
		category string
		price    float64
	}{
		{"PROD-001", "Electronics", 99.99},
		{"PROD-002", "Electronics", 149.99},
		{"PROD-003", "Apparel", 49.99},
		{"PROD-004", "Apparel", 89.99},
		{"PROD-005", "Home", 199.99},
		{"PROD-006", "Home", 299.99},
		{"PROD-007", "Sports", 79.99},
		{"PROD-008", "Sports", 129.99},
		{"PROD-009", "Beauty", 39.99},
		{"PROD-010", "Beauty", 59.99},
	}

	regions = []string{"US-East", "US-West", "EU", "APAC", "LATAM"}
)

// Generator produces mock purchase events
type Generator struct {
	writer      *kafka.Writer
	eventsCount int64
	errorCount  int64
	targetRate  int
}

// NewGenerator creates a new event generator
func NewGenerator(kafkaBroker string, targetRate int) (*Generator, error) {
	writer := kafka.NewWriter(kafka.WriterConfig{
		Brokers:  []string{kafkaBroker},
		Topic:    "purchase_events",
		Balancer: &kafka.LeastBytes{},
	})

	return &Generator{
		writer:     writer,
		targetRate: targetRate,
	}, nil
}

// GenerateEvent creates a random purchase event
func (g *Generator) GenerateEvent() *PurchaseEvent {
	prod := products[rand.Intn(len(products))]
	qty := int32(rand.Intn(5) + 1)
	user := fmt.Sprintf("USER-%d", rand.Intn(10000))
	session := fmt.Sprintf("SESSION-%d", rand.Intn(5000))

	return &PurchaseEvent{
		EventID:   uuid.New().String(),
		Timestamp: time.Now().UnixMilli(),
		ProductID: prod.id,
		Category:  prod.category,
		Price:     prod.price,
		Quantity:  qty,
		UserID:    user,
		SessionID: session,
		Region:    regions[rand.Intn(len(regions))],
	}
}

// SendEvent publishes event to Kafka
func (g *Generator) SendEvent(ctx context.Context, event *PurchaseEvent) error {
	data, err := json.Marshal(event)
	if err != nil {
		atomic.AddInt64(&g.errorCount, 1)
		return fmt.Errorf("marshal error: %w", err)
	}

	msg := kafka.Message{
		Key:   []byte(event.ProductID),
		Value: data,
	}

	if err := g.writer.WriteMessages(ctx, msg); err != nil {
		atomic.AddInt64(&g.errorCount, 1)
		return fmt.Errorf("write error: %w", err)
	}

	atomic.AddInt64(&g.eventsCount, 1)
	return nil
}

// Run generates events at the target rate
func (g *Generator) Run(duration time.Duration) {
	ticker := time.NewTicker(time.Second / time.Duration(g.targetRate))
	defer ticker.Stop()

	timeout := time.NewTimer(duration)
	defer timeout.Stop()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	statsTicker := time.NewTicker(5 * time.Second)
	defer statsTicker.Stop()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for {
		select {
		case <-ticker.C:
			event := g.GenerateEvent()
			if err := g.SendEvent(ctx, event); err != nil {
				log.Printf("Error sending event: %v", err)
			}

		case <-statsTicker.C:
			count := atomic.LoadInt64(&g.eventsCount)
			errors := atomic.LoadInt64(&g.errorCount)
			log.Printf("Generated: %d events | Errors: %d | Rate: %.1f evt/sec",
				count, errors, float64(count)/5.0)

		case <-timeout.C:
			log.Println("Duration reached, stopping generator")
			goto done

		case <-sigChan:
			log.Println("Interrupt received, stopping generator")
			goto done
		}
	}

done:
	g.writer.Close()
	log.Printf("Final count: %d events sent, %d errors",
		atomic.LoadInt64(&g.eventsCount),
		atomic.LoadInt64(&g.errorCount))
}

func main() {
	kafkaBroker := "localhost:9092"
	targetRate := 500 // 500 events/second
	duration := 5 * time.Minute

	log.Printf("Starting purchase event generator...")
	log.Printf("Target: %d events/sec, Duration: %v", targetRate, duration)
	log.Printf("Kafka broker: %s", kafkaBroker)

	gen, err := NewGenerator(kafkaBroker, targetRate)
	if err != nil {
		log.Fatalf("Failed to create generator: %v", err)
	}

	gen.Run(duration)
}

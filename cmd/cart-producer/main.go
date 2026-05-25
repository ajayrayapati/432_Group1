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

type CartEvent struct {
	EventID      string    `json:"event_id"`
	Timestamp    int64     `json:"timestamp_ms"`
	UserID       string    `json:"user_id"`
	SessionID    string    `json:"session_id"`
	Action       string    `json:"action"` // "add", "remove", "update", "abandon"
	ProductID    string    `json:"product_id"`
	Quantity     int32     `json:"quantity"`
	Price        float64   `json:"price_usd"`
	CartValue    float64   `json:"cart_value_usd"`
	CartItems    int32     `json:"cart_items"`
	Region       string    `json:"region"`
	DeviceType   string    `json:"device_type"` // "mobile", "desktop", "tablet"
	AbandonTime  *int64    `json:"abandon_time_ms,omitempty"`
}

var (
	products = []struct {
		id    string
		price float64
	}{
		{"PROD-001", 99.99},
		{"PROD-002", 149.99},
		{"PROD-003", 49.99},
		{"PROD-004", 89.99},
		{"PROD-005", 199.99},
		{"PROD-006", 299.99},
		{"PROD-007", 79.99},
		{"PROD-008", 129.99},
		{"PROD-009", 39.99},
		{"PROD-010", 59.99},
	}

	regions    = []string{"US-East", "US-West", "EU", "APAC", "LATAM"}
	deviceType = []string{"mobile", "desktop", "tablet"}
	actions    = []string{"add", "remove", "update"}
)

type CartGenerator struct {
	writer      *kafka.Writer
	eventsCount int64
	errorCount  int64
	targetRate  int
}

func NewCartGenerator(kafkaBroker string, targetRate int) (*CartGenerator, error) {
	writer := kafka.NewWriter(kafka.WriterConfig{
		Brokers:  []string{kafkaBroker},
		Topic:    "cart_events",
		Balancer: &kafka.LeastBytes{},
	})

	return &CartGenerator{
		writer:     writer,
		targetRate: targetRate,
	}, nil
}

func (g *CartGenerator) GenerateEvent() *CartEvent {
	prod := products[rand.Intn(len(products))]
	qty := int32(rand.Intn(10) + 1)
	user := fmt.Sprintf("USER-%d", rand.Intn(10000))
	session := fmt.Sprintf("SESSION-%d", rand.Intn(5000))

	cartItems := int32(rand.Intn(5) + 1)
	cartValue := float64(cartItems) * prod.price * float64(rand.Intn(3)+1) * 0.8 // slight discount

	return &CartEvent{
		EventID:    uuid.New().String(),
		Timestamp:  time.Now().UnixMilli(),
		UserID:     user,
		SessionID:  session,
		Action:     actions[rand.Intn(len(actions))],
		ProductID:  prod.id,
		Quantity:   qty,
		Price:      prod.price,
		CartValue:  cartValue,
		CartItems:  cartItems,
		Region:     regions[rand.Intn(len(regions))],
		DeviceType: deviceType[rand.Intn(len(deviceType))],
	}
}

func (g *CartGenerator) SendEvent(ctx context.Context, event *CartEvent) error {
	data, err := json.Marshal(event)
	if err != nil {
		atomic.AddInt64(&g.errorCount, 1)
		return fmt.Errorf("marshal error: %w", err)
	}

	msg := kafka.Message{
		Key:   []byte(event.UserID),
		Value: data,
	}

	if err := g.writer.WriteMessages(ctx, msg); err != nil {
		atomic.AddInt64(&g.errorCount, 1)
		return fmt.Errorf("write error: %w", err)
	}

	atomic.AddInt64(&g.eventsCount, 1)
	return nil
}

func (g *CartGenerator) Run(duration time.Duration) {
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
			log.Printf("Generated: %d cart events | Errors: %d | Rate: %.1f evt/sec",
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
	log.Printf("Final count: %d cart events sent, %d errors",
		atomic.LoadInt64(&g.eventsCount),
		atomic.LoadInt64(&g.errorCount))
}

func main() {
	kafkaBroker := "localhost:9092"
	targetRate := 300 // 300 events/second
	duration := 5 * time.Minute

	log.Printf("Starting cart event generator...")
	log.Printf("Target: %d events/sec, Duration: %v", targetRate, duration)
	log.Printf("Kafka broker: %s", kafkaBroker)

	gen, err := NewCartGenerator(kafkaBroker, targetRate)
	if err != nil {
		log.Fatalf("Failed to create generator: %v", err)
	}

	gen.Run(duration)
}

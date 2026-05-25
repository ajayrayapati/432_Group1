package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"math/rand"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
)

type StockEvent struct {
	EventID          string  `json:"event_id"`
	Timestamp        int64   `json:"timestamp_ms"`
	ProductID        string  `json:"product_id"`
	Category         string  `json:"category"`
	WarehouseID      string  `json:"warehouse_id"`
	EventType        string  `json:"event_type"` // "stock_update", "restock", "low_inventory", "out_of_stock"
	PreviousQuantity int32   `json:"previous_quantity"`
	CurrentQuantity  int32   `json:"current_quantity"`
	QuantityChange   int32   `json:"quantity_change"`
	ReorderPoint     int32   `json:"reorder_point"`
	MaxCapacity      int32   `json:"max_capacity"`
	Reason           string  `json:"reason"` // "purchase", "restock", "damage", "return", "adjustment"
	Price            float64 `json:"price_usd"`
	Region           string  `json:"region"`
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

	regions       = []string{"US-East", "US-West", "EU", "APAC", "LATAM"}
	warehouses    = []string{"WH-001", "WH-002", "WH-003", "WH-004", "WH-005"}
	eventTypes    = []string{"stock_update", "restock", "low_inventory", "out_of_stock"}
	reasons       = []string{"purchase", "restock", "damage", "return", "adjustment"}
)

type StockGenerator struct {
	writer            *kafka.Writer
	eventsCount       int64
	errorCount        int64
	targetRate        int
	productInventory  map[string]int32
}

func NewStockGenerator(kafkaBroker string, targetRate int) (*StockGenerator, error) {
	writer := kafka.NewWriter(kafka.WriterConfig{
		Brokers:  []string{kafkaBroker},
		Topic:    "stock_events",
		Balancer: &kafka.LeastBytes{},
	})

	inventory := make(map[string]int32)
	for _, p := range products {
		inventory[p.id] = int32(rand.Intn(500) + 100)
	}

	return &StockGenerator{
		writer:           writer,
		targetRate:       targetRate,
		productInventory: inventory,
	}, nil
}

func (g *StockGenerator) GenerateEvent() *StockEvent {
	prod := products[rand.Intn(len(products))]
	warehouse := warehouses[rand.Intn(len(warehouses))]

	prevQty := g.productInventory[prod.id]
	reason := reasons[rand.Intn(len(reasons))]

	var quantityChange int32
	var eventType string

	if reason == "purchase" {
		quantityChange = -int32(rand.Intn(50) + 1)
	} else if reason == "restock" {
		quantityChange = int32(rand.Intn(200) + 50)
		eventType = "restock"
	} else if reason == "return" {
		quantityChange = int32(rand.Intn(10) + 1)
	} else {
		quantityChange = int32(rand.Intn(20) - 10)
	}

	newQty := int32(math.Max(0, float64(prevQty+quantityChange)))
	g.productInventory[prod.id] = newQty

	if eventType == "" {
		if newQty == 0 {
			eventType = "out_of_stock"
		} else if newQty < 50 {
			eventType = "low_inventory"
		} else {
			eventType = "stock_update"
		}
	}

	reorderPoint := int32(50)
	maxCapacity := int32(1000)

	return &StockEvent{
		EventID:          uuid.New().String(),
		Timestamp:        time.Now().UnixMilli(),
		ProductID:        prod.id,
		Category:         prod.category,
		WarehouseID:      warehouse,
		EventType:        eventType,
		PreviousQuantity: prevQty,
		CurrentQuantity:  newQty,
		QuantityChange:   quantityChange,
		ReorderPoint:     reorderPoint,
		MaxCapacity:      maxCapacity,
		Reason:           reason,
		Price:            prod.price,
		Region:           regions[rand.Intn(len(regions))],
	}
}

func (g *StockGenerator) SendEvent(ctx context.Context, event *StockEvent) error {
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

func (g *StockGenerator) Run(duration time.Duration) {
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
			log.Printf("Generated: %d stock events | Errors: %d | Rate: %.1f evt/sec",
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
	log.Printf("Final count: %d stock events sent, %d errors",
		atomic.LoadInt64(&g.eventsCount),
		atomic.LoadInt64(&g.errorCount))
}

func main() {
	kafkaBroker := "localhost:9092"
	targetRate := 200 // 200 events/second
	duration := 5 * time.Minute

	log.Printf("Starting stock event generator...")
	log.Printf("Target: %d events/sec, Duration: %v", targetRate, duration)
	log.Printf("Kafka broker: %s", kafkaBroker)

	gen, err := NewStockGenerator(kafkaBroker, targetRate)
	if err != nil {
		log.Fatalf("Failed to create generator: %v", err)
	}

	gen.Run(duration)
}

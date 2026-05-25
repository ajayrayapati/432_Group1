.PHONY: help setup docker-up docker-down docker-logs clean test build run benchmark fmt lint

help:
	@echo "Real-Time Flash Sale Analytics - Development Commands"
	@echo ""
	@echo "Setup:"
	@echo "  make setup           - Initialize project (download Go modules)"
	@echo "  make docker-up       - Start Docker services (Kafka, Redis, ClickHouse, Grafana, Prometheus)"
	@echo "  make docker-down     - Stop Docker services"
	@echo "  make docker-logs     - View Docker service logs"
	@echo ""
	@echo "Development:"
	@echo "  make build           - Build the stream processor binary"
	@echo "  make run             - Run the stream processor"
	@echo "  make fmt             - Format Go code"
	@echo "  make lint            - Run linters (go vet, golangci-lint)"
	@echo "  make test            - Run tests"
	@echo ""
	@echo "Monitoring:"
	@echo "  make benchmark       - Run throughput benchmarks"
	@echo ""
	@echo "Cleanup:"
	@echo "  make clean           - Remove build artifacts"

setup:
	go mod init flashsale || true
	go mod tidy

docker-up:
	docker compose up -d
	@echo "Services starting... Check status with: docker compose ps"

docker-down:
	docker compose down

docker-logs:
	docker compose logs -f

docker-status:
	docker compose ps

build:
	mkdir -p bin
	go build -o bin/processor src/transform/processor.go

run:
	go run src/transform/processor.go

run-debug:
	DEBUG=true go run src/transform/processor.go

fmt:
	gofmt -s -w src/ tests/

lint:
	go vet ./...

test:
	go test -v -coverprofile=coverage.out ./...

benchmark:
	go run scripts/benchmark.go

clean:
	rm -rf bin/
	rm -f coverage.out

# Kafka debugging
kafka-console:
	docker exec -it $$(docker ps --filter "ancestor=confluentinc/cp-kafka:7.7.0" --format "{{.ID}}") kafka-console-consumer --bootstrap-server localhost:9092 --topic purchase_events --from-beginning

# Redis debugging
redis-cli:
	docker exec -it $$(docker ps --filter "ancestor=redis:7-alpine" --format "{{.ID}}") redis-cli

# ClickHouse debugging
clickhouse-client:
	docker exec -it $$(docker ps --filter "ancestor=clickhouse/clickhouse-server" --format "{{.ID}}") clickhouse-client

# Full reset (careful!)
reset-all: docker-down clean
	docker system prune -f
	@echo "Project reset. Run 'make setup && make docker-up' to restart."

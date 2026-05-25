# Real-Time Retail Flash Sale Analytics

A high-throughput, real-time data engineering solution for processing and analyzing retail flash sale events at 5,000+ events/second.

## Quick Start

### Prerequisites
- Go 1.22+ ([download](https://go.dev/dl/))
- Docker Desktop ([download](https://www.docker.com/products/docker-desktop))

### 1. Start Infrastructure
```bash
# Pull required Docker images
docker pull confluentinc/cp-kafka:7.7.0
docker pull confluentinc/cp-zookeeper:7.7.0
docker pull redis:7-alpine
docker pull clickhouse/clickhouse-server
docker pull prom/prometheus
docker pull grafana/grafana

# Start all services (Kafka, Redis, ClickHouse, Grafana, Prometheus)
docker compose up -d

# Verify services are healthy
docker compose ps
```

**Note:** PostgreSQL is already running on port 5433 with pwd `root` — no action needed.

### 2. Service Endpoints

| Service | URL | Port |
|---------|-----|------|
| Kafka | localhost:9092 | 9092 |
| Zookeeper | localhost:2181 | 2181 |
| Redis | localhost:6379 | 6379 |
| ClickHouse HTTP | http://localhost:8123 | 8123 |
| ClickHouse Native | localhost:9000 | 9000 |
| Prometheus | http://localhost:9090 | 9090 |
| Grafana | http://localhost:3000 | 3000 |
| PostgreSQL | localhost:5433 | 5433 |

### 3. Initialize Go Project
```bash
go mod init flashsale
go mod tidy
```

### 4. Set Up ClickHouse Schema

```bash
docker exec -it flashsale-clickhouse-1 clickhouse-client

# Inside ClickHouse:
CREATE DATABASE flashsale;
CREATE DATABASE bronze_db;
CREATE DATABASE silver_db;
CREATE DATABASE gold_db;
```

## Project Structure

```
.
├── src/
│   ├── ingest/       # Kafka event producer
│   ├── transform/    # Stream processor (goroutines + windowing)
│   ├── load/         # Redis & ClickHouse writers
│   ├── analytics/    # Analytics queries
│   └── utils/        # Shared utilities
├── config/
│   ├── schema.proto  # Event protobuf definitions
│   ├── prometheus.yml
│   └── grafana/
├── tests/            # Unit & integration tests
├── scripts/          # Benchmarks, migrations, setup
├── docker-compose.yml
└── requirements.txt  # Python dependencies (FastAPI, etc.)
```

## Next Steps

1. **Define Event Schema** → `config/schema.proto`
   - 5 event types: `purchase`, `cart`, `inventory`, `payment`, `fraud_signal`

2. **Build Kafka Producer** → `src/ingest/producer.go`
   - Generates mock flash sale events
   - Target: 5,000+ events/sec

3. **Build Stream Processor** → `src/transform/processor.go`
   - 1 goroutine per Kafka partition
   - Ring-buffer windowing (1-min, 5-min, 1-hour)
   - Deduplication via LRU cache
   - Late event handling with watermark

4. **Build Redis/ClickHouse Sinks** → `src/load/`
   - Write trending scores to Redis (ZADD)
   - Batch insert to ClickHouse every 1 second

5. **Set Up ClickHouse Tables** → `scripts/clickhouse_schema.sql`
   - Bronze zone (raw), Silver zone (cleaned), Gold zone (aggregated)

6. **Dashboard & Monitoring**
   - Grafana at `http://localhost:3000` (admin/admin)
   - Add ClickHouse datasource
   - Create live trending/revenue panels

## Testing

```bash
# Run all tests
pytest tests/

# Run benchmarks
go run scripts/benchmark.go

# Monitor Kafka topics
docker exec -it <kafka-container> kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic purchase_events \
  --from-beginning
```

## Development Commands

```bash
# Build
go build -o bin/processor src/transform/processor.go

# Run with debug logging
DEBUG=true go run src/transform/processor.go

# Format code
gofmt -s -w src/

# Lint
go vet ./...

# Type check (if using mypy for Python)
mypy src/
```

## Monitoring & Debugging

- **Prometheus**: http://localhost:9090 (scrapes metrics from Go processor)
- **Grafana**: http://localhost:3000 (visualize Prometheus metrics + ClickHouse queries)
- **ClickHouse UI**: http://localhost:8123/play (SQL editor)
- **Redis CLI**: 
  ```bash
  docker exec -it <redis-container> redis-cli
  > ZRANGE trending:1min 0 9 WITHSCORES
  ```

## Reference Documentation

- Project spec: `Project 1- Real-Time Retail Flash Sale Analytics.pdf`
- Phase 2 architecture: `Project_Phase_2_Group1_432.pdf.pdf`
- System design: `DESIGN.md`

# PulseStream — Layer 1: Core Ingestion & Streaming Pipe

PulseStream is a distributed log ingestion pipeline. **Layer 1** implements the core ingestion and streaming backbone:

```
HTTP Clients ──POST /ingest──▶ Go Ingestion API (Fiber + Sarama AsyncProducer)
                                      │
                                      ▼  (topic: raw-logs, 3 partitions)
                              Apache Kafka (KRaft mode, no Zookeeper)
                                      │
                                      ▼  (group: pulsestream-log-consumers)
                            Python Consumer (confluent-kafka) ──▶ stdout
```

## Monorepo Structure

```text
pulsestream/
├── docker-compose.yml               # Kafka (KRaft), Go API, and Python consumer
├── .gitignore
├── README.md
├── scripts/
│   └── load_test.py                 # Sends 100 sample logs/sec to POST /ingest
└── services/
    ├── ingestion-api/               # High-concurrency Go + Fiber + Sarama AsyncProducer
    │   ├── Dockerfile
    │   ├── go.mod
    │   ├── main.go
    │   ├── handler.go
    │   └── producer.go
    └── log-consumer/                # Lightweight Python confluent-kafka consumer
        ├── Dockerfile
        ├── requirements.txt
        └── consumer.py
```

## Quickstart

1. **Start the pipeline** (Kafka in KRaft mode, Go Ingestion API, Python Consumer):

   ```bash
   docker compose up --build
   ```

2. **Send a single test log**:

   ```bash
   curl -X POST http://localhost:8080/ingest \
     -H "Content-Type: application/json" \
     -d '{
       "event_id": "evt-001",
       "timestamp": "2026-12-16T07:00:00Z",
       "service_name": "auth-service",
       "level": "INFO",
       "latency_ms": 12.4,
       "payload": {"user_id": "u-42", "action": "login"}
     }'
   ```

   Expected response: `202 Accepted`

   ```json
   {"event_id":"evt-001","status":"accepted"}
   ```

3. **Run the 100 logs/sec load test** (uses Python 3 standard library only):

   ```bash
   python scripts/load_test.py --rate 100 --duration 10
   ```

4. **Check ingestion metrics**:

   ```bash
   curl http://localhost:8080/health
   ```

---

## Architecture Deep Dive

### 1. How the Go Producer Handles Concurrency

The Go ingestion service (`services/ingestion-api/`) decouples HTTP request handling from Kafka network I/O using a multi-stage concurrent pipeline:

1. **Fiber Worker Goroutines (HTTP Layer):**
   Fiber is built on `fasthttp`, which serves incoming `POST /ingest` connections across lightweight goroutines. Each request parses and validates the JSON log (`event_id`, `timestamp`, `service_name`, `level`, `latency_ms`, `payload`) without blocking on Kafka broker round-trips.
2. **Non-Blocking Channel Handoff (`producer.Enqueue`):**
   Validated logs are pushed into `sarama.AsyncProducer.Input()`, which is a buffered Go channel (`chan<- *sarama.ProducerMessage`), using a non-blocking `select`:
   ```go
   select {
   case kp.producer.Input() <- msg:
       return true
   default:
       return false // Triggers HTTP 503 backpressure if buffer is saturated
   }
   ```
   Because the handler returns `202 Accepted` as soon as the message enters the channel, HTTP latency stays sub-millisecond even under high concurrency.
3. **Sarama Internal Batching & Broker Goroutines:**
   Behind `Input()`, Sarama runs dedicated background goroutines per topic/partition and per broker. Messages are accumulated in memory and flushed in compressed batches (`Snappy`) whenever either `Flush.Messages = 100` or `Flush.Frequency = 10ms` is reached, minimizing TCP round-trips.
4. **Dedicated `Successes` & `Errors` Drain Goroutines:**
   Because `Return.Successes` and `Return.Errors` are enabled, Sarama writes delivery outcomes to two output channels. `NewKafkaProducer` spawns two background goroutines (`trackSuccesses` and `trackErrors`) to continuously drain these channels and update atomic counters (`atomic.Uint64`). If these channels were not drained, Sarama's internal pipeline would block.
5. **Graceful Shutdown:**
   On `SIGINT`/`SIGTERM`, Fiber stops accepting new HTTP requests (`ShutdownWithContext`), then `producer.Close()` calls `AsyncClose()` and waits (`sync.WaitGroup`) until all in-flight buffered messages are flushed to Kafka and the tracking goroutines exit.

---

### 2. How Kafka Partitions and Offsets Work in This Exact Setup

1. **KRaft Mode & Partition Count (`KAFKA_NUM_PARTITIONS: 3`):**
   Kafka runs as a single combined `broker,controller` node using KRaft metadata consensus (no Zookeeper). When the Go producer sends the first message to `raw-logs`, Kafka auto-creates the topic with **3 partitions** (`0`, `1`, `2`) and replication factor `1`.
2. **Key-Based Partition Routing (`service_name`):**
   In `producer.go`, every message sets `Key: sarama.StringEncoder(serviceName)`. Sarama's default hash partitioner hashes `service_name` so that:
   - All logs from the same service (e.g., `auth-service`) consistently land on the **same partition**, preserving strict chronological/append order per service.
   - Logs from different services (`auth-service`, `payment-gateway`, `order-processor`, etc.) are distributed across partitions `0`, `1`, and `2` for parallel throughput.
3. **Offsets (Per-Partition Sequence Numbers):**
   Each partition is an immutable, append-only log where every record receives a monotonically increasing 64-bit integer **offset** (`0, 1, 2, ...`). Offsets are only meaningful within a specific `(topic, partition)` pair—partition `0` offset `5` is completely independent of partition `1` offset `5`.
4. **Consumer Group & Offset Commits (`pulsestream-log-consumers`):**
   - With **1** `log-consumer` instance running, Kafka's group coordinator assigns **all 3 partitions** (`0, 1, 2`) to that single consumer.
   - If you scale up (`docker compose up --scale log-consumer=3`), Kafka rebalances so each consumer instance owns 1 partition exclusively, enabling parallel consumption without duplicate processing.
   - As `consumer.py` polls messages, `confluent-kafka` periodically commits the highest processed offset per partition (`enable.auto.commit=True`, every `5000ms`) to Kafka's internal `__consumer_offsets` topic.
   - If the consumer restarts, it resumes from the last committed offset for each partition (or from `earliest` if no offset has been committed yet, per `auto.offset.reset=earliest`).

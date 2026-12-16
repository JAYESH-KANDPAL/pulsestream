# PulseStream — Layers 1–3: Distributed Log Ingestion & Real-Time ML Anomaly Detection

PulseStream is a distributed log ingestion and real-time anomaly detection pipeline built with **Go (Fiber + Sarama)**, **Apache Kafka (KRaft)**, **Redis**, **Python (`confluent-kafka` + `scikit-learn`)**, and **TimescaleDB (PostgreSQL)**.

```text
HTTP Clients ──POST /ingest──▶ Go Ingestion API (Fiber + Redis Token Bucket + Sarama AsyncProducer)
                                      │
                                      ▼  (topic: raw-logs, 3 partitions)
                              Apache Kafka (KRaft mode, no Zookeeper)
                                      │
                                      ▼  (group: pulsestream-log-consumers)
                            Python Consumer (Batching + Redis Idempotency)
                              │             │                    │
                 valid & new  ▼             ▼ anomaly detected   ▼ malformed (poison pill)
                   TimescaleDB          Isolation Forest      Kafka DLQ Topic
                   ("logs")             (60s Sliding Window)  ("dead-letter-logs")
                                            │
                          ┌─────────────────┼─────────────────┐
                          ▼                 ▼                 ▼
                   TimescaleDB         Kafka Topic      Redis Pub/Sub
                   ("anomalies")   ("anomaly-alerts") ("pulsestream:anomaly-alerts")
```

## Monorepo Structure

```text
pulsestream/
├── docker-compose.yml               # Kafka (KRaft), TimescaleDB, Redis, Go API, Python consumer
├── .gitignore
├── README.md
├── db/
│   └── init.sql                     # TimescaleDB extension, 'logs' & 'anomalies' hypertables
├── scripts/
│   └── load_test.py                 # Sends 100 logs/sec baseline + periodic anomaly spikes
└── services/
    ├── ingestion-api/               # Go + Fiber + Redis rate limiter + Sarama AsyncProducer
    │   ├── Dockerfile
    │   ├── go.mod
    │   ├── main.go
    │   ├── handler.go
    │   ├── producer.go
    │   └── ratelimiter.go
    └── log-consumer/                # Python consumer: batching, dedup, DLQ, Isolation Forest ML
        ├── Dockerfile
        ├── requirements.txt
        ├── consumer.py
        └── anomaly_detector.py
```

## Quickstart

1. **Start the full stack**:

   ```bash
   docker compose up --build
   ```

2. **Run the load test with automatic anomaly injection** (100 logs/sec baseline, 3× latency/error spikes every 15s):

   ```bash
   python scripts/load_test.py --rate 100 --duration 45
   ```

3. **Watch real-time anomaly alerts on Redis Pub/Sub**:

   ```bash
   docker exec -it pulsestream-redis redis-cli SUBSCRIBE pulsestream:anomaly-alerts
   ```

4. **Query detected anomalies in TimescaleDB**:

   ```bash
   docker exec -it pulsestream-timescaledb psql -U pulsestream -d pulsestream \
     -c "SELECT detected_at, service_name, round(anomaly_score::numeric, 4) AS score, latency_ms, round(error_rate::numeric, 3) AS err_rate, request_volume FROM anomalies ORDER BY detected_at DESC LIMIT 20;"
   ```

---

## Layer 1 Architecture Deep Dive

### 1. How the Go Producer Handles Concurrency

- **Fiber Worker Goroutines:** Fiber (`fasthttp`) serves incoming `POST /ingest` requests across lightweight goroutines without blocking on Kafka I/O.
- **Non-Blocking Channel Handoff (`producer.Enqueue`):** Validated logs are pushed to `sarama.AsyncProducer.Input()` via a non-blocking `select`. If the channel buffer is full, `default` returns `503 Service Unavailable` for backpressure.
- **Batched Broker I/O:** Sarama's internal goroutines accumulate messages and flush Snappy-compressed batches every `100` messages or `10ms`.
- **Background `Successes` & `Errors` Drain Goroutines:** Two dedicated goroutines (`trackSuccesses`, `trackErrors`) drain Sarama's output channels and update `atomic.Uint64` counters so the pipeline never stalls.
- **Graceful Shutdown:** On `SIGINT`/`SIGTERM`, Fiber drains active HTTP connections (`ShutdownWithContext`), then `producer.Close()` calls `AsyncClose()` and waits (`sync.WaitGroup`) for all buffered messages to flush.

### 2. How Kafka Partitions and Offsets Work

- **KRaft Mode & 3 Partitions:** Kafka runs as a single `broker,controller` node (`KAFKA_NUM_PARTITIONS: 3`). `raw-logs` is created with partitions `0`, `1`, and `2`.
- **Key-Based Partition Routing (`service_name`):** Setting `Key: sarama.StringEncoder(serviceName)` hashes `service_name` so all logs from a given service stay ordered in the same partition while different services spread across partitions.
- **Offsets & Consumer Group:** Each partition assigns monotonically increasing 64-bit offsets (`0, 1, 2, ...`). `log-consumer` joins `pulsestream-log-consumers` with `enable.auto.commit=False` and commits offsets synchronously **only after** TimescaleDB batch inserts, anomaly persistence, and DLQ routing succeed.

---

## Layer 2 System Design Deep Dive

### 1. Why Batch Inserts Are Critical for Database Throughput

Inserting one log per SQL `INSERT` statement pays the full fixed overhead of TCP round-trip, SQL parsing/planning, WAL `fsync`, and index/chunk updates on every single row. Buffering up to **500 messages** or **1 second** (`execute_values` inside a single transaction) amortizes those costs across 500 rows, keeps TimescaleDB's active time chunk hot in `shared_buffers`, and bounds max ingestion latency to 1 second.

### 2. How Redis Prevents Duplicate Writes in an At-Least-Once Kafka Setup

Manual post-commit (`enable.auto.commit=False`) provides **at-least-once** delivery. PulseStream prevents duplicates with a two-layer defense:
1. **Redis Fast-Path (`24h` TTL):** `consumer.py` skips any `event_id` in `seen_in_batch` or `idempotency:<event_id>`. Keys are written via `SETEX` (`86400s`) **only after** the TimescaleDB commit succeeds so a crash mid-batch never suppresses uncommitted logs.
2. **Database Safety Net:** `PRIMARY KEY (event_id, timestamp)` + `ON CONFLICT (event_id, timestamp) DO NOTHING` guarantees idempotency even if a crash occurs between DB commit and Redis `SETEX`.

### 3. How a Dead Letter Queue (DLQ) Protects Against Poison-Pill Messages

Corrupted or schema-invalid messages would trap a naive consumer in an infinite crash-and-redeliver loop. `parse_and_validate()` isolates malformed records, publishes the raw payload + failure metadata to `dead-letter-logs`, and commits the `raw-logs` offset so valid traffic continues uninterrupted.

### 4. Per-Service Rate Limiting in Go (`ratelimiter.go`)

`ingestion-api` enforces a per-`service_name` token bucket (`1,000 req/s` default) using an atomic **Redis Lua script** (`tokenBucketScript`) driven by `redis.call("TIME")`, returning `HTTP 429 Too Many Requests` when exceeded.

---

## Layer 3 ML Anomaly Detection System Design

### 1. Real-Time Pipeline (`anomaly_detector.py`)

For each incoming batch, `SlidingWindowTracker` maintains a 60-second `collections.deque` per `service_name` and computes four features per event:
- `latency_ms` (current request latency)
- `avg_latency` (60-second rolling mean latency for that `service_name`)
- `error_rate` (60-second rolling fraction of `ERROR`/`FATAL` logs)
- `request_volume` (60-second rolling request count for that `service_name`)

Once `ANOMALY_MIN_SAMPLES` (default `100`) vectors are collected, `AnomalyDetector` fits a `scikit-learn` `IsolationForest(n_estimators=100, contamination=0.02)` on the rolling history (retraining every 250 samples to adapt to shifting baselines). Any sample scored as `-1` is persisted to the `anomalies` TimescaleDB hypertable and broadcast simultaneously to Kafka (`anomaly-alerts`) and Redis Pub/Sub (`pulsestream:anomaly-alerts`).

### 2. Why Isolation Forest Fits Unsupervised Log Telemetry Better Than Static Thresholds or LLMs

| Approach | Latency & Cost | Adaptability & Multi-Dimensionality | Fit for Real-Time Log Telemetry |
| :--- | :--- | :--- | :--- |
| **Static Thresholds** (e.g., `latency > 500ms`) | Sub-millisecond, zero cost | **Poor:** Brittle; requires manual tuning per service; misses correlated anomalies (e.g., moderate latency + sudden 5× volume + error-rate jump). | High false-positive / false-negative rate as traffic patterns evolve. |
| **LLMs** | **High:** 100ms–2,000ms+ per call, high token/GPU cost | Semantic understanding, but **unnecessary** for numeric telemetry and far too slow/expensive for 100–10,000+ logs/sec. | Breaks real-time SLAs and unit economics on high-throughput streams. |
| **Isolation Forest** | **Sub-millisecond** batch scoring (`O(n log ψ)`), CPU-only | **Strong:** Unsupervised, requires no labeled incidents, naturally captures **joint multi-feature anomalies** (`latency × error_rate × volume`), and adapts via periodic retraining. | **Ideal:** Matches streaming throughput while detecting subtle multivariate degradation. |

### 3. Trade-Offs: In-Memory Sliding Windows vs. Redis Sliding Windows

- **In-Memory (`collections.deque` per `service_name`) — Used Here:**
  - *Pros:* Zero network I/O on every log (`~100ns` per append/evict), no Redis serialization overhead, and trivial integration with NumPy/scikit-learn batch scoring. Because Kafka partitions are keyed by `service_name`, a single consumer instance owns all events for each assigned `service_name` anyway!
  - *Cons:* Window state is local to the consumer process—if a consumer restarts or a Kafka partition rebalances to another consumer, the 60-second window starts cold and takes up to 60 seconds to warm back up; memory grows linearly with `services × RPS × 60s`.
- **Redis (`ZSET` / `ZREMRANGEBYSCORE` per `service_name`):**
  - *Pros:* Shared across all consumer replicas (survives consumer restarts and partition rebalances without losing the 60-second history).
  - *Cons:* Adds network round-trips (or Lua/pipeline complexity) on every batch, increases Redis memory and CPU pressure at high RPS, and requires distributed locking or careful coordination if multiple consumers read/write the same service key.
- **Summary:** With `service_name`-keyed Kafka partitioning, **in-memory windows** give maximum throughput and minimal latency for Layer 3; moving the window to Redis (or Flink/RocksDB state) only becomes necessary if strict zero-warm-up failover across consumer restarts is required.

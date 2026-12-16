# PulseStream — Layer 1 & Layer 2: Distributed Log Ingestion Pipeline

PulseStream is a distributed log ingestion pipeline built with **Go (Fiber + Sarama)**, **Apache Kafka (KRaft)**, **Redis**, **Python (`confluent-kafka`)**, and **TimescaleDB (PostgreSQL)**.

```text
HTTP Clients ──POST /ingest──▶ Go Ingestion API (Fiber + Redis Token Bucket + Sarama AsyncProducer)
                                      │
                                      ▼  (topic: raw-logs, 3 partitions)
                              Apache Kafka (KRaft mode, no Zookeeper)
                                      │
                                      ▼  (group: pulsestream-log-consumers)
                            Python Consumer (Batching + Redis Idempotency)
                                 │                              │
                    valid & new  ▼                              ▼ malformed (poison pill)
                      TimescaleDB Hypertable              Kafka DLQ Topic
                            ("logs")                    ("dead-letter-logs")
```

## Monorepo Structure

```text
pulsestream/
├── docker-compose.yml               # Kafka (KRaft), TimescaleDB, Redis, Go API, Python consumer
├── .gitignore
├── README.md
├── db/
│   └── init.sql                     # TimescaleDB extension, 'logs' hypertable, indexes
├── scripts/
│   └── load_test.py                 # Sends 100 sample logs/sec to POST /ingest
└── services/
    ├── ingestion-api/               # Go + Fiber + Redis rate limiter + Sarama AsyncProducer
    │   ├── Dockerfile
    │   ├── go.mod
    │   ├── main.go
    │   ├── handler.go
    │   ├── producer.go
    │   └── ratelimiter.go
    └── log-consumer/                # Python consumer: batch inserts, Redis dedup, Kafka DLQ
        ├── Dockerfile
        ├── requirements.txt
        └── consumer.py
```

## Quickstart

1. **Start the full Layer 2 stack**:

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

   Expected response: `202 Accepted` (or `429 Too Many Requests` if `service_name` exceeds `1,000 req/s`).

3. **Run the 100 logs/sec load test**:

   ```bash
   python scripts/load_test.py --rate 100 --duration 10
   ```

4. **Query persisted logs in TimescaleDB**:

   ```bash
   docker exec -it pulsestream-timescaledb psql -U pulsestream -d pulsestream \
     -c "SELECT time_bucket('1 minute', timestamp) AS bucket, service_name, count(*), avg(latency_ms) FROM logs GROUP BY bucket, service_name ORDER BY bucket DESC;"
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
- **Offsets & Consumer Group:** Each partition assigns monotonically increasing 64-bit offsets (`0, 1, 2, ...`). `log-consumer` joins `pulsestream-log-consumers` with `enable.auto.commit=False` and commits offsets synchronously **only after** TimescaleDB batch inserts and DLQ routing succeed.

---

## Layer 2 System Design Deep Dive

### 1. Why Batch Inserts Are Critical for Database Throughput

Inserting one log per SQL `INSERT` statement does not scale past a few hundred to a few thousand rows per second because every single row pays the full fixed overhead of:
1. **Network RTT:** A round-trip over TCP between Python and PostgreSQL/TimescaleDB.
2. **SQL Parsing & Planning:** PostgreSQL parsing the query, checking permissions, and planning the insert.
3. **WAL (`fsync`) & Transaction Overhead:** Writing and flushing a transaction commit to the Write-Ahead Log (WAL) on disk, plus updating B-tree indexes and hypertable chunk metadata per row.

By buffering up to **500 messages** or **1 second** (`BATCH_SIZE=500`, `FLUSH_INTERVAL_SEC=1.0`) and flushing with `psycopg2.extras.execute_values` inside a **single transaction**:
- **500× fewer network round-trips and WAL commits:** One `fsync` and one index/chunk lookup amortizes across 500 rows.
- **TimescaleDB Chunk Locality:** Time-series logs arrive roughly in chronological order, so a batch of 500 rows typically targets the same active TimescaleDB time chunk in memory, keeping index updates hot in `shared_buffers`.
- **Bounded Latency:** The 1-second flush timer guarantees that during low-traffic periods, logs still appear in TimescaleDB within 1 second rather than sitting indefinitely in memory.

### 2. How Redis Prevents Duplicate Writes in an At-Least-Once Kafka Setup

Kafka with manual post-commit (`enable.auto.commit=False`) provides **at-least-once** delivery:
- If `consumer.py` crashes *after* inserting a batch into TimescaleDB but *before* calling `consumer.commit()`, Kafka redelivers those same messages when the consumer restarts or rebalances.
- Producers can also retry on network timeouts and emit duplicate `event_id`s.

PulseStream prevents duplicate writes with a two-layer defense:
1. **Fast-Path Deduplication in Redis (24-hour TTL):**
   - Before adding a message to the DB batch, `consumer.py` checks `seen_in_batch` (intra-batch dedup) and `redis_client.exists(f"idempotency:{event_id}")`.
   - Only **after** the TimescaleDB transaction commits does `consumer.py` pipeline `SETEX idempotency:<event_id> 86400 1` to Redis. Marking Redis *after* DB commit (rather than before) ensures a crash mid-batch never permanently suppresses an uncommitted message.
   - The 24-hour (`86400s`) TTL bounds Redis memory usage while covering typical Kafka retry and consumer rebalance windows.
2. **Database Safety Net (`ON CONFLICT DO NOTHING`):**
   - The `logs` hypertable has `PRIMARY KEY (event_id, timestamp)` and uses `INSERT ... ON CONFLICT (event_id, timestamp) DO NOTHING`, guaranteeing idempotency even in the narrow window where a crash occurs between DB commit and Redis `SETEX`.

### 3. How a Dead Letter Queue (DLQ) Protects the Pipeline from Poison-Pill Messages

A **poison-pill message** is a record in Kafka that can never be processed successfully—for example, truncated/corrupted bytes, invalid JSON, a missing `event_id`, or an unparseable `timestamp`.

- **Without a DLQ:** If the consumer raises an unhandled exception on a poison pill, it crashes before committing the offset. Kafka redelivers the exact same message on restart, trapping the consumer in an infinite crash-loop and halting all subsequent valid logs in that partition.
- **With `dead-letter-logs`:** In `consumer.py`, `parse_and_validate()` isolates malformed records instead of raising:
  1. The raw payload, Kafka coordinates (`original_topic`, `partition`, `offset`, `key`), failure reason, and `failed_at` timestamp are wrapped in a JSON envelope and produced to `dead-letter-logs`.
  2. The DLQ producer flushes and the consumer commits the offset on `raw-logs`, allowing the consumer to immediately move past the bad record.
  3. Operators can inspect, fix, and replay events from `dead-letter-logs` without any downtime on the main ingestion pipe.

### 4. Per-Service Rate Limiting in Go (`ratelimiter.go`)

`ingestion-api` enforces a per-`service_name` token bucket (`1,000 req/s` default) using an atomic **Redis Lua script** (`tokenBucketScript`) driven by `redis.call("TIME")`. Using Redis `TIME` inside a single Lua script eliminates race conditions across concurrent Go goroutines and multiple API replicas, returning `HTTP 429 Too Many Requests` with `Retry-After: 1` when a noisy service exhausts its bucket.

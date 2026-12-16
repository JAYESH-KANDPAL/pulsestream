# PulseStream

[![CI](https://github.com/JAYESH-KANDPAL/pulsestream/actions/workflows/ci.yml/badge.svg)](https://github.com/JAYESH-KANDPAL/pulsestream/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

**PulseStream** is a fault-tolerant, distributed log ingestion, time-series storage, and real-time ML anomaly detection platform. It is engineered to decouple high-concurrency HTTP ingestion from bursty downstream database writes, enforce per-tenant rate limits, isolate poison-pill payloads, and surface multivariate service anomalies in real time.

---

## Table of Contents

- [System Architecture](#system-architecture)
- [Why I Designed It This Way (Engineering Trade-Offs)](#why-i-designed-it-this-way-engineering-trade-offs)
- [Repository Layout](#repository-layout)
- [How to Run](#how-to-run)
- [API & Telemetry Reference](#api--telemetry-reference)
- [Testing & Benchmarking](#testing--benchmarking)
- [Configuration Reference](#configuration-reference)
- [License](#license)

---

## System Architecture

```mermaid
flowchart LR
    C["HTTP Clients / k6 (5,000 VUs)"] -->|"POST /ingest"| GO["Go Ingestion API (Fiber :8080)"]
    GO -->|"Atomic Lua Token Bucket (1,000 rps/service)"| R[("Redis (:6379)")]
    GO -->|"AsyncProducer (Snappy batches, key=service_name)"| K["Apache Kafka (KRaft, 3 partitions: raw-logs)"]
    K -->|"Manual Offset Commit"| PY["Python Consumer (500-msg / 1s batches)"]
    PY -->|"24h Idempotency Check & Post-Commit SETEX"| R
    PY -->|"Malformed / Poison Pills"| DLQ["Kafka DLQ (dead-letter-logs)"]
    PY -->|"Batch INSERT ON CONFLICT DO NOTHING"| TS[("TimescaleDB (:5432) logs & anomalies")]
    PY -->|"60s Sliding Window + Isolation Forest"| ML["ML Anomaly Engine"]
    ML -->|"Alert Events"| KA["Kafka (anomaly-alerts)"]
    ML -->|"Pub/Sub: pulsestream:anomaly-alerts"| R
    R -->|"Instant Alert Push"| WS["FastAPI WebSocket Bridge (:8000/ws)"]
    TS -->|"time_bucket() Throughput & p95"| WS
    WS -->|"WebSocket Stream"| UI["Next.js Dashboard (:3000)"]
```

### End-to-End Request & Data Lifecycle

1. **Edge Ingestion (`services/ingestion-api`):** Clients send structured JSON logs to `POST /ingest`. Go Fiber validates the schema, checks an atomic Redis Lua token bucket (`1,000 req/s` per `service_name`), and enqueues the payload onto a non-blocking `sarama.AsyncProducer` channel, returning `202 Accepted` (or `429` / `503` under saturation).
2. **Distributed Buffering (`kafka`):** Kafka runs in **KRaft mode** (no Zookeeper) with 3 partitions on `raw-logs`. Messages are keyed by `service_name` so logs from the same service remain strictly ordered on a single partition while traffic scales horizontally across partitions.
3. **Stream Processing & Storage (`services/log-consumer`):** The Python consumer disables auto-commit (`enable.auto.commit=False`) and buffers up to **500 messages or 1.0 second**. Valid records are deduplicated against Redis, batch-inserted into the `logs` TimescaleDB hypertable, and scored by an in-memory `IsolationForest` model.
4. **Anomaly Persistence & Fan-Out:** Flagged anomalies are persisted to the `anomalies` hypertable and published to both Kafka (`anomaly-alerts`) and Redis Pub/Sub (`pulsestream:anomaly-alerts`). Malformed messages are routed to `dead-letter-logs`.
5. **Real-Time Observability (`services/ws-bridge` + `apps/dashboard`):** A FastAPI WebSocket bridge subscribes to Redis Pub/Sub for instant alert toasts and queries TimescaleDB `time_bucket` aggregations every 2 seconds, streaming live throughput and p95 latency to the Next.js dashboard.

---

## Why I Designed It This Way (Engineering Trade-Offs)

### 1. Async `202 Accepted` Ingestion vs. Synchronous `200 OK` Kafka Acks
- **Decision:** Push validated logs into `sarama.AsyncProducer.Input()` via a non-blocking `select` and return `202 Accepted` immediately; drain `Successes()` and `Errors()` in dedicated background goroutines.
- **Why:** Coupling HTTP response latency to Kafka broker round-trips caps single-node concurrency and causes tail-latency spikes under load. Batching (`100` messages or `10ms` with Snappy compression) amortizes TCP and broker overhead.
- **Trade-Off:** A `SIGKILL` could drop messages buffered in memory before Sarama flushes. Mitigated by graceful `ShutdownWithContext` + `AsyncClose()` on `SIGTERM`/`SIGINT`. If strict zero-loss edge durability is required, swapping to `SyncProducer` with `RequiredAcks=WaitForAll` is a localized change in [producer.go](services/ingestion-api/producer.go).

### 2. Atomic Redis Lua Token Bucket vs. In-Memory Rate Limiting
- **Decision:** Enforce `1,000 req/s` per `service_name` using a single Redis Lua script ([ratelimiter.go](services/ingestion-api/ratelimiter.go)) driven by `redis.call("TIME")`.
- **Why:** In-memory limiters drift when the Go API scales to multiple replicas, and read-modify-write loops in application code suffer race conditions under high concurrency. Using Redis `TIME` inside Lua makes the check atomic and clock-consistent across all replicas.
- **Trade-Off:** Adds ~0.3–1ms Redis RTT per request. The limiter fails open on transient Redis errors so a cache blip does not take down log ingestion.

### 3. 500-Row / 1-Second Batch Inserts vs. Per-Message `INSERT`
- **Decision:** Buffer up to `500` events or `1.0s` and flush with `psycopg2.extras.execute_values` inside a single PostgreSQL transaction.
- **Why:** Single-row `INSERT`s pay TCP RTT, SQL parse/plan, WAL `fsync`, and index/chunk maintenance on every log. Batching cuts network and WAL `fsync` overhead by up to 500× and keeps TimescaleDB's active time chunk hot in `shared_buffers`. The 1-second timer bounds visibility latency during quiet periods.

### 4. Post-Commit Redis Idempotency + `ON CONFLICT DO NOTHING`
- **Decision:** Check `seen_in_batch` and Redis `EXISTS idempotency:<event_id>` before batching, insert with `ON CONFLICT (event_id, timestamp) DO NOTHING`, commit TimescaleDB, and *then* pipeline Redis `SETEX` (`24h` TTL) before committing Kafka offsets.
- **Why:** Writing to Redis *before* the DB commit would cause silent data loss if the worker crashed mid-batch (Kafka would redeliver, Redis would mark it seen, and the DB would never receive it). Writing Redis *after* DB commit + `PRIMARY KEY (event_id, timestamp)` makes at-least-once redelivery crash-safe without distributed 2PC overhead.

### 5. Dead Letter Queue (`dead-letter-logs`) for Poison-Pill Isolation
- **Decision:** Catch UTF-8, JSON, and schema validation failures in `parse_and_validate()`, wrap the raw payload + Kafka coordinates + error reason into `dead-letter-logs`, flush, and commit the `raw-logs` offset.
- **Why:** Raising an exception on a malformed record prevents offset commit, causing Kafka to redeliver the same poison pill in an infinite crash-loop that halts the entire partition.

### 6. Isolation Forest + In-Memory 60s Sliding Windows vs. Thresholds / LLMs / Redis Windows
- **Why Isolation Forest:** Static thresholds miss correlated multivariate degradation (e.g., moderate latency + 4× request volume + rising error rate). LLMs (`100ms–2,000ms+` per call) break real-time SLAs and unit economics. `IsolationForest` is unsupervised, captures joint feature anomalies (`latency_ms`, `avg_latency`, `error_rate`, `request_volume`), and scores batches in sub-millisecond CPU time.
- **Why In-Memory `deque` Windows:** Because Kafka keys `raw-logs` by `service_name`, each consumer instance already owns all events for its assigned services. In-memory `collections.deque` avoids per-log Redis network I/O and pairs cleanly with NumPy batch scoring.
- **Trade-Off:** Consumer restarts or partition rebalances reset the local 60s window until it warms back up. If zero-warm-up failover is required, window state can be externalized to Redis `ZSET`s or Apache Flink.

---

## Repository Layout

```text
pulsestream/
├── .github/workflows/ci.yml         # Go, Python (pytest), and Next.js CI pipeline
├── docker-compose.yml               # Full 7-service stack (Kafka KRaft, TimescaleDB, Redis, Go, Python, WS, UI)
├── LICENSE                          # MIT License
├── README.md
├── db/
│   └── init.sql                     # TimescaleDB extension, 'logs' & 'anomalies' hypertables, indexes
├── load-tests/
│   └── ingest_stress.js             # k6 load test ramping to 5,000 concurrent VUs
├── scripts/
│   └── load_test.py                 # Python 100 logs/sec generator with periodic anomaly spikes
├── apps/
│   └── dashboard/                   # Next.js (TypeScript + Tailwind CSS) live telemetry UI
└── services/
    ├── ingestion-api/               # Go + Fiber + Redis Lua rate limiter + Sarama AsyncProducer
    ├── log-consumer/                # Python consumer: batching, idempotency, DLQ, Isolation Forest ML
    └── ws-bridge/                   # FastAPI WebSocket bridge (Redis Pub/Sub + TimescaleDB)
```

---

## How to Run

### Prerequisites
- **Docker** & **Docker Compose** (for the full stack)
- Optional for local tests/load-testing: **Go 1.23+**, **Python 3.12+**, **Node.js 20+**, **k6**

### 1. Start Everything with One Command

```bash
docker compose up --build
```

Once healthy, the services are available at:
- **Live Dashboard:** `http://localhost:3000`
- **Go Ingestion API:** `http://localhost:8080/health`
- **WebSocket Bridge:** `ws://localhost:8000/ws` (`http://localhost:8000/health`)
- **TimescaleDB:** `localhost:5432` (`user=pulsestream`, `password=pulsestream`, `db=pulsestream`)
- **Redis:** `localhost:6379`

### 2. Send Traffic & Trigger Live Anomalies

```bash
# Baseline 100 logs/sec with 3x latency/error anomaly spikes every 15 seconds
python scripts/load_test.py --rate 100 --duration 45
```

### 3. Inspect Live Streams & Storage

```bash
# Subscribe to real-time ML anomaly alerts on Redis Pub/Sub
docker exec -it pulsestream-redis redis-cli SUBSCRIBE pulsestream:anomaly-alerts

# Query recent anomalies in TimescaleDB
docker exec -it pulsestream-timescaledb psql -U pulsestream -d pulsestream \
  -c "SELECT detected_at, service_name, round(anomaly_score::numeric, 4) AS score, latency_ms, round(error_rate::numeric, 3) AS err_rate, request_volume FROM anomalies ORDER BY detected_at DESC LIMIT 20;"

# Query 1-minute throughput & p95 latency rollups
docker exec -it pulsestream-timescaledb psql -U pulsestream -d pulsestream \
  -c "SELECT time_bucket('1 minute', timestamp) AS bucket, service_name, count(*), round(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms)::numeric, 2) AS p95_ms FROM logs GROUP BY bucket, service_name ORDER BY bucket DESC LIMIT 20;"
```

---

## API & Telemetry Reference

### `POST /ingest` (Go Ingestion API)

Validates and enqueues a structured log event.

```json
{
  "event_id": "evt-9f81a2",
  "timestamp": "2026-12-16T07:00:00Z",
  "service_name": "payment-gateway",
  "level": "INFO",
  "latency_ms": 24.6,
  "payload": {
    "user_id": "u-42",
    "status_code": 200
  }
}
```

| Status | Meaning |
| :--- | :--- |
| `202 Accepted` | Validated and queued to Kafka (`raw-logs`) |
| `400 Bad Request` | Invalid JSON or failed schema validation |
| `429 Too Many Requests` | Per-`service_name` Redis token bucket exhausted (`Retry-After: 1`) |
| `503 Service Unavailable` | Async producer channel saturated (backpressure) |

### `GET /health` & `GET /api/metrics`
- `GET :8080/health` — Returns Go producer `published` and `failed` counters.
- `GET :8000/api/metrics` — Returns the latest 60s throughput, p95 latency, 5s time-bucket series, and recent anomalies JSON snapshot.

---

## Testing & Benchmarking

### Unit & Integration Tests

```bash
# Go Ingestion API tests (validation, rate limiting, backpressure)
cd services/ingestion-api && go test -v -race ./...

# Python Consumer & ML tests (validation, 60s sliding window, Isolation Forest spike detection)
cd services/log-consumer && pytest -v

# Next.js Dashboard build & typecheck
cd apps/dashboard && npm install && npm run build
```

### k6 Stress Test (Up to 5,000 Concurrent VUs)

```bash
k6 run load-tests/ingest_stress.js
```

| Benchmark Target | Threshold / Metric | Purpose |
| :--- | :--- | :--- |
| **Virtual Users** | `500 → 2,000 → 5,000 VUs` | Measures Go Fiber concurrency & Kafka batching under heavy load |
| **`http_req_duration`** | `p(95) < 250ms` | Verifies sub-250ms tail latency during ramp & sustain |
| **`ingest_accepted_202`** | Custom Counter | Tracks total logs accepted into Kafka |
| **`ingest_rate_limited_429`** | Custom Counter | Validates per-service Redis token bucket enforcement |
| **`http_req_failed`** | `< 5%` | Ensures backpressure/error rate stays bounded |

---

## Configuration Reference

| Service | Variable | Default | Description |
| :--- | :--- | :--- | :--- |
| `ingestion-api` | `RATE_LIMIT_RPS` | `1000` | Token refill rate per `service_name` (req/s) |
| `ingestion-api` | `RATE_LIMIT_BURST` | `1000` | Max token bucket burst capacity per `service_name` |
| `log-consumer` | `BATCH_SIZE` | `500` | Max messages buffered before TimescaleDB flush |
| `log-consumer` | `FLUSH_INTERVAL_SEC` | `1.0` | Max seconds between TimescaleDB flushes |
| `log-consumer` | `ANOMALY_WINDOW_SEC` | `60` | Sliding window duration per `service_name` |
| `log-consumer` | `ANOMALY_MIN_SAMPLES` | `100` | Minimum baseline samples before fitting `IsolationForest` |
| `log-consumer` | `ANOMALY_CONTAMINATION` | `0.02` | Expected outlier proportion in `IsolationForest` |
| `ws-bridge` | `ANOMALY_REDIS_CHANNEL` | `pulsestream:anomaly-alerts` | Redis Pub/Sub channel for live alert push |

---

## License

This project is licensed under the **MIT License** — see the [LICENSE](LICENSE) file for details.

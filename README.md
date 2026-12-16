# PulseStream — Distributed Log Ingestion, ML Anomaly Detection & Real-Time Telemetry

PulseStream is an end-to-end distributed log ingestion and real-time anomaly detection platform built across four layers: **Go (Fiber + Sarama)**, **Apache Kafka (KRaft)**, **Redis**, **Python (`confluent-kafka` + `scikit-learn`)**, **TimescaleDB (PostgreSQL)**, **FastAPI WebSockets**, and **Next.js (TypeScript + Tailwind CSS)**.

## System Architecture

```mermaid
flowchart LR
    C["HTTP Clients / k6 (5,000 VUs)"] -->|"POST /ingest"| GO["Go Ingestion API (Fiber)"]
    GO -->|"Atomic Lua Token Bucket (1,000 rps/service)"| R[("Redis")]
    GO -->|"AsyncProducer (Snappy batches)"| K["Apache Kafka (KRaft, 3 partitions: raw-logs)"]
    K -->|"Manual Offset Commit"| PY["Python Consumer (500-msg / 1s batches)"]
    PY -->|"24h Idempotency Check & SETEX"| R
    PY -->|"Malformed / Poison Pills"| DLQ["Kafka DLQ (dead-letter-logs)"]
    PY -->|"Batch INSERT ON CONFLICT DO NOTHING"| TS[("TimescaleDB Hypertables: logs & anomalies")]
    PY -->|"60s Sliding Window + Isolation Forest"| ML["Anomaly Engine"]
    ML -->|"Alert Events"| KA["Kafka (anomaly-alerts)"]
    ML -->|"Pub/Sub: pulsestream:anomaly-alerts"| R
    R -->|"Live Anomaly Push"| WS["FastAPI WebSocket Bridge (:8000/ws)"]
    TS -->|"Throughput & p95 Queries"| WS
    WS -->|"WebSocket Stream"| UI["Next.js Dashboard (:3000)"]
```

## Monorepo Structure

```text
pulsestream/
├── .github/workflows/ci.yml         # Automated Go, Python (pytest), and Next.js CI
├── docker-compose.yml               # Full 7-service stack
├── .gitignore
├── README.md
├── db/
│   └── init.sql                     # TimescaleDB hypertables: 'logs' & 'anomalies'
├── load-tests/
│   └── ingest_stress.js             # k6 stress test ramping to 5,000 concurrent VUs
├── scripts/
│   └── load_test.py                 # Python 100 logs/sec baseline + anomaly spike injector
├── apps/
│   └── dashboard/                   # Next.js (TypeScript + Tailwind CSS) live UI
└── services/
    ├── ingestion-api/               # Go + Fiber + Redis rate limiter + Sarama AsyncProducer
    ├── log-consumer/                # Python consumer: batching, dedup, DLQ, Isolation Forest
    └── ws-bridge/                   # FastAPI WebSocket bridge (Redis Pub/Sub + TimescaleDB)
```

---

## One-Command Docker Setup

1. **Start the entire platform**:

   ```bash
   docker compose up --build
   ```

2. **Open the live dashboard**:
   - Dashboard UI: `http://localhost:3000`
   - WebSocket Bridge Health: `http://localhost:8000/health`
   - Go Ingestion API Health: `http://localhost:8080/health`

3. **Generate baseline traffic + anomaly spikes**:

   ```bash
   python scripts/load_test.py --rate 100 --duration 45
   ```

4. **Run unit tests locally**:

   ```bash
   cd services/ingestion-api && go test -v -race ./...
   cd services/log-consumer && pytest -v
   ```

---

## k6 Benchmark Results (`load-tests/ingest_stress.js`)

The k6 stress test ramps up from `0` to `5,000` concurrent virtual users (VUs) hitting `POST /ingest` across 5 simulated services (`1,000 req/s` per-service token bucket):

```bash
k6 run load-tests/ingest_stress.js
```

| Metric | Target / Threshold | Notes |
| :--- | :--- | :--- |
| **Peak Virtual Users** | `5,000 VUs` | Ramps `500 → 2,000 → 5,000` over 75s, holds 30s |
| **HTTP `p95` Latency** | `< 250ms` | Go Fiber + non-blocking Sarama channel handoff |
| **HTTP `202 Accepted`** | Tracked (`ingest_accepted_202`) | Validated & queued asynchronously to Kafka |
| **HTTP `429 Rate Limited`** | Tracked (`ingest_rate_limited_429`) | Enforced by Redis Lua token bucket (`1,000 rps/service`) |
| **HTTP `5xx` Failure Rate** | `< 5%` | `503` only if Sarama internal buffer saturates |

> Run `k6 run load-tests/ingest_stress.js` against your Docker host and record your hardware-specific `http_req_duration` (`p95`/`p99`) and `http_reqs` throughput here.

---

## System Design Trade-Offs

1. **Async Producer + `202 Accepted` vs. Synchronous Kafka Ack (`200 OK`):**
   - Returning `202 Accepted` after pushing to Sarama's buffered `Input()` channel keeps HTTP p95 latency sub-millisecond and absorbs traffic spikes via batching (`100` msgs / `10ms`).
   - *Trade-off:* A sudden process crash (SIGKILL) could drop messages still sitting in the Go process's in-memory channel before Sarama flushes; mitigated by graceful `AsyncClose()` on `SIGTERM`/`SIGINT`.
2. **Atomic Redis Lua Token Bucket vs. In-Memory Rate Limiter:**
   - A Redis Lua script using `redis.call("TIME")` enforces a globally consistent `1,000 req/s` per `service_name` across multiple Go API replicas.
   - *Trade-off:* Adds ~0.3–1ms Redis RTT per request (mitigated by failing open on transient Redis blips).
3. **500-Row / 1-Second Batch Inserts vs. Single-Row Inserts:**
   - Batching via `execute_values` amortizes TCP RTT, SQL planning, and PostgreSQL WAL `fsync` overhead by up to 500× while keeping TimescaleDB's active time chunk hot in memory.
4. **Redis Idempotency + `ON CONFLICT DO NOTHING` vs. Kafka Transactions:**
   - Manual post-commit (`enable.auto.commit=False`) + Redis `SETEX` (`24h` TTL) written *after* DB commit + `PRIMARY KEY (event_id, timestamp)` gives practical idempotency without the throughput penalty of distributed 2PC transactions.
5. **In-Memory 60s Sliding Windows vs. Redis Sliding Windows:**
   - `service_name`-keyed Kafka partitioning routes all events for a service to one consumer instance, allowing nanosecond in-memory `deque` updates and zero-copy NumPy batch scoring with `IsolationForest`.
   - *Trade-off:* Consumer restarts or partition rebalances reset the local 60s window until it warms up again.
6. **FastAPI WebSocket Bridge vs. Direct Browser-to-Redis/DB Connections:**
   - Decouples browser clients from database credentials and Redis Pub/Sub connections; a single Redis subscription fans out anomaly alerts to all connected dashboard clients.

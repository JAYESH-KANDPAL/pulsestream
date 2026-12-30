# PulseStream

[![CI](https://github.com/JAYESH-KANDPAL/pulsestream/actions/workflows/ci.yml/badge.svg)](https://github.com/JAYESH-KANDPAL/pulsestream/actions/workflows/ci.yml)
[![CD](https://github.com/JAYESH-KANDPAL/pulsestream/actions/workflows/cd.yml/badge.svg)](https://github.com/JAYESH-KANDPAL/pulsestream/actions/workflows/cd.yml)
[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/JAYESH-KANDPAL/pulsestream)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

**One-Click Live Cloud Environment:** **[Launch PulseStream in GitHub Codespaces](https://codespaces.new/JAYESH-KANDPAL/pulsestream)** *(Automatically boots Kafka, TimescaleDB, Redis, Go API, Python ML Consumer, FastAPI WebSocket Bridge, and Next.js Dashboard in the browser with real streaming data—zero local installation required.)*

**PulseStream** is a portable, fault-tolerant distributed log ingestion, time-series storage, and real-time ML anomaly detection platform. Clone and run it on **any machine** (Windows, macOS Intel/Apple Silicon, Linux, or cloud VM) with a single command. All metrics, charts, and anomaly alerts on the dashboard are streamed live from TimescaleDB and Redis Pub/Sub—never simulated or hardcoded.

---

## How to Run (60-Second Quick Start)

### Prerequisites
- **Docker** & **Docker Compose** (no local Go, Python, or Node.js installation required to run the full stack)

### Option A: Build & Run Locally (Any OS)

```bash
git clone https://github.com/JAYESH-KANDPAL/pulsestream.git
cd pulsestream
docker compose up --build
```

### Option B: Run Pre-Built Multi-Arch Images (`amd64` & `arm64`)

```bash
git clone https://github.com/JAYESH-KANDPAL/pulsestream.git
cd pulsestream
docker compose -f docker-compose.ghcr.yml up -d
```

### Option C: Deploy the Real Full Stack to a Cloud VM (Live Public URL)

Because PulseStream runs Apache Kafka, TimescaleDB, Redis, Go, Python ML, FastAPI, and Next.js, hosting the **real** application with live data requires a container host (e.g., an Ubuntu VM on AWS EC2, DigitalOcean, Hetzner, or Oracle Cloud with Docker installed):

```bash
git clone https://github.com/JAYESH-KANDPAL/pulsestream.git
cd pulsestream
docker compose -f docker-compose.ghcr.yml up -d
```

Expose ports `3000` (Dashboard), `8000` (WebSocket Bridge), and `8080` (Ingestion API) behind a reverse proxy (Caddy/Nginx with TLS) and your dashboard at `https://your-domain.com` will stream real telemetry from TimescaleDB and Redis.

Once the containers are healthy, open:
- **Live Dashboard:** `http://localhost:3000` (auto-detects `window.location.hostname`, so it also works on remote VMs/LAN)
- **Go Ingestion API:** `http://localhost:8080/health`
- **WebSocket Bridge:** `http://localhost:8000/health` (`ws://localhost:8000/ws`)

### Send Traffic & Trigger Live ML Anomalies

Using Python 3 (zero external dependencies):
```bash
python scripts/load_test.py --rate 100 --duration 45
```
Or send a single event with `curl`:
```bash
curl -X POST http://localhost:8080/ingest \
  -H "Content-Type: application/json" \
  -d '{"event_id":"evt-001","timestamp":"2026-12-16T07:00:00Z","service_name":"payment-gateway","level":"INFO","latency_ms":24.6,"payload":{"status_code":200}}'
```

### Inspect Live Streams & Storage

```bash
# Watch real-time ML anomaly alerts on Redis Pub/Sub
docker exec -it pulsestream-redis redis-cli SUBSCRIBE pulsestream:anomaly-alerts

# Query recent anomalies in TimescaleDB
docker exec -it pulsestream-timescaledb psql -U pulsestream -d pulsestream \
  -c "SELECT detected_at, service_name, round(anomaly_score::numeric, 4) AS score, latency_ms, round(error_rate::numeric, 3) AS err_rate, request_volume FROM anomalies ORDER BY detected_at DESC LIMIT 20;"
```

---

## Table of Contents

- [How to Run (60-Second Quick Start)](#how-to-run-60-second-quick-start)
- [System Architecture](#system-architecture)
- [Why I Designed It This Way (Engineering Trade-Offs)](#why-i-designed-it-this-way-engineering-trade-offs)
- [CI/CD Pipeline](#cicd-pipeline)
- [API & Telemetry Reference](#api--telemetry-reference)
- [Testing & k6 Benchmarking](#testing--k6-benchmarking)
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

### Repository Layout

```text
pulsestream/
├── .github/workflows/
│   ├── ci.yml                       # Go tests, Python pytest, Next.js build, Docker Compose build
│   └── cd.yml                       # Multi-arch (amd64/arm64) GHCR image publish pipeline
├── .env.example                     # Optional environment variable overrides
├── Makefile                         # Convenience targets (up, down, test, load-test)
├── docker-compose.yml               # Local build & run stack (7 services)
├── docker-compose.ghcr.yml          # Pre-built GHCR image stack
├── LICENSE                          # MIT License
├── README.md
├── db/init.sql                      # TimescaleDB extension, 'logs' & 'anomalies' hypertables
├── load-tests/ingest_stress.js      # k6 stress test ramping to 5,000 concurrent VUs
├── scripts/load_test.py             # Zero-dependency Python load + anomaly spike generator
├── apps/dashboard/                  # Next.js (TypeScript + Tailwind CSS) live UI
└── services/
    ├── ingestion-api/               # Go + Fiber + Redis Lua rate limiter + Sarama AsyncProducer
    ├── log-consumer/                # Python consumer: batching, idempotency, DLQ, Isolation Forest
    └── ws-bridge/                   # FastAPI WebSocket bridge (Redis Pub/Sub + TimescaleDB)
```

---

## Why I Designed It This Way (Engineering Trade-Offs)

1. **Async `202 Accepted` Ingestion vs. Synchronous `200 OK` Kafka Acks:**
   - Pushing validated logs into `sarama.AsyncProducer.Input()` via a non-blocking `select` keeps HTTP tail latency sub-millisecond while Sarama batches (`100` msgs / `10ms`, Snappy compression). Dedicated goroutines drain `Successes()` and `Errors()`, and `SIGTERM`/`SIGINT` triggers `ShutdownWithContext` + `AsyncClose()`.
2. **Atomic Redis Lua Token Bucket vs. In-Memory Rate Limiting:**
   - A single Redis Lua script ([ratelimiter.go](services/ingestion-api/ratelimiter.go)) using `redis.call("TIME")` enforces `1,000 req/s` per `service_name` consistently across all Go API replicas, failing open on transient Redis errors.
3. **500-Row / 1-Second Batch Inserts vs. Per-Message `INSERT`:**
   - Flushing via `psycopg2.extras.execute_values` inside one transaction cuts TCP RTTs and PostgreSQL WAL `fsync` overhead by up to 500× while keeping TimescaleDB's active time chunk hot in `shared_buffers`.
4. **Post-Commit Redis Idempotency + `ON CONFLICT DO NOTHING`:**
   - Writing Redis `SETEX` (`24h` TTL) *after* the TimescaleDB commit—combined with `PRIMARY KEY (event_id, timestamp)` and `ON CONFLICT DO NOTHING`—guarantees crash-safe idempotency under at-least-once Kafka redelivery.
5. **Dead Letter Queue (`dead-letter-logs`) for Poison-Pill Isolation:**
   - Malformed UTF-8, JSON, or schema records are wrapped with error metadata and routed to `dead-letter-logs`, allowing `raw-logs` offsets to advance without crash-looping.
6. **Isolation Forest + In-Memory 60s Sliding Windows vs. Thresholds / LLMs / Redis Windows:**
   - `IsolationForest` detects multivariate spikes (`latency_ms × avg_latency × error_rate × request_volume`) in sub-millisecond CPU time without labeled outage data or LLM cost/latency. Because Kafka keys `raw-logs` by `service_name`, each consumer owns complete 60s `deque` windows for its assigned services with zero per-log network I/O.

---

## CI/CD Pipeline

- **CI ([.github/workflows/ci.yml](.github/workflows/ci.yml)):** Runs on every push and PR to `main`:
  - `go-test`: `go vet ./...` and `go test -v -race ./...`
  - `python-test`: `pytest -v` for `log-consumer` and syntax verification for `ws-bridge`
  - `dashboard-build`: `npm install && npm run build` for Next.js + TypeScript
  - `docker-build`: `docker compose config -q && docker compose build`
- **CD ([.github/workflows/cd.yml](.github/workflows/cd.yml)):** Runs on push to `main` and version tags (`v*.*.*`):
  - Builds and pushes multi-architecture (`linux/amd64`, `linux/arm64`) images to GitHub Container Registry (`ghcr.io`) using `GITHUB_TOKEN` (no extra secrets required if you fork this repo).

---

## API & Telemetry Reference

| Endpoint | Method | Status Codes | Description |
| :--- | :--- | :--- | :--- |
| `http://localhost:8080/ingest` | `POST` | `202`, `400`, `429`, `503` | Validates JSON log (`event_id`, `timestamp`, `service_name`, `level`, `latency_ms`, `payload`) and enqueues to Kafka |
| `http://localhost:8080/health` | `GET` | `200` | Returns Go producer `published` and `failed` counters |
| `http://localhost:8000/api/metrics` | `GET` | `200` | Returns 60s throughput, p95 latency, 5s bucket series, and recent anomalies |
| `ws://localhost:8000/ws` | `WS` | — | Streams live metrics every 2s and instant `anomaly_alert` frames from Redis Pub/Sub |

---

## Testing & k6 Benchmarking

```bash
# Go API unit tests
cd services/ingestion-api && go test -v -race ./...

# Python consumer & ML tests
cd services/log-consumer && pytest -v

# Next.js build
cd apps/dashboard && npm install && npm run build

# k6 stress test (ramps to 5,000 concurrent VUs)
k6 run load-tests/ingest_stress.js
```

### k6 Benchmark Targets (`load-tests/ingest_stress.js`)

| Metric | Target / Threshold | Purpose | Measured (Local Run) |
| :--- | :--- | :--- | :--- |
| **Peak Virtual Users** | `5,000 VUs` (`500 → 2,000 → 5,000`) | Benchmarks Go Fiber + Sarama concurrency | *Run `k6` on target host* |
| **`http_req_duration`** | `p(95) < 250ms` | Validates sub-250ms edge tail latency | *Pending local run* |
| **`ingest_accepted_202`** | Custom Counter | Tracks logs accepted into Kafka (`raw-logs`) | *Pending local run* |
| **`ingest_rate_limited_429`** | Custom Counter | Verifies Redis Lua token bucket (`1,000 rps/service`) | *Pending local run* |
| **`http_req_failed`** | `< 5%` | Ensures bounded backpressure (`503`) under saturation | *Pending local run* |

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

CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS logs (
    event_id     TEXT NOT NULL,
    timestamp    TIMESTAMPTZ NOT NULL,
    service_name TEXT NOT NULL,
    level        TEXT NOT NULL,
    latency_ms   DOUBLE PRECISION NOT NULL,
    payload      JSONB NOT NULL,
    ingested_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (event_id, timestamp)
);

SELECT create_hypertable('logs', 'timestamp', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS idx_logs_service_time
    ON logs (service_name, timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_logs_level_time
    ON logs (level, timestamp DESC);

CREATE TABLE IF NOT EXISTS anomalies (
    event_id       TEXT NOT NULL,
    detected_at    TIMESTAMPTZ NOT NULL,
    service_name   TEXT NOT NULL,
    anomaly_score  DOUBLE PRECISION NOT NULL,
    latency_ms     DOUBLE PRECISION NOT NULL,
    error_rate     DOUBLE PRECISION NOT NULL,
    request_volume INTEGER NOT NULL,
    details        JSONB NOT NULL,
    PRIMARY KEY (event_id, detected_at)
);

SELECT create_hypertable('anomalies', 'detected_at', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS idx_anomalies_service_time
    ON anomalies (service_name, detected_at DESC);

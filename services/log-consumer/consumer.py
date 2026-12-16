from datetime import datetime, timezone
import json
import logging
import os
import signal
import sys
import time
from typing import Any, Optional

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
import psycopg2
from psycopg2.extras import Json, execute_values
import redis

from anomaly_detector import AnomalyDetector

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("pulsestream.consumer")

VALID_LEVELS = {"DEBUG", "INFO", "WARN", "ERROR", "FATAL"}
IDEMPOTENCY_TTL_SECONDS = 86400  # 24 hours

running = True


def handle_shutdown(signum, _frame):
    global running
    logger.info("Received signal %s, shutting down consumer...", signum)
    running = False


def connect_db(dsn: str, max_attempts: int = 15, delay: float = 2.0):
    last_err = None
    for attempt in range(1, max_attempts + 1):
        try:
            conn = psycopg2.connect(dsn)
            conn.autocommit = False
            with conn.cursor() as cur:
                cur.execute("CREATE EXTENSION IF NOT EXISTS timescaledb;")
                cur.execute(
                    """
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
                    """
                )
                cur.execute(
                    "SELECT create_hypertable('logs', 'timestamp', if_not_exists => TRUE);"
                )
                cur.execute(
                    """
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
                    """
                )
                cur.execute(
                    "SELECT create_hypertable('anomalies', 'detected_at', if_not_exists => TRUE);"
                )
            conn.commit()
            logger.info("Connected to TimescaleDB and verified 'logs' and 'anomalies' hypertables")
            return conn
        except Exception as exc:
            last_err = exc
            logger.warning(
                "Waiting for TimescaleDB (%d/%d): %s", attempt, max_attempts, exc
            )
            time.sleep(delay)
    raise RuntimeError(f"Failed to connect to TimescaleDB: {last_err}")


def connect_redis(addr: str, max_attempts: int = 15, delay: float = 2.0) -> redis.Redis:
    host, _, port_str = addr.partition(":")
    port = int(port_str) if port_str else 6379
    last_err = None
    for attempt in range(1, max_attempts + 1):
        try:
            client = redis.Redis(
                host=host,
                port=port,
                decode_responses=True,
                socket_connect_timeout=3,
                socket_timeout=3,
            )
            client.ping()
            logger.info("Connected to Redis at %s:%d", host, port)
            return client
        except Exception as exc:
            last_err = exc
            logger.warning(
                "Waiting for Redis (%d/%d): %s", attempt, max_attempts, exc
            )
            time.sleep(delay)
    raise RuntimeError(f"Failed to connect to Redis: {last_err}")


def parse_and_validate(
    raw_bytes: Optional[bytes],
) -> tuple[Optional[tuple[Any, ...]], Optional[dict[str, Any]], Optional[str]]:
    """Parse raw Kafka message bytes into (db_row, event_meta, error_reason)."""
    if raw_bytes is None:
        return None, None, "empty message payload"

    try:
        raw_text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        return None, None, f"invalid UTF-8: {exc}"

    try:
        data = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        return None, None, f"invalid JSON: {exc}"

    if not isinstance(data, dict):
        return None, None, "JSON root must be an object"

    event_id = data.get("event_id")
    if not isinstance(event_id, str) or not event_id.strip():
        return None, None, "event_id must be a non-empty string"
    event_id = event_id.strip()

    ts_raw = data.get("timestamp")
    if not isinstance(ts_raw, str) or not ts_raw.strip():
        return None, None, "timestamp must be a non-empty string"
    try:
        ts_normalized = ts_raw.replace("Z", "+00:00")
        parsed_ts = datetime.fromisoformat(ts_normalized)
        if parsed_ts.tzinfo is None:
            parsed_ts = parsed_ts.replace(tzinfo=timezone.utc)
    except ValueError as exc:
        return None, None, f"invalid ISO-8601 timestamp: {exc}"

    service_name = data.get("service_name")
    if not isinstance(service_name, str) or not service_name.strip():
        return None, None, "service_name must be a non-empty string"
    service_name = service_name.strip()

    level = data.get("level")
    if not isinstance(level, str) or level.strip().upper() not in VALID_LEVELS:
        return None, None, "level must be one of DEBUG, INFO, WARN, ERROR, FATAL"
    level = level.strip().upper()

    latency_ms = data.get("latency_ms")
    if isinstance(latency_ms, bool) or not isinstance(latency_ms, (int, float)) or latency_ms < 0:
        return None, None, "latency_ms must be a number >= 0"

    payload = data.get("payload")
    if payload is None:
        return None, None, "payload must be non-null JSON"

    row = (
        event_id,
        parsed_ts,
        service_name,
        level,
        float(latency_ms),
        Json(payload),
    )
    meta = {
        "event_id": event_id,
        "timestamp": parsed_ts,
        "service_name": service_name,
        "level": level,
        "latency_ms": float(latency_ms),
    }
    return row, meta, None


def send_to_dlq(
    producer: Producer,
    dlq_topic: str,
    msg,
    error_reason: str,
) -> None:
    raw_bytes = msg.value()
    raw_preview = (
        raw_bytes.decode("utf-8", errors="replace") if raw_bytes is not None else ""
    )

    dlq_record = {
        "original_topic": msg.topic(),
        "partition": msg.partition(),
        "offset": msg.offset(),
        "key": msg.key().decode("utf-8", errors="replace") if msg.key() else None,
        "error": error_reason,
        "raw_payload": raw_preview,
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }
    producer.produce(
        topic=dlq_topic,
        key=msg.key(),
        value=json.dumps(dlq_record).encode("utf-8"),
    )
    producer.poll(0)
    logger.warning(
        "Routed malformed message to DLQ topic=%s partition=%d offset=%d reason=%s",
        dlq_topic,
        msg.partition(),
        msg.offset(),
        error_reason,
    )


def publish_anomalies(
    db_conn,
    redis_client: redis.Redis,
    producer: Producer,
    anomaly_topic: str,
    redis_channel: str,
    anomalies: list[dict[str, Any]],
) -> None:
    if not anomalies:
        return

    anomaly_rows = [
        (
            a["event_id"],
            a["detected_at"],
            a["service_name"],
            a["anomaly_score"],
            a["latency_ms"],
            a["error_rate"],
            a["request_volume"],
            Json(a["details"]),
        )
        for a in anomalies
    ]

    with db_conn.cursor() as cur:
        execute_values(
            cur,
            """
            INSERT INTO anomalies (
                event_id, detected_at, service_name, anomaly_score,
                latency_ms, error_rate, request_volume, details
            )
            VALUES %s
            ON CONFLICT (event_id, detected_at) DO NOTHING
            """,
            anomaly_rows,
            page_size=500,
        )

    for a in anomalies:
        alert_payload = json.dumps(
            {
                "event_id": a["event_id"],
                "detected_at": a["detected_at"].isoformat(),
                "service_name": a["service_name"],
                "anomaly_score": round(a["anomaly_score"], 6),
                "latency_ms": a["latency_ms"],
                "error_rate": round(a["error_rate"], 4),
                "request_volume": a["request_volume"],
                "details": a["details"],
            }
        )
        producer.produce(
            topic=anomaly_topic,
            key=a["service_name"].encode("utf-8"),
            value=alert_payload.encode("utf-8"),
        )
        producer.poll(0)
        redis_client.publish(redis_channel, alert_payload)

    logger.warning(
        "Detected and published %d anomaly alerts to TimescaleDB, Kafka (%s), and Redis (%s)",
        len(anomalies),
        anomaly_topic,
        redis_channel,
    )


def flush_batch(
    db_conn,
    redis_client: redis.Redis,
    consumer: Consumer,
    producer: Producer,
    detector: AnomalyDetector,
    anomaly_topic: str,
    redis_channel: str,
    batch_rows: list[tuple[Any, ...]],
    batch_events: list[dict[str, Any]],
    has_uncommitted_msgs: bool,
) -> None:
    if not has_uncommitted_msgs and not batch_rows:
        return

    if batch_rows:
        with db_conn.cursor() as cur:
            execute_values(
                cur,
                """
                INSERT INTO logs (event_id, timestamp, service_name, level, latency_ms, payload)
                VALUES %s
                ON CONFLICT (event_id, timestamp) DO NOTHING
                """,
                batch_rows,
                page_size=500,
            )

        anomalies = detector.score_batch(batch_events)
        publish_anomalies(
            db_conn,
            redis_client,
            producer,
            anomaly_topic,
            redis_channel,
            anomalies,
        )
        db_conn.commit()

        pipe = redis_client.pipeline(transaction=False)
        for ev in batch_events:
            pipe.setex(f"idempotency:{ev['event_id']}", IDEMPOTENCY_TTL_SECONDS, "1")
        pipe.execute()

        logger.info("Flushed batch of %d log events to TimescaleDB", len(batch_rows))

    producer.flush(timeout=5.0)
    consumer.commit(asynchronous=False)


def main() -> None:
    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    brokers = os.getenv("KAFKA_BROKERS", "localhost:9092")
    topic = os.getenv("KAFKA_TOPIC", "raw-logs")
    dlq_topic = os.getenv("DLQ_TOPIC", "dead-letter-logs")
    anomaly_topic = os.getenv("ANOMALY_TOPIC", "anomaly-alerts")
    redis_channel = os.getenv("ANOMALY_REDIS_CHANNEL", "pulsestream:anomaly-alerts")
    group_id = os.getenv("KAFKA_GROUP_ID", "pulsestream-log-consumers")
    redis_addr = os.getenv("REDIS_ADDR", "localhost:6379")
    db_dsn = os.getenv(
        "DATABASE_URL",
        "postgres://pulsestream:pulsestream@localhost:5432/pulsestream",
    )
    batch_size = int(os.getenv("BATCH_SIZE", "500"))
    flush_interval = float(os.getenv("FLUSH_INTERVAL_SEC", "1.0"))
    window_sec = float(os.getenv("ANOMALY_WINDOW_SEC", "60"))
    min_samples = int(os.getenv("ANOMALY_MIN_SAMPLES", "100"))
    contamination = float(os.getenv("ANOMALY_CONTAMINATION", "0.02"))

    db_conn = connect_db(db_dsn)
    redis_client = connect_redis(redis_addr)
    detector = AnomalyDetector(
        window_seconds=window_sec,
        min_samples=min_samples,
        contamination=contamination,
    )

    consumer = Consumer(
        {
            "bootstrap.servers": brokers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    producer = Producer({"bootstrap.servers": brokers})

    consumer.subscribe([topic])
    logger.info(
        "Subscribed to topic=%s dlq=%s anomaly_topic=%s group_id=%s batch_size=%d flush=%.2fs",
        topic,
        dlq_topic,
        anomaly_topic,
        group_id,
        batch_size,
        flush_interval,
    )

    batch_rows: list[tuple[Any, ...]] = []
    batch_events: list[dict[str, Any]] = []
    seen_in_batch: set[str] = set()
    has_uncommitted_msgs = False
    last_flush = time.monotonic()

    try:
        while running:
            msg = consumer.poll(timeout=0.2)
            now = time.monotonic()

            if msg is not None:
                if msg.error():
                    code = msg.error().code()
                    if code == KafkaError._PARTITION_EOF:
                        pass
                    elif code == KafkaError.UNKNOWN_TOPIC_OR_PART:
                        logger.warning("Topic %s not yet created, waiting...", topic)
                        time.sleep(2.0)
                    else:
                        raise KafkaException(msg.error())
                else:
                    has_uncommitted_msgs = True
                    row, meta, err_reason = parse_and_validate(msg.value())
                    if err_reason is not None:
                        send_to_dlq(producer, dlq_topic, msg, err_reason)
                    elif (
                        meta["event_id"] in seen_in_batch
                        or redis_client.exists(f"idempotency:{meta['event_id']}")
                    ):
                        logger.debug("Skipping duplicate event_id=%s", meta["event_id"])
                    else:
                        seen_in_batch.add(meta["event_id"])
                        batch_rows.append(row)
                        batch_events.append(meta)

            should_flush = (
                len(batch_rows) >= batch_size
                or (has_uncommitted_msgs and (now - last_flush) >= flush_interval)
            )
            if should_flush:
                flush_batch(
                    db_conn,
                    redis_client,
                    consumer,
                    producer,
                    detector,
                    anomaly_topic,
                    redis_channel,
                    batch_rows,
                    batch_events,
                    has_uncommitted_msgs,
                )
                batch_rows.clear()
                batch_events.clear()
                seen_in_batch.clear()
                has_uncommitted_msgs = False
                last_flush = time.monotonic()
    finally:
        logger.info("Flushing remaining records before shutdown...")
        try:
            flush_batch(
                db_conn,
                redis_client,
                consumer,
                producer,
                detector,
                anomaly_topic,
                redis_channel,
                batch_rows,
                batch_events,
                has_uncommitted_msgs,
            )
        except Exception as exc:
            logger.error("Error during final flush: %s", exc)
        consumer.close()
        db_conn.close()
        redis_client.close()


if __name__ == "__main__":
    main()

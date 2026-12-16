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
            conn.commit()
            logger.info("Connected to TimescaleDB and verified 'logs' hypertable")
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


def parse_and_validate(raw_bytes: Optional[bytes]) -> tuple[Optional[tuple[Any, ...]], Optional[str], Optional[str]]:
    """Parse raw Kafka message bytes into a DB row tuple, or return an error string."""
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
        event_id.strip(),
        parsed_ts,
        service_name.strip(),
        level,
        float(latency_ms),
        Json(payload),
    )
    return row, event_id.strip(), None


def send_to_dlq(
    dlq_producer: Producer,
    dlq_topic: str,
    msg,
    error_reason: str,
) -> None:
    raw_bytes = msg.value()
    try:
        raw_preview = raw_bytes.decode("utf-8", errors="replace") if raw_bytes is not None else ""
    except Exception:
        raw_preview = repr(raw_bytes)

    dlq_record = {
        "original_topic": msg.topic(),
        "partition": msg.partition(),
        "offset": msg.offset(),
        "key": msg.key().decode("utf-8", errors="replace") if msg.key() else None,
        "error": error_reason,
        "raw_payload": raw_preview,
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }
    dlq_producer.produce(
        topic=dlq_topic,
        key=msg.key(),
        value=json.dumps(dlq_record).encode("utf-8"),
    )
    dlq_producer.poll(0)
    logger.warning(
        "Routed malformed message to DLQ topic=%s partition=%d offset=%d reason=%s",
        dlq_topic,
        msg.partition(),
        msg.offset(),
        error_reason,
    )


def flush_batch(
    db_conn,
    redis_client: redis.Redis,
    consumer: Consumer,
    dlq_producer: Producer,
    batch_rows: list[tuple[Any, ...]],
    batch_event_ids: list[str],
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
        db_conn.commit()

        pipe = redis_client.pipeline(transaction=False)
        for eid in batch_event_ids:
            pipe.setex(f"idempotency:{eid}", IDEMPOTENCY_TTL_SECONDS, "1")
        pipe.execute()

        logger.info("Flushed batch of %d log events to TimescaleDB", len(batch_rows))

    dlq_producer.flush(timeout=5.0)
    consumer.commit(asynchronous=False)


def main() -> None:
    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    brokers = os.getenv("KAFKA_BROKERS", "localhost:9092")
    topic = os.getenv("KAFKA_TOPIC", "raw-logs")
    dlq_topic = os.getenv("DLQ_TOPIC", "dead-letter-logs")
    group_id = os.getenv("KAFKA_GROUP_ID", "pulsestream-log-consumers")
    redis_addr = os.getenv("REDIS_ADDR", "localhost:6379")
    db_dsn = os.getenv(
        "DATABASE_URL",
        "postgres://pulsestream:pulsestream@localhost:5432/pulsestream",
    )
    batch_size = int(os.getenv("BATCH_SIZE", "500"))
    flush_interval = float(os.getenv("FLUSH_INTERVAL_SEC", "1.0"))

    db_conn = connect_db(db_dsn)
    redis_client = connect_redis(redis_addr)

    consumer = Consumer(
        {
            "bootstrap.servers": brokers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    dlq_producer = Producer({"bootstrap.servers": brokers})

    consumer.subscribe([topic])
    logger.info(
        "Subscribed to topic=%s dlq=%s group_id=%s batch_size=%d flush_interval=%.2fs",
        topic,
        dlq_topic,
        group_id,
        batch_size,
        flush_interval,
    )

    batch_rows: list[tuple[Any, ...]] = []
    batch_event_ids: list[str] = []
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
                    row, event_id, err_reason = parse_and_validate(msg.value())
                    if err_reason is not None:
                        send_to_dlq(dlq_producer, dlq_topic, msg, err_reason)
                    elif event_id in seen_in_batch or redis_client.exists(f"idempotency:{event_id}"):
                        logger.debug("Skipping duplicate event_id=%s", event_id)
                    else:
                        seen_in_batch.add(event_id)
                        batch_rows.append(row)
                        batch_event_ids.append(event_id)

            should_flush = (
                len(batch_rows) >= batch_size
                or (has_uncommitted_msgs and (now - last_flush) >= flush_interval)
            )
            if should_flush:
                flush_batch(
                    db_conn,
                    redis_client,
                    consumer,
                    dlq_producer,
                    batch_rows,
                    batch_event_ids,
                    has_uncommitted_msgs,
                )
                batch_rows.clear()
                batch_event_ids.clear()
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
                dlq_producer,
                batch_rows,
                batch_event_ids,
                has_uncommitted_msgs,
            )
        except Exception as exc:
            logger.error("Error during final flush: %s", exc)
        consumer.close()
        db_conn.close()
        redis_client.close()


if __name__ == "__main__":
    main()

import json
import logging
import os
import signal
import sys
import time

from confluent_kafka import Consumer, KafkaError, KafkaException

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("pulsestream.consumer")

running = True


def handle_shutdown(signum, _frame):
    global running
    logger.info("Received signal %s, shutting down consumer...", signum)
    running = False


def main() -> None:
    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    brokers = os.getenv("KAFKA_BROKERS", "localhost:9092")
    topic = os.getenv("KAFKA_TOPIC", "raw-logs")
    group_id = os.getenv("KAFKA_GROUP_ID", "pulsestream-log-consumers")

    conf = {
        "bootstrap.servers": brokers,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
        "auto.commit.interval.ms": 5000,
    }

    consumer = Consumer(conf)
    consumer.subscribe([topic])
    logger.info(
        "Subscribed to topic=%s group_id=%s brokers=%s",
        topic,
        group_id,
        brokers,
    )

    try:
        while running:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue

            if msg.error():
                code = msg.error().code()
                if code == KafkaError._PARTITION_EOF:
                    continue
                if code == KafkaError.UNKNOWN_TOPIC_OR_PART:
                    logger.warning("Topic %s not yet created, waiting...", topic)
                    time.sleep(2.0)
                    continue
                raise KafkaException(msg.error())

            key = msg.key().decode("utf-8") if msg.key() else None
            raw_value = msg.value().decode("utf-8") if msg.value() else ""

            try:
                parsed = json.loads(raw_value)
                formatted = json.dumps(parsed, separators=(",", ":"))
            except json.JSONDecodeError:
                formatted = raw_value

            logger.info(
                "partition=%d offset=%d key=%s value=%s",
                msg.partition(),
                msg.offset(),
                key,
                formatted,
            )
    finally:
        logger.info("Closing Kafka consumer and committing offsets...")
        consumer.close()


if __name__ == "__main__":
    main()

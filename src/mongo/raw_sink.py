"""Independent Kafka consumer that archives raw telemetry in MongoDB."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import signal
import time
from typing import Any, Protocol
from urllib.parse import quote_plus

from confluent_kafka import Consumer, KafkaException, TopicPartition
from pymongo import MongoClient
from pymongo.errors import AutoReconnect, BulkWriteError

logger = logging.getLogger("hospital.mongo_sink")
_HEALTHCHECK_FILE = Path("/tmp/healthy")


class KafkaMessageLike(Protocol):
    def topic(self) -> str:
        ...

    def partition(self) -> int:
        ...

    def offset(self) -> int:
        ...

    def value(self) -> bytes | None:
        ...


def build_raw_document(
    message: KafkaMessageLike,
    *,
    ingested_at: datetime | None = None,
) -> dict[str, Any]:
    """Keep JSON TelemetryReading fields intact and attach ingestion provenance."""
    raw_payload = message.value() or b""
    try:
        reading = json.loads(raw_payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        reading = None

    document = dict(reading) if isinstance(reading, dict) else {"raw_payload": raw_payload}
    topic = message.topic()
    partition = message.partition()
    offset = message.offset()
    document.update(
        {
            "_id": f"{topic}:{partition}:{offset}",
            "ingested_at": ingested_at or datetime.now(timezone.utc),
            "kafka_topic": topic,
            "kafka_partition": partition,
            "kafka_offset": offset,
        }
    )
    return document


class MongoRawSink:
    """Batch-insert raw telemetry with replay-safe Kafka-position document IDs."""

    def __init__(self, collection: Any) -> None:
        self._collection = collection

    def flush(self, messages: list[KafkaMessageLike]) -> int:
        if not messages:
            return 0

        documents = [build_raw_document(message) for message in messages]
        try:
            result = self._collection.insert_many(documents, ordered=False)
            return len(result.inserted_ids)
        except BulkWriteError as exc:
            write_errors = exc.details.get("writeErrors", [])
            write_concern_errors = exc.details.get("writeConcernErrors", [])
            if (
                write_errors
                and not write_concern_errors
                and all(error.get("code") == 11000 for error in write_errors)
            ):
                logger.info("MongoDB batch already contains Kafka records; treating replay as persisted")
                return 0
            raise


def _build_mongo_uri() -> str:
    explicit_uri = os.getenv("MONGO_URI")
    if explicit_uri:
        return explicit_uri

    host = os.getenv("MONGO_HOST", "mongodb")
    port = int(os.getenv("MONGO_PORT", "27017"))
    user = os.getenv("MONGO_ROOT_USER", "hospital_mongo_admin")
    password = os.getenv("MONGO_ROOT_PASSWORD", "hospital_mongo_dev_pass")
    if user and password:
        return f"mongodb://{quote_plus(user)}:{quote_plus(password)}@{host}:{port}/?authSource=admin"
    return f"mongodb://{host}:{port}/"


def _commit_batch(consumer: Any, messages: list[KafkaMessageLike]) -> None:
    latest_by_partition: dict[tuple[str, int], KafkaMessageLike] = {}
    for message in messages:
        key = (message.topic(), message.partition())
        current = latest_by_partition.get(key)
        if current is None or message.offset() > current.offset():
            latest_by_partition[key] = message

    offsets = [
        TopicPartition(topic, partition, message.offset() + 1)
        for (topic, partition), message in latest_by_partition.items()
    ]
    committed = consumer.commit(offsets=offsets, asynchronous=False)
    if committed:
        errors = [partition.error for partition in committed if partition.error is not None]
        if errors:
            raise KafkaException(errors[0])


def _persist_and_commit(
    consumer: Any,
    sink: MongoRawSink,
    messages: list[KafkaMessageLike],
) -> None:
    delay_sec = 0.5
    while True:
        try:
            sink.flush(messages)
            _commit_batch(consumer, messages)
            assignments = consumer.assignment()
            if assignments:
                consumer.resume(assignments)
            _HEALTHCHECK_FILE.touch()
            return
        except (AutoReconnect, KafkaException):
            logger.exception(
                "Failed to persist/commit MongoDB raw batch of %d; retrying without committing offsets",
                len(messages),
            )
            _poll_while_retrying(consumer, messages, delay_sec)
            delay_sec = min(delay_sec * 2, 10.0)


def _poll_while_retrying(
    consumer: Any,
    messages: list[KafkaMessageLike],
    timeout_sec: float,
) -> None:
    try:
        assignments = consumer.assignment()
        if assignments:
            consumer.pause(assignments)
        message = consumer.poll(timeout_sec)
    except KafkaException:
        logger.exception("Kafka poll failed while waiting to retry the raw batch")
        time.sleep(timeout_sec)
        return

    if message is None:
        return
    error = message.error()
    if error is not None:
        logger.warning("Kafka consumer event while retrying raw batch: %s", error)
    else:
        messages.append(message)


def run_mongo_sink() -> None:
    """Run the standalone Kafka-to-MongoDB raw archive consumer."""
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    topic = os.getenv("KAFKA_TELEMETRY_TOPIC", "hospital.telemetry.raw")
    batch_size = int(os.getenv("MONGO_SINK_BATCH_SIZE", "100"))
    flush_interval_sec = float(os.getenv("MONGO_SINK_FLUSH_INTERVAL_SEC", "1.0"))
    if batch_size <= 0 or flush_interval_sec <= 0:
        raise ValueError("MONGO_SINK_BATCH_SIZE and MONGO_SINK_FLUSH_INTERVAL_SEC must be positive")

    consumer = Consumer(
        {
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            "group.id": os.getenv("KAFKA_MONGO_SINK_GROUP_ID", "hospital-mongo-raw-sink"),
            "client.id": os.getenv("KAFKA_MONGO_SINK_CLIENT_ID", "hospital-mongo-raw-sink"),
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
        }
    )
    client = MongoClient(_build_mongo_uri(), serverSelectionTimeoutMS=5000)
    database_name = os.getenv("MONGO_DATABASE", "hospital_raw")
    collection_name = os.getenv("MONGO_RAW_COLLECTION", "telemetry_raw")
    sink = MongoRawSink(client[database_name][collection_name])

    stop_requested = False

    def _handle_stop(_signum: int, _frame: Any) -> None:
        nonlocal stop_requested
        stop_requested = True

    signal.signal(signal.SIGINT, _handle_stop)
    signal.signal(signal.SIGTERM, _handle_stop)

    pending: list[KafkaMessageLike] = []
    first_pending_at: float | None = None
    consumer.subscribe([topic])
    logger.info(
        "Mongo raw sink consuming topic=%s group=%s",
        topic,
        os.getenv("KAFKA_MONGO_SINK_GROUP_ID", "hospital-mongo-raw-sink"),
    )

    try:
        while not stop_requested:
            message = consumer.poll(0.25)
            if message is not None:
                error = message.error()
                if error is not None:
                    logger.warning("Kafka consumer event: %s", error)
                else:
                    pending.append(message)
                    if first_pending_at is None:
                        first_pending_at = time.monotonic()

            elapsed = (
                time.monotonic() - first_pending_at
                if first_pending_at is not None
                else 0.0
            )
            if pending and (len(pending) >= batch_size or elapsed >= flush_interval_sec):
                _persist_and_commit(consumer, sink, pending)
                pending.clear()
                first_pending_at = None
    finally:
        if pending:
            _persist_and_commit(consumer, sink, pending)
        consumer.close()
        client.close()


if __name__ == "__main__":
    run_mongo_sink()

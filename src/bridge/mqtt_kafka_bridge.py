"""Reliable MQTT-to-Kafka bridge forwarding hospital/# messages partitioned by device_id."""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
import signal
import time
from typing import Any, Protocol

logger = logging.getLogger("hospital.bridge")
_HEALTHCHECK_FILE = Path("/tmp/healthy")


class KafkaProducerLike(Protocol):
    """Minimal Kafka producer interface for testable message forwarding."""

    def produce(self, topic: str, key: bytes | None, value: bytes) -> Any:
        ...


def _derive_topic_prefix(topic_filter: str) -> str:
    stripped = topic_filter.strip("/")
    head = stripped.split("/")[0] if stripped else "hospital"
    if not head or head in ("#", "+"):
        return ""
    return f"{head}/"


def extract_device_id(topic: str, raw_bytes: bytes, *, topic_prefix: str = "hospital/") -> str | None:
    """Extract device_id from JSON message, falling back to MQTT topic hierarchy."""
    try:
        decoded = json.loads(raw_bytes.decode("utf-8"))
        if isinstance(decoded, dict):
            raw_id = decoded.get("device_id")
            if isinstance(raw_id, str) and raw_id.strip():
                return raw_id.strip()
    except (UnicodeDecodeError, json.JSONDecodeError):
        pass

    parts = [part.strip() for part in topic.split("/") if part.strip()]
    expected_root = topic_prefix.strip("/").split("/")[0] if topic_prefix.strip("/") else ""
    if len(parts) >= 4 and (not expected_root or parts[0] == expected_root):
        return parts[3] or None
    return None


class MqttToKafkaBridge:
    """Forwards raw MQTT hospital telemetry messages unchanged to Kafka keyed by device_id."""

    def __init__(
        self,
        producer: KafkaProducerLike,
        *,
        target_topic: str = "hospital.telemetry.raw",
        topic_prefix: str = "hospital/",
    ) -> None:
        self._producer = producer
        self._target_topic = target_topic
        self._topic_prefix = topic_prefix
        self.forwarded_count = 0

    def forward_message(self, topic: str, raw_bytes: bytes) -> bool:
        """Forward a single MQTT message byte-for-byte to Kafka if it matches the hospital hierarchy."""
        if self._topic_prefix and not topic.startswith(self._topic_prefix):
            return False
        if not raw_bytes:
            return False

        device_id = extract_device_id(topic, raw_bytes, topic_prefix=self._topic_prefix)
        key_bytes = device_id.encode("utf-8") if device_id else None
        self._producer.produce(
            topic=self._target_topic,
            key=key_bytes,
            value=raw_bytes,
        )
        self.forwarded_count += 1
        return True


def _build_confluent_producer(bootstrap_servers: str) -> Any:
    from confluent_kafka import Producer

    return Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "client.id": os.getenv("BRIDGE_CLIENT_ID", "hospital-mqtt-kafka-bridge"),
            "acks": "all",
            "retries": 10,
            "retry.backoff.ms": 250,
            "linger.ms": 5,
            "batch.num.messages": 100,
        }
    )


class _ConfluentProducerAdapter:
    """Wraps confluent_kafka.Producer with delivery callback and BufferError backpressure."""

    def __init__(self, producer: Any) -> None:
        self._producer = producer
        self.delivery_errors = 0
        self.consecutive_errors = 0

    def _on_delivery(self, err: Any, _msg: Any) -> None:
        if err is not None:
            self.delivery_errors += 1
            self.consecutive_errors += 1
            logger.error("Kafka delivery failed: %s", err)
        else:
            self.consecutive_errors = 0

    def produce(self, topic: str, key: bytes | None, value: bytes) -> None:
        while True:
            try:
                self._producer.produce(
                    topic=topic,
                    key=key,
                    value=value,
                    on_delivery=self._on_delivery,
                )
                self._producer.poll(0)
                return
            except BufferError:
                self._producer.poll(0.2)

    def poll(self, timeout: float = 0.0) -> int:
        return int(self._producer.poll(timeout))

    def flush(self, timeout: float = 10.0) -> int:
        return int(self._producer.flush(timeout))


def run_bridge() -> None:
    """Run the long-lived Mosquitto MQTT -> Kafka bridge service."""
    import paho.mqtt.client as mqtt

    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    mqtt_host = os.getenv("MQTT_HOST", "mosquitto")
    mqtt_port = int(os.getenv("MQTT_PORT", "1883"))
    mqtt_topic = os.getenv("MQTT_TOPIC_FILTER", "hospital/#")
    topic_prefix = _derive_topic_prefix(mqtt_topic)
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    kafka_topic = os.getenv("KAFKA_TELEMETRY_TOPIC", "hospital.telemetry.raw")

    raw_producer = _build_confluent_producer(kafka_bootstrap)
    producer_adapter = _ConfluentProducerAdapter(raw_producer)
    bridge = MqttToKafkaBridge(
        producer=producer_adapter,
        target_topic=kafka_topic,
        topic_prefix=topic_prefix,
    )

    stop_requested = False
    connection_state = {"mqtt_connected": False}

    def _handle_stop(_signum: int, _frame: Any) -> None:
        nonlocal stop_requested
        stop_requested = True

    signal.signal(signal.SIGINT, _handle_stop)
    signal.signal(signal.SIGTERM, _handle_stop)

    def on_connect(client: Any, _userdata: Any, _flags: Any, reason_code: Any, _props: Any = None) -> None:
        if reason_code == 0 or getattr(reason_code, "is_failure", False) is False:
            client.subscribe(mqtt_topic, qos=1)
            connection_state["mqtt_connected"] = True
            logger.info("Connected to MQTT %s:%s and subscribed to %s", mqtt_host, mqtt_port, mqtt_topic)
        else:
            connection_state["mqtt_connected"] = False
            logger.warning("MQTT connect returned reason_code=%s", reason_code)

    def on_disconnect(_client: Any, _userdata: Any, _disconnect_flags: Any, reason_code: Any, _props: Any = None) -> None:
        connection_state["mqtt_connected"] = False
        if not stop_requested:
            logger.warning("Disconnected from MQTT (reason_code=%s); will auto-reconnect", reason_code)

    def on_message(_client: Any, _userdata: Any, msg: Any) -> None:
        try:
            bridge.forward_message(msg.topic, msg.payload)
        except Exception:
            logger.exception("Failed forwarding MQTT message on topic=%s", getattr(msg, "topic", "<unknown>"))

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=os.getenv("BRIDGE_MQTT_CLIENT_ID", "hospital-mqtt-kafka-bridge"),
    )
    client.reconnect_delay_set(min_delay=1, max_delay=15)
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    while not stop_requested:
        try:
            client.connect(mqtt_host, mqtt_port, keepalive=60)
            break
        except OSError as exc:
            logger.warning("Waiting for MQTT broker %s:%s (%s)...", mqtt_host, mqtt_port, exc)
            time.sleep(2.0)

    if not stop_requested:
        client.loop_start()
        logger.info("MQTT->Kafka bridge active (%s -> %s)", mqtt_topic, kafka_topic)

    last_log = time.monotonic()
    try:
        while not stop_requested:
            producer_adapter.poll(0.5)
            if connection_state["mqtt_connected"] and producer_adapter.consecutive_errors == 0:
                _HEALTHCHECK_FILE.touch()
            now = time.monotonic()
            if now - last_log >= 30.0:
                logger.info(
                    "Bridge stats: forwarded=%d delivery_errors=%d",
                    bridge.forwarded_count,
                    producer_adapter.delivery_errors,
                )
                last_log = now
    finally:
        logger.info("Shutting down MQTT->Kafka bridge (forwarded=%d)...", bridge.forwarded_count)
        try:
            client.loop_stop()
            client.disconnect()
        except Exception:
            pass
        producer_adapter.flush(10.0)


if __name__ == "__main__":
    run_bridge()

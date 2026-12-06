"""Containerized live telemetry simulator publishing 20 devices/sec to Mosquitto MQTT."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import signal
import time
from typing import Any

from src.etl.dq import AnomalyType
from src.simulator.anomaly import AnomalyInjector, AnomalyRates
from src.simulator.catalog_loader import load_device_catalog_from_mysql
from src.simulator.demo import PreAgedDemoConfig, PreAgedExcursionScenario
from src.simulator.manifest_store import MongoManifestWriter
from src.simulator.telemetry import HospitalTelemetryGenerator

logger = logging.getLogger("hospital.simulator.main")

_HEALTHCHECK_FILE = Path("/tmp/healthy")


def _connect_mqtt(host: str, port: int, stop_flag: Any, state: dict[str, bool]) -> Any:
    import paho.mqtt.client as mqtt

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=os.getenv("SIMULATOR_MQTT_CLIENT_ID", "hospital-live-simulator"),
    )
    client.reconnect_delay_set(min_delay=1, max_delay=15)

    def on_connect(_client: Any, _userdata: Any, _flags: Any, reason_code: Any, _props: Any = None) -> None:
        is_ok = reason_code == 0 or getattr(reason_code, "is_failure", False) is False
        state["mqtt_connected"] = is_ok
        logger.info("Simulator connected to MQTT %s:%s (reason_code=%s)", host, port, reason_code)

    def on_disconnect(_client: Any, _userdata: Any, _flags: Any, reason_code: Any, _props: Any = None) -> None:
        state["mqtt_connected"] = False
        if not stop_flag():
            logger.warning("Simulator MQTT disconnected (reason_code=%s); auto-reconnecting", reason_code)

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect

    while not stop_flag():
        try:
            client.connect(host, port, keepalive=60)
            client.loop_start()
            return client
        except OSError as exc:
            logger.warning("Waiting for MQTT broker %s:%s (%s)...", host, port, exc)
            time.sleep(2.0)

    return client


def _merge_deltas(
    target: dict[tuple[int, AnomalyType], int],
    incoming: dict[tuple[int, AnomalyType], int],
) -> None:
    for key, count in incoming.items():
        target[key] = target.get(key, 0) + count


def run_simulator() -> None:
    """Run the 20-device live simulator loop with MQTT publishing and atomic MongoDB manifest."""
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    interval_sec = float(os.getenv("SIMULATOR_INTERVAL_SEC", "1.0"))
    seed_raw = os.getenv("SIMULATOR_SEED", "").strip()
    seed = int(seed_raw) if seed_raw else None

    mqtt_host = os.getenv("MQTT_HOST", "mosquitto")
    mqtt_port = int(os.getenv("MQTT_PORT", "1883"))
    topic_prefix = os.getenv("MQTT_TOPIC_PREFIX", "hospital").strip("/")

    devices = load_device_catalog_from_mysql()
    generator = HospitalTelemetryGenerator(devices=devices, seed=seed)
    rates = AnomalyRates.from_env()
    injector = AnomalyInjector(rates=rates, seed=seed + 1 if seed is not None else None)
    manifest_writer = MongoManifestWriter(source="live_simulator")

    stop_requested = False
    connection_state = {"mqtt_connected": False}

    def _handle_stop(_signum: int, _frame: Any) -> None:
        nonlocal stop_requested
        stop_requested = True

    signal.signal(signal.SIGINT, _handle_stop)
    signal.signal(signal.SIGTERM, _handle_stop)

    mqtt_client = _connect_mqtt(mqtt_host, mqtt_port, lambda: stop_requested, connection_state)

    demo = PreAgedExcursionScenario(PreAgedDemoConfig.from_env())
    if demo.enabled:
        backfill = demo.backfill(datetime.now(timezone.utc))
        for reading in backfill:
            meta = devices[str(reading["device_id"])]
            topic = f"{topic_prefix}/{meta.zone_id}/{meta.device_type}/{meta.device_id}"
            mqtt_client.publish(
                topic, payload=json.dumps(reading, separators=(",", ":")), qos=1
            )
        logger.info("Pre-aged excursion demo enabled: replayed %d backfill readings", len(backfill))

    pending_manifest: dict[tuple[int, AnomalyType], int] = {}
    last_stats_log = time.monotonic()
    last_emitted_utc: datetime | None = None
    total_published = 0
    total_anomalies = 0

    logger.info(
        "Live simulator started: devices=%d interval=%.2fs rates=(null=%.3f, oor=%.3f, dup=%.3f, fmt=%.3f)",
        len(devices),
        interval_sec,
        rates.null_value,
        rates.out_of_range,
        rates.duplicate,
        rates.inconsistent_format,
    )

    try:
        while not stop_requested:
            tick_started = time.monotonic()
            now_utc = datetime.now(timezone.utc)
            if last_emitted_utc is not None and now_utc <= last_emitted_utc + timedelta(milliseconds=1):
                now_utc = last_emitted_utc + timedelta(milliseconds=2)
            last_emitted_utc = now_utc

            clean_readings = demo.override_live(generator.generate_tick(now_utc))
            injected_batch = injector.process_batch(clean_readings)

            for reading in injected_batch.readings:
                device_id = str(reading["device_id"])
                meta = devices[device_id]
                topic = f"{topic_prefix}/{meta.zone_id}/{meta.device_type}/{meta.device_id}"
                encoded = json.dumps(reading, separators=(",", ":"), ensure_ascii=True)
                mqtt_client.publish(topic, payload=encoded, qos=1)
                total_published += 1

            _merge_deltas(pending_manifest, injected_batch.manifest_deltas)
            total_anomalies += sum(injected_batch.manifest_deltas.values())

            manifest_ok = True
            if pending_manifest:
                try:
                    manifest_writer.flush(pending_manifest)
                    pending_manifest.clear()
                except Exception as exc:
                    manifest_ok = False
                    logger.warning("Manifest flush failed (will retry with buffered deltas): %s", exc)

            if connection_state["mqtt_connected"] and manifest_ok:
                _HEALTHCHECK_FILE.touch()

            now_mono = time.monotonic()
            if now_mono - last_stats_log >= 30.0:
                logger.info(
                    "Simulator stats: published=%d injected_anomalies=%d pending_manifest_keys=%d",
                    total_published,
                    total_anomalies,
                    len(pending_manifest),
                )
                last_stats_log = now_mono

            elapsed = time.monotonic() - tick_started
            sleep_for = interval_sec - elapsed
            if sleep_for > 0:
                time.sleep(sleep_for)
    finally:
        logger.info("Shutting down live simulator (published=%d)...", total_published)
        if pending_manifest:
            try:
                manifest_writer.flush(pending_manifest)
                pending_manifest.clear()
            except Exception:
                logger.exception("Failed final manifest flush on shutdown")
        manifest_writer.close()
        try:
            mqtt_client.loop_stop()
            mqtt_client.disconnect()
        except Exception:
            pass


if __name__ == "__main__":
    run_simulator()

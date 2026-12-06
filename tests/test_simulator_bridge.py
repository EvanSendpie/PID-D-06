"""Seam 1 & Seam 2 offline tests for live simulator, exclusive DQ injection, and MQTT->Kafka bridge."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import re
from typing import Any

from src.bridge.mqtt_kafka_bridge import MqttToKafkaBridge, extract_device_id
from src.etl.domain import DEFAULT_DEVICE_CATALOG
from src.etl.dq import ALL_ANOMALY_TYPES, WIB_TZ, reconcile_hourly_dq, run_dq_pipeline
from src.mongo.raw_sink import MongoRawSink, _commit_batch, build_raw_document
from src.simulator.anomaly import AnomalyInjector, AnomalyRates
from src.simulator.telemetry import HospitalTelemetryGenerator
from pymongo.errors import BulkWriteError


_ISO_UTC_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z$")


def _by_device(readings: list[dict]) -> dict[str, dict]:
    return {r["device_id"]: r for r in readings}


def test_generator_emits_20_lean_five_field_readings_passing_dq_cleanly() -> None:
    generator = HospitalTelemetryGenerator(devices=DEFAULT_DEVICE_CATALOG, seed=42)
    event_ts = datetime(2026, 12, 5, 3, 0, 0, tzinfo=timezone.utc)

    readings = generator.generate_tick(event_ts)

    assert len(readings) == 20
    assert {r["device_id"] for r in readings} == set(DEFAULT_DEVICE_CATALOG.keys())

    for reading in readings:
        assert set(reading.keys()) == {"device_id", "device_type", "location_id", "timestamp", "data"}
        assert "is_dirty" not in reading
        assert _ISO_UTC_RE.match(reading["timestamp"])
        meta = DEFAULT_DEVICE_CATALOG[reading["device_id"]]
        assert reading["device_type"] == meta.device_type
        assert reading["location_id"] == meta.location_id

        data = reading["data"]
        if meta.device_type == "critical_room":
            assert set(data.keys()) == {"temp_c", "humidity_pct", "pressure_pa"}
        elif meta.device_type == "medicine_fridge":
            assert set(data.keys()) == {"temp_c", "door_open"}
            assert isinstance(data["door_open"], bool)
        elif meta.device_type == "ups_unit":
            assert set(data.keys()) == {"load_pct", "battery_pct", "on_battery"}
            assert isinstance(data["on_battery"], bool)

    dq_result = run_dq_pipeline(readings)
    assert len(dq_result.clean_readings) == 20
    assert dq_result.quarantined_readings == []
    assert dq_result.total_caught == 0


def test_generator_exhibits_zone_day_night_shift_and_ups_cross_device_patterns() -> None:
    generator = HospitalTelemetryGenerator(devices=DEFAULT_DEVICE_CATALOG, seed=42)

    # Monday 2026-11-30 10:00 WIB (weekday operating/distribution hours)
    mon_day_wib = datetime(2026, 11, 30, 10, 0, 0, tzinfo=WIB_TZ)
    mon_day_samples = [
        _by_device(generator.generate_tick((mon_day_wib + timedelta(minutes=m)).astimezone(timezone.utc)))
        for m in range(20)
    ]

    # Sunday 2026-12-06 02:00 WIB (weekend deep night)
    sun_night_wib = datetime(2026, 12, 6, 2, 0, 0, tzinfo=WIB_TZ)
    sun_night_samples = [
        _by_device(generator.generate_tick((sun_night_wib + timedelta(minutes=m)).astimezone(timezone.utc)))
        for m in range(10)
    ]

    ok_day_load = sum(s["UPS-OK-01"]["data"]["load_pct"] for s in mon_day_samples) / len(mon_day_samples)
    ok_night_load = sum(s["UPS-OK-01"]["data"]["load_pct"] for s in sun_night_samples) / len(sun_night_samples)
    icu_night_load = sum(s["UPS-ICU-01"]["data"]["load_pct"] for s in sun_night_samples) / len(sun_night_samples)

    assert ok_day_load > ok_night_load + 20.0
    assert icu_night_load > ok_night_load + 10.0

    # ICU shift handover peak (07:05 WIB) vs mid-night (04:00 WIB)
    icu_calm = [
        _by_device(generator.generate_tick((datetime(2026, 12, 1, 4, 0, tzinfo=WIB_TZ) + timedelta(minutes=m)).astimezone(timezone.utc)))
        for m in range(5)
    ]
    icu_handover = [
        _by_device(generator.generate_tick((datetime(2026, 12, 1, 7, 2, tzinfo=WIB_TZ) + timedelta(minutes=m)).astimezone(timezone.utc)))
        for m in range(8)
    ]
    assert (
        sum(s["UPS-ICU-01"]["data"]["load_pct"] for s in icu_handover) / len(icu_handover)
        > sum(s["UPS-ICU-01"]["data"]["load_pct"] for s in icu_calm) / len(icu_calm) + 8.0
    )

    # FRG-PHARM-02 experiences door-open warming during weekday distribution hours (08:00-15:00 WIB)
    pharm_weekday_samples = [
        _by_device(generator.generate_tick((datetime(2026, 12, 1, 9, 0, tzinfo=WIB_TZ) + timedelta(minutes=m)).astimezone(timezone.utc)))
        for m in range(60)
    ]
    assert any(s["FRG-PHARM-02"]["data"]["door_open"] is True for s in pharm_weekday_samples)
    assert any(s["FRG-PHARM-02"]["data"]["temp_c"] > 8.0 for s in pharm_weekday_samples)
    assert all(2.0 <= s["FRG-PHARM-02"]["data"]["temp_c"] <= 8.0 for s in sun_night_samples)

    # Weekend daytime should not trigger weekday distribution door-open excursions
    sun_day_samples = [
        _by_device(generator.generate_tick((datetime(2026, 12, 6, 9, 0, tzinfo=WIB_TZ) + timedelta(minutes=m)).astimezone(timezone.utc)))
        for m in range(30)
    ]
    assert all(s["FRG-PHARM-02"]["data"]["door_open"] is False for s in sun_day_samples)

    # ZONE-LAB afternoon (13:00-15:00 WIB): UPS-LAB-01 spike & on_battery drives FRG-LAB-01 > 8.0 C
    lab_samples = [
        _by_device(generator.generate_tick((datetime(2026, 12, 1, 13, 0, tzinfo=WIB_TZ) + timedelta(minutes=m)).astimezone(timezone.utc)))
        for m in range(60)
    ]
    assert any(s["UPS-LAB-01"]["data"]["load_pct"] >= 80.0 for s in lab_samples)
    assert any(s["UPS-LAB-01"]["data"]["on_battery"] is True for s in lab_samples)
    assert any(
        s["UPS-LAB-01"]["data"]["on_battery"] is True
        and s["FRG-LAB-01"]["data"]["temp_c"] > 8.0
        and s["FRG-LAB-01"]["data"]["door_open"] is False
        for s in lab_samples
    )


def test_anomaly_injector_is_mutually_exclusive_no_is_dirty_and_matches_dq_reconciliation() -> None:
    generator = HospitalTelemetryGenerator(devices=DEFAULT_DEVICE_CATALOG, seed=42)
    injector = AnomalyInjector(
        rates=AnomalyRates(
            null_value=0.05,
            out_of_range=0.05,
            duplicate=0.05,
            inconsistent_format=0.05,
        ),
        seed=99,
    )

    emitted: list[dict] = []
    manifest_totals: dict[tuple[int, str], int] = {}

    start_utc = datetime(2026, 12, 5, 5, 50, 0, tzinfo=timezone.utc)
    for step in range(120):
        tick_readings = generator.generate_tick(start_utc + timedelta(seconds=step * 10))
        injected_batch = injector.process_batch(tick_readings)
        emitted.extend(injected_batch.readings)
        for key, count in injected_batch.manifest_deltas.items():
            manifest_totals[key] = manifest_totals.get(key, 0) + count

    for reading in emitted:
        assert "is_dirty" not in reading
        assert "dirty_type" not in reading

    injected_by_type = {kind: 0 for kind in ALL_ANOMALY_TYPES}
    for (_, anomaly_type), count in manifest_totals.items():
        injected_by_type[anomaly_type] += count
    for kind in ALL_ANOMALY_TYPES:
        assert injected_by_type[kind] > 0

    manifest_entries = [
        {"time_key": time_key, "anomaly_type": anomaly_type, "injected_count": count}
        for (time_key, anomaly_type), count in manifest_totals.items()
    ]

    dq_result = run_dq_pipeline(emitted)
    reports = reconcile_hourly_dq(dq_result, manifest_entries)

    assert dq_result.total_caught == sum(injected_by_type.values())
    assert len(reports) >= 8
    for report in reports:
        assert report.caught_count == report.injected_count
        if report.injected_count > 0:
            assert report.detection_rate_pct == 100.0


class _RecordingProducer:
    def __init__(self) -> None:
        self.messages: list[tuple[str, bytes | None, bytes]] = []

    def produce(self, topic: str, key: bytes | None, value: bytes) -> None:
        self.messages.append((topic, key, value))


def test_bridge_forwards_raw_telemetry_unchanged_with_device_id_partition_key() -> None:
    producer = _RecordingProducer()
    bridge = MqttToKafkaBridge(
        producer=producer,
        target_topic="hospital.telemetry.raw",
        topic_prefix="hospital/",
    )

    clean_bytes = json.dumps(
        {
            "device_id": "FRG-PHARM-02",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD02",
            "timestamp": "2026-12-05T03:00:00Z",
            "data": {"temp_c": 9.4, "door_open": True},
        }
    ).encode("utf-8")

    # Anomalous TelemetryReading (inconsistent_format + null_value) must be forwarded byte-for-byte
    anomalous_bytes = json.dumps(
        {
            "device_id": None,
            "device_type": "Medicine_Fridge",
            "location_id": "LOC-LAB-COLD01",
            "timestamp": "2026/12/05 03:00:01",
            "data": {"temp_c": None, "door_open": "true"},
        }
    ).encode("utf-8")

    malformed_bytes = b"{not-valid-json"

    assert bridge.forward_message("hospital/ZONE-PHARM/medicine_fridge/FRG-PHARM-02", clean_bytes) is True
    assert bridge.forward_message("hospital/ZONE-LAB/medicine_fridge/FRG-LAB-01", anomalous_bytes) is True
    assert bridge.forward_message("hospital/ZONE-ICU/critical_room/ICU-R01", malformed_bytes) is True
    assert bridge.forward_message("healthcheck/ping", b"ok") is False
    assert bridge.forward_message("hospital/ZONE-ICU/critical_room/ICU-R01", b"") is False

    assert producer.messages == [
        ("hospital.telemetry.raw", b"FRG-PHARM-02", clean_bytes),
        ("hospital.telemetry.raw", b"FRG-LAB-01", anomalous_bytes),
        ("hospital.telemetry.raw", b"ICU-R01", malformed_bytes),
    ]
    assert extract_device_id("hospital/ZONE-OK/ups_unit/UPS-OK-01", b"{}") == "UPS-OK-01"

    # Custom topic prefix must also extract fallback device_id cleanly
    custom_producer = _RecordingProducer()
    custom_bridge = MqttToKafkaBridge(
        producer=custom_producer,
        target_topic="hospital.telemetry.raw",
        topic_prefix="ward/",
    )
    assert custom_bridge.forward_message("ward/ZONE-OK/ups_unit/UPS-OK-01", malformed_bytes) is True
    assert custom_producer.messages == [("hospital.telemetry.raw", b"UPS-OK-01", malformed_bytes)]


class _KafkaMessage:
    def __init__(self, topic: str, partition: int, offset: int, value: bytes) -> None:
        self._topic = topic
        self._partition = partition
        self._offset = offset
        self._value = value

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def value(self) -> bytes:
        return self._value


class _RecordingCollection:
    def __init__(self) -> None:
        self.documents: list[dict] = []

    def insert_many(self, documents: list[dict], *, ordered: bool) -> Any:
        assert ordered is False
        self.documents.extend(documents)
        return type("InsertResult", (), {"inserted_ids": [doc["_id"] for doc in documents]})()


class _IdempotentCollection(_RecordingCollection):
    def insert_many(self, documents: list[dict], *, ordered: bool) -> Any:
        assert ordered is False
        existing_ids = {doc["_id"] for doc in self.documents}
        duplicates = [doc for doc in documents if doc["_id"] in existing_ids]
        self.documents.extend(doc for doc in documents if doc["_id"] not in existing_ids)
        if duplicates:
            raise BulkWriteError(
                {
                    "writeErrors": [{"code": 11000}],
                    "writeConcernErrors": [],
                    "nInserted": len(documents) - len(duplicates),
                }
            )
        return type("InsertResult", (), {"inserted_ids": [doc["_id"] for doc in documents]})()


def test_raw_sink_preserves_anomalous_reading_and_adds_utc_kafka_provenance() -> None:
    reading = {
        "device_id": None,
        "device_type": "Medicine_Fridge",
        "location_id": "LOC-LAB-COLD01",
        "timestamp": "2026/12/05 03:00:01",
        "data": {"temp_c": None, "door_open": "true"},
    }
    message = _KafkaMessage(
        "hospital.telemetry.raw",
        2,
        17,
        json.dumps(reading, separators=(",", ":")).encode(),
    )
    ingested_at = datetime(2026, 12, 5, 6, 0, tzinfo=timezone.utc)

    document = build_raw_document(message, ingested_at=ingested_at)

    assert {key: document[key] for key in reading} == reading
    assert document["ingested_at"] == ingested_at
    assert document["ingested_at"].utcoffset() == timedelta(0)
    assert document["kafka_topic"] == message.topic()
    assert document["kafka_partition"] == message.partition()
    assert document["kafka_offset"] == message.offset()
    assert document["_id"] == "hospital.telemetry.raw:2:17"


def test_raw_sink_batches_messages_and_retains_non_json_bytes() -> None:
    collection = _RecordingCollection()
    sink = MongoRawSink(collection)
    messages = [
        _KafkaMessage("hospital.telemetry.raw", 0, 1, b'{"device_id":"ICU-R01"}'),
        _KafkaMessage("hospital.telemetry.raw", 0, 2, b"{not-valid-json"),
    ]

    assert sink.flush(messages) == 2
    assert len(collection.documents) == 2
    assert collection.documents[0]["device_id"] == "ICU-R01"
    assert collection.documents[1]["raw_payload"] == b"{not-valid-json"
    assert collection.documents[1]["kafka_offset"] == 2


def test_raw_sink_keeps_duplicate_readings_as_distinct_kafka_records_and_retries_idempotently() -> None:
    collection = _IdempotentCollection()
    sink = MongoRawSink(collection)
    duplicate_payload = b'{"device_id":"FRG-LAB-01","data":{"temp_c":9.4}}'
    messages = [
        _KafkaMessage("hospital.telemetry.raw", 1, 21, b'{"device_id":null,"data":{"temp_c":null}}'),
        _KafkaMessage("hospital.telemetry.raw", 1, 22, b'{"device_id":"FRG-LAB-01","data":{"temp_c":99}}'),
        _KafkaMessage("hospital.telemetry.raw", 1, 23, duplicate_payload),
        _KafkaMessage("hospital.telemetry.raw", 1, 24, duplicate_payload),
    ]

    assert sink.flush(messages) == 4
    assert sink.flush(messages) == 0
    assert len(collection.documents) == 4
    assert [doc["kafka_offset"] for doc in collection.documents] == [21, 22, 23, 24]
    assert collection.documents[0]["data"]["temp_c"] is None
    assert collection.documents[1]["data"]["temp_c"] == 99
    assert collection.documents[2]["data"] == collection.documents[3]["data"]


def test_raw_sink_commits_only_the_next_offset_for_each_persisted_partition() -> None:
    class _RecordingConsumer:
        def __init__(self) -> None:
            self.offsets: list[Any] = []

        def commit(self, *, offsets: list[Any], asynchronous: bool) -> list:
            assert asynchronous is False
            self.offsets = offsets
            return []

    consumer = _RecordingConsumer()
    messages = [
        _KafkaMessage("hospital.telemetry.raw", 0, 10, b"{}"),
        _KafkaMessage("hospital.telemetry.raw", 0, 11, b"{}"),
        _KafkaMessage("hospital.telemetry.raw", 2, 4, b"{}"),
    ]

    _commit_batch(consumer, messages)

    assert {
        (offset.topic, offset.partition, offset.offset)
        for offset in consumer.offsets
    } == {
        ("hospital.telemetry.raw", 0, 12),
        ("hospital.telemetry.raw", 2, 5),
    }


def test_subsecond_ticks_preserve_uniqueness_through_anomaly_injection_and_dq() -> None:
    generator = HospitalTelemetryGenerator(devices=DEFAULT_DEVICE_CATALOG, seed=7)
    injector = AnomalyInjector(
        rates=AnomalyRates(
            null_value=0.05,
            out_of_range=0.05,
            duplicate=0.05,
            inconsistent_format=0.10,
        ),
        seed=11,
    )

    base = datetime(2026, 12, 5, 6, 0, 0, tzinfo=timezone.utc)
    emitted: list[dict] = []
    manifest_totals: dict[tuple[int, str], int] = {}

    # 10 ticks spaced 250ms apart within a few seconds
    for step in range(10):
        tick = generator.generate_tick(base + timedelta(milliseconds=step * 250))
        batch = injector.process_batch(tick)
        emitted.extend(batch.readings)
        for key, count in batch.manifest_deltas.items():
            manifest_totals[key] = manifest_totals.get(key, 0) + count

    manifest_entries = [
        {"time_key": time_key, "anomaly_type": anomaly_type, "injected_count": count}
        for (time_key, anomaly_type), count in manifest_totals.items()
    ]
    dq_result = run_dq_pipeline(emitted)
    reports = reconcile_hourly_dq(dq_result, manifest_entries)

    assert dq_result.total_caught == sum(manifest_totals.values())
    for report in reports:
        assert report.caught_count == report.injected_count

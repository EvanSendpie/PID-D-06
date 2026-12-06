"""Deterministic 7-day historical TelemetryReading backfill generator and idempotent MongoDB loader."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import os
from typing import Any, Mapping

from src.etl.domain import DeviceMetadata
from src.etl.dq import AnomalyType, _ensure_utc
from src.simulator.anomaly import AnomalyInjector, AnomalyRates, wib_time_key_to_hour_start_utc
from src.simulator.telemetry import HospitalTelemetryGenerator


@dataclass(frozen=True)
class BackfillConfig:
    """Configuration for deterministic historical backfill (ADR-0002)."""

    seed: int = 42
    days: int = 7
    interval_sec: int = 60
    rates: AnomalyRates = field(default_factory=AnomalyRates.from_env)

    def __post_init__(self) -> None:
        if self.days <= 0:
            raise ValueError(f"BACKFILL_DAYS must be > 0, got {self.days}")
        if self.interval_sec <= 0:
            raise ValueError(f"BACKFILL_INTERVAL_SEC must be > 0, got {self.interval_sec}")

    @classmethod
    def from_env(cls) -> "BackfillConfig":
        return cls(
            seed=int(os.getenv("BACKFILL_SEED", "42")),
            days=int(os.getenv("BACKFILL_DAYS", "7")),
            interval_sec=int(os.getenv("BACKFILL_INTERVAL_SEC", "60")),
            rates=AnomalyRates.from_env(),
        )


@dataclass(frozen=True)
class BackfillBatchResult:
    """Deterministic raw TelemetryReading documents and hourly ground-truth manifest counts."""

    documents: list[dict[str, Any]]
    manifest_deltas: dict[tuple[int, AnomalyType], int]
    start_utc: datetime
    end_utc: datetime


@dataclass(frozen=True)
class BackfillMongoSummary:
    """Result of idempotent backfill check/write against MongoDB."""

    skipped: bool
    inserted_docs: int
    manifest_entries: int
    start_utc: datetime
    end_utc: datetime


def _default_end_utc() -> datetime:
    now = datetime.now(timezone.utc)
    return now.replace(second=0, microsecond=0)


def generate_backfill_data(
    *,
    config: BackfillConfig | None = None,
    devices: Mapping[str, DeviceMetadata] | None = None,
    end_ts: datetime | None = None,
) -> BackfillBatchResult:
    """Generate deterministic historical TelemetryReading documents and DQ manifest counts."""
    cfg = config or BackfillConfig.from_env()
    end_utc = _ensure_utc(end_ts) if end_ts is not None else _default_end_utc()
    start_utc = end_utc - timedelta(days=cfg.days)
    total_ticks = (cfg.days * 86400) // cfg.interval_sec

    generator = HospitalTelemetryGenerator(devices=devices, seed=cfg.seed)
    injector = AnomalyInjector(rates=cfg.rates, seed=cfg.seed)

    documents: list[dict[str, Any]] = []
    manifest_deltas: dict[tuple[int, AnomalyType], int] = {}

    for tick_idx in range(total_ticks):
        tick_ts = start_utc + timedelta(seconds=tick_idx * cfg.interval_sec)
        clean_tick = generator.generate_tick(tick_ts)
        injected = injector.process_batch(clean_tick)

        for sub_idx, raw_doc in enumerate(injected.readings):
            doc = dict(raw_doc)
            dev_id = doc.get("device_id") or "unknown"
            doc["_id"] = f"backfill:{dev_id}:{tick_idx}:{sub_idx}"
            doc["ingested_at"] = tick_ts
            doc["source"] = "backfill"
            documents.append(doc)

        for key, count in injected.manifest_deltas.items():
            manifest_deltas[key] = manifest_deltas.get(key, 0) + count

    return BackfillBatchResult(
        documents=documents,
        manifest_deltas=manifest_deltas,
        start_utc=start_utc,
        end_utc=end_utc,
    )


def ensure_backfill_in_mongo(
    raw_collection: Any,
    manifest_collection: Any,
    *,
    config: BackfillConfig | None = None,
    devices: Mapping[str, DeviceMetadata] | None = None,
    end_ts: datetime | None = None,
    chunk_size: int = 5000,
) -> BackfillMongoSummary:
    """Idempotently populate 7-day backfill documents and manifest into MongoDB if absent."""
    cfg = config or BackfillConfig.from_env()
    end_utc = _ensure_utc(end_ts) if end_ts is not None else _default_end_utc()
    start_utc = end_utc - timedelta(days=cfg.days)

    if raw_collection.count_documents({"source": "backfill"}, limit=1) > 0:
        expected_base_docs = ((cfg.days * 86400) // cfg.interval_sec) * (
            len(devices) if devices is not None else 20
        )
        existing_docs = raw_collection.count_documents({"source": "backfill"})
        has_manifest = manifest_collection.count_documents({"source": "backfill"}, limit=1) > 0
        if existing_docs >= expected_base_docs and has_manifest:
            return BackfillMongoSummary(
                skipped=True,
                inserted_docs=0,
                manifest_entries=0,
                start_utc=start_utc,
                end_utc=end_utc,
            )

    batch = generate_backfill_data(config=cfg, devices=devices, end_ts=end_utc)
    inserted_docs = 0

    for idx in range(0, len(batch.documents), chunk_size):
        chunk = batch.documents[idx : idx + chunk_size]
        try:
            res = raw_collection.insert_many(chunk, ordered=False)
            inserted_docs += len(res.inserted_ids)
        except Exception as exc:  # noqa: BLE001 - handle BulkWriteError for duplicate _id idempotency
            details = getattr(exc, "details", None)
            if not isinstance(details, Mapping):
                raise
            write_errors = details.get("writeErrors", [])
            non_dup = [err for err in write_errors if err.get("code") != 11000]
            if non_dup:
                raise
            inserted_docs += int(details.get("nInserted", 0))

    manifest_entries = 0
    if batch.manifest_deltas:
        from pymongo import UpdateOne

        now_utc = datetime.now(timezone.utc)
        ops = []
        for (time_key, anomaly_type), count in sorted(batch.manifest_deltas.items()):
            ops.append(
                UpdateOne(
                    {
                        "time_key": int(time_key),
                        "anomaly_type": str(anomaly_type),
                        "source": "backfill",
                    },
                    {
                        "$set": {
                            "injected_count": int(count),
                            "hour_start_utc": wib_time_key_to_hour_start_utc(time_key),
                            "updated_at": now_utc,
                        },
                        "$setOnInsert": {"created_at": now_utc},
                    },
                    upsert=True,
                )
            )
        manifest_collection.bulk_write(ops, ordered=False)
        manifest_entries = len(ops)

    return BackfillMongoSummary(
        skipped=False,
        inserted_docs=inserted_docs,
        manifest_entries=manifest_entries,
        start_utc=start_utc,
        end_utc=end_utc,
    )

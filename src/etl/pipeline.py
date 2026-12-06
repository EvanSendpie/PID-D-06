"""Shared MongoDB -> Pandas/Domain -> PostgreSQL Star Schema ETL runner (ADR-0008, ADR-0009)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
import gc
import logging
import os
from pathlib import Path
import pickle
import re
import time as time_mod
from typing import Any, Iterable, Literal, Mapping

from src.etl.dq import (
    CleanTelemetryReading,
    DQResult,
    WIB_TZ,
    _ensure_utc,
    _normalize_timestamp,
    run_dq_pipeline,
    to_wib_time_key,
)
from src.etl.star_schema import (
    MasterCatalogSnapshot,
    PostgresStarSchemaWriter,
    StarSchemaLoadSummary,
    StarSchemaPayload,
    _sort_clean_readings,
    build_alerts_and_compliance_rows,
    build_dim_time_rows,
    build_dimension_payload,
    build_dq_report_and_quarantine_rows,
    build_hourly_readings_rows,
    build_star_schema_payload,
    load_master_snapshot_from_mysql,
)
from src.simulator.manifest_store import build_mongo_uri

logger = logging.getLogger("hospital.etl.pipeline")


@dataclass(frozen=True)
class EtlWindow:
    """Resolved UTC execution window [window_start_utc, window_end_utc) for batch ETL."""

    window_start_utc: datetime
    window_end_utc: datetime
    run_mode: Literal["scheduled", "manual", "custom"]


def _parse_utc_dt(value: Any) -> datetime:
    if isinstance(value, datetime):
        return _ensure_utc(value)
    parsed, _ = _normalize_timestamp(value)
    if parsed is None:
        raise ValueError(f"Invalid UTC timestamp for ETL window: {value!r}")
    return parsed


def resolve_etl_window(
    *,
    run_type: str | None = None,
    data_interval_start: datetime | None = None,
    data_interval_end: datetime | None = None,
    logical_date: datetime | None = None,
    conf: Mapping[str, Any] | None = None,
    now_utc: datetime | None = None,
) -> EtlWindow:
    """Resolve ETL window for Airflow @hourly scheduled runs or mid-hour manual triggers."""
    if conf and conf.get("window_start_utc") is not None and conf.get("window_end_utc") is not None:
        start_utc = _parse_utc_dt(conf["window_start_utc"])
        end_utc = _parse_utc_dt(conf["window_end_utc"])
        if end_utc <= start_utc:
            raise ValueError(
                f"window_end_utc ({end_utc.isoformat()}) must be > window_start_utc ({start_utc.isoformat()})"
            )
        return EtlWindow(window_start_utc=start_utc, window_end_utc=end_utc, run_mode="custom")

    normalized_run_type = (run_type or "").strip().lower()
    if (
        normalized_run_type != "manual"
        and data_interval_start is not None
        and data_interval_end is not None
    ):
        dis = _ensure_utc(data_interval_start)
        die = _ensure_utc(data_interval_end)
        if die > dis:
            return EtlWindow(window_start_utc=dis, window_end_utc=die, run_mode="scheduled")

    anchor = (
        _ensure_utc(logical_date)
        if logical_date is not None
        else (_ensure_utc(now_utc) if now_utc is not None else datetime.now(timezone.utc))
    )
    hour_start = anchor.replace(minute=0, second=0, microsecond=0)
    if anchor <= hour_start:
        hour_start = anchor - timedelta(hours=1)
    return EtlWindow(window_start_utc=hour_start, window_end_utc=anchor, run_mode="manual")


def _wib_dates_in_range(start_utc: datetime, end_utc: datetime) -> list[date]:
    start_wib = _ensure_utc(start_utc).astimezone(WIB_TZ).date()
    end_inclusive = (_ensure_utc(end_utc) - timedelta(microseconds=1)).astimezone(WIB_TZ).date()
    if end_inclusive < start_wib:
        end_inclusive = start_wib
    dates: list[date] = []
    cur = start_wib
    while cur <= end_inclusive:
        dates.append(cur)
        cur += timedelta(days=1)
    return dates


def _wib_hour_keys_in_range(start_utc: datetime, end_utc: datetime) -> list[int]:
    start_floor = _ensure_utc(start_utc).replace(minute=0, second=0, microsecond=0)
    end_inclusive = (_ensure_utc(end_utc) - timedelta(microseconds=1)).replace(
        minute=0, second=0, microsecond=0
    )
    if end_inclusive < start_floor:
        return [to_wib_time_key(start_floor)]
    keys: list[int] = []
    cur = start_floor
    while cur <= end_inclusive:
        keys.append(to_wib_time_key(cur))
        cur += timedelta(hours=1)
    return keys


def _compute_window_bounds(
    start_utc: datetime, end_utc: datetime
) -> tuple[list[date], list[int], datetime]:
    target_dates = _wib_dates_in_range(start_utc, end_utc)
    target_hours = _wib_hour_keys_in_range(start_utc, end_utc)
    earliest_wib_date = target_dates[0] - timedelta(days=1)
    carry_over_start_utc = datetime.combine(earliest_wib_date, time(0, 0, 0), tzinfo=WIB_TZ).astimezone(
        timezone.utc
    )
    return target_dates, target_hours, carry_over_start_utc


def _iter_filtered_raw_readings(
    raw_docs: Iterable[dict[str, Any]],
    *,
    carry_over_start_utc: datetime,
    end_utc: datetime,
    raw_counts_out: dict[tuple[int, str], int] | None = None,
) -> Iterable[dict[str, Any]]:
    """Stream-filter raw docs to [carry_over_start_utc, end_utc) and optionally count per (time_key, device_id)."""
    for doc in raw_docs:
        event_ts, _ = _normalize_timestamp(doc.get("timestamp"))
        if event_ts is not None:
            if event_ts < carry_over_start_utc or event_ts >= end_utc:
                continue
            cleaned_doc = dict(doc)
            cleaned_doc.pop("ingested_at", None)
            selected = cleaned_doc
        else:
            ingested_ts, _ = _normalize_timestamp(doc.get("ingested_at"))
            if ingested_ts is not None and (ingested_ts < carry_over_start_utc or ingested_ts >= end_utc):
                continue
            selected = dict(doc)

        if raw_counts_out is not None:
            dev_id = selected.get("device_id")
            if isinstance(dev_id, str) and dev_id.strip():
                ts_val = event_ts
                if ts_val is not None:
                    key = (to_wib_time_key(ts_val), dev_id.strip())
                    raw_counts_out[key] = raw_counts_out.get(key, 0) + 1

        yield selected


def _pack_clean_reading(r: CleanTelemetryReading) -> tuple[Any, ...]:
    d = r.data
    if r.device_type == "medicine_fridge":
        metrics: tuple[Any, ...] = (float(d["temp_c"]), bool(d["door_open"]))
    elif r.device_type == "critical_room":
        metrics = (float(d["temp_c"]), float(d["humidity_pct"]), float(d["pressure_pa"]))
    else:
        metrics = (float(d["load_pct"]), float(d["battery_pct"]), bool(d["on_battery"]))
    return (
        r.event_ts.timestamp(),
        0 if r.device_type == "ups_unit" else 1,
        r.device_id,
        r.device_type,
        r.location_id,
        metrics,
    )


def _unpack_clean_reading(packed: tuple[Any, ...]) -> CleanTelemetryReading:
    ts_epoch, _prio, device_id, device_type, location_id, metrics = packed
    if device_type == "medicine_fridge":
        data: dict[str, Any] = {"temp_c": metrics[0], "door_open": metrics[1]}
    elif device_type == "critical_room":
        data = {"temp_c": metrics[0], "humidity_pct": metrics[1], "pressure_pa": metrics[2]}
    else:
        data = {"load_pct": metrics[0], "battery_pct": metrics[1], "on_battery": metrics[2]}
    return CleanTelemetryReading(
        device_id=device_id,
        device_type=device_type,
        location_id=location_id,
        event_ts=datetime.fromtimestamp(ts_epoch, tz=timezone.utc),
        data=data,
    )


def _open_mongo_cursors(
    *,
    carry_over_start_utc: datetime,
    end_utc: datetime,
    target_hours: list[int],
    raw_collection: Any | None = None,
    manifest_collection: Any | None = None,
) -> tuple[Any | None, Any, Any]:
    mongo_client = None
    if raw_collection is None or manifest_collection is None:
        from pymongo import MongoClient

        mongo_client = MongoClient(build_mongo_uri(), serverSelectionTimeoutMS=5000)
        db = mongo_client[os.getenv("MONGO_DATABASE", "hospital_raw")]
        if raw_collection is None:
            raw_collection = db[os.getenv("MONGO_RAW_COLLECTION", "telemetry_raw")]
        if manifest_collection is None:
            manifest_collection = db[os.getenv("MONGO_MANIFEST_COLLECTION", "dq_injection_manifest")]

    raw_cursor = raw_collection.find(
        {
            "ingested_at": {
                "$gte": carry_over_start_utc - timedelta(minutes=5),
                "$lte": end_utc + timedelta(minutes=5),
            }
        },
        {"_id": 0, "source": 0, "kafka_topic": 0, "kafka_partition": 0, "kafka_offset": 0},
    )
    if hasattr(raw_cursor, "batch_size"):
        raw_cursor = raw_cursor.batch_size(2000)

    manifest_cursor = manifest_collection.find(
        {"time_key": {"$in": target_hours}},
        {"_id": 0, "time_key": 1, "anomaly_type": 1, "injected_count": 1, "hour_start_utc": 1},
    )
    return mongo_client, raw_cursor, manifest_cursor


def _stream_dq_and_manifest(
    *,
    carry_over_start_utc: datetime,
    end_utc: datetime,
    target_hours: list[int],
    physical_bounds: Any,
    raw_collection: Any | None = None,
    manifest_collection: Any | None = None,
) -> tuple[DQResult, list[tuple[Any, ...]], dict[tuple[int, str], int], list[dict[str, Any]]]:
    mongo_client = None
    try:
        mongo_client, raw_cursor, manifest_cursor = _open_mongo_cursors(
            carry_over_start_utc=carry_over_start_utc,
            end_utc=end_utc,
            target_hours=target_hours,
            raw_collection=raw_collection,
            manifest_collection=manifest_collection,
        )
        raw_counts: dict[tuple[int, str], int] = {}
        compact_clean: list[tuple[Any, ...]] = []
        dq_result = run_dq_pipeline(
            _iter_filtered_raw_readings(
                raw_cursor,
                carry_over_start_utc=carry_over_start_utc,
                end_utc=end_utc,
                raw_counts_out=raw_counts,
            ),
            physical_bounds=physical_bounds,
            source_pipeline="batch_etl",
            clean_sink=lambda r: compact_clean.append(_pack_clean_reading(r)),
        )
        return dq_result, compact_clean, raw_counts, list(manifest_cursor)
    finally:
        if mongo_client is not None:
            mongo_client.close()


def _fetch_raw_and_manifest(
    *,
    carry_over_start_utc: datetime,
    end_utc: datetime,
    target_hours: list[int],
    raw_collection: Any | None = None,
    manifest_collection: Any | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    mongo_client = None
    try:
        mongo_client, raw_cursor, manifest_cursor = _open_mongo_cursors(
            carry_over_start_utc=carry_over_start_utc,
            end_utc=end_utc,
            target_hours=target_hours,
            raw_collection=raw_collection,
            manifest_collection=manifest_collection,
        )
        raw_readings = list(
            _iter_filtered_raw_readings(
                raw_cursor,
                carry_over_start_utc=carry_over_start_utc,
                end_utc=end_utc,
            )
        )
        return raw_readings, list(manifest_cursor)
    finally:
        if mongo_client is not None:
            mongo_client.close()


def _write_stage_payload(
    writer: Any | None,
    *,
    dim_times: list[dict[str, Any]] | None = None,
    fact_reading_hourly: list[dict[str, Any]] | None = None,
    fact_alerts: list[dict[str, Any]] | None = None,
    fact_cold_chain_daily: list[dict[str, Any]] | None = None,
    fact_dq_report: list[dict[str, Any]] | None = None,
    dq_quarantine: list[dict[str, Any]] | None = None,
) -> StarSchemaLoadSummary:
    payload = StarSchemaPayload(
        dim_locations=[],
        dim_devices=[],
        dim_times=dim_times or [],
        dim_alert_types=[],
        fact_reading_hourly=fact_reading_hourly or [],
        fact_alerts=fact_alerts or [],
        fact_cold_chain_daily=fact_cold_chain_daily or [],
        fact_dq_report=fact_dq_report or [],
        dq_quarantine=dq_quarantine or [],
    )
    pg_writer = writer if writer is not None else PostgresStarSchemaWriter()
    return pg_writer.write(payload)


def _staging_file_path(run_key: str, staging_dir: str | Path | None = None) -> Path:
    base_dir = Path(staging_dir) if staging_dir is not None else Path(
        os.getenv("ETL_STAGING_DIR", "/tmp/hospital_etl_staging")
    )
    base_dir.mkdir(parents=True, exist_ok=True)
    safe_key = re.sub(r"[^A-Za-z0-9_.-]+", "_", run_key).strip("_") or "default_run"
    return base_dir / f"{safe_key}.pkl"


def _clean_staging_file_path(state_path: Path) -> Path:
    return state_path.with_suffix(".clean.pkl")


def _save_stage_state(path: Path, state: Any) -> None:
    tmp_path = path.with_suffix(".pkl.tmp")
    with tmp_path.open("wb") as fh:
        pickler = pickle.Pickler(fh, protocol=pickle.HIGHEST_PROTOCOL)
        pickler.fast = True
        pickler.dump(state)
    tmp_path.replace(path)


def _load_stage_state(path: Path) -> Any:
    with path.open("rb") as fh:
        return pickle.load(fh)


def _prune_old_staging_files(base_dir: Path, max_age_hours: float = 24.0) -> None:
    cutoff = time_mod.time() - (max_age_hours * 3600.0)
    for item in base_dir.glob("*.pkl"):
        try:
            if item.stat().st_mtime < cutoff:
                item.unlink(missing_ok=True)
        except OSError:
            pass


def stage_1_sync_mysql_dimensions(
    window: EtlWindow,
    *,
    run_key: str,
    staging_dir: str | Path | None = None,
    master: MasterCatalogSnapshot | None = None,
    writer: Any | None = None,
) -> dict[str, Any]:
    """Stage 1 (Airflow): sync MySQL master dimensions and WIB dim_time to dw.*."""
    start_utc = _ensure_utc(window.window_start_utc)
    end_utc = _ensure_utc(window.window_end_utc)
    snapshot = master if master is not None else load_master_snapshot_from_mysql()
    target_dates, target_hours, carry_over_start_utc = _compute_window_bounds(start_utc, end_utc)

    end_inclusive = end_utc - timedelta(microseconds=1)
    dim_payload = build_dimension_payload(snapshot, carry_over_start_utc, end_inclusive)
    pg_writer = writer if writer is not None else PostgresStarSchemaWriter()
    summary = pg_writer.write(dim_payload)

    state_path = _staging_file_path(run_key, staging_dir)
    _save_stage_state(
        state_path,
        {
            "window": EtlWindow(start_utc, end_utc, window.run_mode),
            "master": snapshot,
            "target_dates": target_dates,
            "target_hours": target_hours,
            "carry_over_start_utc": carry_over_start_utc,
            "valid_time_keys": {row["time_key"] for row in dim_payload.dim_times},
        },
    )
    logger.info(
        "Stage 1 synced MySQL dimensions for %s [%s -> %s): locations=%d devices=%d times=%d",
        window.run_mode,
        start_utc.isoformat(),
        end_utc.isoformat(),
        summary.dim_locations,
        summary.dim_devices,
        summary.dim_times,
    )
    return {
        "run_mode": window.run_mode,
        "window_start_utc": start_utc.isoformat(),
        "window_end_utc": end_utc.isoformat(),
        "dim_locations": summary.dim_locations,
        "dim_devices": summary.dim_devices,
        "dim_times": summary.dim_times,
        "dim_alert_types": summary.dim_alert_types,
    }


def stage_2_extract_and_clean_mongodb(
    *,
    run_key: str,
    staging_dir: str | Path | None = None,
    raw_collection: Any | None = None,
    manifest_collection: Any | None = None,
) -> dict[str, Any]:
    """Stage 2 (Airflow): extract MongoDB raw + manifest with carry-over and run 4-stage DQ."""
    state_path = _staging_file_path(run_key, staging_dir)
    state = _load_stage_state(state_path)
    window: EtlWindow = state["window"]
    snapshot: MasterCatalogSnapshot = state["master"]
    target_hours: list[int] = state["target_hours"]
    carry_over_start_utc: datetime = state["carry_over_start_utc"]

    dq_result, compact_clean, raw_counts_by_hour_device, manifest_entries = _stream_dq_and_manifest(
        carry_over_start_utc=carry_over_start_utc,
        end_utc=window.window_end_utc,
        target_hours=target_hours,
        physical_bounds=snapshot.physical_bounds,
        raw_collection=raw_collection,
        manifest_collection=manifest_collection,
    )

    compact_clean.sort(key=lambda item: (item[0], item[1], item[2]))
    gc.collect()

    timestamps: list[datetime] = [carry_over_start_utc, window.window_end_utc - timedelta(microseconds=1)]
    if compact_clean:
        timestamps.append(datetime.fromtimestamp(compact_clean[0][0], tz=timezone.utc))
        timestamps.append(datetime.fromtimestamp(compact_clean[-1][0], tz=timezone.utc))
    timestamps.extend(q.event_ts for q in dq_result.quarantined_readings if q.event_ts is not None)
    dim_times = build_dim_time_rows(min(timestamps), max(timestamps))

    target_hour_set = set(target_hours)
    target_clean = [
        _unpack_clean_reading(item)
        for item in compact_clean
        if to_wib_time_key(datetime.fromtimestamp(item[0], tz=timezone.utc)) in target_hour_set
    ]
    clean_count = len(compact_clean)

    _save_stage_state(_clean_staging_file_path(state_path), compact_clean)
    del compact_clean
    gc.collect()

    state.update(
        {
            "raw_counts_by_hour_device": raw_counts_by_hour_device,
            "target_clean": target_clean,
            "dq_result": dq_result,
            "manifest_entries": manifest_entries,
            "dim_times": dim_times,
            "valid_time_keys": {row["time_key"] for row in dim_times},
        }
    )
    _save_stage_state(state_path, state)

    logger.info(
        "Stage 2 extracted raw=%d clean=%d quarantined=%d deduplicated=%d normalized=%d",
        dq_result.total_raw_readings,
        clean_count,
        len(dq_result.quarantined_readings),
        dq_result.deduplicated_count,
        dq_result.normalized_count,
    )
    return {
        "total_raw_readings": dq_result.total_raw_readings,
        "clean_readings": clean_count,
        "quarantined_readings": len(dq_result.quarantined_readings),
        "deduplicated_count": dq_result.deduplicated_count,
        "normalized_count": dq_result.normalized_count,
        "manifest_entries": len(manifest_entries),
    }


def stage_3_load_fact_reading_hourly(
    *,
    run_key: str,
    staging_dir: str | Path | None = None,
    writer: Any | None = None,
) -> dict[str, Any]:
    """Stage 3 (Airflow): aggregate Pandas hourly metrics and UPSERT dw.fact_reading_hourly."""
    state = _load_stage_state(_staging_file_path(run_key, staging_dir))
    hourly_rows = build_hourly_readings_rows(
        (),
        state["target_clean"],
        snapshot=state["master"],
        target_hours_keys=state["target_hours"],
        raw_counts_by_hour_device=state["raw_counts_by_hour_device"],
    )
    summary = _write_stage_payload(
        writer,
        dim_times=state["dim_times"],
        fact_reading_hourly=hourly_rows,
    )
    logger.info("Stage 3 upserted fact_reading_hourly=%d", summary.fact_reading_hourly)
    return {"fact_reading_hourly": summary.fact_reading_hourly}


def stage_4_load_alerts_and_cold_chain_daily(
    *,
    run_key: str,
    staging_dir: str | Path | None = None,
    cadence_sec: float | None = None,
    writer: Any | None = None,
) -> dict[str, Any]:
    """Stage 4 (Airflow): full WIB date re-evaluation for fact_alert & fact_cold_chain_daily (ADR-0009)."""
    state_path = _staging_file_path(run_key, staging_dir)
    state = _load_stage_state(state_path)
    compact_clean = _load_stage_state(_clean_staging_file_path(state_path))
    window: EtlWindow = state["window"]
    resolved_cadence = (
        cadence_sec if cadence_sec is not None else float(os.getenv("SIMULATOR_INTERVAL_SEC", "1.0"))
    )
    fact_alerts, fact_cold_chain_daily = build_alerts_and_compliance_rows(
        (_unpack_clean_reading(item) for item in compact_clean),
        snapshot=state["master"],
        target_dates_wib=state["target_dates"],
        evaluation_end_ts=window.window_end_utc,
        cadence_sec=resolved_cadence,
    )
    summary = _write_stage_payload(
        writer,
        dim_times=state["dim_times"],
        fact_alerts=fact_alerts,
        fact_cold_chain_daily=fact_cold_chain_daily,
    )
    logger.info(
        "Stage 4 upserted fact_alerts=%d fact_cold_chain_daily=%d",
        summary.fact_alerts,
        summary.fact_cold_chain_daily,
    )
    return {
        "fact_alerts": summary.fact_alerts,
        "fact_cold_chain_daily": summary.fact_cold_chain_daily,
    }


def stage_5_load_dq_report_and_quarantine(
    *,
    run_key: str,
    staging_dir: str | Path | None = None,
    writer: Any | None = None,
) -> dict[str, Any]:
    """Stage 5 (Airflow): UPSERT hourly dw.fact_dq_report and dw.dq_quarantine."""
    state_path = _staging_file_path(run_key, staging_dir)
    state = _load_stage_state(state_path)
    fact_dq_report, quarantine_rows = build_dq_report_and_quarantine_rows(
        state["dq_result"],
        manifest_entries=state["manifest_entries"],
        valid_time_keys=state["valid_time_keys"],
        target_hours_keys=state["target_hours"],
    )
    summary = _write_stage_payload(
        writer,
        dim_times=state["dim_times"],
        fact_dq_report=fact_dq_report,
        dq_quarantine=quarantine_rows,
    )
    _prune_old_staging_files(state_path.parent)
    logger.info(
        "Stage 5 upserted fact_dq_report=%d dq_quarantine=%d",
        summary.fact_dq_report,
        summary.dq_quarantine,
    )
    return {
        "fact_dq_report": summary.fact_dq_report,
        "dq_quarantine": summary.dq_quarantine,
    }


def run_shared_etl_window(
    window_start_utc: datetime,
    window_end_utc: datetime,
    *,
    cadence_sec: float | None = None,
    raw_collection: Any | None = None,
    manifest_collection: Any | None = None,
    master: MasterCatalogSnapshot | None = None,
    writer: PostgresStarSchemaWriter | None = None,
) -> StarSchemaLoadSummary:
    """Run the 5-stage shared ETL over [window_start_utc, window_end_utc) with ADR-0009 carry-over."""
    start_utc = _ensure_utc(window_start_utc)
    end_utc = _ensure_utc(window_end_utc)
    resolved_cadence = (
        cadence_sec if cadence_sec is not None else float(os.getenv("BACKFILL_INTERVAL_SEC", "60"))
    )

    snapshot = master if master is not None else load_master_snapshot_from_mysql()
    target_dates, target_hours, carry_over_start_utc = _compute_window_bounds(start_utc, end_utc)

    raw_readings, manifest_entries = _fetch_raw_and_manifest(
        carry_over_start_utc=carry_over_start_utc,
        end_utc=end_utc,
        target_hours=target_hours,
        raw_collection=raw_collection,
        manifest_collection=manifest_collection,
    )

    payload = build_star_schema_payload(
        raw_readings,
        manifest_entries=manifest_entries,
        master=snapshot,
        target_dates_wib=target_dates,
        target_hours_keys=target_hours,
        evaluation_end_ts=end_utc,
        cadence_sec=resolved_cadence,
    )

    pg_writer = writer if writer is not None else PostgresStarSchemaWriter()
    summary = pg_writer.write(payload)
    logger.info("Shared ETL loaded %s", summary)
    return summary

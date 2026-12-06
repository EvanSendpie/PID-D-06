"""Shared Pandas ETL & idempotent PostgreSQL Star Schema (`dw`) loader (ADR-0008, ADR-0009)."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
import os
from typing import Any, Iterable, Mapping

try:
    import pandas as pd
except ImportError:  # pragma: no cover - fallback when running in minimal venv without pandas
    pd = None  # type: ignore[assignment]

from src.etl.domain import (
    AlertRule,
    DEFAULT_ALERT_RULES,
    DEFAULT_DEVICE_CATALOG,
    DEFAULT_THRESHOLDS,
    DailyComplianceRecord,
    DeviceMetadata,
    DeviceThreshold,
    DomainEngine,
    OperationalAlertRecord,
    _is_within_normal,
    compute_daily_compliance,
)
from src.etl.dq import (
    ALL_ANOMALY_TYPES,
    CleanTelemetryReading,
    DQResult,
    DeviceType,
    HourlyDQReport,
    PhysicalBound,
    QuarantinedReading,
    WIB_TZ,
    _ensure_utc,
    reconcile_hourly_dq,
    run_dq_pipeline,
    to_wib_time_key,
)


@dataclass(frozen=True)
class ZoneLocationSeed:
    """Master location + zone metadata mirrored from MySQL into dw.dim_location."""

    location_id: str
    location_name: str
    location_type: str
    zone_id: str
    zone_name: str
    floor_number: int


@dataclass(frozen=True)
class MasterCatalogSnapshot:
    """Complete MySQL master data needed to sync all Star Schema dimensions and run ETL."""

    devices: dict[str, DeviceMetadata]
    locations: dict[str, ZoneLocationSeed]
    thresholds: dict[tuple[DeviceType, str], DeviceThreshold]
    alert_rules: tuple[AlertRule, ...]
    physical_bounds: dict[DeviceType, dict[str, PhysicalBound]]


@dataclass(frozen=True)
class StarSchemaPayload:
    """Complete transformed Star Schema dataset ready for idempotent PostgreSQL UPSERT."""

    dim_locations: list[dict[str, Any]]
    dim_devices: list[dict[str, Any]]
    dim_times: list[dict[str, Any]]
    dim_alert_types: list[dict[str, Any]]
    fact_reading_hourly: list[dict[str, Any]]
    fact_alerts: list[dict[str, Any]]
    fact_cold_chain_daily: list[dict[str, Any]]
    fact_dq_report: list[dict[str, Any]]
    dq_quarantine: list[dict[str, Any]]


@dataclass(frozen=True)
class StarSchemaLoadSummary:
    """Row counts upserted into PostgreSQL `dw` tables."""

    dim_locations: int = 0
    dim_devices: int = 0
    dim_times: int = 0
    dim_alert_types: int = 0
    fact_reading_hourly: int = 0
    fact_alerts: int = 0
    fact_cold_chain_daily: int = 0
    fact_dq_report: int = 0
    dq_quarantine: int = 0


def compute_hospital_shift(hour_wib: int) -> str:
    """Map WIB hour (0..23) to HospitalShift: Pagi (07-13), Siang (14-20), Malam (21-06)."""
    if 7 <= hour_wib <= 13:
        return "Pagi"
    if 14 <= hour_wib <= 20:
        return "Siang"
    return "Malam"


def build_default_locations_from_devices(
    devices: Mapping[str, DeviceMetadata] | None = None,
) -> dict[str, ZoneLocationSeed]:
    """Derive default Location + HospitalZone metadata when MySQL is unavailable (offline tests)."""
    catalog = devices if devices is not None else DEFAULT_DEVICE_CATALOG
    zone_names = {
        "ZONE-ICU": ("Intensive Care Unit (ICU)", 2),
        "ZONE-OK": ("Operating Theater (OK)", 3),
        "ZONE-PHARM": ("Central Pharmacy Cold Storage", 1),
        "ZONE-LAB": ("Clinical Laboratory", 1),
    }
    loc_type_by_dev = {
        "critical_room": "critical_room",
        "medicine_fridge": "cold_storage",
        "ups_unit": "ups_bay",
    }
    locations: dict[str, ZoneLocationSeed] = {}
    for dev in catalog.values():
        zone_name, floor = zone_names.get(dev.zone_id, (dev.zone_id, 1))
        locations[dev.location_id] = ZoneLocationSeed(
            location_id=dev.location_id,
            location_name=dev.location_name,
            location_type=loc_type_by_dev[dev.device_type],
            zone_id=dev.zone_id,
            zone_name=zone_name,
            floor_number=floor,
        )
    return locations


def build_default_master_snapshot() -> MasterCatalogSnapshot:
    """Offline fallback master snapshot matching MySQL seed."""
    from src.etl.dq import DEFAULT_PHYSICAL_BOUNDS

    return MasterCatalogSnapshot(
        devices=dict(DEFAULT_DEVICE_CATALOG),
        locations=build_default_locations_from_devices(DEFAULT_DEVICE_CATALOG),
        thresholds=dict(DEFAULT_THRESHOLDS),
        alert_rules=tuple(DEFAULT_ALERT_RULES),
        physical_bounds=dict(DEFAULT_PHYSICAL_BOUNDS),
    )


def build_dim_time_rows(start_utc: datetime, end_utc: datetime) -> list[dict[str, Any]]:
    """Build hourly WIB dim_time rows covering [floor_hour(start_utc), floor_hour(end_utc)]."""
    start_floor = _ensure_utc(start_utc).replace(minute=0, second=0, microsecond=0)
    end_floor = _ensure_utc(end_utc).replace(minute=0, second=0, microsecond=0)
    if end_floor < start_floor:
        return []

    rows: list[dict[str, Any]] = []
    cur = start_floor
    while cur <= end_floor:
        wib = cur.astimezone(WIB_TZ)
        dow = wib.weekday()
        rows.append(
            {
                "time_key": int(wib.strftime("%Y%m%d%H")),
                "hour_start_utc": cur,
                "hour_start_wib": wib.replace(tzinfo=None),
                "date_wib": wib.date(),
                "year_wib": wib.year,
                "month_wib": wib.month,
                "day_wib": wib.day,
                "hour_wib": wib.hour,
                "day_of_week": dow,
                "day_name": wib.strftime("%A"),
                "is_weekend": dow >= 5,
                "hospital_shift": compute_hospital_shift(wib.hour),
            }
        )
        cur += timedelta(hours=1)
    return rows


def _is_reading_out_of_normal(
    reading: CleanTelemetryReading,
    thresholds: Mapping[tuple[DeviceType, str], DeviceThreshold],
) -> bool:
    for metric_name, val in reading.data.items():
        thr = thresholds.get((reading.device_type, metric_name))
        if thr is None:
            continue
        if thr.metric_kind == "boolean":
            if reading.device_type == "ups_unit" and metric_name == "on_battery" and bool(val):
                return True
            continue
        if not _is_within_normal(float(val), thr):
            return True
    return False


def _safe_float(val: Any) -> float | None:
    if val is None:
        return None
    if pd is not None and pd.isna(val):
        return None
    return round(float(val), 4)


def aggregate_hourly_readings(
    clean_readings: Iterable[CleanTelemetryReading],
    *,
    thresholds: Mapping[tuple[DeviceType, str], DeviceThreshold] | None = None,
    raw_counts_by_hour_device: Mapping[tuple[int, str], int] | None = None,
) -> list[dict[str, Any]]:
    """Aggregate clean TelemetryReading records per (time_key, device_id) using Pandas when available."""
    thr_map = thresholds if thresholds is not None else DEFAULT_THRESHOLDS
    records: list[dict[str, Any]] = []

    for r in clean_readings:
        t_key = to_wib_time_key(r.event_ts)
        data = r.data
        records.append(
            {
                "time_key": t_key,
                "device_id": r.device_id,
                "location_id": r.location_id,
                "temp_c": float(data["temp_c"]) if "temp_c" in data else None,
                "humidity_pct": float(data["humidity_pct"]) if "humidity_pct" in data else None,
                "pressure_pa": float(data["pressure_pa"]) if "pressure_pa" in data else None,
                "load_pct": float(data["load_pct"]) if "load_pct" in data else None,
                "battery_pct": float(data["battery_pct"]) if "battery_pct" in data else None,
                "on_battery": 1 if bool(data.get("on_battery")) else 0,
                "door_open": 1 if bool(data.get("door_open")) else 0,
                "out_of_normal": 1 if _is_reading_out_of_normal(r, thr_map) else 0,
            }
        )

    if not records:
        return []

    if pd is not None:
        df = pd.DataFrame(records)
        grouped = (
            df.groupby(["time_key", "device_id", "location_id"], as_index=False)
            .agg(
                valid_count=("temp_c", "size"),
                avg_temp_c=("temp_c", "mean"),
                min_temp_c=("temp_c", "min"),
                max_temp_c=("temp_c", "max"),
                avg_humidity_pct=("humidity_pct", "mean"),
                min_humidity_pct=("humidity_pct", "min"),
                max_humidity_pct=("humidity_pct", "max"),
                avg_pressure_pa=("pressure_pa", "mean"),
                min_pressure_pa=("pressure_pa", "min"),
                max_pressure_pa=("pressure_pa", "max"),
                avg_load_pct=("load_pct", "mean"),
                max_load_pct=("load_pct", "max"),
                avg_battery_pct=("battery_pct", "mean"),
                min_battery_pct=("battery_pct", "min"),
                on_battery_readings=("on_battery", "sum"),
                door_open_readings=("door_open", "sum"),
                out_of_normal_readings=("out_of_normal", "sum"),
            )
            .sort_values(["time_key", "device_id"])
        )
        rows: list[dict[str, Any]] = []
        for row in grouped.to_dict(orient="records"):
            t_key = int(row["time_key"])
            dev_id = str(row["device_id"])
            valid_cnt = int(row["valid_count"])
            raw_cnt = (
                int(raw_counts_by_hour_device.get((t_key, dev_id), valid_cnt))
                if raw_counts_by_hour_device is not None
                else valid_cnt
            )
            rows.append(
                {
                    "time_key": t_key,
                    "device_id": dev_id,
                    "location_id": str(row["location_id"]),
                    "reading_count": max(raw_cnt, valid_cnt),
                    "valid_count": valid_cnt,
                    "avg_temp_c": _safe_float(row["avg_temp_c"]),
                    "min_temp_c": _safe_float(row["min_temp_c"]),
                    "max_temp_c": _safe_float(row["max_temp_c"]),
                    "avg_humidity_pct": _safe_float(row["avg_humidity_pct"]),
                    "min_humidity_pct": _safe_float(row["min_humidity_pct"]),
                    "max_humidity_pct": _safe_float(row["max_humidity_pct"]),
                    "avg_pressure_pa": _safe_float(row["avg_pressure_pa"]),
                    "min_pressure_pa": _safe_float(row["min_pressure_pa"]),
                    "max_pressure_pa": _safe_float(row["max_pressure_pa"]),
                    "avg_load_pct": _safe_float(row["avg_load_pct"]),
                    "max_load_pct": _safe_float(row["max_load_pct"]),
                    "avg_battery_pct": _safe_float(row["avg_battery_pct"]),
                    "min_battery_pct": _safe_float(row["min_battery_pct"]),
                    "on_battery_readings": int(row["on_battery_readings"]),
                    "door_open_readings": int(row["door_open_readings"]),
                    "out_of_normal_readings": int(row["out_of_normal_readings"]),
                }
            )
        return rows

    # Pure-Python fallback when pandas is absent (e.g. minimal local test venv)
    buckets: dict[tuple[int, str, str], list[dict[str, Any]]] = {}
    for rec in records:
        key = (int(rec["time_key"]), str(rec["device_id"]), str(rec["location_id"]))
        buckets.setdefault(key, []).append(rec)

    def _stats(items: list[dict[str, Any]], col: str) -> tuple[float | None, float | None, float | None]:
        vals = [float(x[col]) for x in items if x[col] is not None]
        if not vals:
            return None, None, None
        return round(sum(vals) / len(vals), 4), round(min(vals), 4), round(max(vals), 4)

    out_rows: list[dict[str, Any]] = []
    for (t_key, dev_id, loc_id), items in sorted(buckets.items()):
        valid_cnt = len(items)
        raw_cnt = (
            int(raw_counts_by_hour_device.get((t_key, dev_id), valid_cnt))
            if raw_counts_by_hour_device is not None
            else valid_cnt
        )
        avg_t, min_t, max_t = _stats(items, "temp_c")
        avg_h, min_h, max_h = _stats(items, "humidity_pct")
        avg_p, min_p, max_p = _stats(items, "pressure_pa")
        avg_l, _, max_l = _stats(items, "load_pct")
        avg_b, min_b, _ = _stats(items, "battery_pct")
        out_rows.append(
            {
                "time_key": t_key,
                "device_id": dev_id,
                "location_id": loc_id,
                "reading_count": max(raw_cnt, valid_cnt),
                "valid_count": valid_cnt,
                "avg_temp_c": avg_t,
                "min_temp_c": min_t,
                "max_temp_c": max_t,
                "avg_humidity_pct": avg_h,
                "min_humidity_pct": min_h,
                "max_humidity_pct": max_h,
                "avg_pressure_pa": avg_p,
                "min_pressure_pa": min_p,
                "max_pressure_pa": max_p,
                "avg_load_pct": avg_l,
                "max_load_pct": max_l,
                "avg_battery_pct": avg_b,
                "min_battery_pct": min_b,
                "on_battery_readings": sum(x["on_battery"] for x in items),
                "door_open_readings": sum(x["door_open"] for x in items),
                "out_of_normal_readings": sum(x["out_of_normal"] for x in items),
            }
        )
    return out_rows


def _count_raw_by_hour_device(raw_readings: Iterable[Mapping[str, Any]]) -> dict[tuple[int, str], int]:
    from src.etl.dq import _normalize_timestamp

    counts: dict[tuple[int, str], int] = {}
    for raw in raw_readings:
        dev_id = raw.get("device_id")
        if not isinstance(dev_id, str) or not dev_id.strip():
            continue
        ts, _ = _normalize_timestamp(raw.get("timestamp"))
        if ts is None:
            continue
        key = (to_wib_time_key(ts), dev_id.strip())
        counts[key] = counts.get(key, 0) + 1
    return counts


def _alert_to_fact_row(alert: OperationalAlertRecord) -> dict[str, Any]:
    started_utc = _ensure_utc(alert.started_at)
    started_wib = started_utc.astimezone(WIB_TZ)
    return {
        "alert_dedup_key": alert.alert_dedup_key,
        "time_key": to_wib_time_key(started_utc),
        "device_id": alert.device_id,
        "location_id": alert.location_id,
        "alert_code": alert.alert_code,
        "date_wib": started_wib.date(),
        "severity": alert.severity,
        "status": alert.status,
        "excursion_cause": alert.excursion_cause,
        "started_at": started_utc,
        "ended_at": _ensure_utc(alert.resolved_at) if alert.resolved_at is not None else None,
        "duration_sec": round(float(alert.duration_sec), 2),
        "peak_value": alert.current_value,
        "min_value": alert.current_value,
        "is_cold_chain_excursion": alert.alert_code == "FRIDGE_TEMP_EXCURSION",
        "ups_correlated": alert.excursion_cause == "UPS_POWER_EVENT",
    }


def _compliance_to_fact_row(rec: DailyComplianceRecord) -> dict[str, Any]:
    return {
        "date_wib": rec.date_wib,
        "device_id": rec.device_id,
        "location_id": rec.location_id,
        "observed_sec": rec.observed_sec,
        "excursion_sec": rec.excursion_sec,
        "compliant_sec": rec.compliant_sec,
        "compliance_rate_pct": rec.compliance_rate_pct,
        "excursion_count": rec.excursion_count,
        "minor_count": rec.minor_count,
        "warning_count": rec.warning_count,
        "critical_count": rec.critical_count,
        "ups_power_event_count": rec.ups_power_event_count,
        "door_left_open_count": rec.door_left_open_count,
        "cooling_drift_count": rec.cooling_drift_count,
    }


def _dq_report_to_fact_row(rep: HourlyDQReport) -> dict[str, Any]:
    return {
        "time_key": rep.time_key,
        "anomaly_type": rep.anomaly_type,
        "total_raw_readings": rep.total_raw_readings,
        "injected_count": rep.injected_count,
        "caught_count": rep.caught_count,
        "quarantined_count": rep.quarantined_count,
        "normalized_count": rep.normalized_count,
        "deduplicated_count": rep.deduplicated_count,
        "detection_rate_pct": rep.detection_rate_pct,
    }


def _quarantine_to_row(q: QuarantinedReading) -> dict[str, Any]:
    return {
        "quarantine_uid": q.quarantine_uid,
        "time_key": q.time_key,
        "device_id": q.device_id,
        "device_type": q.device_type,
        "location_id": q.location_id,
        "event_ts": q.event_ts,
        "raw_timestamp": q.raw_timestamp,
        "anomaly_type": q.anomaly_type,
        "quarantine_detail": q.quarantine_detail,
        "raw_payload": q.raw_payload,
        "source_pipeline": q.source_pipeline,
    }


def build_dimension_payload(
    snapshot: MasterCatalogSnapshot,
    start_utc: datetime,
    end_utc: datetime,
) -> StarSchemaPayload:
    """Build dimension-only StarSchemaPayload for MySQL master data and WIB dim_time span."""
    dim_times = build_dim_time_rows(start_utc, end_utc)

    dim_locations = [
        {
            "location_id": loc.location_id,
            "location_name": loc.location_name,
            "location_type": loc.location_type,
            "zone_id": loc.zone_id,
            "zone_name": loc.zone_name,
            "floor_number": loc.floor_number,
        }
        for loc in sorted(snapshot.locations.values(), key=lambda x: x.location_id)
    ]

    dim_devices = [
        {
            "device_id": dev.device_id,
            "device_name": dev.device_name,
            "device_type": dev.device_type,
            "zone_id": dev.zone_id,
            "location_id": dev.location_id,
            "ups_device_id": dev.ups_device_id,
            "is_active": True,
        }
        for dev in sorted(snapshot.devices.values(), key=lambda x: x.device_id)
    ]

    dim_alert_types = [
        {
            "alert_code": rule.rule_code,
            "device_type": rule.device_type,
            "metric_name": rule.metric_name,
            "default_severity": rule.severity,
            "description": f"{rule.rule_code} ({rule.metric_name} {rule.comparison_op})",
        }
        for rule in snapshot.alert_rules
    ]

    return StarSchemaPayload(
        dim_locations=dim_locations,
        dim_devices=dim_devices,
        dim_times=dim_times,
        dim_alert_types=dim_alert_types,
        fact_reading_hourly=[],
        fact_alerts=[],
        fact_cold_chain_daily=[],
        fact_dq_report=[],
        dq_quarantine=[],
    )


def build_hourly_readings_rows(
    raw_readings: Iterable[Mapping[str, Any]],
    clean_readings: Iterable[CleanTelemetryReading],
    *,
    snapshot: MasterCatalogSnapshot,
    target_hours_keys: Iterable[int] | None = None,
    raw_counts_by_hour_device: Mapping[tuple[int, str], int] | None = None,
) -> list[dict[str, Any]]:
    """Stage 3 helper: aggregate clean readings per (time_key, device_id), scoped to target hours."""
    raw_counts = (
        raw_counts_by_hour_device
        if raw_counts_by_hour_device is not None
        else _count_raw_by_hour_device(raw_readings)
    )
    hourly_rows = aggregate_hourly_readings(
        clean_readings,
        thresholds=snapshot.thresholds,
        raw_counts_by_hour_device=raw_counts,
    )
    if target_hours_keys is not None:
        allowed_hours = set(target_hours_keys)
        hourly_rows = [row for row in hourly_rows if row["time_key"] in allowed_hours]
    return hourly_rows


def _sort_clean_readings(
    readings: Iterable[CleanTelemetryReading],
) -> list[CleanTelemetryReading]:
    return sorted(
        readings,
        key=lambda r: (r.event_ts, 0 if r.device_type == "ups_unit" else 1, r.device_id),
    )


def build_alerts_and_compliance_rows(
    clean_readings: Iterable[CleanTelemetryReading],
    *,
    snapshot: MasterCatalogSnapshot,
    target_dates_wib: Iterable[date] | None = None,
    evaluation_end_ts: datetime | None = None,
    cadence_sec: float = 60.0,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Stage 4 helper: full WIB date evaluation with carry-over via DomainEngine (ADR-0009)."""
    clean_sorted = _sort_clean_readings(clean_readings)
    engine = DomainEngine(
        devices=snapshot.devices,
        thresholds=snapshot.thresholds,
        alert_rules=snapshot.alert_rules,
    )
    domain_result = engine.process_clean_readings(clean_sorted)

    dates_filter = set(target_dates_wib) if target_dates_wib is not None else None
    fact_alerts: list[dict[str, Any]] = []
    for alert in domain_result.alerts:
        if dates_filter is not None:
            started_date = _ensure_utc(alert.started_at).astimezone(WIB_TZ).date()
            last_seen_date = _ensure_utc(alert.last_seen_at).astimezone(WIB_TZ).date()
            resolved_date = (
                _ensure_utc(alert.resolved_at).astimezone(WIB_TZ).date()
                if alert.resolved_at is not None
                else None
            )
            if (
                started_date not in dates_filter
                and last_seen_date not in dates_filter
                and resolved_date not in dates_filter
            ):
                continue
        fact_alerts.append(_alert_to_fact_row(alert))

    if dates_filter is not None:
        eval_dates = sorted(dates_filter)
    else:
        eval_dates = sorted({_ensure_utc(r.event_ts).astimezone(WIB_TZ).date() for r in clean_sorted})

    compliance_records = compute_daily_compliance(
        domain_result.excursions,
        devices=snapshot.devices,
        dates_wib=eval_dates,
        evaluation_end_ts=evaluation_end_ts,
        cadence_sec=cadence_sec,
    )
    fact_cold_chain_daily = [_compliance_to_fact_row(rec) for rec in compliance_records]
    return fact_alerts, fact_cold_chain_daily


def build_dq_report_and_quarantine_rows(
    dq_result: DQResult,
    *,
    manifest_entries: Iterable[Mapping[str, Any]],
    valid_time_keys: set[int],
    target_hours_keys: Iterable[int] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Stage 5 helper: reconcile hourly DQ report and format quarantined audit rows."""
    dq_reports = reconcile_hourly_dq(dq_result, manifest_entries)
    allowed_dq_hours = set(target_hours_keys) if target_hours_keys is not None else valid_time_keys
    fact_dq_report = [
        _dq_report_to_fact_row(rep)
        for rep in dq_reports
        if rep.time_key in allowed_dq_hours and rep.time_key in valid_time_keys
    ]

    target_hour_set = set(target_hours_keys) if target_hours_keys is not None else None
    quarantine_rows = []
    for q in dq_result.quarantined_readings:
        row = _quarantine_to_row(q)
        if row["time_key"] not in valid_time_keys:
            row["time_key"] = None
        if target_hour_set is not None and row["time_key"] is not None:
            if row["time_key"] not in target_hour_set:
                continue
        quarantine_rows.append(row)

    return fact_dq_report, quarantine_rows


def build_star_schema_payload(
    raw_readings: Iterable[Mapping[str, Any]],
    *,
    manifest_entries: Iterable[Mapping[str, Any]] = (),
    master: MasterCatalogSnapshot | None = None,
    target_dates_wib: Iterable[date] | None = None,
    target_hours_keys: Iterable[int] | None = None,
    evaluation_end_ts: datetime | None = None,
    cadence_sec: float = 60.0,
) -> StarSchemaPayload:
    """Transform raw readings + DQ manifest + master data into Star Schema rows (ADR-0008, ADR-0009)."""
    snapshot = master if master is not None else build_default_master_snapshot()
    raw_list = list(raw_readings)

    dq_result: DQResult = run_dq_pipeline(
        raw_list,
        physical_bounds=snapshot.physical_bounds,
        source_pipeline="batch_etl",
    )

    clean_sorted = _sort_clean_readings(dq_result.clean_readings)

    # Determine time range for dim_time
    timestamps: list[datetime] = [r.event_ts for r in clean_sorted]
    for q in dq_result.quarantined_readings:
        if q.event_ts is not None:
            timestamps.append(q.event_ts)
    if target_hours_keys is not None:
        for tk in target_hours_keys:
            timestamps.append(
                datetime.strptime(str(tk), "%Y%m%d%H").replace(tzinfo=WIB_TZ).astimezone(timezone.utc)
            )

    if timestamps:
        min_ts = min(timestamps)
        max_ts = max(timestamps)
    elif evaluation_end_ts is not None:
        min_ts = _ensure_utc(evaluation_end_ts)
        max_ts = min_ts
    else:
        min_ts = datetime.now(timezone.utc)
        max_ts = min_ts

    dim_payload = build_dimension_payload(snapshot, min_ts, max_ts)
    valid_time_keys = {row["time_key"] for row in dim_payload.dim_times}

    hourly_rows = build_hourly_readings_rows(
        raw_list,
        clean_sorted,
        snapshot=snapshot,
        target_hours_keys=target_hours_keys,
    )

    fact_alerts, fact_cold_chain_daily = build_alerts_and_compliance_rows(
        clean_sorted,
        snapshot=snapshot,
        target_dates_wib=target_dates_wib,
        evaluation_end_ts=evaluation_end_ts,
        cadence_sec=cadence_sec,
    )

    fact_dq_report, quarantine_rows = build_dq_report_and_quarantine_rows(
        dq_result,
        manifest_entries=manifest_entries,
        valid_time_keys=valid_time_keys,
        target_hours_keys=target_hours_keys,
    )

    return StarSchemaPayload(
        dim_locations=dim_payload.dim_locations,
        dim_devices=dim_payload.dim_devices,
        dim_times=dim_payload.dim_times,
        dim_alert_types=dim_payload.dim_alert_types,
        fact_reading_hourly=hourly_rows,
        fact_alerts=fact_alerts,
        fact_cold_chain_daily=fact_cold_chain_daily,
        fact_dq_report=fact_dq_report,
        dq_quarantine=quarantine_rows,
    )


def load_master_snapshot_from_mysql(mysql_config: Any | None = None) -> MasterCatalogSnapshot:
    """Load HospitalZone, Location, Device, DeviceThreshold, and AlertRule from MySQL."""
    import pymysql
    from src.simulator.catalog_loader import MySQLConfig, load_device_catalog_from_mysql
    from src.streaming.master_data import (
        load_alert_rules_from_mysql,
        load_physical_bounds_from_mysql,
        load_thresholds_from_mysql,
    )

    cfg = mysql_config or MySQLConfig.from_env()
    devices = load_device_catalog_from_mysql(cfg)
    physical_bounds = load_physical_bounds_from_mysql(cfg)
    thresholds = load_thresholds_from_mysql(cfg)
    alert_rules = load_alert_rules_from_mysql(cfg)

    conn = pymysql.connect(
        host=cfg.host,
        port=cfg.port,
        user=cfg.user,
        password=cfg.password,
        database=cfg.database,
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        connect_timeout=5,
        read_timeout=10,
    )
    locations: dict[str, ZoneLocationSeed] = {}
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    l.location_id,
                    l.location_name,
                    l.location_type,
                    z.zone_id,
                    z.zone_name,
                    z.floor_number
                FROM locations l
                JOIN hospital_zones z ON z.zone_id = l.zone_id
                ORDER BY l.location_id
                """
            )
            for row in cur.fetchall():
                locations[str(row["location_id"])] = ZoneLocationSeed(
                    location_id=str(row["location_id"]),
                    location_name=str(row["location_name"]),
                    location_type=str(row["location_type"]),
                    zone_id=str(row["zone_id"]),
                    zone_name=str(row["zone_name"]),
                    floor_number=int(row["floor_number"]),
                )
    finally:
        conn.close()

    return MasterCatalogSnapshot(
        devices=devices,
        locations=locations,
        thresholds=thresholds,
        alert_rules=alert_rules,
        physical_bounds=physical_bounds,
    )


def _pg_dsn_from_env() -> str:
    host = os.getenv("POSTGRES_HOST", "postgres")
    port = int(os.getenv("POSTGRES_PORT", "5432"))
    dbname = os.getenv("DW_DB_NAME", "hospital_dw")
    user = os.getenv("DW_DB_USER", "hospital_dw_user")
    password = os.getenv("DW_DB_PASSWORD", "hospital_dw_dev_pass")
    return f"host={host} port={port} dbname={dbname} user={user} password={password}"


class PostgresStarSchemaWriter:
    """Idempotent ON CONFLICT DO UPDATE writer for all PostgreSQL `dw.*` tables."""

    def __init__(self, dsn: str | None = None) -> None:
        self._dsn = dsn or _pg_dsn_from_env()

    def has_dw_rows(self) -> bool:
        """Return True if dw.fact_reading_hourly already has loaded rows."""
        import psycopg2

        conn = psycopg2.connect(self._dsn)
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT EXISTS (SELECT 1 FROM dw.fact_reading_hourly LIMIT 1)")
                row = cur.fetchone()
                return bool(row and row[0])
        finally:
            conn.close()

    def write(self, payload: StarSchemaPayload) -> StarSchemaLoadSummary:
        import json
        import psycopg2
        from psycopg2.extras import execute_values

        conn = psycopg2.connect(self._dsn)
        try:
            with conn:
                with conn.cursor() as cur:
                    if payload.dim_locations:
                        execute_values(
                            cur,
                            """
                            INSERT INTO dw.dim_location (
                                location_id, location_name, location_type, zone_id, zone_name, floor_number
                            ) VALUES %s
                            ON CONFLICT (location_id) DO UPDATE SET
                                location_name = EXCLUDED.location_name,
                                location_type = EXCLUDED.location_type,
                                zone_id = EXCLUDED.zone_id,
                                zone_name = EXCLUDED.zone_name,
                                floor_number = EXCLUDED.floor_number,
                                updated_at = NOW()
                            """,
                            [
                                (
                                    r["location_id"],
                                    r["location_name"],
                                    r["location_type"],
                                    r["zone_id"],
                                    r["zone_name"],
                                    r["floor_number"],
                                )
                                for r in payload.dim_locations
                            ],
                        )

                    if payload.dim_devices:
                        execute_values(
                            cur,
                            """
                            INSERT INTO dw.dim_device (
                                device_id, device_name, device_type, zone_id, location_id, ups_device_id, is_active
                            ) VALUES %s
                            ON CONFLICT (device_id) DO UPDATE SET
                                device_name = EXCLUDED.device_name,
                                device_type = EXCLUDED.device_type,
                                zone_id = EXCLUDED.zone_id,
                                location_id = EXCLUDED.location_id,
                                ups_device_id = EXCLUDED.ups_device_id,
                                is_active = EXCLUDED.is_active,
                                updated_at = NOW()
                            """,
                            [
                                (
                                    r["device_id"],
                                    r["device_name"],
                                    r["device_type"],
                                    r["zone_id"],
                                    r["location_id"],
                                    r["ups_device_id"],
                                    r["is_active"],
                                )
                                for r in payload.dim_devices
                            ],
                        )

                    if payload.dim_times:
                        execute_values(
                            cur,
                            """
                            INSERT INTO dw.dim_time (
                                time_key, hour_start_utc, hour_start_wib, date_wib,
                                year_wib, month_wib, day_wib, hour_wib,
                                day_of_week, day_name, is_weekend, hospital_shift
                            ) VALUES %s
                            ON CONFLICT (time_key) DO UPDATE SET
                                hour_start_utc = EXCLUDED.hour_start_utc,
                                hour_start_wib = EXCLUDED.hour_start_wib,
                                date_wib = EXCLUDED.date_wib,
                                year_wib = EXCLUDED.year_wib,
                                month_wib = EXCLUDED.month_wib,
                                day_wib = EXCLUDED.day_wib,
                                hour_wib = EXCLUDED.hour_wib,
                                day_of_week = EXCLUDED.day_of_week,
                                day_name = EXCLUDED.day_name,
                                is_weekend = EXCLUDED.is_weekend,
                                hospital_shift = EXCLUDED.hospital_shift
                            """,
                            [
                                (
                                    r["time_key"],
                                    r["hour_start_utc"],
                                    r["hour_start_wib"],
                                    r["date_wib"],
                                    r["year_wib"],
                                    r["month_wib"],
                                    r["day_wib"],
                                    r["hour_wib"],
                                    r["day_of_week"],
                                    r["day_name"],
                                    r["is_weekend"],
                                    r["hospital_shift"],
                                )
                                for r in payload.dim_times
                            ],
                        )

                    if payload.dim_alert_types:
                        execute_values(
                            cur,
                            """
                            INSERT INTO dw.dim_alert_type (
                                alert_code, device_type, metric_name, default_severity, description
                            ) VALUES %s
                            ON CONFLICT (alert_code) DO UPDATE SET
                                device_type = EXCLUDED.device_type,
                                metric_name = EXCLUDED.metric_name,
                                default_severity = EXCLUDED.default_severity,
                                description = EXCLUDED.description,
                                updated_at = NOW()
                            """,
                            [
                                (
                                    r["alert_code"],
                                    r["device_type"],
                                    r["metric_name"],
                                    r["default_severity"],
                                    r["description"],
                                )
                                for r in payload.dim_alert_types
                            ],
                        )

                    cur.execute("SELECT location_id, location_key FROM dw.dim_location")
                    loc_keys = {str(lid): int(lkey) for lid, lkey in cur.fetchall()}

                    cur.execute("SELECT device_id, device_key FROM dw.dim_device")
                    dev_keys = {str(did): int(dkey) for did, dkey in cur.fetchall()}

                    cur.execute("SELECT alert_code, alert_type_key FROM dw.dim_alert_type")
                    alert_type_keys = {str(code): int(akey) for code, akey in cur.fetchall()}

                    if payload.fact_reading_hourly:
                        execute_values(
                            cur,
                            """
                            INSERT INTO dw.fact_reading_hourly (
                                time_key, device_key, location_key,
                                reading_count, valid_count,
                                avg_temp_c, min_temp_c, max_temp_c,
                                avg_humidity_pct, min_humidity_pct, max_humidity_pct,
                                avg_pressure_pa, min_pressure_pa, max_pressure_pa,
                                avg_load_pct, max_load_pct,
                                avg_battery_pct, min_battery_pct,
                                on_battery_readings, door_open_readings, out_of_normal_readings
                            ) VALUES %s
                            ON CONFLICT (time_key, device_key) DO UPDATE SET
                                location_key = EXCLUDED.location_key,
                                reading_count = EXCLUDED.reading_count,
                                valid_count = EXCLUDED.valid_count,
                                avg_temp_c = EXCLUDED.avg_temp_c,
                                min_temp_c = EXCLUDED.min_temp_c,
                                max_temp_c = EXCLUDED.max_temp_c,
                                avg_humidity_pct = EXCLUDED.avg_humidity_pct,
                                min_humidity_pct = EXCLUDED.min_humidity_pct,
                                max_humidity_pct = EXCLUDED.max_humidity_pct,
                                avg_pressure_pa = EXCLUDED.avg_pressure_pa,
                                min_pressure_pa = EXCLUDED.min_pressure_pa,
                                max_pressure_pa = EXCLUDED.max_pressure_pa,
                                avg_load_pct = EXCLUDED.avg_load_pct,
                                max_load_pct = EXCLUDED.max_load_pct,
                                avg_battery_pct = EXCLUDED.avg_battery_pct,
                                min_battery_pct = EXCLUDED.min_battery_pct,
                                on_battery_readings = EXCLUDED.on_battery_readings,
                                door_open_readings = EXCLUDED.door_open_readings,
                                out_of_normal_readings = EXCLUDED.out_of_normal_readings,
                                updated_at = NOW()
                            """,
                            [
                                (
                                    r["time_key"],
                                    dev_keys[r["device_id"]],
                                    loc_keys[r["location_id"]],
                                    r["reading_count"],
                                    r["valid_count"],
                                    r["avg_temp_c"],
                                    r["min_temp_c"],
                                    r["max_temp_c"],
                                    r["avg_humidity_pct"],
                                    r["min_humidity_pct"],
                                    r["max_humidity_pct"],
                                    r["avg_pressure_pa"],
                                    r["min_pressure_pa"],
                                    r["max_pressure_pa"],
                                    r["avg_load_pct"],
                                    r["max_load_pct"],
                                    r["avg_battery_pct"],
                                    r["min_battery_pct"],
                                    r["on_battery_readings"],
                                    r["door_open_readings"],
                                    r["out_of_normal_readings"],
                                )
                                for r in payload.fact_reading_hourly
                                if r["device_id"] in dev_keys and r["location_id"] in loc_keys
                            ],
                        )

                    if payload.fact_alerts:
                        execute_values(
                            cur,
                            """
                            INSERT INTO dw.fact_alert (
                                alert_dedup_key, time_key, device_key, location_key, alert_type_key,
                                date_wib, severity, status, excursion_cause,
                                started_at, ended_at, duration_sec, peak_value, min_value,
                                is_cold_chain_excursion, ups_correlated
                            ) VALUES %s
                            ON CONFLICT (alert_dedup_key) DO UPDATE SET
                                severity = EXCLUDED.severity,
                                status = EXCLUDED.status,
                                excursion_cause = EXCLUDED.excursion_cause,
                                ended_at = EXCLUDED.ended_at,
                                duration_sec = EXCLUDED.duration_sec,
                                peak_value = EXCLUDED.peak_value,
                                min_value = EXCLUDED.min_value,
                                ups_correlated = EXCLUDED.ups_correlated,
                                updated_at = NOW()
                            """,
                            [
                                (
                                    r["alert_dedup_key"],
                                    r["time_key"],
                                    dev_keys[r["device_id"]],
                                    loc_keys[r["location_id"]],
                                    alert_type_keys[r["alert_code"]],
                                    r["date_wib"],
                                    r["severity"],
                                    r["status"],
                                    r["excursion_cause"],
                                    r["started_at"],
                                    r["ended_at"],
                                    r["duration_sec"],
                                    r["peak_value"],
                                    r["min_value"],
                                    r["is_cold_chain_excursion"],
                                    r["ups_correlated"],
                                )
                                for r in payload.fact_alerts
                                if (
                                    r["device_id"] in dev_keys
                                    and r["location_id"] in loc_keys
                                    and r["alert_code"] in alert_type_keys
                                )
                            ],
                        )

                    if payload.fact_cold_chain_daily:
                        execute_values(
                            cur,
                            """
                            INSERT INTO dw.fact_cold_chain_daily (
                                date_wib, device_key, location_key,
                                observed_sec, excursion_sec, compliant_sec, compliance_rate_pct,
                                excursion_count, minor_count, warning_count, critical_count,
                                ups_power_event_count, door_left_open_count, cooling_drift_count
                            ) VALUES %s
                            ON CONFLICT (date_wib, device_key) DO UPDATE SET
                                location_key = EXCLUDED.location_key,
                                observed_sec = EXCLUDED.observed_sec,
                                excursion_sec = EXCLUDED.excursion_sec,
                                compliant_sec = EXCLUDED.compliant_sec,
                                compliance_rate_pct = EXCLUDED.compliance_rate_pct,
                                excursion_count = EXCLUDED.excursion_count,
                                minor_count = EXCLUDED.minor_count,
                                warning_count = EXCLUDED.warning_count,
                                critical_count = EXCLUDED.critical_count,
                                ups_power_event_count = EXCLUDED.ups_power_event_count,
                                door_left_open_count = EXCLUDED.door_left_open_count,
                                cooling_drift_count = EXCLUDED.cooling_drift_count,
                                updated_at = NOW()
                            """,
                            [
                                (
                                    r["date_wib"],
                                    dev_keys[r["device_id"]],
                                    loc_keys[r["location_id"]],
                                    r["observed_sec"],
                                    r["excursion_sec"],
                                    r["compliant_sec"],
                                    r["compliance_rate_pct"],
                                    r["excursion_count"],
                                    r["minor_count"],
                                    r["warning_count"],
                                    r["critical_count"],
                                    r["ups_power_event_count"],
                                    r["door_left_open_count"],
                                    r["cooling_drift_count"],
                                )
                                for r in payload.fact_cold_chain_daily
                                if r["device_id"] in dev_keys and r["location_id"] in loc_keys
                            ],
                        )

                    if payload.fact_dq_report:
                        execute_values(
                            cur,
                            """
                            INSERT INTO dw.fact_dq_report (
                                time_key, anomaly_type,
                                total_raw_readings, injected_count, caught_count,
                                quarantined_count, normalized_count, deduplicated_count,
                                detection_rate_pct
                            ) VALUES %s
                            ON CONFLICT (time_key, anomaly_type) DO UPDATE SET
                                total_raw_readings = EXCLUDED.total_raw_readings,
                                injected_count = EXCLUDED.injected_count,
                                caught_count = EXCLUDED.caught_count,
                                quarantined_count = EXCLUDED.quarantined_count,
                                normalized_count = EXCLUDED.normalized_count,
                                deduplicated_count = EXCLUDED.deduplicated_count,
                                detection_rate_pct = EXCLUDED.detection_rate_pct,
                                updated_at = NOW()
                            """,
                            [
                                (
                                    r["time_key"],
                                    r["anomaly_type"],
                                    r["total_raw_readings"],
                                    r["injected_count"],
                                    r["caught_count"],
                                    r["quarantined_count"],
                                    r["normalized_count"],
                                    r["deduplicated_count"],
                                    r["detection_rate_pct"],
                                )
                                for r in payload.fact_dq_report
                            ],
                        )

                    if payload.dq_quarantine:
                        execute_values(
                            cur,
                            """
                            INSERT INTO dw.dq_quarantine (
                                quarantine_uid, time_key, device_id, device_type, location_id,
                                event_ts, raw_timestamp, anomaly_type, quarantine_detail,
                                raw_payload, source_pipeline
                            ) VALUES %s
                            ON CONFLICT (quarantine_uid) DO UPDATE SET
                                time_key = EXCLUDED.time_key,
                                quarantine_detail = EXCLUDED.quarantine_detail,
                                raw_payload = EXCLUDED.raw_payload
                            """,
                            [
                                (
                                    r["quarantine_uid"],
                                    r["time_key"],
                                    r["device_id"],
                                    r["device_type"],
                                    r["location_id"],
                                    r["event_ts"],
                                    r["raw_timestamp"],
                                    r["anomaly_type"],
                                    r["quarantine_detail"],
                                    json.dumps(r["raw_payload"], default=str),
                                    r["source_pipeline"],
                                )
                                for r in payload.dq_quarantine
                            ],
                        )
        finally:
            conn.close()

        return StarSchemaLoadSummary(
            dim_locations=len(payload.dim_locations),
            dim_devices=len(payload.dim_devices),
            dim_times=len(payload.dim_times),
            dim_alert_types=len(payload.dim_alert_types),
            fact_reading_hourly=len(payload.fact_reading_hourly),
            fact_alerts=len(payload.fact_alerts),
            fact_cold_chain_daily=len(payload.fact_cold_chain_daily),
            fact_dq_report=len(payload.fact_dq_report),
            dq_quarantine=len(payload.dq_quarantine),
        )

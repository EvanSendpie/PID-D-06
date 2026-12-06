"""Streaming 4-stage DQ cleaning, master data enrichment, window aggregation, and latest state."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Mapping

from src.etl.domain import DEFAULT_DEVICE_CATALOG, DeviceMetadata, HealthStatus
from src.etl.dq import (
    DEFAULT_PHYSICAL_BOUNDS,
    DeviceType,
    PhysicalBound,
    _ensure_utc,
    run_dq_pipeline,
)


@dataclass(frozen=True)
class EnrichedTelemetryReading:
    """Clean TelemetryReading enriched with MySQL master data attributes."""

    device_id: str
    device_name: str
    device_type: DeviceType
    zone_id: str
    location_id: str
    event_ts: datetime
    data: dict[str, Any]


@dataclass(frozen=True)
class WindowAggregateRow:
    """Windowed aggregate matching serving.rt_window_1m / serving.rt_window_15m."""

    window_start: datetime
    window_end: datetime
    location_id: str
    device_type: DeviceType
    zone_id: str
    reading_count: int
    avg_temp_c: float | None = None
    min_temp_c: float | None = None
    max_temp_c: float | None = None
    avg_humidity_pct: float | None = None
    avg_pressure_pa: float | None = None
    min_pressure_pa: float | None = None
    avg_load_pct: float | None = None
    max_load_pct: float | None = None
    avg_battery_pct: float | None = None
    min_battery_pct: float | None = None
    on_battery_count: int = 0
    door_open_count: int = 0


@dataclass(frozen=True)
class DeviceLatestRow:
    """Latest valid TelemetryReading per device matching serving.rt_device_latest."""

    device_id: str
    device_name: str
    device_type: DeviceType
    zone_id: str
    location_id: str
    last_event_ts: datetime
    temp_c: float | None = None
    humidity_pct: float | None = None
    pressure_pa: float | None = None
    door_open: bool | None = None
    load_pct: float | None = None
    battery_pct: float | None = None
    on_battery: bool | None = None
    health_status: HealthStatus = "NORMAL"


def clean_and_enrich_records(
    raw_records: Iterable[Mapping[str, Any]],
    *,
    devices: Mapping[str, DeviceMetadata] | None = None,
    physical_bounds: Mapping[str, Mapping[str, PhysicalBound]] | None = None,
) -> list[EnrichedTelemetryReading]:
    """Run 4-stage DQ validation and enrich clean readings with MySQL device metadata."""
    catalog = devices if devices is not None else DEFAULT_DEVICE_CATALOG
    bounds = physical_bounds if physical_bounds is not None else DEFAULT_PHYSICAL_BOUNDS

    dq_result = run_dq_pipeline(
        raw_records,
        physical_bounds=bounds,
        source_pipeline="spark_streaming",
    )

    enriched: list[EnrichedTelemetryReading] = []
    for clean in dq_result.clean_readings:
        meta = catalog.get(clean.device_id)
        zone_id = meta.zone_id if meta is not None else "UNKNOWN"
        device_name = meta.device_name if meta is not None else clean.device_id
        location_id = meta.location_id if meta is not None else clean.location_id
        enriched.append(
            EnrichedTelemetryReading(
                device_id=clean.device_id,
                device_name=device_name,
                device_type=clean.device_type,
                zone_id=zone_id,
                location_id=location_id,
                event_ts=clean.event_ts,
                data=dict(clean.data),
            )
        )
    return enriched


def floor_utc_window(event_ts: datetime, window_sec: int) -> tuple[datetime, datetime]:
    """Floor an event timestamp to tumbling UTC window boundaries matching Spark window()."""
    if window_sec <= 0:
        raise ValueError(f"window_sec must be > 0, got {window_sec}")
    utc_ts = _ensure_utc(event_ts)
    epoch_sec = int(utc_ts.timestamp())
    start_epoch = (epoch_sec // window_sec) * window_sec
    start_dt = datetime.fromtimestamp(start_epoch, tz=timezone.utc)
    return start_dt, start_dt + timedelta(seconds=window_sec)


def _avg(values: list[float]) -> float | None:
    return round(sum(values) / len(values), 4) if values else None


def compute_window_aggregates(
    readings: Iterable[EnrichedTelemetryReading],
    *,
    window_sec: int,
) -> list[WindowAggregateRow]:
    """Aggregate clean readings strictly by (window_start, location_id, device_type)."""
    buckets: dict[tuple[datetime, datetime, str, DeviceType, str], list[EnrichedTelemetryReading]] = defaultdict(list)
    for reading in readings:
        w_start, w_end = floor_utc_window(reading.event_ts, window_sec)
        key = (w_start, w_end, reading.location_id, reading.device_type, reading.zone_id)
        buckets[key].append(reading)

    rows: list[WindowAggregateRow] = []
    for (w_start, w_end, location_id, device_type, zone_id), group in sorted(buckets.items()):
        temps = [float(r.data["temp_c"]) for r in group if "temp_c" in r.data]
        humidities = [float(r.data["humidity_pct"]) for r in group if "humidity_pct" in r.data]
        pressures = [float(r.data["pressure_pa"]) for r in group if "pressure_pa" in r.data]
        loads = [float(r.data["load_pct"]) for r in group if "load_pct" in r.data]
        batteries = [float(r.data["battery_pct"]) for r in group if "battery_pct" in r.data]
        on_battery_count = sum(1 for r in group if r.data.get("on_battery") is True)
        door_open_count = sum(1 for r in group if r.data.get("door_open") is True)

        rows.append(
            WindowAggregateRow(
                window_start=w_start,
                window_end=w_end,
                location_id=location_id,
                device_type=device_type,
                zone_id=zone_id,
                reading_count=len(group),
                avg_temp_c=_avg(temps),
                min_temp_c=min(temps) if temps else None,
                max_temp_c=max(temps) if temps else None,
                avg_humidity_pct=_avg(humidities),
                avg_pressure_pa=_avg(pressures),
                min_pressure_pa=min(pressures) if pressures else None,
                avg_load_pct=_avg(loads),
                max_load_pct=max(loads) if loads else None,
                avg_battery_pct=_avg(batteries),
                min_battery_pct=min(batteries) if batteries else None,
                on_battery_count=on_battery_count,
                door_open_count=door_open_count,
            )
        )

    return rows


def build_latest_device_rows(
    readings: Iterable[EnrichedTelemetryReading],
) -> list[DeviceLatestRow]:
    """Select the newest valid reading per device_id for serving.rt_device_latest."""
    latest_by_device: dict[str, EnrichedTelemetryReading] = {}
    for reading in readings:
        prev = latest_by_device.get(reading.device_id)
        if prev is None or reading.event_ts > prev.event_ts:
            latest_by_device[reading.device_id] = reading

    rows: list[DeviceLatestRow] = []
    for device_id in sorted(latest_by_device):
        reading = latest_by_device[device_id]
        data = reading.data
        rows.append(
            DeviceLatestRow(
                device_id=reading.device_id,
                device_name=reading.device_name,
                device_type=reading.device_type,
                zone_id=reading.zone_id,
                location_id=reading.location_id,
                last_event_ts=reading.event_ts,
                temp_c=float(data["temp_c"]) if "temp_c" in data else None,
                humidity_pct=float(data["humidity_pct"]) if "humidity_pct" in data else None,
                pressure_pa=float(data["pressure_pa"]) if "pressure_pa" in data else None,
                door_open=bool(data["door_open"]) if "door_open" in data else None,
                load_pct=float(data["load_pct"]) if "load_pct" in data else None,
                battery_pct=float(data["battery_pct"]) if "battery_pct" in data else None,
                on_battery=bool(data["on_battery"]) if "on_battery" in data else None,
                health_status="NORMAL",
            )
        )

    return rows

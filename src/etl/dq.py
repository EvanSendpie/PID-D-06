"""Four-stage deterministic Data Quality (DQ) engine and hourly audit reconciliation."""

from __future__ import annotations

import copy
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import hashlib
import json
import math
import re
import sys
from typing import Any, Callable, Iterable, Literal, Mapping

AnomalyType = Literal["inconsistent_format", "duplicate", "null_value", "out_of_range"]
DeviceType = Literal["critical_room", "medicine_fridge", "ups_unit"]
SourcePipeline = Literal["batch_etl", "spark_streaming"]

ALL_ANOMALY_TYPES: tuple[AnomalyType, ...] = (
    "null_value",
    "out_of_range",
    "duplicate",
    "inconsistent_format",
)

WIB_TZ = timezone(timedelta(hours=7))

_CANONICAL_DEVICE_TYPES: dict[str, DeviceType] = {
    "critical_room": "critical_room",
    "criticalroom": "critical_room",
    "medicine_fridge": "medicine_fridge",
    "medicinefridge": "medicine_fridge",
    "ups_unit": "ups_unit",
    "upsunit": "ups_unit",
}

_BOOLEAN_FIELDS: dict[DeviceType, tuple[str, ...]] = {
    "critical_room": (),
    "medicine_fridge": ("door_open",),
    "ups_unit": ("on_battery",),
}

_REQUIRED_SENSOR_FIELDS: dict[DeviceType, tuple[str, ...]] = {
    "critical_room": ("temp_c", "humidity_pct", "pressure_pa"),
    "medicine_fridge": ("temp_c", "door_open"),
    "ups_unit": ("load_pct", "battery_pct", "on_battery"),
}

_CANONICAL_UTC_TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z$")
_BOOL_TRUE = {"true", "yes", "1"}
_BOOL_FALSE = {"false", "no", "0"}
_NON_ISO_FORMATS = (
    "%Y/%m/%d %H:%M:%S",
    "%Y/%m/%dT%H:%M:%S",
    "%Y/%m/%d %H:%M:%S.%f",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M:%S.%f",
    "%d-%m-%Y %H:%M:%S",
    "%d/%m/%Y %H:%M:%S",
)


@dataclass(frozen=True)
class PhysicalBound:
    """Physical plausibility range for a single sensor metric."""

    physical_min: float
    physical_max: float
    metric_kind: Literal["numeric", "boolean"] = "numeric"


DEFAULT_PHYSICAL_BOUNDS: dict[DeviceType, dict[str, PhysicalBound]] = {
    "medicine_fridge": {
        "temp_c": PhysicalBound(physical_min=-10.0, physical_max=50.0, metric_kind="numeric"),
        "door_open": PhysicalBound(physical_min=0.0, physical_max=1.0, metric_kind="boolean"),
    },
    "critical_room": {
        "temp_c": PhysicalBound(physical_min=0.0, physical_max=50.0, metric_kind="numeric"),
        "humidity_pct": PhysicalBound(physical_min=0.0, physical_max=100.0, metric_kind="numeric"),
        "pressure_pa": PhysicalBound(physical_min=-50.0, physical_max=100.0, metric_kind="numeric"),
    },
    "ups_unit": {
        "load_pct": PhysicalBound(physical_min=0.0, physical_max=120.0, metric_kind="numeric"),
        "battery_pct": PhysicalBound(physical_min=0.0, physical_max=100.0, metric_kind="numeric"),
        "on_battery": PhysicalBound(physical_min=0.0, physical_max=1.0, metric_kind="boolean"),
    },
}


@dataclass(frozen=True, slots=True)
class CleanTelemetryReading:
    """Validated and normalized TelemetryReading ready for downstream domain/aggregation logic."""

    device_id: str
    device_type: DeviceType
    location_id: str
    event_ts: datetime
    data: dict[str, Any]
    _timestamp: str = ""

    def __init__(
        self,
        device_id: str,
        device_type: DeviceType,
        location_id: str,
        event_ts: datetime,
        timestamp: str = "",
        data: dict[str, Any] | None = None,
    ) -> None:
        object.__setattr__(self, "device_id", device_id)
        object.__setattr__(self, "device_type", device_type)
        object.__setattr__(self, "location_id", location_id)
        object.__setattr__(self, "event_ts", event_ts)
        object.__setattr__(self, "data", {} if data is None else data)
        object.__setattr__(self, "_timestamp", timestamp)

    @property
    def timestamp(self) -> str:
        return self._timestamp or self.event_ts.strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass(frozen=True)
class QuarantinedReading:
    """Rejected TelemetryReading stored for audit in dw.dq_quarantine."""

    quarantine_uid: str
    time_key: int | None
    device_id: str | None
    device_type: str | None
    location_id: str | None
    event_ts: datetime | None
    raw_timestamp: str | None
    anomaly_type: Literal["null_value", "out_of_range"]
    quarantine_detail: str
    raw_payload: dict[str, Any]
    source_pipeline: SourcePipeline = "batch_etl"


@dataclass(frozen=True)
class HourlyDQReport:
    """Hourly WIB reconciliation row matching dw.fact_dq_report."""

    time_key: int
    anomaly_type: AnomalyType
    total_raw_readings: int
    injected_count: int
    caught_count: int
    quarantined_count: int
    normalized_count: int
    deduplicated_count: int
    detection_rate_pct: float


@dataclass
class DQResult:
    """Result of running the 4-stage DQ pipeline over a batch of raw readings."""

    clean_readings: list[CleanTelemetryReading] = field(default_factory=list)
    quarantined_readings: list[QuarantinedReading] = field(default_factory=list)
    total_raw_readings: int = 0
    total_caught: int = 0
    normalized_count: int = 0
    deduplicated_count: int = 0
    quarantined_count: int = 0
    counts_by_type: dict[AnomalyType, int] = field(
        default_factory=lambda: {kind: 0 for kind in ALL_ANOMALY_TYPES}
    )
    hourly_raw_counts: dict[int, int] = field(default_factory=dict)
    hourly_caught_counts: dict[tuple[int, AnomalyType], int] = field(default_factory=dict)


@dataclass(frozen=True)
class _ParsedReading:
    raw_reading: Mapping[str, Any]
    device_id: str | None
    location_id: str | None
    raw_device_type: Any
    device_type: DeviceType | None
    raw_timestamp: Any
    event_ts: datetime | None
    raw_data: Any
    data_dict: dict[str, Any]
    hour_key: int | None
    was_normalized: bool


def to_wib_time_key(event_ts: datetime) -> int:
    """Convert a timezone-aware datetime to WIB YYYYMMDDHH integer key."""
    return int(_ensure_utc(event_ts).astimezone(WIB_TZ).strftime("%Y%m%d%H"))


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        utc_dt = dt.replace(tzinfo=timezone.utc)
    else:
        utc_dt = dt.astimezone(timezone.utc)
    if type(utc_dt) is not datetime:
        return datetime(
            utc_dt.year,
            utc_dt.month,
            utc_dt.day,
            utc_dt.hour,
            utc_dt.minute,
            utc_dt.second,
            utc_dt.microsecond,
            tzinfo=timezone.utc,
        )
    return utc_dt


def _is_null_like(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, str):
        return value.strip() == ""
    if isinstance(value, float) and math.isnan(value):
        return True
    return False


def _sanitize_json_value(value: Any) -> Any:
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, dict):
        return {k: _sanitize_json_value(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_sanitize_json_value(v) for v in value]
    return value


def _truncate_str(value: Any, max_len: int) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text[:max_len] if text else None


def _normalize_device_type(raw_value: Any) -> tuple[DeviceType | None, bool]:
    if not isinstance(raw_value, str):
        return None, False
    stripped = raw_value.strip()
    if not stripped:
        return None, False
    collapsed = stripped.lower().replace("-", "_").replace(" ", "_")
    canonical = _CANONICAL_DEVICE_TYPES.get(collapsed) or _CANONICAL_DEVICE_TYPES.get(
        collapsed.replace("_", "")
    )
    if canonical is None:
        return None, False
    return canonical, (raw_value != canonical)


def _normalize_timestamp(raw_value: Any) -> tuple[datetime | None, bool]:
    if isinstance(raw_value, datetime):
        return _ensure_utc(raw_value), False

    if not isinstance(raw_value, str):
        return None, False
    text = raw_value.strip()
    if not text:
        return None, False

    is_canonical = bool(_CANONICAL_UTC_TS_RE.match(raw_value))
    try:
        iso_candidate = text[:-1] + "+00:00" if text.endswith(("Z", "z")) else text
        dt = _ensure_utc(datetime.fromisoformat(iso_candidate))
        return dt, not is_canonical
    except ValueError:
        pass

    for fmt in _NON_ISO_FORMATS:
        try:
            dt = _ensure_utc(datetime.strptime(text, fmt))
            return dt, True
        except ValueError:
            continue

    try:
        dt = _ensure_utc(parsedate_to_datetime(text))
        return dt, True
    except (TypeError, ValueError):
        return None, False


def _normalize_data_fields(
    raw_data: Mapping[str, Any],
    device_type: DeviceType | None,
) -> tuple[dict[str, Any], bool]:
    normalized = dict(raw_data)
    changed = False
    if device_type is None:
        return normalized, False

    for field_name in _BOOLEAN_FIELDS[device_type]:
        val = normalized.get(field_name)
        if isinstance(val, str):
            lowered = val.strip().lower()
            if lowered in _BOOL_TRUE:
                normalized[field_name] = True
                changed = True
            elif lowered in _BOOL_FALSE:
                normalized[field_name] = False
                changed = True

    return normalized, changed


def _parse_reading(raw_reading: Mapping[str, Any]) -> _ParsedReading:
    raw_device_id = raw_reading.get("device_id")
    device_id = raw_device_id.strip() if isinstance(raw_device_id, str) else None
    raw_location_id = raw_reading.get("location_id")
    location_id = raw_location_id.strip() if isinstance(raw_location_id, str) else None
    raw_device_type = raw_reading.get("device_type")
    raw_timestamp = raw_reading.get("timestamp")

    device_type, device_type_changed = _normalize_device_type(raw_device_type)
    event_ts, timestamp_changed = _normalize_timestamp(raw_timestamp)
    raw_data = raw_reading.get("data")
    data_dict, data_changed = (
        _normalize_data_fields(raw_data, device_type)
        if isinstance(raw_data, Mapping)
        else ({}, False)
    )

    hour_ts = event_ts
    if hour_ts is None and raw_reading.get("ingested_at") is not None:
        hour_ts, _ = _normalize_timestamp(raw_reading.get("ingested_at"))
    hour_key = to_wib_time_key(hour_ts) if hour_ts is not None else None

    return _ParsedReading(
        raw_reading=raw_reading,
        device_id=device_id,
        location_id=location_id,
        raw_device_type=raw_device_type,
        device_type=device_type,
        raw_timestamp=raw_timestamp,
        event_ts=event_ts,
        raw_data=raw_data,
        data_dict=data_dict,
        hour_key=hour_key,
        was_normalized=(device_type_changed or timestamp_changed or data_changed),
    )


def _build_quarantine_uid(
    source_pipeline: SourcePipeline,
    anomaly_type: str,
    raw_payload: Mapping[str, Any],
    seen_uids: dict[str, int],
) -> str:
    serialized = json.dumps(raw_payload, sort_keys=True, default=str, ensure_ascii=True)
    digest = hashlib.sha256(
        f"{source_pipeline}:{anomaly_type}:{serialized}".encode("utf-8")
    ).hexdigest()[:40]
    base_uid = f"{anomaly_type}:{digest}"
    seq = seen_uids.get(base_uid, 0)
    seen_uids[base_uid] = seq + 1
    return base_uid if seq == 0 else f"{base_uid}:{seq}"


def _find_null_fields(parsed: _ParsedReading) -> list[str]:
    missing: list[str] = []
    if _is_null_like(parsed.device_id):
        missing.append("device_id")
    if _is_null_like(parsed.raw_device_type):
        missing.append("device_type")
    if _is_null_like(parsed.location_id):
        missing.append("location_id")
    if _is_null_like(parsed.raw_timestamp):
        missing.append("timestamp")

    if not isinstance(parsed.raw_data, Mapping) or len(parsed.raw_data) == 0:
        missing.append("data")
        return missing

    if parsed.device_type is not None:
        required_fields = _REQUIRED_SENSOR_FIELDS[parsed.device_type]
    else:
        required_fields = tuple(parsed.data_dict.keys())

    for sensor_field in required_fields:
        if sensor_field not in parsed.data_dict or _is_null_like(parsed.data_dict[sensor_field]):
            missing.append(sensor_field)

    return missing


def _find_out_of_range_issues(
    parsed: _ParsedReading,
    bounds: Mapping[str, Mapping[str, PhysicalBound]],
) -> list[str]:
    issues: list[str] = []
    if parsed.device_type is None:
        issues.append(f"Unsupported device_type={parsed.raw_device_type!r}")
        return issues
    if parsed.event_ts is None:
        issues.append(f"Unparseable timestamp={parsed.raw_timestamp!r}")
        return issues

    device_bounds = bounds[parsed.device_type]
    for metric_name, bound in device_bounds.items():
        val = parsed.data_dict.get(metric_name)
        if bound.metric_kind == "boolean":
            if not isinstance(val, bool):
                issues.append(f"{metric_name}={val!r} is not a valid boolean")
            continue

        if isinstance(val, bool) or not isinstance(val, (int, float)):
            issues.append(f"{metric_name}={val!r} is not numeric")
            continue

        num_val = float(val)
        if not math.isfinite(num_val) or num_val < bound.physical_min or num_val > bound.physical_max:
            issues.append(
                f"{metric_name}={num_val} outside physical bounds [{bound.physical_min}, {bound.physical_max}]"
            )

    return issues


def _record_hourly_caught(result: DQResult, hour_key: int | None, anomaly_type: AnomalyType) -> None:
    result.total_caught += 1
    result.counts_by_type[anomaly_type] += 1
    if hour_key is not None:
        key = (hour_key, anomaly_type)
        result.hourly_caught_counts[key] = result.hourly_caught_counts.get(key, 0) + 1


def _quarantine_reading(
    result: DQResult,
    parsed: _ParsedReading,
    *,
    source_pipeline: SourcePipeline,
    anomaly_type: Literal["null_value", "out_of_range"],
    detail: str,
    seen_quarantine_uids: dict[str, int],
) -> None:
    raw_device_type_str = parsed.device_type or _truncate_str(parsed.raw_device_type, 32)
    raw_copy = _sanitize_json_value(copy.deepcopy(dict(parsed.raw_reading)))
    result.quarantined_readings.append(
        QuarantinedReading(
            quarantine_uid=_build_quarantine_uid(
                source_pipeline, anomaly_type, raw_copy, seen_quarantine_uids
            ),
            time_key=parsed.hour_key,
            device_id=_truncate_str(parsed.device_id, 32),
            device_type=raw_device_type_str,
            location_id=_truncate_str(parsed.location_id, 32),
            event_ts=parsed.event_ts,
            raw_timestamp=str(parsed.raw_timestamp) if parsed.raw_timestamp is not None else None,
            anomaly_type=anomaly_type,
            quarantine_detail=detail,
            raw_payload=raw_copy,
            source_pipeline=source_pipeline,
        )
    )
    result.quarantined_count += 1
    _record_hourly_caught(result, parsed.hour_key, anomaly_type)


def _merge_physical_bounds(
    overrides: Mapping[str, Mapping[str, PhysicalBound]] | None,
) -> dict[DeviceType, dict[str, PhysicalBound]]:
    merged: dict[DeviceType, dict[str, PhysicalBound]] = {
        dtype: dict(metrics) for dtype, metrics in DEFAULT_PHYSICAL_BOUNDS.items()
    }
    if overrides is None:
        return merged
    for dtype, metrics in overrides.items():
        if dtype in merged:
            merged[dtype].update(metrics)
    return merged


def run_dq_pipeline(
    raw_readings: Iterable[Mapping[str, Any]],
    physical_bounds: Mapping[str, Mapping[str, PhysicalBound]] | None = None,
    source_pipeline: SourcePipeline = "batch_etl",
    clean_sink: Callable[[CleanTelemetryReading], None] | None = None,
) -> DQResult:
    """Run deterministic 4-stage DQ validation over raw TelemetryReading records."""
    effective_bounds = _merge_physical_bounds(physical_bounds)
    result = DQResult()
    seen_by_device: dict[str, set[float]] = {}
    seen_quarantine_uids: dict[str, int] = {}

    for raw_reading in raw_readings:
        result.total_raw_readings += 1

        # Stage 1: Detect & normalize inconsistent_format
        parsed = _parse_reading(raw_reading)
        if parsed.hour_key is not None:
            result.hourly_raw_counts[parsed.hour_key] = (
                result.hourly_raw_counts.get(parsed.hour_key, 0) + 1
            )

        # Stage 2: Deduplicate by (device_id, normalized_timestamp) keeping first occurrence
        if parsed.device_id and parsed.event_ts is not None:
            dev_seen = seen_by_device.get(parsed.device_id)
            ts_epoch = parsed.event_ts.timestamp()
            if dev_seen is None:
                seen_by_device[parsed.device_id] = {ts_epoch}
            elif ts_epoch in dev_seen:
                result.deduplicated_count += 1
                _record_hourly_caught(result, parsed.hour_key, "duplicate")
                continue
            else:
                dev_seen.add(ts_epoch)

        # Stage 3: Quarantine null_value (missing/null/empty/NaN required fields)
        null_fields = _find_null_fields(parsed)
        if null_fields:
            _quarantine_reading(
                result,
                parsed,
                source_pipeline=source_pipeline,
                anomaly_type="null_value",
                detail=f"Missing or null required field(s): {', '.join(null_fields)}",
                seen_quarantine_uids=seen_quarantine_uids,
            )
            continue

        # Stage 4: Quarantine out_of_range (physical plausibility bounds & types)
        out_of_range_issues = _find_out_of_range_issues(parsed, effective_bounds)
        if out_of_range_issues:
            _quarantine_reading(
                result,
                parsed,
                source_pipeline=source_pipeline,
                anomaly_type="out_of_range",
                detail="; ".join(out_of_range_issues),
                seen_quarantine_uids=seen_quarantine_uids,
            )
            continue

        assert parsed.device_id is not None
        assert parsed.device_type is not None
        assert parsed.location_id is not None
        assert parsed.event_ts is not None

        if parsed.was_normalized:
            result.normalized_count += 1
            _record_hourly_caught(result, parsed.hour_key, "inconsistent_format")

        clean_rec = CleanTelemetryReading(
            device_id=sys.intern(parsed.device_id),
            device_type=sys.intern(parsed.device_type),  # type: ignore[arg-type]
            location_id=sys.intern(parsed.location_id),
            event_ts=parsed.event_ts,
            timestamp="",
            data=parsed.data_dict,
        )
        if clean_sink is not None:
            clean_sink(clean_rec)
        else:
            result.clean_readings.append(clean_rec)

    return result


def _extract_manifest_time_key(entry: Mapping[str, Any]) -> int:
    if entry.get("time_key") is not None:
        return int(entry["time_key"])
    raw_hour = entry.get("hour_start_utc")
    parsed_dt, _ = _normalize_timestamp(raw_hour)
    if parsed_dt is None:
        raise ValueError(f"Manifest entry missing valid time_key or hour_start_utc: {entry!r}")
    return to_wib_time_key(parsed_dt)


def reconcile_hourly_dq(
    dq_result: DQResult,
    manifest_entries: Iterable[Mapping[str, Any]],
) -> list[HourlyDQReport]:
    """Reconcile DQResult caught counts against ground-truth manifest entries at hourly WIB grain."""
    injected_by_key: dict[tuple[int, AnomalyType], int] = {}
    hour_keys: set[int] = set(dq_result.hourly_raw_counts.keys())
    hour_keys.update(hour_key for hour_key, _ in dq_result.hourly_caught_counts.keys())

    for entry in manifest_entries:
        time_key = _extract_manifest_time_key(entry)
        hour_keys.add(time_key)
        anomaly_type = entry.get("anomaly_type")
        if anomaly_type in ALL_ANOMALY_TYPES:
            key = (time_key, anomaly_type)
            injected_by_key[key] = injected_by_key.get(key, 0) + int(entry.get("injected_count", 0))

    reports: list[HourlyDQReport] = []
    for time_key in sorted(hour_keys):
        total_raw = dq_result.hourly_raw_counts.get(time_key, 0)
        for anomaly_type in ALL_ANOMALY_TYPES:
            injected = injected_by_key.get((time_key, anomaly_type), 0)
            caught = dq_result.hourly_caught_counts.get((time_key, anomaly_type), 0)
            quarantined = caught if anomaly_type in ("null_value", "out_of_range") else 0
            normalized = caught if anomaly_type == "inconsistent_format" else 0
            deduplicated = caught if anomaly_type == "duplicate" else 0
            detection_rate = round((caught / injected) * 100.0, 2) if injected > 0 else 0.0
            reports.append(
                HourlyDQReport(
                    time_key=time_key,
                    anomaly_type=anomaly_type,
                    total_raw_readings=total_raw,
                    injected_count=injected,
                    caught_count=caught,
                    quarantined_count=quarantined,
                    normalized_count=normalized,
                    deduplicated_count=deduplicated,
                    detection_rate_pct=detection_rate,
                )
            )

    return reports

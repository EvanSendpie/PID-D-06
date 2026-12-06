"""MySQL master data loader and auto-refreshing cache for Spark Structured Streaming."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
import json
import logging
import os
from pathlib import Path
import threading
import time
from typing import Any, Mapping

from src.etl.domain import AlertRule, DeviceMetadata, DeviceThreshold
from src.etl.dq import DEFAULT_PHYSICAL_BOUNDS, DeviceType, PhysicalBound
from src.simulator.catalog_loader import MySQLConfig, load_device_catalog_from_mysql

logger = logging.getLogger("hospital.streaming.master_data")

_PHYSICAL_BOUNDS_QUERY = """
SELECT
    device_type,
    metric_name,
    metric_kind,
    physical_min,
    physical_max
FROM device_thresholds
ORDER BY device_type, metric_name
"""

_THRESHOLDS_QUERY = """
SELECT
    device_type, metric_name, metric_kind,
    physical_min, physical_max,
    normal_min, normal_min_inclusive, normal_max, normal_max_inclusive,
    warning_duration_sec, critical_duration_sec, recovery_grace_sec
FROM device_thresholds
ORDER BY device_type, metric_name
"""

_ALERT_RULES_QUERY = """
SELECT
    rule_code, device_type, metric_name, severity, comparison_op, threshold_value,
    companion_metric, companion_op, companion_threshold, evaluation_priority
FROM operational_alert_rules
ORDER BY evaluation_priority, rule_code
"""

DEFAULT_SNAPSHOT_PATH = "/tmp/hospital_master_snapshot.json"


@dataclass(frozen=True)
class MasterDataSnapshot:
    """Point-in-time snapshot of MySQL devices and 4-stage DQ physical bounds."""

    devices: dict[str, DeviceMetadata]
    physical_bounds: dict[DeviceType, dict[str, PhysicalBound]]
    thresholds: dict[tuple[DeviceType, str], DeviceThreshold] = field(default_factory=dict)
    alert_rules: tuple[AlertRule, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "devices": {
                did: {
                    "device_id": d.device_id,
                    "device_name": d.device_name,
                    "device_type": d.device_type,
                    "zone_id": d.zone_id,
                    "location_id": d.location_id,
                    "location_name": d.location_name,
                    "ups_device_id": d.ups_device_id,
                }
                for did, d in self.devices.items()
            },
            "physical_bounds": {
                dtype: {
                    metric: {
                        "physical_min": b.physical_min,
                        "physical_max": b.physical_max,
                        "metric_kind": b.metric_kind,
                    }
                    for metric, b in metrics.items()
                }
                for dtype, metrics in self.physical_bounds.items()
            },
            "thresholds": [asdict(t) for t in self.thresholds.values()],
            "alert_rules": [asdict(r) for r in self.alert_rules],
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "MasterDataSnapshot":
        devices = {
            did: DeviceMetadata(**d)
            for did, d in payload["devices"].items()
        }
        physical_bounds: dict[DeviceType, dict[str, PhysicalBound]] = {
            dtype: {
                metric: PhysicalBound(**b)
                for metric, b in metrics.items()
            }
            for dtype, metrics in payload["physical_bounds"].items()
        }
        thresholds = {
            (t["device_type"], t["metric_name"]): DeviceThreshold(**t)
            for t in payload.get("thresholds", [])
        }
        alert_rules = tuple(AlertRule(**r) for r in payload.get("alert_rules", []))
        return cls(
            devices=devices,
            physical_bounds=physical_bounds,
            thresholds=thresholds,
            alert_rules=alert_rules,
        )


def load_physical_bounds_from_mysql(
    config: MySQLConfig | None = None,
) -> dict[DeviceType, dict[str, PhysicalBound]]:
    """Load physical plausibility bounds from MySQL device_thresholds."""
    import pymysql

    cfg = config if config is not None else MySQLConfig.from_env()
    conn = pymysql.connect(
        host=cfg.host,
        port=cfg.port,
        user=cfg.user,
        password=cfg.password,
        database=cfg.database,
        charset="utf8mb4",
        connect_timeout=5,
        read_timeout=10,
    )
    try:
        with conn.cursor() as cursor:
            cursor.execute(_PHYSICAL_BOUNDS_QUERY)
            rows = cursor.fetchall()
    finally:
        conn.close()

    bounds: dict[DeviceType, dict[str, PhysicalBound]] = {
        dtype: dict(metrics) for dtype, metrics in DEFAULT_PHYSICAL_BOUNDS.items()
    }
    for device_type, metric_name, metric_kind, physical_min, physical_max in rows:
        if device_type in bounds:
            bounds[device_type][str(metric_name)] = PhysicalBound(
                physical_min=float(physical_min),
                physical_max=float(physical_max),
                metric_kind=metric_kind,
            )
    return bounds


def _opt_float(value: Any) -> float | None:
    return float(value) if value is not None else None


def _mysql_fetch_all(config: MySQLConfig | None, query: str) -> list[tuple[Any, ...]]:
    import pymysql

    cfg = config if config is not None else MySQLConfig.from_env()
    conn = pymysql.connect(
        host=cfg.host,
        port=cfg.port,
        user=cfg.user,
        password=cfg.password,
        database=cfg.database,
        charset="utf8mb4",
        connect_timeout=5,
        read_timeout=10,
    )
    try:
        with conn.cursor() as cursor:
            cursor.execute(query)
            return list(cursor.fetchall())
    finally:
        conn.close()


def load_thresholds_from_mysql(
    config: MySQLConfig | None = None,
) -> dict[tuple[DeviceType, str], DeviceThreshold]:
    """Load dual thresholds and excursion durations (300s/1800s) from MySQL device_thresholds."""
    result: dict[tuple[DeviceType, str], DeviceThreshold] = {}
    for row in _mysql_fetch_all(config, _THRESHOLDS_QUERY):
        (dtype, metric, kind, pmin, pmax, nmin, nmin_inc, nmax, nmax_inc, warn, crit, grace) = row
        result[(dtype, str(metric))] = DeviceThreshold(
            device_type=dtype,
            metric_name=str(metric),
            metric_kind=kind,
            physical_min=float(pmin),
            physical_max=float(pmax),
            normal_min=_opt_float(nmin),
            normal_min_inclusive=bool(nmin_inc),
            normal_max=_opt_float(nmax),
            normal_max_inclusive=bool(nmax_inc),
            warning_duration_sec=int(warn),
            critical_duration_sec=int(crit),
            recovery_grace_sec=int(grace),
        )
    return result


def load_alert_rules_from_mysql(config: MySQLConfig | None = None) -> tuple[AlertRule, ...]:
    """Load declarative OperationalAlert rules from MySQL operational_alert_rules."""
    rules: list[AlertRule] = []
    for row in _mysql_fetch_all(config, _ALERT_RULES_QUERY):
        (code, dtype, metric, sev, op, thr, comp_metric, comp_op, comp_thr, prio) = row
        rules.append(
            AlertRule(
                rule_code=str(code),
                device_type=dtype,
                metric_name=str(metric),
                severity=sev,
                comparison_op=op,
                threshold_value=_opt_float(thr),
                companion_metric=comp_metric,
                companion_op=comp_op,
                companion_threshold=_opt_float(comp_thr),
                evaluation_priority=int(prio),
            )
        )
    return tuple(rules)


def write_snapshot_file(snapshot: MasterDataSnapshot, path: str = DEFAULT_SNAPSHOT_PATH) -> None:
    """Atomically write master data snapshot JSON so Spark local[2] workers see updates."""
    target = Path(path)
    tmp_path = target.with_suffix(f".tmp.{os.getpid()}")
    tmp_path.write_text(json.dumps(snapshot.to_dict()), encoding="utf-8")
    os.replace(tmp_path, target)


def read_snapshot_file(path: str = DEFAULT_SNAPSHOT_PATH) -> MasterDataSnapshot:
    return MasterDataSnapshot.from_dict(json.loads(Path(path).read_text(encoding="utf-8")))


class MasterDataCache:
    """Thread-safe MySQL master data cache refreshing within <= refresh_interval_sec."""

    def __init__(
        self,
        *,
        config: MySQLConfig | None = None,
        refresh_interval_sec: float = 30.0,
        snapshot_path: str = DEFAULT_SNAPSHOT_PATH,
    ) -> None:
        self._config = config if config is not None else MySQLConfig.from_env()
        self._refresh_interval_sec = refresh_interval_sec
        self._snapshot_path = snapshot_path
        self._lock = threading.Lock()
        self._last_refresh_mono = 0.0
        self._snapshot: MasterDataSnapshot | None = None

    def get_snapshot(self) -> MasterDataSnapshot:
        now_mono = time.monotonic()
        with self._lock:
            if (
                self._snapshot is None
                or (now_mono - self._last_refresh_mono) >= self._refresh_interval_sec
            ):
                devices = load_device_catalog_from_mysql(self._config)
                physical_bounds = load_physical_bounds_from_mysql(self._config)
                snapshot = MasterDataSnapshot(
                    devices=devices,
                    physical_bounds=physical_bounds,
                    thresholds=load_thresholds_from_mysql(self._config),
                    alert_rules=load_alert_rules_from_mysql(self._config),
                )
                write_snapshot_file(snapshot, self._snapshot_path)
                self._snapshot = snapshot
                self._last_refresh_mono = time.monotonic()
                logger.info("Refreshed MySQL master data: devices=%d", len(devices))
            return self._snapshot

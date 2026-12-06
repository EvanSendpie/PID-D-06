"""PostgreSQL `serving` schema persistence and 24-hour window housekeeping."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import os
from typing import Any, Iterable, Literal

from src.etl.domain import DomainState, FridgeExcursionState, OperationalAlertRecord
from src.etl.dq import _ensure_utc
from src.streaming.pipeline import DeviceLatestRow, WindowAggregateRow

WindowTableName = Literal["rt_window_1m", "rt_window_15m"]

_WINDOW_UPSERT_SQL: dict[WindowTableName, str] = {
    table: f"""
        INSERT INTO serving.{table} (
            window_start,
            window_end,
            location_id,
            device_type,
            zone_id,
            reading_count,
            avg_temp_c,
            min_temp_c,
            max_temp_c,
            avg_humidity_pct,
            avg_pressure_pa,
            min_pressure_pa,
            avg_load_pct,
            max_load_pct,
            avg_battery_pct,
            min_battery_pct,
            on_battery_count,
            door_open_count,
            updated_at
        )
        VALUES (
            %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, NOW()
        )
        ON CONFLICT (window_start, location_id, device_type) DO UPDATE SET
            window_end       = EXCLUDED.window_end,
            zone_id          = EXCLUDED.zone_id,
            reading_count    = EXCLUDED.reading_count,
            avg_temp_c       = EXCLUDED.avg_temp_c,
            min_temp_c       = EXCLUDED.min_temp_c,
            max_temp_c       = EXCLUDED.max_temp_c,
            avg_humidity_pct = EXCLUDED.avg_humidity_pct,
            avg_pressure_pa  = EXCLUDED.avg_pressure_pa,
            min_pressure_pa  = EXCLUDED.min_pressure_pa,
            avg_load_pct     = EXCLUDED.avg_load_pct,
            max_load_pct     = EXCLUDED.max_load_pct,
            avg_battery_pct  = EXCLUDED.avg_battery_pct,
            min_battery_pct  = EXCLUDED.min_battery_pct,
            on_battery_count = EXCLUDED.on_battery_count,
            door_open_count  = EXCLUDED.door_open_count,
            updated_at       = NOW()
    """
    for table in ("rt_window_1m", "rt_window_15m")
}

_DEVICE_LATEST_UPSERT_SQL = """
    INSERT INTO serving.rt_device_latest (
        device_id,
        device_name,
        device_type,
        zone_id,
        location_id,
        last_event_ts,
        temp_c,
        humidity_pct,
        pressure_pa,
        door_open,
        load_pct,
        battery_pct,
        on_battery,
        health_status,
        updated_at
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
    ON CONFLICT (device_id) DO UPDATE SET
        device_name   = EXCLUDED.device_name,
        device_type   = EXCLUDED.device_type,
        zone_id       = EXCLUDED.zone_id,
        location_id   = EXCLUDED.location_id,
        last_event_ts = EXCLUDED.last_event_ts,
        temp_c        = EXCLUDED.temp_c,
        humidity_pct  = EXCLUDED.humidity_pct,
        pressure_pa   = EXCLUDED.pressure_pa,
        door_open     = EXCLUDED.door_open,
        load_pct      = EXCLUDED.load_pct,
        battery_pct   = EXCLUDED.battery_pct,
        on_battery    = EXCLUDED.on_battery,
        health_status = EXCLUDED.health_status,
        updated_at    = NOW()
    WHERE serving.rt_device_latest.last_event_ts < EXCLUDED.last_event_ts
"""

_WINDOW_PRUNE_SQL: dict[WindowTableName, str] = {
    table: f"DELETE FROM serving.{table} WHERE window_end < %s"
    for table in ("rt_window_1m", "rt_window_15m")
}


_EXCURSION_STATE_UPSERT_SQL = """
    INSERT INTO serving.rt_excursion_state (
        device_id, zone_id, location_id, state, excursion_id, started_at,
        last_excursion_ts, recovery_started_ts, last_event_ts, duration_sec,
        severity, cause, peak_temp_c, min_temp_c, last_temp_c, last_door_open,
        alert_emitted_severity, updated_at
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
    ON CONFLICT (device_id) DO UPDATE SET
        zone_id                = EXCLUDED.zone_id,
        location_id            = EXCLUDED.location_id,
        state                  = EXCLUDED.state,
        excursion_id           = EXCLUDED.excursion_id,
        started_at             = EXCLUDED.started_at,
        last_excursion_ts      = EXCLUDED.last_excursion_ts,
        recovery_started_ts    = EXCLUDED.recovery_started_ts,
        last_event_ts          = EXCLUDED.last_event_ts,
        duration_sec           = EXCLUDED.duration_sec,
        severity               = EXCLUDED.severity,
        cause                  = EXCLUDED.cause,
        peak_temp_c            = EXCLUDED.peak_temp_c,
        min_temp_c             = EXCLUDED.min_temp_c,
        last_temp_c            = EXCLUDED.last_temp_c,
        last_door_open         = EXCLUDED.last_door_open,
        alert_emitted_severity = EXCLUDED.alert_emitted_severity,
        updated_at             = NOW()
"""

_EXCURSION_STATE_SELECT_SQL = """
    SELECT device_id, zone_id, location_id, state, excursion_id, started_at,
           last_excursion_ts, recovery_started_ts, last_event_ts, duration_sec,
           severity, cause, peak_temp_c, min_temp_c, last_temp_c, last_door_open,
           alert_emitted_severity
    FROM serving.rt_excursion_state
"""

# A RESOLVED row is terminal: a late/replayed batch must never resurrect it.
_ALERT_UPSERT_SQL = """
    INSERT INTO serving.rt_active_alerts (
        alert_dedup_key, device_id, device_name, device_type, zone_id, location_id,
        location_name, alert_code, severity, status, last_transition, excursion_cause,
        metric_name, current_value, threshold_value, started_at, escalated_at,
        last_seen_at, resolved_at, duration_sec, message, updated_at
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
    ON CONFLICT (alert_dedup_key) DO UPDATE SET
        severity        = EXCLUDED.severity,
        status          = EXCLUDED.status,
        last_transition = EXCLUDED.last_transition,
        excursion_cause = EXCLUDED.excursion_cause,
        current_value   = EXCLUDED.current_value,
        threshold_value = EXCLUDED.threshold_value,
        escalated_at    = EXCLUDED.escalated_at,
        last_seen_at    = EXCLUDED.last_seen_at,
        resolved_at     = EXCLUDED.resolved_at,
        duration_sec    = EXCLUDED.duration_sec,
        message         = EXCLUDED.message,
        updated_at      = NOW()
    WHERE serving.rt_active_alerts.status <> 'RESOLVED'
"""

_OPEN_ALERTS_SELECT_SQL = """
    SELECT alert_dedup_key, device_id, device_name, device_type, zone_id, location_id,
           location_name, alert_code, severity, status, last_transition, excursion_cause,
           metric_name, current_value, threshold_value, started_at, escalated_at,
           last_seen_at, resolved_at, duration_sec, message
    FROM serving.rt_active_alerts
    WHERE status IN ('ACTIVE', 'ESCALATED')
"""

_UPS_BATTERY_SELECT_SQL = """
    SELECT device_id, on_battery FROM serving.rt_device_latest
    WHERE device_type = 'ups_unit' AND on_battery IS NOT NULL
"""

_RESOLVED_ALERT_PRUNE_SQL = """
    DELETE FROM serving.rt_active_alerts
    WHERE status = 'RESOLVED' AND resolved_at < %s
"""

_ALERT_COLUMNS = (
    "alert_dedup_key", "device_id", "device_name", "device_type", "zone_id", "location_id",
    "location_name", "alert_code", "severity", "status", "last_transition", "excursion_cause",
    "metric_name", "current_value", "threshold_value", "started_at", "escalated_at",
    "last_seen_at", "resolved_at", "duration_sec", "message",
)

_EXCURSION_COLUMNS = (
    "device_id", "zone_id", "location_id", "state", "excursion_id", "started_at",
    "last_excursion_ts", "recovery_started_ts", "last_event_ts", "duration_sec",
    "severity", "cause", "peak_temp_c", "min_temp_c", "last_temp_c", "last_door_open",
    "alert_emitted_severity",
)

_TS_FIELDS = (
    "started_at", "last_excursion_ts", "recovery_started_ts", "last_event_ts",
    "escalated_at", "last_seen_at", "resolved_at",
)


def _ts_param(value: datetime | None) -> datetime | None:
    return _ensure_utc(value) if value is not None else None


@dataclass(frozen=True)
class PostgresConfig:
    """Connection settings for PostgreSQL hospital_dw database."""

    host: str
    port: int
    database: str
    user: str
    password: str

    @classmethod
    def from_env(cls) -> "PostgresConfig":
        return cls(
            host=os.getenv("POSTGRES_HOST", "postgres"),
            port=int(os.getenv("POSTGRES_PORT", "5432")),
            database=os.getenv("DW_DB_NAME", "hospital_dw"),
            user=os.getenv("DW_DB_USER", "hospital_dw_user"),
            password=os.getenv("DW_DB_PASSWORD", "hospital_dw_dev_pass"),
        )


def connect_serving_db(config: PostgresConfig | None = None) -> Any:
    """Open a psycopg2 connection to the PostgreSQL serving/dw database."""
    import psycopg2

    cfg = config if config is not None else PostgresConfig.from_env()
    return psycopg2.connect(
        host=cfg.host,
        port=cfg.port,
        dbname=cfg.database,
        user=cfg.user,
        password=cfg.password,
        connect_timeout=5,
    )


class ServingStore:
    """Idempotent UPSERT and 24-hour pruning operations for schema `serving`."""

    def __init__(self, conn: Any) -> None:
        self._conn = conn

    def upsert_window_aggregates(
        self,
        table_name: WindowTableName,
        rows: Iterable[WindowAggregateRow],
    ) -> int:
        if table_name not in _WINDOW_UPSERT_SQL:
            raise ValueError(f"Unsupported serving window table: {table_name!r}")

        param_rows = [
            (
                _ensure_utc(row.window_start),
                _ensure_utc(row.window_end),
                row.location_id,
                row.device_type,
                row.zone_id,
                int(row.reading_count),
                row.avg_temp_c,
                row.min_temp_c,
                row.max_temp_c,
                row.avg_humidity_pct,
                row.avg_pressure_pa,
                row.min_pressure_pa,
                row.avg_load_pct,
                row.max_load_pct,
                row.avg_battery_pct,
                row.min_battery_pct,
                int(row.on_battery_count),
                int(row.door_open_count),
            )
            for row in rows
        ]
        if not param_rows:
            return 0

        with self._conn.cursor() as cur:
            cur.executemany(_WINDOW_UPSERT_SQL[table_name], param_rows)
        self._conn.commit()
        return len(param_rows)

    def upsert_device_latest(self, rows: Iterable[DeviceLatestRow]) -> int:
        param_rows = [
            (
                row.device_id,
                row.device_name,
                row.device_type,
                row.zone_id,
                row.location_id,
                _ensure_utc(row.last_event_ts),
                row.temp_c,
                row.humidity_pct,
                row.pressure_pa,
                row.door_open,
                row.load_pct,
                row.battery_pct,
                row.on_battery,
                row.health_status,
            )
            for row in rows
        ]
        if not param_rows:
            return 0

        with self._conn.cursor() as cur:
            cur.executemany(_DEVICE_LATEST_UPSERT_SQL, param_rows)
        self._conn.commit()
        return len(param_rows)

    def save_alert_state(
        self,
        fridge_states: Iterable[FridgeExcursionState],
        alerts: Iterable[OperationalAlertRecord],
    ) -> None:
        """Atomically persist ColdChainExcursion state + deduplicated OperationalAlert upserts."""
        state_rows = [
            tuple(_ts_param(v) if k in _TS_FIELDS else v for k, v in ((c, getattr(s, c)) for c in _EXCURSION_COLUMNS))
            for s in fridge_states
        ]
        alert_rows = [
            tuple(_ts_param(v) if k in _TS_FIELDS else v for k, v in ((c, getattr(a, c)) for c in _ALERT_COLUMNS))
            for a in alerts
        ]
        if not state_rows and not alert_rows:
            return
        with self._conn.cursor() as cur:
            if state_rows:
                cur.executemany(_EXCURSION_STATE_UPSERT_SQL, state_rows)
            if alert_rows:
                cur.executemany(_ALERT_UPSERT_SQL, alert_rows)
        self._conn.commit()

    def load_domain_state(self) -> DomainState:
        """Rebuild DomainState (fridge excursion state + open alerts) after a container restart."""
        state = DomainState()
        with self._conn.cursor() as cur:
            cur.execute(_EXCURSION_STATE_SELECT_SQL)
            for row in cur.fetchall():
                values = dict(zip(_EXCURSION_COLUMNS, row))
                fstate = FridgeExcursionState(**values)
                state.fridge_states[fstate.device_id] = fstate
                if fstate.last_event_ts is not None:
                    state.last_device_ts[fstate.device_id] = fstate.last_event_ts
            cur.execute(_OPEN_ALERTS_SELECT_SQL)
            for row in cur.fetchall():
                values = dict(zip(_ALERT_COLUMNS, row))
                alert = OperationalAlertRecord(**values)
                state.active_alerts[f"{alert.device_id}:{alert.alert_code}"] = alert
            cur.execute(_UPS_BATTERY_SELECT_SQL)
            for device_id, on_battery in cur.fetchall():
                state.ups_on_battery[device_id] = bool(on_battery)
        self._conn.commit()
        return state

    def prune_resolved_alerts(
        self,
        *,
        retention_hours: int = 24,
        reference_ts: datetime | None = None,
    ) -> int:
        """Keep every open alert; drop RESOLVED history older than retention_hours."""
        if retention_hours <= 0:
            raise ValueError(f"retention_hours must be > 0, got {retention_hours}")
        cutoff = _ensure_utc(reference_ts or datetime.now(timezone.utc)) - timedelta(
            hours=retention_hours
        )
        with self._conn.cursor() as cur:
            cur.execute(_RESOLVED_ALERT_PRUNE_SQL, (cutoff,))
            deleted = int(cur.rowcount or 0)
        self._conn.commit()
        return deleted

    def prune_expired_windows(
        self,
        *,
        retention_hours: int = 24,
        reference_ts: datetime | None = None,
    ) -> dict[WindowTableName, int]:
        if retention_hours <= 0:
            raise ValueError(f"retention_hours must be > 0, got {retention_hours}")
        cutoff = _ensure_utc(reference_ts or datetime.now(timezone.utc)) - timedelta(
            hours=retention_hours
        )
        deleted: dict[WindowTableName, int] = {}
        with self._conn.cursor() as cur:
            for table_name in ("rt_window_1m", "rt_window_15m"):
                cur.execute(_WINDOW_PRUNE_SQL[table_name], (cutoff,))
                deleted[table_name] = int(cur.rowcount or 0)
        self._conn.commit()
        return deleted

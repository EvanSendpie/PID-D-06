"""Pre-aged ColdChainExcursion demo scenario (ADR-0004).

Production thresholds stay at 300s/1800s in MySQL. Instead, the simulator replays an
event-time history in which two MedicineFridges already started drifting out of range
just before the WARNING / CRITICAL duration limits, then keeps them out of range live:

* FRG-PHARM-01 started 4m30s ago -> WARNING (>300s) ~30s after the demo starts
* FRG-LAB-01  started 29m30s ago -> CRITICAL (>1800s) ~30s after the demo starts
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
import os
from typing import Any, Mapping

from src.etl.dq import _ensure_utc
from src.simulator.telemetry import _format_utc_iso

DEMO_FRIDGE_LOCATIONS: Mapping[str, str] = {
    "FRG-PHARM-01": "LOC-PHARM-COLD01",
    "FRG-LAB-01": "LOC-LAB-COLD01",
}


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class PreAgedDemoConfig:
    """Env-configurable demo switches (default: disabled = normal production behaviour)."""

    enabled: bool = False
    pharm_age_sec: float = 270.0
    lab_age_sec: float = 1770.0
    excursion_temp_c: float = 9.5
    backfill_step_sec: float = 5.0

    @classmethod
    def from_env(cls) -> "PreAgedDemoConfig":
        return cls(
            enabled=_env_bool("SIMULATOR_PREAGED_DEMO", False),
            pharm_age_sec=float(os.getenv("PREAGED_PHARM_AGE_SEC", "270")),
            lab_age_sec=float(os.getenv("PREAGED_LAB_AGE_SEC", "1770")),
            excursion_temp_c=float(os.getenv("PREAGED_EXCURSION_TEMP_C", "9.5")),
            backfill_step_sec=float(os.getenv("PREAGED_BACKFILL_STEP_SEC", "5")),
        )


class PreAgedExcursionScenario:
    """Generates the historical backfill and overrides live fridge readings during the demo."""

    def __init__(self, config: PreAgedDemoConfig) -> None:
        self._config = config
        self._ages = {
            "FRG-PHARM-01": config.pharm_age_sec,
            "FRG-LAB-01": config.lab_age_sec,
        }

    @property
    def enabled(self) -> bool:
        return self._config.enabled

    def _reading(self, device_id: str, ts: datetime, jitter: float) -> dict[str, Any]:
        return {
            "device_id": device_id,
            "device_type": "medicine_fridge",
            "location_id": DEMO_FRIDGE_LOCATIONS[device_id],
            "timestamp": _format_utc_iso(ts),
            "data": {
                "temp_c": round(self._config.excursion_temp_c + jitter, 2),
                "door_open": False,
            },
        }

    def backfill(self, now: datetime) -> list[dict[str, Any]]:
        """Out-of-range readings from (now - age) up to (not including) now, in event-time order."""
        if not self._config.enabled:
            return []
        now_utc = _ensure_utc(now)
        step = max(self._config.backfill_step_sec, 1.0)
        timed: list[tuple[datetime, str, dict[str, Any]]] = []
        for device_id, age_sec in self._ages.items():
            offset = age_sec
            index = 0
            while offset > 0.0:
                ts = now_utc - timedelta(seconds=offset)
                timed.append((ts, device_id, self._reading(device_id, ts, 0.1 * ((index % 3) - 1))))
                offset -= step
                index += 1
        timed.sort(key=lambda item: (item[0], item[1]))
        return [reading for _, _, reading in timed]

    def override_live(self, readings: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Keep the demo fridges out of range on live ticks so the excursion keeps ageing."""
        if not self._config.enabled:
            return readings
        out: list[dict[str, Any]] = []
        for reading in readings:
            device_id = reading.get("device_id")
            if device_id in self._ages:
                reading = {
                    **reading,
                    "data": {"temp_c": self._config.excursion_temp_c, "door_open": False},
                }
            out.append(reading)
        return out

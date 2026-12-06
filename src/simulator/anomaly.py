"""Controlled, mutually exclusive 4-type DataQualityAnomaly injector & ground-truth manifest."""

from __future__ import annotations

import copy
from dataclasses import dataclass
from datetime import datetime, timezone
import os
import random
from typing import Any, Iterable, Mapping

from src.etl.dq import AnomalyType, WIB_TZ, _ensure_utc, to_wib_time_key

_DEVICE_TYPE_FORMAT_VARIANTS: dict[str, tuple[str, ...]] = {
    "medicine_fridge": ("Medicine_Fridge", "MEDICINE_FRIDGE", "MedicineFridge"),
    "critical_room": ("Critical_Room", "CRITICAL_ROOM", "CriticalRoom"),
    "ups_unit": ("Ups_Unit", "UPS_UNIT", "UpsUnit"),
}

_NULL_CANDIDATE_FIELDS: dict[str, tuple[str, ...]] = {
    "medicine_fridge": ("temp_c", "door_open"),
    "critical_room": ("temp_c", "humidity_pct", "pressure_pa"),
    "ups_unit": ("load_pct", "battery_pct", "on_battery"),
}

_OUT_OF_RANGE_CHOICES: dict[str, dict[str, tuple[float, float]]] = {
    "medicine_fridge": {"temp_c": (-40.0, 75.5)},
    "critical_room": {
        "temp_c": (-25.0, 72.0),
        "humidity_pct": (-10.0, 145.0),
        "pressure_pa": (-85.0, 140.0),
    },
    "ups_unit": {
        "load_pct": (-15.0, 165.0),
        "battery_pct": (-12.0, 135.0),
    },
}

_BOOLEAN_FIELD_BY_TYPE: dict[str, str] = {
    "medicine_fridge": "door_open",
    "ups_unit": "on_battery",
}


@dataclass(frozen=True)
class AnomalyRates:
    """Injection probability per reading for each mutually exclusive DataQualityAnomaly."""

    null_value: float = 0.015
    out_of_range: float = 0.015
    duplicate: float = 0.015
    inconsistent_format: float = 0.015

    def __post_init__(self) -> None:
        rates = (
            self.null_value,
            self.out_of_range,
            self.duplicate,
            self.inconsistent_format,
        )
        if any(r < 0.0 for r in rates):
            raise ValueError(f"Anomaly rates must be >= 0.0, got {self!r}")
        if sum(rates) > 1.0:
            raise ValueError(
                f"Sum of mutually exclusive anomaly rates must be <= 1.0, got {sum(rates):.4f}"
            )

    @classmethod
    def from_env(cls) -> "AnomalyRates":
        return cls(
            null_value=float(os.getenv("DQ_NULL_RATE", "0.015")),
            out_of_range=float(os.getenv("DQ_OUT_OF_RANGE_RATE", "0.015")),
            duplicate=float(os.getenv("DQ_DUPLICATE_RATE", "0.015")),
            inconsistent_format=float(os.getenv("DQ_INCONSISTENT_FORMAT_RATE", "0.015")),
        )


@dataclass(frozen=True)
class InjectionBatchResult:
    """Output batch of readings (without is_dirty labels) plus hourly manifest count deltas."""

    readings: list[dict[str, Any]]
    manifest_deltas: dict[tuple[int, AnomalyType], int]


def _parse_utc_iso(ts_str: str) -> datetime:
    iso = ts_str[:-1] + "+00:00" if ts_str.endswith("Z") else ts_str
    return _ensure_utc(datetime.fromisoformat(iso))


def wib_time_key_to_hour_start_utc(time_key: int) -> datetime:
    """Convert WIB integer time_key (YYYYMMDDHH) to its UTC hour start datetime."""
    wib_hour = datetime.strptime(str(time_key), "%Y%m%d%H").replace(tzinfo=WIB_TZ)
    return wib_hour.astimezone(timezone.utc)


class AnomalyInjector:
    """Injects 4 mutually exclusive DataQualityAnomaly types without adding is_dirty flags."""

    def __init__(
        self,
        rates: AnomalyRates | None = None,
        seed: int | None = None,
    ) -> None:
        self.rates = rates if rates is not None else AnomalyRates()
        self._rng = random.Random(seed)
        self._last_clean_by_device: dict[str, tuple[int, dict[str, Any]]] = {}

    def process_batch(self, clean_readings: Iterable[Mapping[str, Any]]) -> InjectionBatchResult:
        """Apply at most 1 anomaly per reading and return emitted readings + manifest deltas."""
        emitted: list[dict[str, Any]] = []
        manifest_deltas: dict[tuple[int, AnomalyType], int] = {}

        null_cutoff = self.rates.null_value
        out_of_range_cutoff = null_cutoff + self.rates.out_of_range
        duplicate_cutoff = out_of_range_cutoff + self.rates.duplicate
        inconsistent_format_cutoff = duplicate_cutoff + self.rates.inconsistent_format

        for raw in clean_readings:
            reading = copy.deepcopy(dict(raw))
            device_id = str(reading["device_id"])
            utc_ts = _parse_utc_iso(str(reading["timestamp"]))
            time_key = to_wib_time_key(utc_ts)

            roll = self._rng.random()
            if roll < null_cutoff:
                emitted.append(self._inject_null_value(reading))
                self._increment_delta(manifest_deltas, time_key, "null_value")
            elif roll < out_of_range_cutoff:
                emitted.append(self._inject_out_of_range(reading))
                self._increment_delta(manifest_deltas, time_key, "out_of_range")
            elif roll < duplicate_cutoff:
                prior = self._last_clean_by_device.get(device_id)
                if prior is not None and prior[0] == time_key:
                    emitted.append(copy.deepcopy(prior[1]))
                    self._increment_delta(manifest_deltas, time_key, "duplicate")
                else:
                    emitted.append(reading)
                    self._last_clean_by_device[device_id] = (time_key, copy.deepcopy(reading))
            elif roll < inconsistent_format_cutoff:
                emitted.append(self._inject_inconsistent_format(reading, utc_ts))
                self._increment_delta(manifest_deltas, time_key, "inconsistent_format")
            else:
                emitted.append(reading)
                self._last_clean_by_device[device_id] = (time_key, copy.deepcopy(reading))

        return InjectionBatchResult(readings=emitted, manifest_deltas=manifest_deltas)

    @staticmethod
    def _increment_delta(
        deltas: dict[tuple[int, AnomalyType], int],
        time_key: int,
        anomaly_type: AnomalyType,
    ) -> None:
        key = (time_key, anomaly_type)
        deltas[key] = deltas.get(key, 0) + 1

    def _inject_null_value(self, reading: dict[str, Any]) -> dict[str, Any]:
        device_type = str(reading["device_type"])
        target_field = self._rng.choice(_NULL_CANDIDATE_FIELDS[device_type])
        reading["data"][target_field] = None
        return reading

    def _inject_out_of_range(self, reading: dict[str, Any]) -> dict[str, Any]:
        device_type = str(reading["device_type"])
        metric_options = _OUT_OF_RANGE_CHOICES[device_type]
        metric_name = self._rng.choice(tuple(metric_options.keys()))
        reading["data"][metric_name] = self._rng.choice(metric_options[metric_name])
        return reading

    def _inject_inconsistent_format(self, reading: dict[str, Any], utc_ts: datetime) -> dict[str, Any]:
        device_type = str(reading["device_type"])
        bool_field = _BOOLEAN_FIELD_BY_TYPE.get(device_type)
        mutation_choices = ["device_type_case", "timestamp_wib", "timestamp_slash"]
        if bool_field is not None:
            mutation_choices.append("boolean_string")

        mutation = self._rng.choice(mutation_choices)
        if mutation == "device_type_case":
            reading["device_type"] = self._rng.choice(_DEVICE_TYPE_FORMAT_VARIANTS[device_type])
        elif mutation == "timestamp_wib":
            wib_ts = utc_ts.astimezone(WIB_TZ)
            if wib_ts.microsecond:
                reading["timestamp"] = wib_ts.isoformat(timespec="milliseconds")
            else:
                reading["timestamp"] = wib_ts.strftime("%Y-%m-%dT%H:%M:%S+07:00")
        elif mutation == "timestamp_slash":
            if utc_ts.microsecond:
                reading["timestamp"] = f"{utc_ts.strftime('%Y/%m/%d %H:%M:%S')}.{utc_ts.microsecond:06d}"
            else:
                reading["timestamp"] = utc_ts.strftime("%Y/%m/%d %H:%M:%S")
        elif mutation == "boolean_string" and bool_field is not None:
            val = bool(reading["data"][bool_field])
            reading["data"][bool_field] = "true" if val else "false"

        return reading

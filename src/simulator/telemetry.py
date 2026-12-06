"""Realistic 20-device HospitalZone telemetry generator with cross-device UpsUnit correlation."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import random
from typing import Any, Mapping

from src.etl.domain import DEFAULT_DEVICE_CATALOG, DeviceMetadata
from src.etl.dq import WIB_TZ, _ensure_utc


def _clamp(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


def _format_utc_iso(utc_ts: datetime) -> str:
    millis = utc_ts.microsecond // 1000
    if millis == 0:
        return utc_ts.strftime("%Y-%m-%dT%H:%M:%SZ")
    return f"{utc_ts.strftime('%Y-%m-%dT%H:%M:%S')}.{millis:03d}Z"


def _is_icu_shift_handover(wib_ts: datetime) -> bool:
    return wib_ts.hour in (7, 14, 21) and 0 <= wib_ts.minute < 20


def _is_ok_operating_hours(wib_ts: datetime) -> bool:
    return wib_ts.weekday() < 5 and 7 <= wib_ts.hour < 16


def _is_pharm_distribution_hours(wib_ts: datetime) -> bool:
    return wib_ts.weekday() < 5 and 8 <= wib_ts.hour < 15


def _is_lab_afternoon_spike(wib_ts: datetime) -> bool:
    return 13 <= wib_ts.hour < 15


@dataclass
class _FridgeThermalState:
    temp_c: float = 4.5


@dataclass
class _UpsElectricalState:
    battery_pct: float = 98.0


@dataclass(frozen=True)
class _UpsTelemetrySnapshot:
    load_pct: float
    battery_pct: float
    on_battery: bool


class HospitalTelemetryGenerator:
    """Generates realistic 5-field TelemetryReading records for all 20 hospital devices."""

    def __init__(
        self,
        devices: Mapping[str, DeviceMetadata] | None = None,
        seed: int | None = None,
    ) -> None:
        self._devices: dict[str, DeviceMetadata] = (
            dict(devices) if devices is not None else dict(DEFAULT_DEVICE_CATALOG)
        )
        self._rng = random.Random(seed)
        self._ordered_devices = sorted(
            self._devices.values(),
            key=lambda d: (0 if d.device_type == "ups_unit" else 1, d.zone_id, d.device_id),
        )
        self._last_tick_utc: datetime | None = None
        self._fridge_state: dict[str, _FridgeThermalState] = {
            d.device_id: _FridgeThermalState(temp_c=4.2 + self._rng.uniform(-0.4, 0.6))
            for d in self._ordered_devices
            if d.device_type == "medicine_fridge"
        }
        self._ups_state: dict[str, _UpsElectricalState] = {
            d.device_id: _UpsElectricalState(battery_pct=97.0 + self._rng.uniform(0.0, 2.5))
            for d in self._ordered_devices
            if d.device_type == "ups_unit"
        }

    def generate_tick(self, event_ts: datetime) -> list[dict[str, Any]]:
        """Generate one 5-field TelemetryReading per device for the given UTC instant."""
        utc_ts = _ensure_utc(event_ts)
        ts_str = _format_utc_iso(utc_ts)
        wib_ts = utc_ts.astimezone(WIB_TZ)

        dt_sec = self._compute_dt_and_reset_if_needed(utc_ts)
        ups_snapshots: dict[str, _UpsTelemetrySnapshot] = {}
        readings: list[dict[str, Any]] = []

        for device in self._ordered_devices:
            if device.device_type == "ups_unit":
                snapshot = self._generate_ups_snapshot(device, wib_ts, dt_sec)
                ups_snapshots[device.device_id] = snapshot
                data: dict[str, Any] = {
                    "load_pct": snapshot.load_pct,
                    "battery_pct": snapshot.battery_pct,
                    "on_battery": snapshot.on_battery,
                }
            elif device.device_type == "critical_room":
                ups_snapshot = ups_snapshots.get(device.ups_device_id or "")
                data = self._generate_critical_room_data(device, wib_ts, ups_snapshot)
            else:
                ups_snapshot = ups_snapshots.get(device.ups_device_id or "")
                data = self._generate_medicine_fridge_data(device, wib_ts, dt_sec, ups_snapshot)

            readings.append(
                {
                    "device_id": device.device_id,
                    "device_type": device.device_type,
                    "location_id": device.location_id,
                    "timestamp": ts_str,
                    "data": data,
                }
            )

        return readings

    def _compute_dt_and_reset_if_needed(self, utc_ts: datetime) -> float:
        if self._last_tick_utc is None:
            self._last_tick_utc = utc_ts
            return 1.0

        delta = (utc_ts - self._last_tick_utc).total_seconds()
        self._last_tick_utc = utc_ts

        # Reset dynamic thermal/battery state if jumping across disconnected windows
        if delta <= 0.0 or delta > 300.0:
            for state in self._fridge_state.values():
                state.temp_c = 4.3 + self._rng.uniform(-0.3, 0.5)
            for ups_state in self._ups_state.values():
                ups_state.battery_pct = 98.0
            return 1.0

        return delta

    def _generate_ups_snapshot(
        self,
        device: DeviceMetadata,
        wib_ts: datetime,
        dt_sec: float,
    ) -> _UpsTelemetrySnapshot:
        state = self._ups_state.setdefault(device.device_id, _UpsElectricalState())
        on_battery = False

        if device.zone_id == "ZONE-ICU":
            base_load = 69.0 if _is_icu_shift_handover(wib_ts) else 52.0
            load_pct = base_load + self._rng.uniform(-3.0, 4.5)
        elif device.zone_id == "ZONE-OK":
            base_load = 66.0 if _is_ok_operating_hours(wib_ts) else 28.0
            load_pct = base_load + self._rng.uniform(-3.5, 4.5)
        elif device.zone_id == "ZONE-PHARM":
            base_load = 54.0 if _is_pharm_distribution_hours(wib_ts) else 30.0
            load_pct = base_load + self._rng.uniform(-3.0, 4.0)
        elif device.zone_id == "ZONE-LAB":
            if _is_lab_afternoon_spike(wib_ts):
                in_battery_window = (
                    (wib_ts.hour == 13 and 18 <= wib_ts.minute < 46)
                    or (wib_ts.hour == 14 and 18 <= wib_ts.minute < 34)
                )
                on_battery = in_battery_window
                base_load = 88.0 if in_battery_window else 81.5
                load_pct = base_load + self._rng.uniform(-2.5, 5.5)
            else:
                load_pct = 42.0 + self._rng.uniform(-3.0, 4.0)
        else:
            load_pct = 45.0 + self._rng.uniform(-3.0, 3.0)

        if on_battery:
            state.battery_pct = _clamp(state.battery_pct - 0.022 * dt_sec, 12.0, 100.0)
        else:
            state.battery_pct = _clamp(state.battery_pct + 0.04 * dt_sec, 20.0, 99.5)

        return _UpsTelemetrySnapshot(
            load_pct=round(_clamp(load_pct, 5.0, 100.0), 2),
            battery_pct=round(state.battery_pct, 2),
            on_battery=on_battery,
        )

    def _generate_critical_room_data(
        self,
        device: DeviceMetadata,
        wib_ts: datetime,
        ups_snapshot: _UpsTelemetrySnapshot | None,
    ) -> dict[str, Any]:
        ups_on_battery = ups_snapshot.on_battery if ups_snapshot is not None else False

        if device.zone_id == "ZONE-ICU":
            handover = _is_icu_shift_handover(wib_ts)
            temp_base = 22.6 if handover else 21.6
            humidity_base = 53.0 if handover else 49.0
            pressure_base = 3.8 if handover else 5.8
        elif device.zone_id == "ZONE-OK":
            operating = _is_ok_operating_hours(wib_ts)
            temp_base = 22.2 if operating else 20.8
            humidity_base = 51.0 if operating else 46.5
            pressure_base = 5.2 if operating else 6.8
        else:
            temp_base = 21.8
            humidity_base = 50.0
            pressure_base = 5.5

        if ups_on_battery:
            temp_base += 1.4
            pressure_base -= 1.8

        return {
            "temp_c": round(_clamp(temp_base + self._rng.uniform(-0.4, 0.4), 18.0, 28.0), 2),
            "humidity_pct": round(_clamp(humidity_base + self._rng.uniform(-2.0, 2.0), 30.0, 70.0), 2),
            "pressure_pa": round(_clamp(pressure_base + self._rng.uniform(-0.5, 0.5), 0.5, 12.0), 2),
        }

    def _generate_medicine_fridge_data(
        self,
        device: DeviceMetadata,
        wib_ts: datetime,
        dt_sec: float,
        ups_snapshot: _UpsTelemetrySnapshot | None,
    ) -> dict[str, Any]:
        state = self._fridge_state.setdefault(device.device_id, _FridgeThermalState())
        ups_on_battery = ups_snapshot.on_battery if ups_snapshot is not None else False
        ups_load_pct = ups_snapshot.load_pct if ups_snapshot is not None else 0.0

        door_open = False
        if device.device_id == "FRG-PHARM-02" and _is_pharm_distribution_hours(wib_ts):
            cycle_min = wib_ts.minute % 20
            door_open = 3 <= cycle_min < 13
        elif device.zone_id == "ZONE-PHARM" and _is_pharm_distribution_hours(wib_ts):
            door_open = (wib_ts.minute % 30 == 0) and (wib_ts.second < 25)

        if ups_on_battery:
            if device.device_id == "FRG-LAB-01":
                target_temp = 11.2
                rate = 0.015
            else:
                target_temp = 7.4
                rate = 0.005
        elif door_open:
            target_temp = 11.6
            rate = 0.016
        elif ups_load_pct >= 80.0 and device.device_id == "FRG-LAB-01":
            target_temp = 6.2
            rate = 0.006
        else:
            target_temp = 4.4
            rate = 0.025

        alpha = _clamp(rate * dt_sec, 0.0, 0.85)
        jitter = self._rng.uniform(-0.12, 0.12)
        state.temp_c = _clamp(state.temp_c + alpha * (target_temp - state.temp_c) + jitter, 2.2, 14.5)

        return {
            "temp_c": round(state.temp_c, 2),
            "door_open": door_open,
        }

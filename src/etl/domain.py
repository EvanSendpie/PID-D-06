"""Shared Hospital Cold-Chain & Operational Alert domain engine (ADR-0006, ADR-0008, ADR-0009)."""

from __future__ import annotations

import copy
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from typing import Any, Iterable, Literal, Mapping

from src.etl.dq import (
    CleanTelemetryReading,
    DEFAULT_PHYSICAL_BOUNDS,
    DQResult,
    DeviceType,
    PhysicalBound,
    SourcePipeline,
    WIB_TZ,
    _ensure_utc,
    run_dq_pipeline,
)

ExcursionStateName = Literal["NORMAL", "EXCURSION", "RECOVERING"]
ExcursionSeverity = Literal["MINOR", "WARNING", "CRITICAL"]
AlertSeverity = Literal["WARNING", "CRITICAL"]
ExcursionCause = Literal["UPS_POWER_EVENT", "DOOR_LEFT_OPEN", "COOLING_DRIFT"]
AlertStatus = Literal["ACTIVE", "ESCALATED", "RESOLVED"]
AlertTransition = Literal["OPENED", "ESCALATED", "RESOLVED"]
HealthStatus = Literal["NORMAL", "MINOR", "WARNING", "CRITICAL"]


@dataclass(frozen=True)
class DeviceMetadata:
    """Master data metadata for one hospital device (mirrors MySQL devices + locations)."""

    device_id: str
    device_name: str
    device_type: DeviceType
    zone_id: str
    location_id: str
    location_name: str
    ups_device_id: str | None = None


@dataclass(frozen=True)
class DeviceThreshold:
    """Dual threshold bounds and excursion duration rules (mirrors MySQL device_thresholds)."""

    device_type: DeviceType
    metric_name: str
    metric_kind: Literal["numeric", "boolean"] = "numeric"
    physical_min: float = 0.0
    physical_max: float = 100.0
    normal_min: float | None = None
    normal_min_inclusive: bool = True
    normal_max: float | None = None
    normal_max_inclusive: bool = True
    warning_duration_sec: int = 0
    critical_duration_sec: int = 0
    recovery_grace_sec: int = 0


@dataclass(frozen=True)
class AlertRule:
    """Declarative operational alert rule (mirrors MySQL operational_alert_rules)."""

    rule_code: str
    device_type: DeviceType
    metric_name: str
    severity: Literal["WARNING", "CRITICAL", "DURATION_BASED"]
    comparison_op: Literal["OUTSIDE_NORMAL", "LT", "LE", "GT", "GE", "EQ_TRUE"]
    threshold_value: float | None = None
    companion_metric: str | None = None
    companion_op: Literal["LT", "LE", "GT", "GE", "EQ_TRUE", "EQ_FALSE"] | None = None
    companion_threshold: float | None = None
    evaluation_priority: int = 20


DEFAULT_DEVICE_CATALOG: dict[str, DeviceMetadata] = {
    # ZONE-ICU
    "UPS-ICU-01": DeviceMetadata("UPS-ICU-01", "ICU Main UpsUnit", "ups_unit", "ZONE-ICU", "LOC-ICU-PWR01", "ICU UpsUnit Bay 01", None),
    "ICU-R01": DeviceMetadata("ICU-R01", "ICU Isolation CriticalRoom 01 Sensor", "critical_room", "ZONE-ICU", "LOC-ICU-R01", "ICU Isolation CriticalRoom 01", "UPS-ICU-01"),
    "ICU-R02": DeviceMetadata("ICU-R02", "ICU Isolation CriticalRoom 02 Sensor", "critical_room", "ZONE-ICU", "LOC-ICU-R02", "ICU Isolation CriticalRoom 02", "UPS-ICU-01"),
    "ICU-R03": DeviceMetadata("ICU-R03", "ICU Intensive Bay CriticalRoom 03 Sensor", "critical_room", "ZONE-ICU", "LOC-ICU-R03", "ICU Intensive Bay CriticalRoom 03", "UPS-ICU-01"),
    "ICU-R04": DeviceMetadata("ICU-R04", "ICU Intensive Bay CriticalRoom 04 Sensor", "critical_room", "ZONE-ICU", "LOC-ICU-R04", "ICU Intensive Bay CriticalRoom 04", "UPS-ICU-01"),
    "FRG-ICU-01": DeviceMetadata("FRG-ICU-01", "ICU Ward MedicineFridge 01", "medicine_fridge", "ZONE-ICU", "LOC-ICU-MED01", "ICU Medication Cold Bay 01", "UPS-ICU-01"),
    # ZONE-OK
    "UPS-OK-01": DeviceMetadata("UPS-OK-01", "OK Main UpsUnit", "ups_unit", "ZONE-OK", "LOC-OK-PWR01", "OK UpsUnit Bay 01", None),
    "OK-R01": DeviceMetadata("OK-R01", "Operating CriticalRoom 01 Sensor", "critical_room", "ZONE-OK", "LOC-OK-R01", "Operating CriticalRoom 01", "UPS-OK-01"),
    "OK-R02": DeviceMetadata("OK-R02", "Operating CriticalRoom 02 Sensor", "critical_room", "ZONE-OK", "LOC-OK-R02", "Operating CriticalRoom 02", "UPS-OK-01"),
    "OK-R03": DeviceMetadata("OK-R03", "Operating CriticalRoom 03 Sensor", "critical_room", "ZONE-OK", "LOC-OK-R03", "Operating CriticalRoom 03", "UPS-OK-01"),
    "OK-R04": DeviceMetadata("OK-R04", "Operating CriticalRoom 04 Sensor", "critical_room", "ZONE-OK", "LOC-OK-R04", "Operating CriticalRoom 04", "UPS-OK-01"),
    "FRG-OK-01": DeviceMetadata("FRG-OK-01", "OK Anesthesia MedicineFridge 01", "medicine_fridge", "ZONE-OK", "LOC-OK-MED01", "OK Anesthesia Cold Bay 01", "UPS-OK-01"),
    # ZONE-PHARM
    "UPS-PHARM-01": DeviceMetadata("UPS-PHARM-01", "Pharmacy Main UpsUnit", "ups_unit", "ZONE-PHARM", "LOC-PHARM-PWR01", "Pharmacy UpsUnit Bay 01", None),
    "FRG-PHARM-01": DeviceMetadata("FRG-PHARM-01", "Pharmacy Cold-Chain MedicineFridge 01", "medicine_fridge", "ZONE-PHARM", "LOC-PHARM-COLD01", "Pharmacy Cold Storage Bay 01", "UPS-PHARM-01"),
    "FRG-PHARM-02": DeviceMetadata("FRG-PHARM-02", "Pharmacy Distribution MedicineFridge 02", "medicine_fridge", "ZONE-PHARM", "LOC-PHARM-COLD02", "Pharmacy Cold Storage Bay 02", "UPS-PHARM-01"),
    "FRG-PHARM-03": DeviceMetadata("FRG-PHARM-03", "Pharmacy Vaccine Vault MedicineFridge 03", "medicine_fridge", "ZONE-PHARM", "LOC-PHARM-COLD03", "Pharmacy Vaccine Vault Bay 03", "UPS-PHARM-01"),
    "FRG-PHARM-04": DeviceMetadata("FRG-PHARM-04", "Pharmacy Oncology MedicineFridge 04", "medicine_fridge", "ZONE-PHARM", "LOC-PHARM-COLD04", "Pharmacy Oncology Cold Bay 04", "UPS-PHARM-01"),
    # ZONE-LAB
    "UPS-LAB-01": DeviceMetadata("UPS-LAB-01", "Lab Main UpsUnit", "ups_unit", "ZONE-LAB", "LOC-LAB-PWR01", "Lab UpsUnit Bay 01", None),
    "FRG-LAB-01": DeviceMetadata("FRG-LAB-01", "Lab Reagent MedicineFridge 01", "medicine_fridge", "ZONE-LAB", "LOC-LAB-COLD01", "Lab Reagent Cold Bay 01", "UPS-LAB-01"),
    "FRG-LAB-02": DeviceMetadata("FRG-LAB-02", "Lab Specimen MedicineFridge 02", "medicine_fridge", "ZONE-LAB", "LOC-LAB-COLD02", "Lab Sample Cold Bay 02", "UPS-LAB-01"),
}

DEFAULT_THRESHOLDS: dict[tuple[DeviceType, str], DeviceThreshold] = {
    ("medicine_fridge", "temp_c"): DeviceThreshold(
        device_type="medicine_fridge",
        metric_name="temp_c",
        metric_kind="numeric",
        physical_min=-10.0,
        physical_max=50.0,
        normal_min=2.0,
        normal_min_inclusive=True,
        normal_max=8.0,
        normal_max_inclusive=True,
        warning_duration_sec=300,
        critical_duration_sec=1800,
        recovery_grace_sec=30,
    ),
    ("medicine_fridge", "door_open"): DeviceThreshold(
        device_type="medicine_fridge",
        metric_name="door_open",
        metric_kind="boolean",
        physical_min=0.0,
        physical_max=1.0,
    ),
    ("critical_room", "temp_c"): DeviceThreshold(
        device_type="critical_room",
        metric_name="temp_c",
        metric_kind="numeric",
        physical_min=0.0,
        physical_max=50.0,
        normal_min=20.0,
        normal_min_inclusive=True,
        normal_max=24.0,
        normal_max_inclusive=True,
    ),
    ("critical_room", "humidity_pct"): DeviceThreshold(
        device_type="critical_room",
        metric_name="humidity_pct",
        metric_kind="numeric",
        physical_min=0.0,
        physical_max=100.0,
        normal_min=40.0,
        normal_min_inclusive=True,
        normal_max=60.0,
        normal_max_inclusive=True,
    ),
    ("critical_room", "pressure_pa"): DeviceThreshold(
        device_type="critical_room",
        metric_name="pressure_pa",
        metric_kind="numeric",
        physical_min=-50.0,
        physical_max=100.0,
        normal_min=2.5,
        normal_min_inclusive=True,
        normal_max=None,
        normal_max_inclusive=True,
    ),
    ("ups_unit", "load_pct"): DeviceThreshold(
        device_type="ups_unit",
        metric_name="load_pct",
        metric_kind="numeric",
        physical_min=0.0,
        physical_max=120.0,
        normal_min=0.0,
        normal_min_inclusive=True,
        normal_max=80.0,
        normal_max_inclusive=False,
    ),
    ("ups_unit", "battery_pct"): DeviceThreshold(
        device_type="ups_unit",
        metric_name="battery_pct",
        metric_kind="numeric",
        physical_min=0.0,
        physical_max=100.0,
        normal_min=20.0,
        normal_min_inclusive=True,
        normal_max=100.0,
        normal_max_inclusive=True,
    ),
    ("ups_unit", "on_battery"): DeviceThreshold(
        device_type="ups_unit",
        metric_name="on_battery",
        metric_kind="boolean",
        physical_min=0.0,
        physical_max=1.0,
        normal_min=0.0,
        normal_min_inclusive=True,
        normal_max=0.0,
        normal_max_inclusive=True,
    ),
}

DEFAULT_ALERT_RULES: tuple[AlertRule, ...] = (
    AlertRule("FRIDGE_TEMP_EXCURSION", "medicine_fridge", "temp_c", "DURATION_BASED", "OUTSIDE_NORMAL", evaluation_priority=10),
    AlertRule("CRITICAL_ROOM_TEMP_OUT_OF_RANGE", "critical_room", "temp_c", "WARNING", "OUTSIDE_NORMAL", evaluation_priority=20),
    AlertRule("CRITICAL_ROOM_HUMIDITY_OUT_OF_RANGE", "critical_room", "humidity_pct", "WARNING", "OUTSIDE_NORMAL", evaluation_priority=20),
    AlertRule("CRITICAL_ROOM_PRESSURE_LOSS", "critical_room", "pressure_pa", "CRITICAL", "LE", 0.0, evaluation_priority=10),
    AlertRule("CRITICAL_ROOM_LOW_PRESSURE", "critical_room", "pressure_pa", "WARNING", "LT", 2.5, "pressure_pa", "GT", 0.0, evaluation_priority=20),
    AlertRule("UPS_CRITICAL_LOAD", "ups_unit", "load_pct", "CRITICAL", "GE", 95.0, evaluation_priority=10),
    AlertRule("UPS_HIGH_LOAD", "ups_unit", "load_pct", "WARNING", "GE", 80.0, "load_pct", "LT", 95.0, evaluation_priority=20),
    AlertRule("UPS_BATTERY_CRITICAL", "ups_unit", "on_battery", "CRITICAL", "EQ_TRUE", 1.0, "battery_pct", "LT", 20.0, evaluation_priority=10),
    AlertRule("UPS_ON_BATTERY", "ups_unit", "on_battery", "WARNING", "EQ_TRUE", 1.0, "battery_pct", "GE", 20.0, evaluation_priority=20),
)


@dataclass
class FridgeExcursionState:
    """Persistent stateful excursion tracker per MedicineFridge (matches serving.rt_excursion_state)."""

    device_id: str
    zone_id: str
    location_id: str
    state: ExcursionStateName = "NORMAL"
    excursion_id: str | None = None
    started_at: datetime | None = None
    last_excursion_ts: datetime | None = None
    recovery_started_ts: datetime | None = None
    last_event_ts: datetime | None = None
    duration_sec: float = 0.0
    severity: ExcursionSeverity | None = None
    cause: ExcursionCause | None = None
    peak_temp_c: float | None = None
    min_temp_c: float | None = None
    last_temp_c: float | None = None
    last_door_open: bool | None = None
    alert_emitted_severity: AlertSeverity | None = None


@dataclass(frozen=True)
class ColdChainExcursionRecord:
    """Completed or ongoing ColdChainExcursion record."""

    excursion_id: str
    device_id: str
    zone_id: str
    location_id: str
    started_at: datetime
    ended_at: datetime | None
    last_event_ts: datetime
    duration_sec: float
    severity: ExcursionSeverity
    cause: ExcursionCause
    peak_temp_c: float
    min_temp_c: float
    is_resolved: bool


@dataclass
class OperationalAlertRecord:
    """Deduplicated OperationalAlert record (matches serving.rt_active_alerts / dw.fact_alert)."""

    alert_dedup_key: str
    device_id: str
    device_name: str
    device_type: DeviceType
    zone_id: str
    location_id: str
    location_name: str
    alert_code: str
    severity: AlertSeverity
    status: AlertStatus
    last_transition: AlertTransition
    excursion_cause: ExcursionCause | None
    metric_name: str
    current_value: float | None
    threshold_value: float | None
    started_at: datetime
    escalated_at: datetime | None
    last_seen_at: datetime
    resolved_at: datetime | None
    duration_sec: float
    message: str


@dataclass(frozen=True)
class AlertTransitionEvent:
    """Alert status transition event emitted on OPENED / ESCALATED / RESOLVED only."""

    alert_dedup_key: str
    device_id: str
    device_type: DeviceType
    zone_id: str
    location_id: str
    alert_code: str
    transition: AlertTransition
    severity: AlertSeverity
    status: AlertStatus
    excursion_cause: ExcursionCause | None
    event_ts: datetime
    started_at: datetime
    duration_sec: float
    current_value: float | None
    message: str


@dataclass(frozen=True)
class DailyComplianceRecord:
    """Daily WIB ColdChainExcursion compliance record (matches dw.fact_cold_chain_daily)."""

    date_wib: date
    device_id: str
    location_id: str
    observed_sec: float
    excursion_sec: float
    compliant_sec: float
    compliance_rate_pct: float
    excursion_count: int
    minor_count: int
    warning_count: int
    critical_count: int
    ups_power_event_count: int
    door_left_open_count: int
    cooling_drift_count: int


@dataclass
class DomainState:
    """Cross-batch / cross-hour carry-over state for stateful evaluation."""

    fridge_states: dict[str, FridgeExcursionState] = field(default_factory=dict)
    active_alerts: dict[str, OperationalAlertRecord] = field(default_factory=dict)
    ups_on_battery: dict[str, bool] = field(default_factory=dict)
    latest_device_health: dict[str, HealthStatus] = field(default_factory=dict)
    last_device_ts: dict[str, datetime] = field(default_factory=dict)


@dataclass
class DomainBatchResult:
    """Outputs of processing a batch of TelemetryReading records."""

    dq_result: DQResult | None = None
    excursions: list[ColdChainExcursionRecord] = field(default_factory=list)
    alerts: list[OperationalAlertRecord] = field(default_factory=list)
    transitions: list[AlertTransitionEvent] = field(default_factory=list)
    state: DomainState = field(default_factory=DomainState)


def _is_within_normal(value: float, threshold: DeviceThreshold) -> bool:
    if threshold.normal_min is not None:
        if threshold.normal_min_inclusive:
            if value < threshold.normal_min:
                return False
        elif value <= threshold.normal_min:
            return False
    if threshold.normal_max is not None:
        if threshold.normal_max_inclusive:
            if value > threshold.normal_max:
                return False
        elif value >= threshold.normal_max:
            return False
    return True


def _build_excursion_id(device_id: str, started_at: datetime) -> str:
    utc_ts = _ensure_utc(started_at).strftime("%Y-%m-%dT%H:%M:%SZ")
    return f"{device_id}:FRIDGE_TEMP_EXCURSION:{utc_ts}"


def _compute_severity(duration_sec: float, threshold: DeviceThreshold) -> ExcursionSeverity:
    if duration_sec > float(threshold.critical_duration_sec):
        return "CRITICAL"
    if duration_sec > float(threshold.warning_duration_sec):
        return "WARNING"
    return "MINOR"


_CAUSE_PRECEDENCE: dict[ExcursionCause, int] = {
    "COOLING_DRIFT": 1,
    "DOOR_LEFT_OPEN": 2,
    "UPS_POWER_EVENT": 3,
}


def _merge_cause(existing: ExcursionCause | None, observed: ExcursionCause) -> ExcursionCause:
    if existing is None:
        return observed
    return observed if _CAUSE_PRECEDENCE[observed] >= _CAUSE_PRECEDENCE[existing] else existing


def _build_alert_dedup_key(device_id: str, alert_code: str, started_at: datetime) -> str:
    utc_ts = _ensure_utc(started_at).strftime("%Y-%m-%dT%H:%M:%SZ")
    return f"{device_id}:{alert_code}:{utc_ts}"


def _fallback_device_metadata(
    device_id: str,
    device_type: DeviceType,
    location_id: str,
    zone_id: str = "UNKNOWN",
) -> DeviceMetadata:
    return DeviceMetadata(
        device_id=device_id,
        device_name=device_id,
        device_type=device_type,
        zone_id=zone_id,
        location_id=location_id,
        location_name=location_id,
        ups_device_id=None,
    )


_CONDITION_EVALUATORS: dict[str, Any] = {
    "LT": lambda num, thr: num < thr,
    "LE": lambda num, thr: num <= thr,
    "GT": lambda num, thr: num > thr,
    "GE": lambda num, thr: num >= thr,
}


def _evaluate_condition(
    value: Any,
    op: str,
    threshold_value: float | None,
    device_threshold: DeviceThreshold | None,
) -> bool:
    if op == "OUTSIDE_NORMAL":
        return device_threshold is not None and not _is_within_normal(float(value), device_threshold)
    if op == "EQ_TRUE":
        return bool(value) is True
    if op == "EQ_FALSE":
        return bool(value) is False
    comparator = _CONDITION_EVALUATORS.get(op)
    if comparator is None or threshold_value is None:
        return False
    return bool(comparator(float(value), threshold_value))


class DomainEngine:
    """Stateful ColdChainExcursion and OperationalAlert evaluator shared across Spark and Batch ETL."""

    def __init__(
        self,
        devices: Mapping[str, DeviceMetadata] | None = None,
        thresholds: Mapping[tuple[DeviceType, str], DeviceThreshold] | None = None,
        alert_rules: Iterable[AlertRule] | None = None,
        cadence_sec: float = 1.0,
    ) -> None:
        self._devices: dict[str, DeviceMetadata] = (
            dict(devices) if devices is not None else dict(DEFAULT_DEVICE_CATALOG)
        )
        self._thresholds: dict[tuple[DeviceType, str], DeviceThreshold] = dict(DEFAULT_THRESHOLDS)
        if thresholds is not None:
            self._thresholds.update(thresholds)
        self._alert_rules: list[AlertRule] = sorted(
            alert_rules if alert_rules is not None else DEFAULT_ALERT_RULES,
            key=lambda rule: (rule.evaluation_priority, rule.rule_code),
        )
        self.cadence_sec = float(cadence_sec)

    def update_rules(
        self,
        *,
        devices: Mapping[str, DeviceMetadata] | None = None,
        thresholds: Mapping[tuple[DeviceType, str], DeviceThreshold] | None = None,
        alert_rules: Iterable[AlertRule] | None = None,
    ) -> None:
        """Reload master data devices/thresholds/rules dynamically without resetting state."""
        if devices is not None:
            self._devices = dict(devices)
        if thresholds is not None:
            merged = dict(DEFAULT_THRESHOLDS)
            merged.update(thresholds)
            self._thresholds = merged
        if alert_rules is not None:
            self._alert_rules = sorted(
                alert_rules,
                key=lambda rule: (rule.evaluation_priority, rule.rule_code),
            )

    def _physical_bounds_for_dq(self) -> dict[DeviceType, dict[str, PhysicalBound]]:
        bounds: dict[DeviceType, dict[str, PhysicalBound]] = {
            dtype: dict(metrics) for dtype, metrics in DEFAULT_PHYSICAL_BOUNDS.items()
        }
        for (dtype, metric_name), thr in self._thresholds.items():
            if dtype in bounds:
                bounds[dtype][metric_name] = PhysicalBound(
                    physical_min=thr.physical_min,
                    physical_max=thr.physical_max,
                    metric_kind=thr.metric_kind,
                )
        return bounds

    def _resolve_device(self, reading: CleanTelemetryReading) -> DeviceMetadata:
        meta = self._devices.get(reading.device_id)
        if meta is not None:
            return meta
        return _fallback_device_metadata(
            reading.device_id, reading.device_type, reading.location_id
        )

    def _determine_cause(
        self,
        device: DeviceMetadata,
        door_open: bool,
        ups_on_battery: Mapping[str, bool],
    ) -> ExcursionCause:
        if device.ups_device_id and ups_on_battery.get(device.ups_device_id, False):
            return "UPS_POWER_EVENT"
        if door_open:
            return "DOOR_LEFT_OPEN"
        return "COOLING_DRIFT"

    def process_raw_readings(
        self,
        raw_readings: Iterable[Mapping[str, Any]],
        state: DomainState | None = None,
        source_pipeline: SourcePipeline = "batch_etl",
    ) -> DomainBatchResult:
        """Run 4-stage DQ first so QuarantinedReading never reaches domain state machines."""
        dq_result = run_dq_pipeline(
            raw_readings,
            physical_bounds=self._physical_bounds_for_dq(),
            source_pipeline=source_pipeline,
        )
        batch_result = self.process_clean_readings(dq_result.clean_readings, state=state)
        batch_result.dq_result = dq_result
        return batch_result

    def process_clean_readings(
        self,
        readings: Iterable[CleanTelemetryReading],
        state: DomainState | None = None,
    ) -> DomainBatchResult:
        """Evaluate clean readings sorted by event_ts (with UpsUnit before other devices at same ts)."""
        next_state = copy.deepcopy(state) if state is not None else DomainState()
        ordered = sorted(
            readings,
            key=lambda r: (r.event_ts, 0 if r.device_type == "ups_unit" else 1, r.device_id),
        )

        excursions_by_id: dict[str, ColdChainExcursionRecord] = {}
        alerts_by_key: dict[str, OperationalAlertRecord] = {}
        transitions: list[AlertTransitionEvent] = []

        for reading in ordered:
            prev_ts = next_state.last_device_ts.get(reading.device_id)
            if prev_ts is not None and reading.event_ts <= prev_ts:
                continue
            next_state.last_device_ts[reading.device_id] = reading.event_ts

            device = self._resolve_device(reading)
            if reading.device_type == "ups_unit":
                next_state.ups_on_battery[reading.device_id] = bool(reading.data["on_battery"])
                self._evaluate_threshold_rules(
                    reading,
                    device,
                    next_state,
                    alerts_by_key,
                    transitions,
                )
            elif reading.device_type == "critical_room":
                self._evaluate_threshold_rules(
                    reading,
                    device,
                    next_state,
                    alerts_by_key,
                    transitions,
                )
            elif reading.device_type == "medicine_fridge":
                self._process_fridge_reading(
                    reading,
                    device,
                    next_state,
                    excursions_by_id,
                    alerts_by_key,
                    transitions,
                )

        # Include any still-active fridge excursions from state that were open at end of batch
        for fstate in next_state.fridge_states.values():
            if fstate.state in ("EXCURSION", "RECOVERING") and fstate.excursion_id is not None:
                assert fstate.started_at is not None
                assert fstate.last_event_ts is not None
                assert fstate.severity is not None
                assert fstate.cause is not None
                assert fstate.peak_temp_c is not None
                assert fstate.min_temp_c is not None
                excursions_by_id[fstate.excursion_id] = ColdChainExcursionRecord(
                    excursion_id=fstate.excursion_id,
                    device_id=fstate.device_id,
                    zone_id=fstate.zone_id,
                    location_id=fstate.location_id,
                    started_at=fstate.started_at,
                    ended_at=None,
                    last_event_ts=fstate.last_event_ts,
                    duration_sec=fstate.duration_sec,
                    severity=fstate.severity,
                    cause=fstate.cause,
                    peak_temp_c=fstate.peak_temp_c,
                    min_temp_c=fstate.min_temp_c,
                    is_resolved=False,
                )

        excursions = sorted(excursions_by_id.values(), key=lambda e: (e.started_at, e.device_id))
        alerts = sorted(alerts_by_key.values(), key=lambda a: (a.started_at, a.device_id, a.alert_code))
        return DomainBatchResult(
            dq_result=None,
            excursions=excursions,
            alerts=alerts,
            transitions=transitions,
            state=next_state,
        )

    def _process_fridge_reading(
        self,
        reading: CleanTelemetryReading,
        device: DeviceMetadata,
        state: DomainState,
        excursions_by_id: dict[str, ColdChainExcursionRecord],
        alerts_by_key: dict[str, OperationalAlertRecord],
        transitions: list[AlertTransitionEvent],
    ) -> None:
        thr = self._thresholds[("medicine_fridge", "temp_c")]
        temp_c = float(reading.data["temp_c"])
        door_open = bool(reading.data["door_open"])
        is_normal = _is_within_normal(temp_c, thr)

        fstate = state.fridge_states.get(device.device_id)
        if fstate is None:
            fstate = FridgeExcursionState(
                device_id=device.device_id,
                zone_id=device.zone_id,
                location_id=device.location_id,
            )
            state.fridge_states[device.device_id] = fstate

        fstate.last_event_ts = reading.event_ts
        fstate.last_temp_c = temp_c
        fstate.last_door_open = door_open

        if fstate.state == "NORMAL":
            if is_normal:
                state.latest_device_health[device.device_id] = "NORMAL"
                return
            exc_id = _build_excursion_id(device.device_id, reading.event_ts)
            fstate.state = "EXCURSION"
            fstate.excursion_id = exc_id
            fstate.started_at = reading.event_ts
            fstate.last_excursion_ts = reading.event_ts
            fstate.recovery_started_ts = None
            fstate.duration_sec = 0.0
            fstate.severity = _compute_severity(0.0, thr)
            fstate.cause = self._determine_cause(device, door_open, state.ups_on_battery)
            fstate.peak_temp_c = temp_c
            fstate.min_temp_c = temp_c
            fstate.alert_emitted_severity = None
            state.latest_device_health[device.device_id] = fstate.severity
            return

        # Currently in EXCURSION or RECOVERING
        assert fstate.started_at is not None
        assert fstate.excursion_id is not None

        if not is_normal:
            fstate.state = "EXCURSION"
            fstate.last_excursion_ts = reading.event_ts
            fstate.recovery_started_ts = None
            fstate.duration_sec = (reading.event_ts - fstate.started_at).total_seconds()
            fstate.severity = _compute_severity(fstate.duration_sec, thr)
            observed_cause = self._determine_cause(device, door_open, state.ups_on_battery)
            fstate.cause = _merge_cause(fstate.cause, observed_cause)
            fstate.peak_temp_c = max(fstate.peak_temp_c if fstate.peak_temp_c is not None else temp_c, temp_c)
            fstate.min_temp_c = min(fstate.min_temp_c if fstate.min_temp_c is not None else temp_c, temp_c)
            state.latest_device_health[device.device_id] = fstate.severity

            if fstate.severity in ("WARNING", "CRITICAL"):
                self._upsert_fridge_alert(
                    fstate=fstate,
                    device=device,
                    threshold=thr,
                    temp_c=temp_c,
                    event_ts=reading.event_ts,
                    state=state,
                    alerts_by_key=alerts_by_key,
                    transitions=transitions,
                )
            return

        # Reading is normal while in EXCURSION or RECOVERING
        grace_sec = float(thr.recovery_grace_sec)
        if self.cadence_sec >= grace_sec or grace_sec <= 0.0:
            ended_at = fstate.recovery_started_ts or reading.event_ts
        else:
            if fstate.state == "EXCURSION":
                fstate.state = "RECOVERING"
                fstate.recovery_started_ts = reading.event_ts
                return
            assert fstate.recovery_started_ts is not None
            if (reading.event_ts - fstate.recovery_started_ts).total_seconds() < grace_sec:
                return
            ended_at = fstate.recovery_started_ts

        duration_sec = (ended_at - fstate.started_at).total_seconds()
        final_severity = _compute_severity(duration_sec, thr)
        assert fstate.cause is not None
        assert fstate.peak_temp_c is not None
        assert fstate.min_temp_c is not None

        excursions_by_id[fstate.excursion_id] = ColdChainExcursionRecord(
            excursion_id=fstate.excursion_id,
            device_id=fstate.device_id,
            zone_id=fstate.zone_id,
            location_id=fstate.location_id,
            started_at=fstate.started_at,
            ended_at=ended_at,
            last_event_ts=reading.event_ts,
            duration_sec=duration_sec,
            severity=final_severity,
            cause=fstate.cause,
            peak_temp_c=fstate.peak_temp_c,
            min_temp_c=fstate.min_temp_c,
            is_resolved=True,
        )

        # Ensure a WARNING/CRITICAL excursion that crosses threshold right before recovery still records its alert lifecycle
        if final_severity in ("WARNING", "CRITICAL") and fstate.alert_emitted_severity is None:
            fstate.duration_sec = duration_sec
            fstate.severity = final_severity
            self._upsert_fridge_alert(
                fstate=fstate,
                device=device,
                threshold=thr,
                temp_c=fstate.peak_temp_c,
                event_ts=ended_at,
                state=state,
                alerts_by_key=alerts_by_key,
                transitions=transitions,
            )

        active_key = f"{device.device_id}:FRIDGE_TEMP_EXCURSION"
        existing_alert = state.active_alerts.pop(active_key, None)
        if existing_alert is not None:
            self._resolve_alert(
                existing=existing_alert,
                event_ts=reading.event_ts,
                duration_sec=duration_sec,
                current_value=temp_c,
                excursion_cause=fstate.cause,
                message=(
                    f"ColdChainExcursion resolved for {device.device_id} "
                    f"(duration={duration_sec:.0f}s, cause={fstate.cause})"
                ),
                alerts_by_key=alerts_by_key,
                transitions=transitions,
            )

        fstate.state = "NORMAL"
        fstate.excursion_id = None
        fstate.started_at = None
        fstate.last_excursion_ts = None
        fstate.recovery_started_ts = None
        fstate.duration_sec = 0.0
        fstate.severity = None
        fstate.cause = None
        fstate.peak_temp_c = None
        fstate.min_temp_c = None
        fstate.alert_emitted_severity = None
        state.latest_device_health[device.device_id] = "NORMAL"

    def _open_alert(
        self,
        *,
        active_key: str,
        device: DeviceMetadata,
        alert_code: str,
        severity: AlertSeverity,
        excursion_cause: ExcursionCause | None,
        metric_name: str,
        current_value: float,
        threshold_value: float | None,
        started_at: datetime,
        event_ts: datetime,
        duration_sec: float,
        message: str,
        state: DomainState,
        alerts_by_key: dict[str, OperationalAlertRecord],
        transitions: list[AlertTransitionEvent],
    ) -> OperationalAlertRecord:
        dedup_key = _build_alert_dedup_key(device.device_id, alert_code, started_at)
        record = OperationalAlertRecord(
            alert_dedup_key=dedup_key,
            device_id=device.device_id,
            device_name=device.device_name,
            device_type=device.device_type,
            zone_id=device.zone_id,
            location_id=device.location_id,
            location_name=device.location_name,
            alert_code=alert_code,
            severity=severity,
            status="ACTIVE",
            last_transition="OPENED",
            excursion_cause=excursion_cause,
            metric_name=metric_name,
            current_value=current_value,
            threshold_value=threshold_value,
            started_at=started_at,
            escalated_at=None,
            last_seen_at=event_ts,
            resolved_at=None,
            duration_sec=duration_sec,
            message=message,
        )
        state.active_alerts[active_key] = record
        alerts_by_key[dedup_key] = record
        transitions.append(
            AlertTransitionEvent(
                alert_dedup_key=dedup_key,
                device_id=device.device_id,
                device_type=device.device_type,
                zone_id=device.zone_id,
                location_id=device.location_id,
                alert_code=alert_code,
                transition="OPENED",
                severity=severity,
                status="ACTIVE",
                excursion_cause=excursion_cause,
                event_ts=event_ts,
                started_at=started_at,
                duration_sec=duration_sec,
                current_value=current_value,
                message=message,
            )
        )
        return record

    def _resolve_alert(
        self,
        *,
        existing: OperationalAlertRecord,
        event_ts: datetime,
        duration_sec: float,
        current_value: float,
        excursion_cause: ExcursionCause | None,
        message: str,
        alerts_by_key: dict[str, OperationalAlertRecord],
        transitions: list[AlertTransitionEvent],
    ) -> None:
        existing.status = "RESOLVED"
        existing.last_transition = "RESOLVED"
        existing.resolved_at = event_ts
        existing.last_seen_at = event_ts
        existing.duration_sec = duration_sec
        existing.current_value = current_value
        existing.excursion_cause = excursion_cause
        existing.message = message
        alerts_by_key[existing.alert_dedup_key] = existing
        transitions.append(
            AlertTransitionEvent(
                alert_dedup_key=existing.alert_dedup_key,
                device_id=existing.device_id,
                device_type=existing.device_type,
                zone_id=existing.zone_id,
                location_id=existing.location_id,
                alert_code=existing.alert_code,
                transition="RESOLVED",
                severity=existing.severity,
                status="RESOLVED",
                excursion_cause=excursion_cause,
                event_ts=event_ts,
                started_at=existing.started_at,
                duration_sec=duration_sec,
                current_value=current_value,
                message=message,
            )
        )

    def _upsert_fridge_alert(
        self,
        *,
        fstate: FridgeExcursionState,
        device: DeviceMetadata,
        threshold: DeviceThreshold,
        temp_c: float,
        event_ts: datetime,
        state: DomainState,
        alerts_by_key: dict[str, OperationalAlertRecord],
        transitions: list[AlertTransitionEvent],
    ) -> None:
        assert fstate.started_at is not None
        assert fstate.excursion_id is not None
        assert fstate.severity in ("WARNING", "CRITICAL")
        alert_sev: AlertSeverity = fstate.severity
        bound_val = (
            threshold.normal_max
            if threshold.normal_max is not None and temp_c > threshold.normal_max
            else threshold.normal_min
        )
        active_key = f"{device.device_id}:FRIDGE_TEMP_EXCURSION"
        existing = state.active_alerts.get(active_key)
        msg = (
            f"ColdChainExcursion {alert_sev} on {device.device_id}: "
            f"temp={temp_c:.2f}C, duration={fstate.duration_sec:.0f}s, cause={fstate.cause}"
        )

        if existing is None:
            self._open_alert(
                active_key=active_key,
                device=device,
                alert_code="FRIDGE_TEMP_EXCURSION",
                severity=alert_sev,
                excursion_cause=fstate.cause,
                metric_name="temp_c",
                current_value=temp_c,
                threshold_value=bound_val,
                started_at=fstate.started_at,
                event_ts=event_ts,
                duration_sec=fstate.duration_sec,
                message=msg,
                state=state,
                alerts_by_key=alerts_by_key,
                transitions=transitions,
            )
            fstate.alert_emitted_severity = alert_sev
            return

        existing.last_seen_at = event_ts
        existing.duration_sec = fstate.duration_sec
        existing.current_value = temp_c
        existing.threshold_value = bound_val
        existing.excursion_cause = fstate.cause
        existing.message = msg

        if existing.severity == "WARNING" and alert_sev == "CRITICAL":
            existing.severity = "CRITICAL"
            existing.status = "ESCALATED"
            existing.last_transition = "ESCALATED"
            existing.escalated_at = event_ts
            fstate.alert_emitted_severity = "CRITICAL"
            transitions.append(
                AlertTransitionEvent(
                    alert_dedup_key=existing.alert_dedup_key,
                    device_id=existing.device_id,
                    device_type=existing.device_type,
                    zone_id=existing.zone_id,
                    location_id=existing.location_id,
                    alert_code=existing.alert_code,
                    transition="ESCALATED",
                    severity="CRITICAL",
                    status="ESCALATED",
                    excursion_cause=fstate.cause,
                    event_ts=event_ts,
                    started_at=existing.started_at,
                    duration_sec=fstate.duration_sec,
                    current_value=temp_c,
                    message=msg,
                )
            )

        alerts_by_key[existing.alert_dedup_key] = existing

    def _evaluate_threshold_rules(
        self,
        reading: CleanTelemetryReading,
        device: DeviceMetadata,
        state: DomainState,
        alerts_by_key: dict[str, OperationalAlertRecord],
        transitions: list[AlertTransitionEvent],
    ) -> None:
        highest_sev: HealthStatus = "NORMAL"

        for rule in self._alert_rules:
            if rule.device_type != reading.device_type or rule.severity == "DURATION_BASED":
                continue

            metric_thr = self._thresholds.get((reading.device_type, rule.metric_name))
            primary_val = reading.data.get(rule.metric_name)
            matched = primary_val is not None and _evaluate_condition(
                primary_val, rule.comparison_op, rule.threshold_value, metric_thr
            )
            if matched and rule.companion_metric is not None and rule.companion_op is not None:
                comp_thr = self._thresholds.get((reading.device_type, rule.companion_metric))
                comp_val = reading.data.get(rule.companion_metric)
                matched = comp_val is not None and _evaluate_condition(
                    comp_val, rule.companion_op, rule.companion_threshold, comp_thr
                )

            active_key = f"{device.device_id}:{rule.rule_code}"
            current_val, bound_val = self._extract_rule_values(rule, reading.data, metric_thr)
            if not matched:
                existing = state.active_alerts.pop(active_key, None)
                if existing is not None:
                    duration_sec = (reading.event_ts - existing.started_at).total_seconds()
                    self._resolve_alert(
                        existing=existing,
                        event_ts=reading.event_ts,
                        duration_sec=duration_sec,
                        current_value=current_val,
                        excursion_cause=None,
                        message=(
                            f"{rule.rule_code} resolved on {device.device_id} "
                            f"(duration={duration_sec:.0f}s)"
                        ),
                        alerts_by_key=alerts_by_key,
                        transitions=transitions,
                    )
                continue

            assert rule.severity in ("WARNING", "CRITICAL")
            alert_sev: AlertSeverity = rule.severity
            if alert_sev == "CRITICAL" or highest_sev == "NORMAL":
                highest_sev = alert_sev

            existing = state.active_alerts.get(active_key)
            if existing is None:
                self._open_alert(
                    active_key=active_key,
                    device=device,
                    alert_code=rule.rule_code,
                    severity=alert_sev,
                    excursion_cause=None,
                    metric_name=rule.metric_name,
                    current_value=current_val,
                    threshold_value=bound_val,
                    started_at=reading.event_ts,
                    event_ts=reading.event_ts,
                    duration_sec=0.0,
                    message=(
                        f"{rule.rule_code} {alert_sev} on {device.device_id}: "
                        f"{rule.metric_name}={current_val}"
                    ),
                    state=state,
                    alerts_by_key=alerts_by_key,
                    transitions=transitions,
                )
            else:
                duration_sec = (reading.event_ts - existing.started_at).total_seconds()
                existing.last_seen_at = reading.event_ts
                existing.duration_sec = duration_sec
                existing.current_value = current_val
                existing.threshold_value = bound_val
                existing.message = (
                    f"{rule.rule_code} {alert_sev} on {device.device_id}: "
                    f"{rule.metric_name}={current_val} (duration={duration_sec:.0f}s)"
                )
                alerts_by_key[existing.alert_dedup_key] = existing

        state.latest_device_health[device.device_id] = highest_sev

    @staticmethod
    def _extract_rule_values(
        rule: AlertRule,
        data: Mapping[str, Any],
        metric_thr: DeviceThreshold | None,
    ) -> tuple[float, float | None]:
        raw_val = data[rule.metric_name]
        if isinstance(raw_val, bool):
            if rule.companion_metric is not None and rule.companion_metric in data:
                comp_val = float(data[rule.companion_metric])
                return comp_val, rule.companion_threshold
            return (1.0 if raw_val else 0.0), rule.threshold_value

        num_val = float(raw_val)
        if rule.comparison_op == "OUTSIDE_NORMAL" and metric_thr is not None:
            if metric_thr.normal_max is not None and num_val > metric_thr.normal_max:
                return num_val, metric_thr.normal_max
            return num_val, metric_thr.normal_min
        return num_val, rule.threshold_value


@dataclass
class _DailyBucket:
    excursion_sec: float = 0.0
    excursion_count: int = 0
    minor_count: int = 0
    warning_count: int = 0
    critical_count: int = 0
    ups_power_event_count: int = 0
    door_left_open_count: int = 0
    cooling_drift_count: int = 0


_SEVERITY_BUCKET_ATTR: dict[ExcursionSeverity, str] = {
    "MINOR": "minor_count",
    "WARNING": "warning_count",
    "CRITICAL": "critical_count",
}

_CAUSE_BUCKET_ATTR: dict[ExcursionCause, str] = {
    "UPS_POWER_EVENT": "ups_power_event_count",
    "DOOR_LEFT_OPEN": "door_left_open_count",
    "COOLING_DRIFT": "cooling_drift_count",
}


def compute_daily_compliance(
    excursions: Iterable[ColdChainExcursionRecord],
    *,
    devices: Mapping[str, DeviceMetadata] | None = None,
    dates_wib: Iterable[date] | None = None,
    evaluation_end_ts: datetime | None = None,
    cadence_sec: float = 60.0,
) -> list[DailyComplianceRecord]:
    """Compute daily WIB ComplianceRate per MedicineFridge with proportional midnight splitting."""
    catalog = devices if devices is not None else DEFAULT_DEVICE_CATALOG
    fridge_by_id: dict[str, DeviceMetadata] = {
        dev_id: meta
        for dev_id, meta in catalog.items()
        if meta.device_type == "medicine_fridge"
    }

    deduped_excursions: dict[str, ColdChainExcursionRecord] = {}
    for exc in excursions:
        prev = deduped_excursions.get(exc.excursion_id)
        if prev is None or exc.is_resolved or exc.last_event_ts >= prev.last_event_ts:
            deduped_excursions[exc.excursion_id] = exc

    buckets: dict[tuple[date, str], _DailyBucket] = {}
    touched_dates: set[date] = set(dates_wib) if dates_wib is not None else set()

    for exc in deduped_excursions.values():
        if exc.device_id not in fridge_by_id:
            fridge_by_id[exc.device_id] = _fallback_device_metadata(
                exc.device_id, "medicine_fridge", exc.location_id, exc.zone_id
            )

        exc_start_wib = _ensure_utc(exc.started_at).astimezone(WIB_TZ)
        if exc.ended_at is not None:
            exc_end_utc = _ensure_utc(exc.ended_at)
        elif evaluation_end_ts is not None:
            exc_end_utc = max(_ensure_utc(exc.last_event_ts), _ensure_utc(evaluation_end_ts))
        else:
            exc_end_utc = _ensure_utc(exc.last_event_ts) + timedelta(seconds=cadence_sec)
        exc_end_wib = exc_end_utc.astimezone(WIB_TZ)

        cur_date = exc_start_wib.date()
        end_date = exc_end_wib.date()
        while cur_date <= end_date:
            day_start_wib = datetime.combine(cur_date, time(0, 0, 0), tzinfo=WIB_TZ)
            day_end_wib = day_start_wib + timedelta(days=1)
            overlap_start = max(exc_start_wib, day_start_wib)
            overlap_end = min(exc_end_wib, day_end_wib)
            overlap_sec = max(0.0, (overlap_end - overlap_start).total_seconds())

            if overlap_sec > 0.0 or cur_date == exc_start_wib.date():
                touched_dates.add(cur_date)
                bucket = buckets.setdefault((cur_date, exc.device_id), _DailyBucket())
                bucket.excursion_sec += overlap_sec
                bucket.excursion_count += 1
                sev_attr = _SEVERITY_BUCKET_ATTR[exc.severity]
                setattr(bucket, sev_attr, getattr(bucket, sev_attr) + 1)
                cause_attr = _CAUSE_BUCKET_ATTR[exc.cause]
                setattr(bucket, cause_attr, getattr(bucket, cause_attr) + 1)

            cur_date += timedelta(days=1)

    target_dates = sorted(dates_wib) if dates_wib is not None else sorted(touched_dates)
    eval_wib = _ensure_utc(evaluation_end_ts).astimezone(WIB_TZ) if evaluation_end_ts is not None else None

    records: list[DailyComplianceRecord] = []
    for day_wib in target_dates:
        day_start_wib = datetime.combine(day_wib, time(0, 0, 0), tzinfo=WIB_TZ)
        day_end_wib = day_start_wib + timedelta(days=1)
        if eval_wib is not None:
            if eval_wib <= day_start_wib:
                observed_sec = 0.0
            elif eval_wib < day_end_wib:
                observed_sec = (eval_wib - day_start_wib).total_seconds()
            else:
                observed_sec = 86400.0
        else:
            observed_sec = 86400.0

        for device_id in sorted(fridge_by_id):
            meta = fridge_by_id[device_id]
            bucket = buckets.get((day_wib, device_id), _DailyBucket())
            excursion_sec = min(bucket.excursion_sec, observed_sec) if observed_sec > 0.0 else 0.0
            compliant_sec = max(0.0, observed_sec - excursion_sec)
            rate_pct = round((compliant_sec / observed_sec) * 100.0, 2) if observed_sec > 0.0 else 100.0
            rate_pct = max(0.0, min(100.0, rate_pct))
            records.append(
                DailyComplianceRecord(
                    date_wib=day_wib,
                    device_id=device_id,
                    location_id=meta.location_id,
                    observed_sec=round(observed_sec, 2),
                    excursion_sec=round(excursion_sec, 2),
                    compliant_sec=round(compliant_sec, 2),
                    compliance_rate_pct=rate_pct,
                    excursion_count=bucket.excursion_count,
                    minor_count=bucket.minor_count,
                    warning_count=bucket.warning_count,
                    critical_count=bucket.critical_count,
                    ups_power_event_count=bucket.ups_power_event_count,
                    door_left_open_count=bucket.door_left_open_count,
                    cooling_drift_count=bucket.cooling_drift_count,
                )
            )

    return records

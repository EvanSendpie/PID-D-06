"""Seam tests for stateful ColdChainExcursion / OperationalAlert streaming and the pre-aged demo."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
import re
from typing import Any

from src.etl.domain import (
    DEFAULT_DEVICE_CATALOG,
    DEFAULT_THRESHOLDS,
    DomainState,
    FridgeExcursionState,
    OperationalAlertRecord,
)
from src.etl.dq import DEFAULT_PHYSICAL_BOUNDS
from src.simulator.demo import PreAgedDemoConfig, PreAgedExcursionScenario
from src.streaming import serving_store
from src.streaming.alerts import AlertBatchProcessor, transition_to_kafka_message
from src.streaming.master_data import MasterDataSnapshot

T0 = datetime(2026, 12, 5, 3, 0, 0, tzinfo=timezone.utc)


class FakeStore:
    """In-memory stand-in for the serving schema with the same upsert semantics."""

    def __init__(self) -> None:
        self.fridges: dict[str, FridgeExcursionState] = {}
        self.alerts: dict[str, OperationalAlertRecord] = {}

    def save_alert_state(self, fridge_states: Any, alerts: Any) -> None:
        import copy

        for s in fridge_states:
            self.fridges[s.device_id] = copy.deepcopy(s)
        for a in alerts:
            current = self.alerts.get(a.alert_dedup_key)
            if current is not None and current.status == "RESOLVED":
                continue
            self.alerts[a.alert_dedup_key] = copy.deepcopy(a)

    def load_domain_state(self) -> DomainState:
        import copy

        state = DomainState()
        for did, s in self.fridges.items():
            state.fridge_states[did] = copy.deepcopy(s)
            state.last_device_ts[did] = s.last_event_ts
        for a in self.alerts.values():
            if a.status != "RESOLVED":
                state.active_alerts[f"{a.device_id}:{a.alert_code}"] = copy.deepcopy(a)
        return state

    def prune_resolved_alerts(self, *, retention_hours: int, reference_ts: datetime) -> int:
        cutoff = reference_ts - timedelta(hours=retention_hours)
        stale = [k for k, a in self.alerts.items() if a.status == "RESOLVED" and a.resolved_at < cutoff]
        for k in stale:
            del self.alerts[k]
        return len(stale)


class RecordingPublisher:
    def __init__(self) -> None:
        self.events: list[Any] = []

    def publish(self, events: list[Any]) -> None:
        self.events.extend(events)


def _snapshot(thresholds: Any = None) -> MasterDataSnapshot:
    return MasterDataSnapshot(
        devices=dict(DEFAULT_DEVICE_CATALOG),
        physical_bounds=DEFAULT_PHYSICAL_BOUNDS,
        thresholds=dict(thresholds or {}),
    )


def _fridge(device_id: str, offset_sec: float, temp: float) -> dict[str, Any]:
    meta = DEFAULT_DEVICE_CATALOG[device_id]
    ts = (T0 + timedelta(seconds=offset_sec)).strftime("%Y-%m-%dT%H:%M:%SZ")
    return {
        "device_id": device_id,
        "device_type": "medicine_fridge",
        "location_id": meta.location_id,
        "timestamp": ts,
        "data": {"temp_c": temp, "door_open": False},
    }


def _processor(store: FakeStore, publisher: RecordingPublisher | None = None) -> AlertBatchProcessor:
    return AlertBatchProcessor(
        run_store=lambda op: op(store),
        publisher=publisher,
        retention_hours=24,
    )


def _series(device_id: str, start: float, end: float, temp: float, step: float = 5.0) -> list[dict]:
    out, t = [], start
    while t <= end:
        out.append(_fridge(device_id, t, temp))
        t += step
    return out


def test_alert_lifecycle_upserts_one_row_and_publishes_only_transitions() -> None:
    store, pub = FakeStore(), RecordingPublisher()
    proc = _processor(store, pub)
    snap = _snapshot()

    # Micro-batches of 60s each; excursion starts at t=0 and lasts 2000s.
    for batch_start in range(0, 2000, 60):
        proc.process(_series("FRG-LAB-01", batch_start, batch_start + 55, 9.5), snap)

    rows = [a for a in store.alerts.values() if a.alert_code == "FRIDGE_TEMP_EXCURSION"]
    assert len(rows) == 1  # no duplicates across 34 micro-batches
    assert rows[0].status == "ESCALATED" and rows[0].severity == "CRITICAL"
    assert rows[0].excursion_cause == "COOLING_DRIFT"
    assert rows[0].duration_sec > 1800
    assert [e.transition for e in pub.events] == ["OPENED", "ESCALATED"]  # not once per batch

    proc.process(_series("FRG-LAB-01", 2040, 2090, 5.0), snap)
    assert rows[0].alert_dedup_key in store.alerts
    resolved = store.alerts[rows[0].alert_dedup_key]
    assert resolved.status == "RESOLVED" and resolved.resolved_at is not None
    assert [e.transition for e in pub.events] == ["OPENED", "ESCALATED", "RESOLVED"]


def test_state_survives_restart_without_reopening_or_duplicating() -> None:
    store, pub = FakeStore(), RecordingPublisher()
    _processor(store, pub).process(_series("FRG-PHARM-01", 0, 330, 9.5), _snapshot())
    assert [e.transition for e in pub.events] == ["OPENED"]

    restarted = _processor(store, pub)  # fresh process, state only from the store
    restarted.process(_series("FRG-PHARM-01", 335, 400, 9.5), _snapshot())

    assert len(store.alerts) == 1
    assert [e.transition for e in pub.events] == ["OPENED"]
    only = next(iter(store.alerts.values()))
    assert only.duration_sec == 400 and only.status == "ACTIVE"


def test_quarantined_readings_neither_open_nor_break_an_excursion() -> None:
    store = FakeStore()
    proc = _processor(store)
    batch = _series("FRG-PHARM-01", 0, 200, 9.5)
    batch.append(_fridge("FRG-PHARM-01", 202, -40.0))  # out of physical range -> quarantined
    bad_null = _fridge("FRG-PHARM-01", 204, 0.0)
    bad_null["data"]["temp_c"] = None
    batch.append(bad_null)
    outcome = proc.process(batch, _snapshot())
    assert outcome.quarantined == 2
    proc.process(_series("FRG-PHARM-01", 205, 320, 9.5), _snapshot())
    alert = next(iter(store.alerts.values()))
    assert alert.severity == "WARNING" and alert.duration_sec == 320


def test_threshold_change_applies_to_next_batch_without_restart() -> None:
    store, pub = FakeStore(), RecordingPublisher()
    proc = _processor(store, pub)
    proc.process(_series("FRG-PHARM-01", 0, 100, 9.5), _snapshot())
    assert pub.events == []  # 100s < 300s -> MINOR, no alert

    fast = replace(DEFAULT_THRESHOLDS[("medicine_fridge", "temp_c")], warning_duration_sec=60)
    proc.process(_series("FRG-PHARM-01", 105, 110, 9.5), _snapshot({("medicine_fridge", "temp_c"): fast}))
    assert [e.transition for e in pub.events] == ["OPENED"]


def test_critical_room_and_ups_alerts_are_deduplicated_and_resolved() -> None:
    store, pub = FakeStore(), RecordingPublisher()
    proc = _processor(store, pub)
    snap = _snapshot()

    def room(offset: int, pressure: float) -> dict[str, Any]:
        ts = (T0 + timedelta(seconds=offset)).strftime("%Y-%m-%dT%H:%M:%SZ")
        return {
            "device_id": "ICU-R01", "device_type": "critical_room", "location_id": "LOC-ICU-R01",
            "timestamp": ts, "data": {"temp_c": 22.0, "humidity_pct": 50.0, "pressure_pa": pressure},
        }

    def ups(offset: int, load: float) -> dict[str, Any]:
        ts = (T0 + timedelta(seconds=offset)).strftime("%Y-%m-%dT%H:%M:%SZ")
        return {
            "device_id": "UPS-ICU-01", "device_type": "ups_unit", "location_id": "LOC-ICU-PWR01",
            "timestamp": ts, "data": {"load_pct": load, "battery_pct": 90.0, "on_battery": False},
        }

    proc.process([room(0, 0.0), ups(0, 97.0)], snap)
    proc.process([room(1, 0.0), ups(1, 97.0)], snap)  # same incident, next batch
    codes = sorted(a.alert_code for a in store.alerts.values())
    assert codes == ["CRITICAL_ROOM_PRESSURE_LOSS", "UPS_CRITICAL_LOAD"]
    assert all(a.status == "ACTIVE" for a in store.alerts.values())

    proc.process([room(2, 5.5), ups(2, 40.0)], snap)
    assert all(a.status == "RESOLVED" for a in store.alerts.values())
    assert sorted(e.transition for e in pub.events) == ["OPENED", "OPENED", "RESOLVED", "RESOLVED"]


def test_housekeeping_keeps_active_and_drops_resolved_older_than_24h() -> None:
    store = FakeStore()
    proc = _processor(store)
    proc.process(_series("FRG-PHARM-01", 0, 330, 9.5), _snapshot())  # ACTIVE
    proc.process(_series("FRG-LAB-01", 0, 330, 9.5), _snapshot())
    proc.process(_series("FRG-LAB-01", 335, 380, 5.0), _snapshot())  # RESOLVED

    assert proc.housekeep(reference_ts=T0 + timedelta(hours=1)) == 0
    assert proc.housekeep(reference_ts=T0 + timedelta(hours=25)) == 1
    assert [a.device_id for a in store.alerts.values()] == ["FRG-PHARM-01"]


def test_transition_message_is_keyed_by_incident_and_json_encodes_cause() -> None:
    store, pub = FakeStore(), RecordingPublisher()
    _processor(store, pub).process(_series("FRG-PHARM-01", 0, 330, 9.5), _snapshot())
    key, value = transition_to_kafka_message(pub.events[0])
    decoded = json.loads(value)
    assert key == decoded["alert_dedup_key"] == "FRG-PHARM-01:FRIDGE_TEMP_EXCURSION:2026-12-05T03:00:00Z"
    assert decoded["transition"] == "OPENED" and decoded["excursion_cause"] == "COOLING_DRIFT"


def test_sql_placeholders_match_persisted_columns() -> None:
    assert serving_store._ALERT_UPSERT_SQL.count("%s") == len(serving_store._ALERT_COLUMNS)
    assert serving_store._EXCURSION_STATE_UPSERT_SQL.count("%s") == len(serving_store._EXCURSION_COLUMNS)
    insert_cols = re.search(r"rt_active_alerts \((.*?)\)\s*VALUES", serving_store._ALERT_UPSERT_SQL, re.S)
    names = [c.strip() for c in insert_cols.group(1).split(",")]
    assert names[:-1] == list(serving_store._ALERT_COLUMNS)  # trailing updated_at


def test_preaged_demo_reaches_warning_and_critical_within_a_minute_on_production_thresholds() -> None:
    now = T0 + timedelta(hours=5)
    scenario = PreAgedExcursionScenario(PreAgedDemoConfig(enabled=True))
    backfill = scenario.backfill(now)
    assert {r["device_id"] for r in backfill} == {"FRG-PHARM-01", "FRG-LAB-01"}
    assert max(r["timestamp"] for r in backfill) < now.strftime("%Y-%m-%dT%H:%M:%SZ")

    store = FakeStore()
    proc = _processor(store)
    snap = _snapshot()
    proc.process(backfill, snap)
    assert {a.device_id: a.severity for a in store.alerts.values()} == {"FRG-LAB-01": "WARNING"}
    # FRG-PHARM-01 (270s) not yet WARNING; FRG-LAB-01 (1770s) not yet CRITICAL

    live = []
    for sec in range(0, 45):  # 45s of live demo time
        tick = [_fridge("FRG-PHARM-01", 0, 4.4), _fridge("FRG-LAB-01", 0, 4.4)]
        ts = (now + timedelta(seconds=sec)).strftime("%Y-%m-%dT%H:%M:%SZ")
        for r in tick:
            r["timestamp"] = ts
        live.extend(scenario.override_live(tick))
    proc.process(live, snap)

    by_device = {a.device_id: a for a in store.alerts.values()}
    assert by_device["FRG-PHARM-01"].severity == "WARNING"
    assert by_device["FRG-LAB-01"].severity == "CRITICAL"


def test_preaged_demo_disabled_by_default_is_a_noop() -> None:
    scenario = PreAgedExcursionScenario(PreAgedDemoConfig())
    readings = [_fridge("FRG-LAB-01", 0, 4.4)]
    assert scenario.backfill(T0) == []
    assert scenario.override_live(readings) == readings

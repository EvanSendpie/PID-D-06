"""Seam 1 & Seam 2 offline tests for Spark streaming transformations and serving store."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from src.etl.domain import DEFAULT_DEVICE_CATALOG
from src.etl.dq import DEFAULT_PHYSICAL_BOUNDS
from src.streaming.master_data import MasterDataSnapshot
from src.streaming.pipeline import (
    DeviceLatestRow,
    WindowAggregateRow,
    build_latest_device_rows,
    clean_and_enrich_records,
    compute_window_aggregates,
)
from src.streaming.serving_store import ServingStore
from src.streaming.spark_job import clean_raw_json_for_spark


def test_clean_and_enrich_filters_quarantined_normalizes_formats_and_enriches_master_data() -> None:
    raw_records = [
        # Clean CriticalRoom reading
        {
            "device_id": "ICU-R01",
            "device_type": "critical_room",
            "location_id": "LOC-ICU-R01",
            "timestamp": "2026-12-05T03:00:10Z",
            "data": {"temp_c": 22.0, "humidity_pct": 50.0, "pressure_pa": 5.5},
        },
        # Inconsistent format MedicineFridge reading (should be normalized & kept)
        {
            "device_id": "FRG-ICU-01",
            "device_type": "Medicine_Fridge",
            "location_id": "LOC-ICU-MED01",
            "timestamp": "2026-12-05T10:00:20+07:00",
            "data": {"temp_c": 4.5, "door_open": "false"},
        },
        # Duplicate of ICU-R01 at 03:00:10Z (should be dropped)
        {
            "device_id": "ICU-R01",
            "device_type": "critical_room",
            "location_id": "LOC-ICU-R01",
            "timestamp": "2026-12-05T03:00:10Z",
            "data": {"temp_c": 23.9, "humidity_pct": 55.0, "pressure_pa": 4.0},
        },
        # Null value MedicineFridge reading (must be quarantined, not kept)
        {
            "device_id": "FRG-ICU-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-ICU-MED01",
            "timestamp": "2026-12-05T03:00:30Z",
            "data": {"temp_c": None, "door_open": False},
        },
        # Out of physical range MedicineFridge reading -40C (must be quarantined)
        {
            "device_id": "FRG-ICU-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-ICU-MED01",
            "timestamp": "2026-12-05T03:00:40Z",
            "data": {"temp_c": -40.0, "door_open": False},
        },
        # Out of physical range UpsUnit reading 165% load (must be quarantined)
        {
            "device_id": "UPS-ICU-01",
            "device_type": "ups_unit",
            "location_id": "LOC-ICU-PWR01",
            "timestamp": "2026-12-05T03:00:50Z",
            "data": {"load_pct": 165.0, "battery_pct": 98.0, "on_battery": False},
        },
    ]

    enriched = clean_and_enrich_records(
        raw_records,
        devices=DEFAULT_DEVICE_CATALOG,
        physical_bounds=DEFAULT_PHYSICAL_BOUNDS,
    )

    assert len(enriched) == 2
    by_id = {row.device_id: row for row in enriched}
    assert set(by_id.keys()) == {"ICU-R01", "FRG-ICU-01"}

    icu_row = by_id["ICU-R01"]
    assert icu_row.zone_id == "ZONE-ICU"
    assert icu_row.device_name == "ICU Isolation CriticalRoom 01 Sensor"
    assert icu_row.data["temp_c"] == 22.0

    frg_row = by_id["FRG-ICU-01"]
    assert frg_row.device_type == "medicine_fridge"
    assert frg_row.zone_id == "ZONE-ICU"
    assert frg_row.event_ts == datetime(2026, 12, 5, 3, 0, 20, tzinfo=timezone.utc)
    assert frg_row.data == {"temp_c": 4.5, "door_open": False}


def test_window_aggregates_never_mix_critical_room_and_medicine_fridge_and_track_1m_15m() -> None:
    raw_records = [
        # ICU-R01 at 03:00:10Z and 03:01:10Z (same 15m window, two 1m windows)
        {
            "device_id": "ICU-R01",
            "device_type": "critical_room",
            "location_id": "LOC-ICU-R01",
            "timestamp": "2026-12-05T03:00:10Z",
            "data": {"temp_c": 21.0, "humidity_pct": 48.0, "pressure_pa": 5.0},
        },
        {
            "device_id": "ICU-R01",
            "device_type": "critical_room",
            "location_id": "LOC-ICU-R01",
            "timestamp": "2026-12-05T03:01:10Z",
            "data": {"temp_c": 23.0, "humidity_pct": 52.0, "pressure_pa": 3.0},
        },
        # FRG-ICU-01 in same HospitalZone (ZONE-ICU) at 03:00:15Z and 03:00:45Z
        {
            "device_id": "FRG-ICU-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-ICU-MED01",
            "timestamp": "2026-12-05T03:00:15Z",
            "data": {"temp_c": 4.0, "door_open": False},
        },
        {
            "device_id": "FRG-ICU-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-ICU-MED01",
            "timestamp": "2026-12-05T03:00:45Z",
            "data": {"temp_c": 6.0, "door_open": True},
        },
        # Quarantined reading (-40C) must NOT pollute FRG-ICU-01 1m or 15m average
        {
            "device_id": "FRG-ICU-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-ICU-MED01",
            "timestamp": "2026-12-05T03:00:55Z",
            "data": {"temp_c": -40.0, "door_open": False},
        },
        # UPS-ICU-01 in same HospitalZone at 03:00:20Z
        {
            "device_id": "UPS-ICU-01",
            "device_type": "ups_unit",
            "location_id": "LOC-ICU-PWR01",
            "timestamp": "2026-12-05T03:00:20Z",
            "data": {"load_pct": 82.0, "battery_pct": 75.0, "on_battery": True},
        },
    ]

    enriched = clean_and_enrich_records(
        raw_records,
        devices=DEFAULT_DEVICE_CATALOG,
        physical_bounds=DEFAULT_PHYSICAL_BOUNDS,
    )
    windows_1m = compute_window_aggregates(enriched, window_sec=60)
    windows_15m = compute_window_aggregates(enriched, window_sec=900)

    # 1-minute windows: ICU-R01 has 2 windows, FRG-ICU-01 has 1, UPS-ICU-01 has 1 -> 4 rows
    assert len(windows_1m) == 4
    w1_by_key = {(w.window_start, w.location_id, w.device_type): w for w in windows_1m}
    frg_1m = w1_by_key[(datetime(2026, 12, 5, 3, 0, tzinfo=timezone.utc), "LOC-ICU-MED01", "medicine_fridge")]
    assert frg_1m.reading_count == 2
    assert frg_1m.avg_temp_c == 5.0
    assert frg_1m.min_temp_c == 4.0
    assert frg_1m.max_temp_c == 6.0
    assert frg_1m.door_open_count == 1

    # 15-minute windows: all readings fall into 03:00..03:15 UTC, separated strictly by (Location, device_type)
    assert len(windows_15m) == 3
    w15_by_type = {(w.location_id, w.device_type): w for w in windows_15m}
    icu_15m = w15_by_type[("LOC-ICU-R01", "critical_room")]
    assert icu_15m.window_start == datetime(2026, 12, 5, 3, 0, tzinfo=timezone.utc)
    assert icu_15m.window_end == datetime(2026, 12, 5, 3, 15, tzinfo=timezone.utc)
    assert icu_15m.reading_count == 2
    assert icu_15m.avg_temp_c == 22.0
    assert icu_15m.avg_humidity_pct == 50.0
    assert icu_15m.avg_pressure_pa == 4.0
    assert icu_15m.min_pressure_pa == 3.0

    ups_15m = w15_by_type[("LOC-ICU-PWR01", "ups_unit")]
    assert ups_15m.avg_load_pct == 82.0
    assert ups_15m.max_load_pct == 82.0
    assert ups_15m.avg_battery_pct == 75.0
    assert ups_15m.min_battery_pct == 75.0
    assert ups_15m.on_battery_count == 1
    assert ups_15m.avg_temp_c is None


def test_build_latest_device_rows_covers_all_20_devices_with_latest_valid_reading() -> None:
    t0 = datetime(2026, 12, 5, 3, 0, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(seconds=10)
    t2 = t0 + timedelta(seconds=20)

    raw_records = []
    for device_id, meta in DEFAULT_DEVICE_CATALOG.items():
        if meta.device_type == "critical_room":
            data0 = {"temp_c": 21.0, "humidity_pct": 48.0, "pressure_pa": 5.0}
            data1 = {"temp_c": 22.4, "humidity_pct": 51.0, "pressure_pa": 5.5}
        elif meta.device_type == "medicine_fridge":
            data0 = {"temp_c": 4.1, "door_open": False}
            data1 = {"temp_c": 5.3, "door_open": True}
        else:
            data0 = {"load_pct": 40.0, "battery_pct": 98.0, "on_battery": False}
            data1 = {"load_pct": 55.0, "battery_pct": 97.0, "on_battery": False}

        raw_records.append(
            {
                "device_id": device_id,
                "device_type": meta.device_type,
                "location_id": meta.location_id,
                "timestamp": t0.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "data": data0,
            }
        )
        raw_records.append(
            {
                "device_id": device_id,
                "device_type": meta.device_type,
                "location_id": meta.location_id,
                "timestamp": t1.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "data": data1,
            }
        )

    # Inject a newer null_value for FRG-PHARM-01 at t2 — must be quarantined, keeping t1 valid reading
    raw_records.append(
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": t2.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "data": {"temp_c": None, "door_open": False},
        }
    )

    enriched = clean_and_enrich_records(raw_records, devices=DEFAULT_DEVICE_CATALOG)
    latest_rows = build_latest_device_rows(enriched)

    assert len(latest_rows) == 20
    by_id = {row.device_id: row for row in latest_rows}
    assert set(by_id.keys()) == set(DEFAULT_DEVICE_CATALOG.keys())
    assert by_id["FRG-PHARM-01"].last_event_ts == t1
    assert by_id["FRG-PHARM-01"].temp_c == 5.3
    assert by_id["FRG-PHARM-01"].door_open is True
    assert by_id["ICU-R01"].temp_c == 22.4
    assert by_id["UPS-LAB-01"].load_pct == 55.0


class _FakePgCursor:
    def __init__(self, store_state: dict[str, dict]) -> None:
        self._state = store_state
        self.rowcount = 0

    def __enter__(self) -> "_FakePgCursor":
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def _upsert_fake_window(self, table_name: str, normalized: str, param_rows: list[tuple]) -> None:
        table = self._state[table_name]
        assert "ON CONFLICT (window_start, location_id, device_type) DO UPDATE" in normalized
        for params in param_rows:
            table[(params[0], params[2], params[3])] = params
        self.rowcount = len(param_rows)

    def executemany(self, sql: str, param_rows: list[tuple]) -> None:
        normalized = " ".join(sql.split())
        if "INSERT INTO serving.rt_window_1m" in normalized:
            self._upsert_fake_window("rt_window_1m", normalized, param_rows)
        elif "INSERT INTO serving.rt_window_15m" in normalized:
            self._upsert_fake_window("rt_window_15m", normalized, param_rows)
        elif "INSERT INTO serving.rt_device_latest" in normalized:
            table = self._state["rt_device_latest"]
            assert "ON CONFLICT (device_id) DO UPDATE" in normalized
            assert "last_event_ts < EXCLUDED.last_event_ts" in normalized
            for params in param_rows:
                device_id = params[0]
                existing = table.get(device_id)
                if existing is None or existing[5] < params[5]:
                    table[device_id] = params
            self.rowcount = len(param_rows)
        else:
            raise AssertionError(f"Unexpected executemany SQL: {normalized}")

    def execute(self, sql: str, params: tuple = ()) -> None:
        normalized = " ".join(sql.split())
        if normalized.startswith("DELETE FROM serving.rt_window_1m WHERE window_end <"):
            cutoff = params[0]
            table = self._state["rt_window_1m"]
            stale = [k for k, row in table.items() if row[1] < cutoff]
            for k in stale:
                del table[k]
            self.rowcount = len(stale)
        elif normalized.startswith("DELETE FROM serving.rt_window_15m WHERE window_end <"):
            cutoff = params[0]
            table = self._state["rt_window_15m"]
            stale = [k for k, row in table.items() if row[1] < cutoff]
            for k in stale:
                del table[k]
            self.rowcount = len(stale)
        else:
            raise AssertionError(f"Unexpected execute SQL: {normalized}")


class _FakePgConnection:
    def __init__(self) -> None:
        self.state: dict[str, dict] = {
            "rt_window_1m": {},
            "rt_window_15m": {},
            "rt_device_latest": {},
        }
        self.commits = 0

    def cursor(self) -> _FakePgCursor:
        return _FakePgCursor(self.state)

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        pass


def test_serving_store_upserts_idempotently_guards_event_ts_and_prunes_over_24h() -> None:
    conn = _FakePgConnection()
    store = ServingStore(conn)

    now_ts = datetime(2026, 12, 5, 12, 0, 0, tzinfo=timezone.utc)
    old_start = now_ts - timedelta(hours=25)
    old_end = old_start + timedelta(minutes=1)
    recent_start = now_ts - timedelta(minutes=2)
    recent_end = recent_start + timedelta(minutes=1)

    old_win = WindowAggregateRow(
        window_start=old_start,
        window_end=old_end,
        location_id="LOC-PHARM-COLD01",
        device_type="medicine_fridge",
        zone_id="ZONE-PHARM",
        reading_count=60,
        avg_temp_c=4.2,
        min_temp_c=4.0,
        max_temp_c=4.5,
    )
    recent_win_v1 = WindowAggregateRow(
        window_start=recent_start,
        window_end=recent_end,
        location_id="LOC-PHARM-COLD01",
        device_type="medicine_fridge",
        zone_id="ZONE-PHARM",
        reading_count=30,
        avg_temp_c=4.3,
        min_temp_c=4.1,
        max_temp_c=4.6,
    )
    recent_win_v2 = WindowAggregateRow(
        window_start=recent_start,
        window_end=recent_end,
        location_id="LOC-PHARM-COLD01",
        device_type="medicine_fridge",
        zone_id="ZONE-PHARM",
        reading_count=60,
        avg_temp_c=4.5,
        min_temp_c=4.1,
        max_temp_c=4.9,
    )

    store.upsert_window_aggregates("rt_window_1m", [old_win, recent_win_v1])
    store.upsert_window_aggregates("rt_window_1m", [recent_win_v2])
    assert len(conn.state["rt_window_1m"]) == 2
    assert conn.state["rt_window_1m"][(recent_start, "LOC-PHARM-COLD01", "medicine_fridge")][5] == 60

    old_15m = WindowAggregateRow(
        window_start=now_ts - timedelta(hours=26),
        window_end=now_ts - timedelta(hours=25, minutes=45),
        location_id="LOC-ICU-R01",
        device_type="critical_room",
        zone_id="ZONE-ICU",
        reading_count=900,
        avg_temp_c=21.5,
    )
    recent_15m = WindowAggregateRow(
        window_start=now_ts - timedelta(minutes=15),
        window_end=now_ts,
        location_id="LOC-ICU-R01",
        device_type="critical_room",
        zone_id="ZONE-ICU",
        reading_count=450,
        avg_temp_c=22.0,
    )
    store.upsert_window_aggregates("rt_window_15m", [old_15m, recent_15m])

    newer_latest = DeviceLatestRow(
        device_id="FRG-PHARM-01",
        device_name="Pharmacy Cold-Chain MedicineFridge 01",
        device_type="medicine_fridge",
        zone_id="ZONE-PHARM",
        location_id="LOC-PHARM-COLD01",
        last_event_ts=now_ts,
        temp_c=4.8,
        door_open=False,
    )
    stale_latest = DeviceLatestRow(
        device_id="FRG-PHARM-01",
        device_name="Pharmacy Cold-Chain MedicineFridge 01",
        device_type="medicine_fridge",
        zone_id="ZONE-PHARM",
        location_id="LOC-PHARM-COLD01",
        last_event_ts=now_ts - timedelta(seconds=30),
        temp_c=9.9,
        door_open=True,
    )
    store.upsert_device_latest([newer_latest])
    store.upsert_device_latest([stale_latest])
    assert conn.state["rt_device_latest"]["FRG-PHARM-01"][6] == 4.8

    pruned_counts = store.prune_expired_windows(retention_hours=24, reference_ts=now_ts)
    assert pruned_counts == {"rt_window_1m": 1, "rt_window_15m": 1}
    assert len(conn.state["rt_window_1m"]) == 1
    assert len(conn.state["rt_window_15m"]) == 1
    assert len(conn.state["rt_device_latest"]) == 1
    assert conn.commits >= 5


def test_clean_raw_json_for_spark_uses_shared_dq_and_enriches_by_device_id() -> None:
    import json

    snapshot = MasterDataSnapshot(
        devices=DEFAULT_DEVICE_CATALOG,
        physical_bounds=DEFAULT_PHYSICAL_BOUNDS,
    )

    # Inconsistent format + drifted location_id gets normalized and enriched from MySQL device catalog
    valid_raw = json.dumps(
        {
            "device_id": "FRG-ICU-01",
            "device_type": "Medicine_Fridge",
            "location_id": "LOC-ICU-MED01",
            "timestamp": "Sat, 05 Dec 2026 03:00:20 GMT",
            "data": {"temp_c": 4.8, "door_open": "true"},
        }
    )
    cleaned = clean_raw_json_for_spark(valid_raw, snapshot)
    assert cleaned is not None
    assert cleaned[0] == "FRG-ICU-01"
    assert cleaned[1] == "medicine_fridge"
    assert cleaned[2] == "LOC-ICU-MED01"
    assert cleaned[3] == "ZONE-ICU"
    assert cleaned[4] == datetime(2026, 12, 5, 3, 0, 20, tzinfo=timezone.utc)
    assert cleaned[5] == 4.8
    assert cleaned[8] is True

    # NaN / out_of_range / null_value / malformed JSON are rejected before window aggregation
    assert clean_raw_json_for_spark('{"device_id":"FRG-ICU-01","device_type":"medicine_fridge","location_id":"LOC-ICU-MED01","timestamp":"2026-12-05T03:00:20Z","data":{"temp_c":NaN,"door_open":false}}', snapshot) is None
    assert clean_raw_json_for_spark('{"device_id":"FRG-ICU-01","device_type":"medicine_fridge","location_id":"LOC-ICU-MED01","timestamp":"2026-12-05T03:00:20Z","data":{"temp_c":-40.0,"door_open":false}}', snapshot) is None
    assert clean_raw_json_for_spark("{not-json", snapshot) is None

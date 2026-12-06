"""Seam 1B offline tests for ColdChainExcursion, OperationalAlert, and ComplianceRate."""

from datetime import date, datetime, timedelta, timezone

from src.etl.domain import DEFAULT_DEVICE_CATALOG, DomainEngine
from src.etl.dq import CleanTelemetryReading, DeviceType


def _make_reading(
    device_id: str,
    device_type: DeviceType,
    ts: datetime,
    data: dict[str, object],
) -> CleanTelemetryReading:
    location_id = DEFAULT_DEVICE_CATALOG[device_id].location_id
    return CleanTelemetryReading(
        device_id=device_id,
        device_type=device_type,
        location_id=location_id,
        event_ts=ts,
        timestamp=ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
        data=data,
    )


def _fridge_reading(ts: datetime, temp_c: float, door_open: bool = False, device_id: str = "FRG-PHARM-01") -> CleanTelemetryReading:
    return _make_reading(device_id, "medicine_fridge", ts, {"temp_c": temp_c, "door_open": door_open})


def test_inclusive_bounds_accept_2c_and_8c_while_quarantined_readings_never_open_or_break_excursion() -> None:
    engine = DomainEngine()

    # Exact boundaries 2.0 C and 8.0 C are compliant; quarantined readings (-40 C, None) do not open excursion
    initial_raw = [
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T03:00:00Z",
            "data": {"temp_c": 2.0, "door_open": False},
        },
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T03:00:01Z",
            "data": {"temp_c": 8.0, "door_open": False},
        },
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T03:00:02Z",
            "data": {"temp_c": -40.0, "door_open": False},
        },
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T03:00:03Z",
            "data": {"temp_c": None, "door_open": False},
        },
    ]

    res1 = engine.process_raw_readings(initial_raw)
    assert res1.excursions == []
    assert res1.alerts == []
    assert res1.dq_result is not None
    assert res1.dq_result.quarantined_count == 2
    assert res1.state.fridge_states["FRG-PHARM-01"].state == "NORMAL"

    # Valid reading outside [2.0, 8.0] opens excursion; subsequent quarantined readings do not interrupt it
    excursion_raw = [
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T03:01:00Z",
            "data": {"temp_c": 8.5, "door_open": False},
        },
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T03:02:00Z",
            "data": {"temp_c": -40.0, "door_open": False},
        },
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T03:03:00Z",
            "data": {"temp_c": None, "door_open": False},
        },
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T03:04:00Z",
            "data": {"temp_c": 9.1, "door_open": False},
        },
    ]

    res2 = engine.process_raw_readings(excursion_raw, state=res1.state)
    assert res2.dq_result is not None
    assert res2.dq_result.quarantined_count == 2
    assert len(res2.excursions) == 1
    exc = res2.excursions[0]
    assert exc.is_resolved is False
    assert exc.duration_sec == 180.0
    assert exc.severity == "MINOR"
    assert exc.peak_temp_c == 9.1
    assert res2.state.fridge_states["FRG-PHARM-01"].state == "EXCURSION"


def test_recovery_grace_prevents_flapping_under_30s_and_closes_after_30s_stable_normal() -> None:
    engine = DomainEngine(cadence_sec=1.0)
    t0 = datetime(2026, 12, 5, 3, 0, 0, tzinfo=timezone.utc)

    readings = [
        _fridge_reading(t0, 9.2),
        _fridge_reading(t0 + timedelta(seconds=100), 9.4),
        # Brief normal dip for 20s (< 30s grace) -> must stay open in RECOVERING, then resume
        _fridge_reading(t0 + timedelta(seconds=101), 5.0),
        _fridge_reading(t0 + timedelta(seconds=120), 5.2),
        _fridge_reading(t0 + timedelta(seconds=121), 9.0),
        _fridge_reading(t0 + timedelta(seconds=200), 8.9),
        # Stable normal for 29s -> still RECOVERING
        _fridge_reading(t0 + timedelta(seconds=201), 5.0),
        _fridge_reading(t0 + timedelta(seconds=230), 5.0),
    ]

    res_recovering = engine.process_clean_readings(readings)
    assert len(res_recovering.excursions) == 1
    assert res_recovering.excursions[0].is_resolved is False
    assert res_recovering.state.fridge_states["FRG-PHARM-01"].state == "RECOVERING"

    # At 231s (30s elapsed since recovery_started_ts=201s), excursion closes deterministically
    res_closed = engine.process_clean_readings(
        [_fridge_reading(t0 + timedelta(seconds=231), 5.0)],
        state=res_recovering.state,
    )
    assert len(res_closed.excursions) == 1
    closed = res_closed.excursions[0]
    assert closed.is_resolved is True
    assert closed.started_at == t0
    assert closed.ended_at == t0 + timedelta(seconds=201)
    assert closed.duration_sec == 201.0
    assert closed.severity == "MINOR"
    assert res_closed.state.fridge_states["FRG-PHARM-01"].state == "NORMAL"


def test_one_minute_cadence_closes_excursion_on_single_valid_normal_reading() -> None:
    engine = DomainEngine(cadence_sec=60.0)
    t0 = datetime(2026, 12, 5, 3, 0, 0, tzinfo=timezone.utc)

    readings = [
        _fridge_reading(t0, 9.2),
        _fridge_reading(t0 + timedelta(minutes=1), 9.4),
        _fridge_reading(t0 + timedelta(minutes=2), 9.1),
        _fridge_reading(t0 + timedelta(minutes=3), 5.0),  # 1 full normal reading closes excursion
        _fridge_reading(t0 + timedelta(minutes=4), 8.8),  # opens a brand new excursion
    ]

    res = engine.process_clean_readings(readings)
    assert len(res.excursions) == 2
    first, second = res.excursions
    assert first.is_resolved is True
    assert first.started_at == t0
    assert first.ended_at == t0 + timedelta(minutes=3)
    assert first.duration_sec == 180.0
    assert second.is_resolved is False
    assert second.started_at == t0 + timedelta(minutes=4)


def test_excursion_severity_lifecycle_and_pre_aged_demo_transitions_without_duplicates() -> None:
    engine = DomainEngine(cadence_sec=1.0)
    now = datetime(2026, 12, 5, 4, 0, 0, tzinfo=timezone.utc)

    # Pre-aged scenario 1: FRG-PHARM-01 starts at t - 4m30s (270s -> MINOR, no alert yet)
    t_pharm_start = now - timedelta(minutes=4, seconds=30)
    res1 = engine.process_clean_readings([
        _fridge_reading(t_pharm_start, 9.5, door_open=True, device_id="FRG-PHARM-01"),
        _fridge_reading(now, 9.8, door_open=True, device_id="FRG-PHARM-01"),
    ])
    assert len(res1.excursions) == 1
    assert res1.excursions[0].duration_sec == 270.0
    assert res1.excursions[0].severity == "MINOR"
    assert res1.alerts == []
    assert res1.transitions == []

    # Exactly at 300s -> still MINOR (<= 300s)
    res2 = engine.process_clean_readings(
        [_fridge_reading(t_pharm_start + timedelta(seconds=300), 9.9, door_open=True, device_id="FRG-PHARM-01")],
        state=res1.state,
    )
    assert res2.excursions[0].severity == "MINOR"
    assert res2.alerts == []

    # At +31s from `now` (301s total, within <= 1 minute of demo!) -> WARNING alert OPENED
    res3 = engine.process_clean_readings(
        [_fridge_reading(t_pharm_start + timedelta(seconds=301), 10.1, door_open=True, device_id="FRG-PHARM-01")],
        state=res2.state,
    )
    assert res3.excursions[0].severity == "WARNING"
    assert len(res3.alerts) == 1
    assert len(res3.transitions) == 1
    assert res3.transitions[0].transition == "OPENED"
    alert_w = res3.alerts[0]
    assert alert_w.status == "ACTIVE"
    assert alert_w.severity == "WARNING"
    assert alert_w.excursion_cause == "DOOR_LEFT_OPEN"
    dedup_key = alert_w.alert_dedup_key

    # Subsequent WARNING ticks update alert in place with NO new transition event
    res4 = engine.process_clean_readings(
        [_fridge_reading(t_pharm_start + timedelta(seconds=360), 10.3, door_open=True, device_id="FRG-PHARM-01")],
        state=res3.state,
    )
    assert len(res4.alerts) == 1
    assert res4.alerts[0].alert_dedup_key == dedup_key
    assert res4.alerts[0].duration_sec == 360.0
    assert res4.transitions == []

    # Pre-aged scenario 2: FRG-LAB-01 starts at t - 29m30s (1770s -> WARNING) then crosses 1800s within 31s -> CRITICAL
    t_lab_start = now - timedelta(minutes=29, seconds=30)
    lab_readings = [
        _fridge_reading(t_lab_start, 10.5, door_open=False, device_id="FRG-LAB-01"),
        _fridge_reading(now, 11.0, door_open=False, device_id="FRG-LAB-01"),
    ]
    res_lab_warn = engine.process_clean_readings(lab_readings)
    assert len(res_lab_warn.alerts) == 1
    assert res_lab_warn.alerts[0].severity == "WARNING"
    assert [t.transition for t in res_lab_warn.transitions] == ["OPENED"]

    # At +31s from `now` (1801s total) -> ESCALATED to CRITICAL
    t_lab_crit = t_lab_start + timedelta(seconds=1801)
    res_lab_crit = engine.process_clean_readings(
        [_fridge_reading(t_lab_crit, 11.4, door_open=False, device_id="FRG-LAB-01")],
        state=res_lab_warn.state,
    )
    assert len(res_lab_crit.alerts) == 1
    crit_alert = res_lab_crit.alerts[0]
    assert crit_alert.alert_dedup_key == res_lab_warn.alerts[0].alert_dedup_key
    assert crit_alert.status == "ESCALATED"
    assert crit_alert.severity == "CRITICAL"
    assert crit_alert.escalated_at == t_lab_crit
    assert [t.transition for t in res_lab_crit.transitions] == ["ESCALATED"]

    # Recovery >= 30s resolves the escalated alert with RESOLVED transition
    t_rec_start = t_lab_crit + timedelta(seconds=10)
    t_rec_done = t_rec_start + timedelta(seconds=30)
    res_lab_resolved = engine.process_clean_readings(
        [
            _fridge_reading(t_rec_start, 5.0, door_open=False, device_id="FRG-LAB-01"),
            _fridge_reading(t_rec_done, 4.8, door_open=False, device_id="FRG-LAB-01"),
        ],
        state=res_lab_crit.state,
    )
    assert len(res_lab_resolved.alerts) == 1
    resolved_alert = res_lab_resolved.alerts[0]
    assert resolved_alert.alert_dedup_key == res_lab_warn.alerts[0].alert_dedup_key
    assert resolved_alert.status == "RESOLVED"
    assert resolved_alert.resolved_at == t_rec_done
    assert [t.transition for t in res_lab_resolved.transitions] == ["RESOLVED"]


def test_excursion_cause_attribution_prioritizes_ups_power_event_then_door_then_drift() -> None:
    engine = DomainEngine(cadence_sec=60.0)
    t0 = datetime(2026, 12, 5, 6, 0, 0, tzinfo=timezone.utc)

    # 1. UPS-LAB-01 goes on battery at exact same timestamp as FRG-LAB-01 excursion (even if door is open)
    # 2. Power returns later while fridge is still warm -> UPS_POWER_EVENT remains latched as ExcursionCause
    # 3. FRG-PHARM-02 with UPS normal and door_open=True -> DOOR_LEFT_OPEN
    # 4. FRG-PHARM-03 with UPS normal and door_open=False -> COOLING_DRIFT
    readings = [
        # Put FRG-LAB-01 BEFORE UPS-LAB-01 in input list at identical timestamp to verify deterministic ordering
        _fridge_reading(t0, 9.0, door_open=True, device_id="FRG-LAB-01"),
        _make_reading("UPS-LAB-01", "ups_unit", t0, {"load_pct": 85.0, "battery_pct": 75.0, "on_battery": True}),
        _make_reading("UPS-LAB-01", "ups_unit", t0 + timedelta(minutes=2), {"load_pct": 40.0, "battery_pct": 72.0, "on_battery": False}),
        _fridge_reading(t0 + timedelta(minutes=6), 9.5, door_open=False, device_id="FRG-LAB-01"),
        _fridge_reading(t0 + timedelta(minutes=7), 5.0, door_open=False, device_id="FRG-LAB-01"),
        # FRG-PHARM-02: door left open
        _make_reading("UPS-PHARM-01", "ups_unit", t0, {"load_pct": 45.0, "battery_pct": 100.0, "on_battery": False}),
        _fridge_reading(t0, 8.6, door_open=True, device_id="FRG-PHARM-02"),
        _fridge_reading(t0 + timedelta(minutes=1), 5.0, door_open=False, device_id="FRG-PHARM-02"),
        # FRG-PHARM-03: cooling drift
        _fridge_reading(t0, 1.5, door_open=False, device_id="FRG-PHARM-03"),
        _fridge_reading(t0 + timedelta(minutes=1), 4.0, door_open=False, device_id="FRG-PHARM-03"),
    ]

    res = engine.process_clean_readings(readings)
    by_device = {e.device_id: e for e in res.excursions}
    assert by_device["FRG-LAB-01"].cause == "UPS_POWER_EVENT"
    assert by_device["FRG-LAB-01"].severity == "WARNING"
    assert by_device["FRG-LAB-01"].duration_sec == 420.0
    assert by_device["FRG-PHARM-02"].cause == "DOOR_LEFT_OPEN"
    assert by_device["FRG-PHARM-03"].cause == "COOLING_DRIFT"


def test_critical_room_and_ups_unit_alerts_deduplicate_and_resolve() -> None:
    engine = DomainEngine()
    t0 = datetime(2026, 12, 5, 7, 0, 0, tzinfo=timezone.utc)

    # Normal boundary values must NOT fire any alerts
    normal_readings = [
        _make_reading("ICU-R01", "critical_room", t0, {"temp_c": 20.0, "humidity_pct": 60.0, "pressure_pa": 2.5}),
        _make_reading("UPS-LAB-01", "ups_unit", t0, {"load_pct": 79.9, "battery_pct": 20.0, "on_battery": False}),
    ]
    res_norm = engine.process_clean_readings(normal_readings)
    assert res_norm.alerts == []
    assert res_norm.transitions == []
    assert res_norm.state.latest_device_health["ICU-R01"] == "NORMAL"

    # Trigger CriticalRoom temp WARNING, humidity WARNING, low pressure WARNING, and UpsUnit high load WARNING + on_battery WARNING
    t1 = t0 + timedelta(seconds=10)
    warn_readings = [
        _make_reading("ICU-R01", "critical_room", t1, {"temp_c": 25.0, "humidity_pct": 65.0, "pressure_pa": 1.2}),
        _make_reading("UPS-LAB-01", "ups_unit", t1, {"load_pct": 85.0, "battery_pct": 50.0, "on_battery": True}),
    ]
    res_warn = engine.process_clean_readings(warn_readings, state=res_norm.state)
    warn_by_code = {a.alert_code: a for a in res_warn.alerts}
    assert set(warn_by_code.keys()) == {
        "CRITICAL_ROOM_TEMP_OUT_OF_RANGE",
        "CRITICAL_ROOM_HUMIDITY_OUT_OF_RANGE",
        "CRITICAL_ROOM_LOW_PRESSURE",
        "UPS_HIGH_LOAD",
        "UPS_ON_BATTERY",
    }
    assert all(a.severity == "WARNING" and a.status == "ACTIVE" for a in warn_by_code.values())
    assert len(res_warn.transitions) == 5
    assert all(tr.transition == "OPENED" for tr in res_warn.transitions)
    assert res_warn.state.latest_device_health["ICU-R01"] == "WARNING"

    # Repeated violation updates last_seen_at/duration_sec with SAME alert_dedup_key and ZERO new transitions
    t2 = t1 + timedelta(seconds=20)
    repeat_readings = [
        _make_reading("ICU-R01", "critical_room", t2, {"temp_c": 25.4, "humidity_pct": 66.0, "pressure_pa": 1.0}),
        _make_reading("UPS-LAB-01", "ups_unit", t2, {"load_pct": 88.0, "battery_pct": 45.0, "on_battery": True}),
    ]
    res_rep = engine.process_clean_readings(repeat_readings, state=res_warn.state)
    assert res_rep.transitions == []
    for alert in res_rep.alerts:
        assert alert.alert_dedup_key == warn_by_code[alert.alert_code].alert_dedup_key
        assert alert.duration_sec == 20.0

    # Escalate to CRITICAL tier: pressure <= 0 Pa, load >= 95%, on_battery with battery < 20%
    t3 = t2 + timedelta(seconds=10)
    crit_readings = [
        _make_reading("ICU-R01", "critical_room", t3, {"temp_c": 22.0, "humidity_pct": 50.0, "pressure_pa": 0.0}),
        _make_reading("UPS-LAB-01", "ups_unit", t3, {"load_pct": 96.0, "battery_pct": 18.0, "on_battery": True}),
    ]
    res_crit = engine.process_clean_readings(crit_readings, state=res_rep.state)
    crit_by_code = {a.alert_code: a for a in res_crit.alerts}
    assert crit_by_code["CRITICAL_ROOM_PRESSURE_LOSS"].severity == "CRITICAL"
    assert crit_by_code["CRITICAL_ROOM_PRESSURE_LOSS"].status == "ACTIVE"
    assert crit_by_code["UPS_CRITICAL_LOAD"].severity == "CRITICAL"
    assert crit_by_code["UPS_BATTERY_CRITICAL"].severity == "CRITICAL"
    assert res_crit.state.latest_device_health["ICU-R01"] == "CRITICAL"
    assert res_crit.state.latest_device_health["UPS-LAB-01"] == "CRITICAL"
    for resolved_code in (
        "CRITICAL_ROOM_TEMP_OUT_OF_RANGE",
        "CRITICAL_ROOM_HUMIDITY_OUT_OF_RANGE",
        "CRITICAL_ROOM_LOW_PRESSURE",
        "UPS_HIGH_LOAD",
        "UPS_ON_BATTERY",
    ):
        assert crit_by_code[resolved_code].status == "RESOLVED"
        assert crit_by_code[resolved_code].resolved_at == t3
    # Companion-metric resolution preserves battery_pct (45% -> 18%) instead of boolean on_battery
    assert crit_by_code["UPS_ON_BATTERY"].current_value == 18.0


def test_dynamic_threshold_update_applies_immediately_without_losing_state() -> None:
    from src.etl.domain import DEFAULT_THRESHOLDS, DeviceThreshold

    engine = DomainEngine()
    t0 = datetime(2026, 12, 5, 8, 0, 0, tzinfo=timezone.utc)

    # At default [20, 24] C, 23.5 C is normal
    res_before = engine.process_clean_readings([
        _make_reading("ICU-R02", "critical_room", t0, {"temp_c": 23.5, "humidity_pct": 50.0, "pressure_pa": 5.0}),
    ])
    assert res_before.alerts == []

    # Tightening CriticalRoom max temp to 23.0 C triggers WARNING on 23.5 C immediately
    tighter = dict(DEFAULT_THRESHOLDS)
    tighter[("critical_room", "temp_c")] = DeviceThreshold(
        device_type="critical_room",
        metric_name="temp_c",
        physical_min=0.0,
        physical_max=50.0,
        normal_min=20.0,
        normal_max=23.0,
    )
    engine.update_rules(thresholds=tighter)

    t1 = t0 + timedelta(seconds=10)
    res_after = engine.process_clean_readings(
        [_make_reading("ICU-R02", "critical_room", t1, {"temp_c": 23.5, "humidity_pct": 50.0, "pressure_pa": 5.0})],
        state=res_before.state,
    )
    assert len(res_after.alerts) == 1
    assert res_after.alerts[0].alert_code == "CRITICAL_ROOM_TEMP_OUT_OF_RANGE"
    assert res_after.alerts[0].threshold_value == 23.0


def test_daily_wib_compliance_splits_midnight_proportionally_and_preserves_cross_hour_integrity() -> None:
    from src.etl.domain import WIB_TZ, compute_daily_compliance

    engine = DomainEngine(cadence_sec=60.0)

    # 1. Cross-hour excursion: 2026-12-05 10:50:00 WIB -> 11:15:00 WIB (25 min = 1500s, WARNING)
    h1_start = datetime(2026, 12, 5, 10, 50, 0, tzinfo=WIB_TZ).astimezone(timezone.utc)
    hour_10_readings = [
        _fridge_reading(h1_start + timedelta(minutes=m), 9.2, device_id="FRG-PHARM-01")
        for m in range(10)  # 10:50 .. 10:59 WIB
    ]
    hour_11_readings = [
        _fridge_reading(h1_start + timedelta(minutes=m), 9.2, device_id="FRG-PHARM-01")
        for m in range(10, 25)  # 11:00 .. 11:14 WIB
    ] + [
        _fridge_reading(h1_start + timedelta(minutes=25), 5.0, device_id="FRG-PHARM-01")  # 11:15 WIB normal
    ]

    # Carrying over state across the 11:00 WIB hour boundary keeps it as ONE 1500s WARNING excursion
    res_h10 = engine.process_clean_readings(hour_10_readings)
    res_h11 = engine.process_clean_readings(hour_11_readings, state=res_h10.state)
    assert len(res_h11.excursions) == 1
    cross_hour = res_h11.excursions[0]
    assert cross_hour.duration_sec == 1500.0
    assert cross_hour.severity == "WARNING"
    assert cross_hour.is_resolved is True

    # 2. Cross-midnight excursion: 2026-12-05 23:50:00 WIB -> 2026-12-06 00:20:00 WIB (30 min = 1800s, WARNING)
    midnight_start = datetime(2026, 12, 5, 23, 50, 0, tzinfo=WIB_TZ).astimezone(timezone.utc)
    midnight_readings = [
        _fridge_reading(midnight_start + timedelta(minutes=m), 9.4, device_id="FRG-PHARM-01")
        for m in range(30)
    ] + [
        _fridge_reading(midnight_start + timedelta(minutes=30), 4.5, device_id="FRG-PHARM-01")
    ]
    res_midnight = engine.process_clean_readings(midnight_readings, state=res_h11.state)
    assert len(res_midnight.excursions) == 1
    cross_midnight = res_midnight.excursions[0]
    assert cross_midnight.duration_sec == 1800.0

    daily = compute_daily_compliance(
        [cross_hour, cross_midnight],
        dates_wib=[date(2026, 12, 5), date(2026, 12, 6)],
    )
    by_day_device = {(r.date_wib, r.device_id): r for r in daily}

    # Dec 5: 1500s (cross-hour) + 600s (23:50..00:00) = 2100s excursion out of 86400s
    dec5_pharm = by_day_device[(date(2026, 12, 5), "FRG-PHARM-01")]
    assert dec5_pharm.observed_sec == 86400.0
    assert dec5_pharm.excursion_sec == 2100.0
    assert dec5_pharm.compliant_sec == 84300.0
    assert dec5_pharm.compliance_rate_pct == 97.57
    assert dec5_pharm.excursion_count == 2
    assert dec5_pharm.warning_count == 2

    # Dec 6: 1200s (00:00..00:20) excursion out of 86400s
    dec6_pharm = by_day_device[(date(2026, 12, 6), "FRG-PHARM-01")]
    assert dec6_pharm.observed_sec == 86400.0
    assert dec6_pharm.excursion_sec == 1200.0
    assert dec6_pharm.compliant_sec == 85200.0
    assert dec6_pharm.compliance_rate_pct == 98.61
    assert dec6_pharm.excursion_count == 1

    # Other MedicineFridges with zero excursions remain 100.0% compliant
    dec5_lab = by_day_device[(date(2026, 12, 5), "FRG-LAB-01")]
    assert dec5_lab.compliance_rate_pct == 100.0
    assert dec5_lab.excursion_sec == 0.0
    assert all(0.0 <= r.compliance_rate_pct <= 100.0 for r in daily)


def test_sparse_warning_excursion_emits_and_resolves_alert_and_partial_day_compliance() -> None:
    from src.etl.domain import WIB_TZ, compute_daily_compliance

    engine = DomainEngine(cadence_sec=60.0)
    t_open = datetime(2026, 12, 5, 9, 0, 0, tzinfo=WIB_TZ).astimezone(timezone.utc)
    t_recover = t_open + timedelta(minutes=6)  # 360s -> WARNING directly on recovery reading

    res = engine.process_clean_readings([
        _fridge_reading(t_open, 9.3, device_id="FRG-PHARM-01"),
        _fridge_reading(t_recover, 5.0, device_id="FRG-PHARM-01"),
    ])
    assert len(res.excursions) == 1
    assert res.excursions[0].severity == "WARNING"
    assert len(res.alerts) == 1
    assert res.alerts[0].status == "RESOLVED"
    assert [tr.transition for tr in res.transitions] == ["OPENED", "RESOLVED"]

    # Partial-day evaluation_end_ts for an open excursion (12:00 WIB -> 43200s observed)
    t_mid_open = datetime(2026, 12, 5, 11, 30, 0, tzinfo=WIB_TZ).astimezone(timezone.utc)
    eval_end = datetime(2026, 12, 5, 12, 0, 0, tzinfo=WIB_TZ).astimezone(timezone.utc)
    res_open = engine.process_clean_readings([_fridge_reading(t_mid_open, 9.5, device_id="FRG-LAB-01")])
    partial_daily = compute_daily_compliance(
        res_open.excursions,
        dates_wib=[date(2026, 12, 5)],
        evaluation_end_ts=eval_end,
    )
    lab_row = next(r for r in partial_daily if r.device_id == "FRG-LAB-01")
    assert lab_row.observed_sec == 43200.0
    assert lab_row.excursion_sec == 1800.0
    assert lab_row.compliance_rate_pct == 95.83

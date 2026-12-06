"""Seam 1A offline tests for the 4-stage Data Quality engine and hourly audit."""

from datetime import datetime, timezone

from src.etl.dq import reconcile_hourly_dq, run_dq_pipeline


def test_valid_telemetry_reading_passes_cleanly_without_anomalies() -> None:
    raw_readings = [
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T03:00:00Z",
            "data": {"temp_c": 4.5, "door_open": False},
        }
    ]

    result = run_dq_pipeline(raw_readings)

    assert len(result.clean_readings) == 1
    assert result.quarantined_readings == []
    clean = result.clean_readings[0]
    assert clean.device_id == "FRG-PHARM-01"
    assert clean.device_type == "medicine_fridge"
    assert clean.location_id == "LOC-PHARM-COLD01"
    assert clean.event_ts == datetime(2026, 12, 5, 3, 0, 0, tzinfo=timezone.utc)
    assert clean.timestamp == "2026-12-05T03:00:00Z"
    assert clean.data == {"temp_c": 4.5, "door_open": False}
    assert result.total_raw_readings == 1
    assert result.total_caught == 0


def test_inconsistent_format_normalizes_device_type_timestamp_and_string_booleans() -> None:
    raw_readings = [
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "Medicine_Fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T10:00:00+07:00",
            "data": {"temp_c": 5.2, "door_open": "true"},
        },
        {
            "device_id": "UPS-LAB-01",
            "device_type": "UPS_UNIT",
            "location_id": "LOC-LAB-PWR01",
            "timestamp": "2026/12/05 03:05:00",
            "data": {"load_pct": 45.0, "battery_pct": 95.0, "on_battery": "False"},
        },
        {
            "device_id": "ICU-R01",
            "device_type": "CriticalRoom",
            "location_id": "LOC-ICU-R01",
            "timestamp": "Sat, 05 Dec 2026 03:10:00 GMT",
            "data": {"temp_c": 21.5, "humidity_pct": 50.0, "pressure_pa": 5.0},
        },
    ]

    result = run_dq_pipeline(raw_readings)

    assert result.quarantined_readings == []
    assert len(result.clean_readings) == 3

    medicine_fridge, ups_unit, critical_room = result.clean_readings
    assert medicine_fridge.device_type == "medicine_fridge"
    assert medicine_fridge.event_ts == datetime(2026, 12, 5, 3, 0, 0, tzinfo=timezone.utc)
    assert medicine_fridge.timestamp == "2026-12-05T03:00:00Z"
    assert medicine_fridge.data == {"temp_c": 5.2, "door_open": True}

    assert ups_unit.device_type == "ups_unit"
    assert ups_unit.timestamp == "2026-12-05T03:05:00Z"
    assert ups_unit.data == {"load_pct": 45.0, "battery_pct": 95.0, "on_battery": False}

    assert critical_room.device_type == "critical_room"
    assert critical_room.timestamp == "2026-12-05T03:10:00Z"

    assert result.total_raw_readings == 3
    assert result.total_caught == 3
    assert result.normalized_count == 3
    assert result.counts_by_type["inconsistent_format"] == 3


def test_duplicate_keeps_first_occurrence_using_normalized_device_and_timestamp() -> None:
    raw_readings = [
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T03:00:00Z",
            "data": {"temp_c": 4.2, "door_open": False},
        },
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T03:00:00Z",
            "data": {"temp_c": 4.9, "door_open": True},
        },
        {
            # Same instant in +07:00 should match normalized UTC timestamp from first reading
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T10:00:00+07:00",
            "data": {"temp_c": 5.5, "door_open": False},
        },
        {
            # Different device at same timestamp is NOT a duplicate
            "device_id": "FRG-PHARM-02",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD02",
            "timestamp": "2026-12-05T03:00:00Z",
            "data": {"temp_c": 4.4, "door_open": False},
        },
    ]

    result = run_dq_pipeline(raw_readings)

    assert result.quarantined_readings == []
    assert [(r.device_id, r.data["temp_c"]) for r in result.clean_readings] == [
        ("FRG-PHARM-01", 4.2),
        ("FRG-PHARM-02", 4.4),
    ]
    assert result.total_raw_readings == 4
    assert result.deduplicated_count == 2
    assert result.counts_by_type["duplicate"] == 2
    assert result.counts_by_type["inconsistent_format"] == 0
    assert result.total_caught == 2


def test_null_value_quarantines_missing_or_null_sensor_fields_with_raw_payload() -> None:
    raw_readings = [
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T03:00:00Z",
            "data": {"temp_c": None, "door_open": False},
        },
        {
            "device_id": "ICU-R01",
            "device_type": "critical_room",
            "location_id": "LOC-ICU-R01",
            "timestamp": "2026-12-05T03:01:00Z",
            "data": {"temp_c": 22.0, "humidity_pct": float("nan"), "pressure_pa": 4.0},
        },
        {
            "device_id": "UPS-LAB-01",
            "device_type": "ups_unit",
            "location_id": "LOC-LAB-PWR01",
            "timestamp": "2026-12-05T03:02:00Z",
            "data": {"load_pct": 50.0, "on_battery": False},  # missing battery_pct
        },
        {
            "device_id": "FRG-LAB-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-LAB-COLD01",
            "timestamp": "2026-12-05T03:03:00Z",
            "data": {"temp_c": 4.0, "door_open": False},
        },
    ]

    result = run_dq_pipeline(raw_readings, source_pipeline="batch_etl")

    assert [r.device_id for r in result.clean_readings] == ["FRG-LAB-01"]
    assert len(result.quarantined_readings) == 3

    q0, q1, q2 = result.quarantined_readings
    assert q0.anomaly_type == "null_value"
    assert "temp_c" in q0.quarantine_detail
    assert q0.raw_payload == raw_readings[0]
    assert q0.time_key == 2026120510  # 03:00 UTC == 10:00 WIB

    assert q1.anomaly_type == "null_value"
    assert "humidity_pct" in q1.quarantine_detail

    assert q2.anomaly_type == "null_value"
    assert "battery_pct" in q2.quarantine_detail

    assert result.quarantined_count == 3
    assert result.counts_by_type["null_value"] == 3
    assert result.total_caught == 3


def test_out_of_range_quarantines_implausible_values_while_accepting_inclusive_bounds() -> None:
    from src.etl.dq import PhysicalBound

    raw_readings = [
        {
            # Exact physical min/max boundaries are valid
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T03:00:00Z",
            "data": {"temp_c": -10.0, "door_open": False},
        },
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T03:01:00Z",
            "data": {"temp_c": 50.0, "door_open": True},
        },
        {
            # Physically impossible -40.0 C -> quarantined as out_of_range
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T03:02:00Z",
            "data": {"temp_c": -40.0, "door_open": False},
        },
        {
            # CriticalRoom humidity > 100% -> quarantined as out_of_range
            "device_id": "ICU-R01",
            "device_type": "critical_room",
            "location_id": "LOC-ICU-R01",
            "timestamp": "2026-12-05T03:03:00Z",
            "data": {"temp_c": 22.0, "humidity_pct": 105.0, "pressure_pa": 3.0},
        },
        {
            # UpsUnit load_pct > 120% -> quarantined as out_of_range
            "device_id": "UPS-LAB-01",
            "device_type": "ups_unit",
            "location_id": "LOC-LAB-PWR01",
            "timestamp": "2026-12-05T03:04:00Z",
            "data": {"load_pct": 125.0, "battery_pct": 80.0, "on_battery": False},
        },
    ]

    result = run_dq_pipeline(raw_readings)

    assert len(result.clean_readings) == 2
    assert len(result.quarantined_readings) == 3

    q0, q1, q2 = result.quarantined_readings
    assert q0.anomaly_type == "out_of_range"
    assert "temp_c" in q0.quarantine_detail
    assert "-40.0" in q0.quarantine_detail
    assert q0.raw_payload == raw_readings[2]

    assert q1.anomaly_type == "out_of_range"
    assert "humidity_pct" in q1.quarantine_detail

    assert q2.anomaly_type == "out_of_range"
    assert "load_pct" in q2.quarantine_detail

    assert result.quarantined_count == 3
    assert result.counts_by_type["out_of_range"] == 3
    assert result.total_caught == 3

    # Partial custom physical_bounds override narrows MedicineFridge max to 20.0
    # while keeping default bounds active for other device types
    custom_bounds = {
        "medicine_fridge": {
            "temp_c": PhysicalBound(physical_min=-5.0, physical_max=20.0),
            "door_open": PhysicalBound(physical_min=0.0, physical_max=1.0, metric_kind="boolean"),
        }
    }
    custom_result = run_dq_pipeline(
        [
            {
                "device_id": "FRG-PHARM-01",
                "device_type": "medicine_fridge",
                "location_id": "LOC-PHARM-COLD01",
                "timestamp": "2026-12-05T03:05:00Z",
                "data": {"temp_c": 25.0, "door_open": False},
            },
            {
                "device_id": "ICU-R01",
                "device_type": "critical_room",
                "location_id": "LOC-ICU-R01",
                "timestamp": "2026-12-05T03:06:00Z",
                "data": {"temp_c": 22.0, "humidity_pct": 120.0, "pressure_pa": 3.0},
            },
        ],
        physical_bounds=custom_bounds,
    )
    assert custom_result.clean_readings == []
    assert len(custom_result.quarantined_readings) == 2
    assert [q.anomaly_type for q in custom_result.quarantined_readings] == [
        "out_of_range",
        "out_of_range",
    ]


def test_four_stage_order_prevents_double_counting_and_ignores_label_flags() -> None:
    raw_readings = [
        # Clean reading falsely labeled is_dirty=True -> must pass clean, not caught
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T03:00:00Z",
            "data": {"temp_c": 4.0, "door_open": False},
            "is_dirty": True,
            "dirty_type": "out_of_range",
        },
        # Null + out-of-format reading falsely labeled is_dirty=False -> caught ONCE as null_value
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "Medicine_Fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T10:01:00+07:00",
            "data": {"temp_c": None, "door_open": "true"},
            "is_dirty": False,
        },
        # Duplicate of the exact (device_id, normalized_ts) above -> caught ONCE as duplicate, not null_value
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T03:01:00Z",
            "data": {"temp_c": None, "door_open": True},
        },
        # Out-of-range + inconsistent format -> caught ONCE as out_of_range, not inconsistent_format
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "MEDICINE_FRIDGE",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T10:02:00+07:00",
            "data": {"temp_c": -35.0, "door_open": "false"},
        },
    ]

    result = run_dq_pipeline(raw_readings)

    assert len(result.clean_readings) == 1
    assert result.clean_readings[0].data == {"temp_c": 4.0, "door_open": False}
    assert result.counts_by_type == {
        "null_value": 1,
        "out_of_range": 1,
        "duplicate": 1,
        "inconsistent_format": 0,
    }
    assert result.total_caught == 3
    assert sum(result.counts_by_type.values()) == result.total_caught
    assert result.quarantined_count + result.deduplicated_count + result.normalized_count == result.total_caught


def test_reconcile_hourly_dq_computes_injected_vs_caught_per_wib_hour() -> None:
    raw_readings = [
        # Hour 2026120500 WIB (2026-12-04T17:xx UTC): 1 clean, 1 inconsistent_format, 1 duplicate, 1 null_value
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-04T17:10:00Z",
            "data": {"temp_c": 4.2, "door_open": False},
        },
        {
            "device_id": "FRG-PHARM-02",
            "device_type": "Medicine_Fridge",
            "location_id": "LOC-PHARM-COLD02",
            "timestamp": "2026-12-05T00:15:00+07:00",
            "data": {"temp_c": 5.0, "door_open": "true"},
        },
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-04T17:10:00Z",
            "data": {"temp_c": 4.2, "door_open": False},
        },
        {
            "device_id": "ICU-R01",
            "device_type": "critical_room",
            "location_id": "LOC-ICU-R01",
            "timestamp": "2026-12-04T17:20:00Z",
            "data": {"temp_c": None, "humidity_pct": 50.0, "pressure_pa": 3.5},
        },
        # Hour 2026120501 WIB (2026-12-04T18:xx UTC): 1 clean, 1 out_of_range
        {
            "device_id": "FRG-LAB-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-LAB-COLD01",
            "timestamp": "2026-12-04T18:05:00Z",
            "data": {"temp_c": 3.8, "door_open": False},
        },
        {
            "device_id": "FRG-LAB-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-LAB-COLD01",
            "timestamp": "2026-12-04T18:06:00Z",
            "data": {"temp_c": -40.0, "door_open": False},
        },
    ]

    manifest_entries = [
        # Hour 2026120500 WIB: 1 inconsistent_format, 1 duplicate, 2 null_value (1 missed -> 50%), 0 out_of_range
        {"time_key": 2026120500, "anomaly_type": "inconsistent_format", "injected_count": 1},
        {"time_key": 2026120500, "anomaly_type": "duplicate", "injected_count": 1},
        {"time_key": 2026120500, "anomaly_type": "null_value", "injected_count": 2},
        # Hour 2026120501 WIB specified via hour_start_utc: 1 out_of_range
        {"hour_start_utc": "2026-12-04T18:00:00Z", "anomaly_type": "out_of_range", "injected_count": 1},
    ]

    dq_result = run_dq_pipeline(raw_readings)
    reports = reconcile_hourly_dq(dq_result, manifest_entries)

    by_key = {(row.time_key, row.anomaly_type): row for row in reports}
    assert len(reports) == 8  # 2 WIB hours x 4 AnomalyTypes

    # Hour 2026120500 WIB checks
    r_fmt = by_key[(2026120500, "inconsistent_format")]
    assert r_fmt.total_raw_readings == 4
    assert r_fmt.injected_count == 1
    assert r_fmt.caught_count == 1
    assert r_fmt.normalized_count == 1
    assert r_fmt.quarantined_count == 0
    assert r_fmt.deduplicated_count == 0
    assert r_fmt.detection_rate_pct == 100.0

    r_dup = by_key[(2026120500, "duplicate")]
    assert r_dup.injected_count == 1
    assert r_dup.caught_count == 1
    assert r_dup.deduplicated_count == 1
    assert r_dup.detection_rate_pct == 100.0

    r_null = by_key[(2026120500, "null_value")]
    assert r_null.injected_count == 2
    assert r_null.caught_count == 1
    assert r_null.quarantined_count == 1
    assert r_null.detection_rate_pct == 50.0

    r_oor_0 = by_key[(2026120500, "out_of_range")]
    assert r_oor_0.injected_count == 0
    assert r_oor_0.caught_count == 0
    assert r_oor_0.detection_rate_pct == 0.0

    # Hour 2026120501 WIB checks
    r_oor_1 = by_key[(2026120501, "out_of_range")]
    assert r_oor_1.total_raw_readings == 2
    assert r_oor_1.injected_count == 1
    assert r_oor_1.caught_count == 1
    assert r_oor_1.quarantined_count == 1
    assert r_oor_1.detection_rate_pct == 100.0


def test_quarantine_handles_missing_envelope_unknown_type_and_non_finite_json() -> None:
    import json

    raw_readings = [
        # Missing top-level fields and null timestamp -> time_key is None
        {
            "device_id": "",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": None,
            "data": {"temp_c": 4.0, "door_open": False},
        },
        # Unknown device_type (> 32 chars) and unparseable timestamp -> out_of_range, truncated
        {
            "device_id": "UNKNOWN-01",
            "device_type": "unsupported_experimental_sensor_type_v2",
            "location_id": "LOC-LAB-COLD01",
            "timestamp": "not-a-timestamp",
            "data": {"temp_c": 4.0},
        },
        # Non-finite float("nan") sanitized for PostgreSQL JSONB compatibility
        {
            "device_id": "FRG-LAB-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-LAB-COLD01",
            "timestamp": "2026-12-05T03:00:00Z",
            "data": {"temp_c": float("nan"), "door_open": False},
        },
    ]

    result = run_dq_pipeline(raw_readings, source_pipeline="spark_streaming")

    assert result.clean_readings == []
    assert len(result.quarantined_readings) == 3

    q_null, q_unknown, q_nan = result.quarantined_readings
    assert q_null.anomaly_type == "null_value"
    assert q_null.time_key is None
    assert q_null.source_pipeline == "spark_streaming"
    assert "device_id" in q_null.quarantine_detail
    assert "timestamp" in q_null.quarantine_detail

    assert q_unknown.anomaly_type == "out_of_range"
    assert q_unknown.time_key is None
    assert q_unknown.device_type == "unsupported_experimental_sensor_"
    assert len(q_unknown.device_type) <= 32

    assert q_nan.anomaly_type == "null_value"
    # Verify strict JSON serializability (PostgreSQL JSONB forbids bare NaN)
    serialized = json.dumps(q_nan.raw_payload, allow_nan=False)
    assert "nan" in serialized.lower()








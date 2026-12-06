"""Offline TDD tests for Issue 09: deterministic backfill, shared Star Schema ETL, and 7-day analytics."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from src.simulator.anomaly import AnomalyRates
from src.simulator.backfill import BackfillConfig, generate_backfill_data


def test_generate_backfill_data_is_deterministic_and_matches_cadence() -> None:
    end_ts = datetime(2026, 12, 5, 0, 0, 0, tzinfo=timezone.utc)
    config = BackfillConfig(
        seed=42,
        days=1,
        interval_sec=3600,  # 24 ticks * 20 devices = 480 base readings
        rates=AnomalyRates(
            null_value=0.05,
            out_of_range=0.05,
            duplicate=0.05,
            inconsistent_format=0.05,
        ),
    )

    first = generate_backfill_data(config=config, end_ts=end_ts)
    second = generate_backfill_data(config=config, end_ts=end_ts)

    assert len(first.documents) == len(second.documents)
    assert first.documents == second.documents
    assert first.manifest_deltas == second.manifest_deltas
    assert len(first.documents) >= 480
    assert sum(first.manifest_deltas.values()) > 0

    sample = first.documents[0]
    assert sample["source"] == "backfill"
    assert isinstance(sample["ingested_at"], datetime)
    assert sample["ingested_at"].tzinfo == timezone.utc
    assert str(sample["_id"]).startswith("backfill:")


class _FakeMongoCollection:
    def __init__(self) -> None:
        self.docs: dict[str, dict] = {}
        self.bulk_ops: list = []

    def count_documents(self, query: dict, limit: int = 0) -> int:
        count = sum(1 for d in self.docs.values() if all(d.get(k) == v for k, v in query.items()))
        return min(count, limit) if limit else count

    def insert_many(self, chunk: list[dict], ordered: bool = False):
        inserted = []
        for doc in chunk:
            doc_id = str(doc["_id"])
            if doc_id not in self.docs:
                self.docs[doc_id] = doc
                inserted.append(doc_id)
        return type("InsertResult", (), {"inserted_ids": inserted})()

    def bulk_write(self, ops: list, ordered: bool = False):
        self.bulk_ops.extend(ops)
        for flt, upd, _upsert in ops:
            key = repr(sorted(flt.items()))
            doc = dict(flt)
            doc.update(upd.get("$set", {}))
            self.docs[key] = doc
        return type("BulkResult", (), {"upserted_count": len(ops), "modified_count": 0})()


def test_ensure_backfill_in_mongo_is_idempotent_on_rerun(monkeypatch) -> None:
    import sys
    import types

    fake_pymongo = types.ModuleType("pymongo")
    fake_pymongo.UpdateOne = lambda flt, upd, upsert=False: (flt, upd, upsert)
    monkeypatch.setitem(sys.modules, "pymongo", fake_pymongo)

    from src.simulator.backfill import ensure_backfill_in_mongo

    raw_col = _FakeMongoCollection()
    manifest_col = _FakeMongoCollection()
    end_ts = datetime(2026, 12, 5, 0, 0, 0, tzinfo=timezone.utc)
    cfg = BackfillConfig(seed=42, days=1, interval_sec=3600)

    first_summary = ensure_backfill_in_mongo(raw_col, manifest_col, config=cfg, end_ts=end_ts)
    second_summary = ensure_backfill_in_mongo(raw_col, manifest_col, config=cfg, end_ts=end_ts)

    assert first_summary.skipped is False
    assert first_summary.inserted_docs == len(raw_col.docs)
    assert second_summary.skipped is True
    assert second_summary.inserted_docs == 0
    assert len(raw_col.docs) == first_summary.inserted_docs


def test_build_dim_time_rows_maps_wib_shifts_accurately() -> None:
    from src.etl.star_schema import build_dim_time_rows, compute_hospital_shift

    assert compute_hospital_shift(6) == "Malam"
    assert compute_hospital_shift(7) == "Pagi"
    assert compute_hospital_shift(13) == "Pagi"
    assert compute_hospital_shift(14) == "Siang"
    assert compute_hospital_shift(20) == "Siang"
    assert compute_hospital_shift(21) == "Malam"
    assert compute_hospital_shift(0) == "Malam"

    # 2026-12-04T23:00:00Z == 2026-12-05 06:00:00 WIB (Malam)
    # 2026-12-05T00:00:00Z == 2026-12-05 07:00:00 WIB (Pagi)
    rows = build_dim_time_rows(
        datetime(2026, 12, 4, 23, 0, 0, tzinfo=timezone.utc),
        datetime(2026, 12, 5, 0, 0, 0, tzinfo=timezone.utc),
    )
    assert len(rows) == 2
    assert rows[0]["time_key"] == 2026120506
    assert rows[0]["hour_wib"] == 6
    assert rows[0]["hospital_shift"] == "Malam"
    assert rows[1]["time_key"] == 2026120507
    assert rows[1]["hour_wib"] == 7
    assert rows[1]["hospital_shift"] == "Pagi"


def test_build_star_schema_payload_populates_all_tables_and_reconciles_dq() -> None:
    from src.etl.star_schema import build_star_schema_payload

    # 12 hours at 60s cadence across 20 devices with 4 anomaly types
    end_ts = datetime(2026, 12, 5, 0, 0, 0, tzinfo=timezone.utc)  # 07:00 WIB
    cfg = BackfillConfig(
        seed=42,
        days=1,
        interval_sec=600,  # 10-min cadence for fast offline test (144 ticks * 20 = 2880 readings)
        rates=AnomalyRates(
            null_value=0.02,
            out_of_range=0.02,
            duplicate=0.02,
            inconsistent_format=0.02,
        ),
    )
    batch = generate_backfill_data(config=cfg, end_ts=end_ts)
    manifest_entries = [
        {"time_key": tk, "anomaly_type": atype, "injected_count": cnt}
        for (tk, atype), cnt in batch.manifest_deltas.items()
    ]

    payload = build_star_schema_payload(
        batch.documents,
        manifest_entries=manifest_entries,
        evaluation_end_ts=end_ts,
        cadence_sec=600.0,
    )

    assert len(payload.dim_devices) == 20
    assert len(payload.dim_locations) == 20
    assert len(payload.dim_alert_types) == 9
    assert len(payload.dim_times) >= 24
    assert len(payload.fact_reading_hourly) > 0
    assert len(payload.fact_cold_chain_daily) > 0
    assert len(payload.dq_quarantine) > 0

    # Verify all 4 anomaly types are reconciled in fact_dq_report
    types_present = {row["anomaly_type"] for row in payload.fact_dq_report}
    assert types_present == {"null_value", "out_of_range", "duplicate", "inconsistent_format"}

    total_injected = sum(row["injected_count"] for row in payload.fact_dq_report)
    total_caught = sum(row["caught_count"] for row in payload.fact_dq_report)
    assert total_injected == sum(batch.manifest_deltas.values())
    assert total_caught >= total_injected

    # Verify ComplianceRate bounds [0, 100]
    for row in payload.fact_cold_chain_daily:
        assert 0.0 <= row["compliance_rate_pct"] <= 100.0
        assert row["observed_sec"] >= row["excursion_sec"]


def test_build_star_schema_payload_splits_midnight_excursion_and_flags_ups_correlation() -> None:
    from src.etl.star_schema import build_star_schema_payload

    # Create a controlled UPS power event + fridge excursion crossing WIB midnight:
    # 2026-12-04 23:50 WIB = 2026-12-04T16:50:00Z
    # 2026-12-05 00:10 WIB = 2026-12-04T17:10:00Z
    raw_readings = [
        {
            "device_id": "UPS-PHARM-01",
            "device_type": "ups_unit",
            "location_id": "LOC-PHARM-PWR01",
            "timestamp": "2026-12-04T16:50:00Z",
            "data": {"load_pct": 65.0, "battery_pct": 85.0, "on_battery": True},
        },
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-04T16:50:00Z",
            "data": {"temp_c": 10.2, "door_open": False},
        },
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-04T17:00:00Z",
            "data": {"temp_c": 11.0, "door_open": False},
        },
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-04T17:10:00Z",
            "data": {"temp_c": 5.0, "door_open": False},
        },
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-04T17:11:00Z",
            "data": {"temp_c": 5.0, "door_open": False},
        },
    ]

    payload = build_star_schema_payload(
        raw_readings,
        target_dates_wib=[
            datetime(2026, 12, 4, tzinfo=timezone.utc).date(),
            datetime(2026, 12, 5, tzinfo=timezone.utc).date(),
        ],
        cadence_sec=600.0,
    )

    pharm_daily = {
        row["date_wib"].isoformat(): row
        for row in payload.fact_cold_chain_daily
        if row["device_id"] == "FRG-PHARM-01"
    }
    assert pharm_daily["2026-12-04"]["excursion_sec"] == 600.0
    assert pharm_daily["2026-12-05"]["excursion_sec"] == 600.0
    assert pharm_daily["2026-12-04"]["ups_power_event_count"] == 1

    fridge_alerts = [a for a in payload.fact_alerts if a["device_id"] == "FRG-PHARM-01"]
    assert len(fridge_alerts) == 1
    assert fridge_alerts[0]["ups_correlated"] is True
    assert fridge_alerts[0]["excursion_cause"] == "UPS_POWER_EVENT"


def test_seven_day_analytics_sql_views_and_queries_cover_all_required_questions() -> None:
    from pathlib import Path

    views_sql = Path("src/sql/postgres/04_analytics_views.sql").read_text(encoding="utf-8")
    queries_sql = Path("src/sql/analytics/seven_day_queries.sql").read_text(encoding="utf-8")

    expected_views = (
        "dw.v_top_violating_locations_7d",
        "dw.v_violations_by_hour_shift_7d",
        "dw.v_ups_cold_chain_correlation_7d",
        "dw.v_cold_chain_compliance_7d",
        "dw.v_dq_reconciliation_7d",
    )
    for view_name in expected_views:
        assert f"CREATE OR REPLACE VIEW {view_name}" in views_sql
        assert view_name in queries_sql

    assert "hospital_shift" in views_sql
    assert "ups_power_event_excursions" in views_sql
    assert "compliance_rate_pct" in views_sql
    assert "detection_rate_pct" in views_sql


def test_run_shared_etl_window_fetches_carryover_and_writes_dw() -> None:
    from src.etl.pipeline import run_shared_etl_window
    from src.etl.star_schema import StarSchemaLoadSummary, build_default_master_snapshot

    class _CursorCollection:
        def __init__(self, docs: list[dict]) -> None:
            self._docs = docs
            self.last_query: dict | None = None

        def find(self, query: dict, projection: dict | None = None):
            self.last_query = query
            return list(self._docs)

    class _FakeWriter:
        def __init__(self) -> None:
            self.payloads = []

        def write(self, payload) -> StarSchemaLoadSummary:
            self.payloads.append(payload)
            return StarSchemaLoadSummary(
                dim_locations=len(payload.dim_locations),
                dim_devices=len(payload.dim_devices),
                dim_times=len(payload.dim_times),
                dim_alert_types=len(payload.dim_alert_types),
                fact_reading_hourly=len(payload.fact_reading_hourly),
                fact_alerts=len(payload.fact_alerts),
                fact_cold_chain_daily=len(payload.fact_cold_chain_daily),
                fact_dq_report=len(payload.fact_dq_report),
                dq_quarantine=len(payload.dq_quarantine),
            )

    end_ts = datetime(2026, 12, 5, 0, 0, 0, tzinfo=timezone.utc)
    start_ts = end_ts - timedelta(hours=2)
    batch = generate_backfill_data(
        config=BackfillConfig(seed=42, days=1, interval_sec=1800),
        end_ts=end_ts,
    )
    manifest_docs = [
        {"time_key": tk, "anomaly_type": atype, "injected_count": cnt}
        for (tk, atype), cnt in batch.manifest_deltas.items()
    ]

    raw_col = _CursorCollection(batch.documents)
    manifest_col = _CursorCollection(manifest_docs)
    writer = _FakeWriter()

    summary = run_shared_etl_window(
        start_ts,
        end_ts,
        cadence_sec=1800.0,
        raw_collection=raw_col,
        manifest_collection=manifest_col,
        master=build_default_master_snapshot(),
        writer=writer,
    )

    assert len(writer.payloads) == 1
    assert summary.dim_devices == 20
    assert summary.fact_reading_hourly > 0
    assert raw_col.last_query is not None
    # Verify carry-over query starts before target window (previous WIB day)
    assert raw_col.last_query["ingested_at"]["$gte"] < start_ts

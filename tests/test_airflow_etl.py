"""Offline TDD tests for Issue 10: Airflow standalone orchestration, mid-hour manual trigger, and idempotent 5-stage ETL."""

from __future__ import annotations

from datetime import datetime, timezone


def test_resolve_etl_window_handles_scheduled_manual_midhour_and_custom_conf() -> None:
    from src.etl.pipeline import resolve_etl_window

    # 1. Scheduled @hourly run uses [data_interval_start, data_interval_end)
    sched = resolve_etl_window(
        run_type="scheduled",
        data_interval_start=datetime(2026, 12, 5, 7, 0, 0, tzinfo=timezone.utc),
        data_interval_end=datetime(2026, 12, 5, 8, 0, 0, tzinfo=timezone.utc),
        logical_date=datetime(2026, 12, 5, 7, 0, 0, tzinfo=timezone.utc),
    )
    assert sched.run_mode == "scheduled"
    assert sched.window_start_utc == datetime(2026, 12, 5, 7, 0, 0, tzinfo=timezone.utc)
    assert sched.window_end_utc == datetime(2026, 12, 5, 8, 0, 0, tzinfo=timezone.utc)

    # 2. Manual trigger mid-hour processes [start of current hour, logical_date/now)
    manual_mid = resolve_etl_window(
        run_type="manual",
        data_interval_start=datetime(2026, 12, 5, 8, 23, 45, tzinfo=timezone.utc),
        data_interval_end=datetime(2026, 12, 5, 8, 23, 45, tzinfo=timezone.utc),
        logical_date=datetime(2026, 12, 5, 8, 23, 45, tzinfo=timezone.utc),
    )
    assert manual_mid.run_mode == "manual"
    assert manual_mid.window_start_utc == datetime(2026, 12, 5, 8, 0, 0, tzinfo=timezone.utc)
    assert manual_mid.window_end_utc == datetime(2026, 12, 5, 8, 23, 45, tzinfo=timezone.utc)

    # 3. Manual trigger at exact top of hour falls back to previous 1-hour window
    manual_top = resolve_etl_window(
        run_type="manual",
        data_interval_start=datetime(2026, 12, 5, 8, 0, 0, tzinfo=timezone.utc),
        data_interval_end=datetime(2026, 12, 5, 8, 0, 0, tzinfo=timezone.utc),
        logical_date=datetime(2026, 12, 5, 8, 0, 0, tzinfo=timezone.utc),
    )
    assert manual_top.run_mode == "manual"
    assert manual_top.window_start_utc == datetime(2026, 12, 5, 7, 0, 0, tzinfo=timezone.utc)
    assert manual_top.window_end_utc == datetime(2026, 12, 5, 8, 0, 0, tzinfo=timezone.utc)

    # 4. Explicit dag_run.conf override takes precedence
    custom = resolve_etl_window(
        run_type="manual",
        conf={
            "window_start_utc": "2026-12-05T05:00:00Z",
            "window_end_utc": "2026-12-05T06:00:00Z",
        },
    )
    assert custom.run_mode == "custom"
    assert custom.window_start_utc == datetime(2026, 12, 5, 5, 0, 0, tzinfo=timezone.utc)
    assert custom.window_end_utc == datetime(2026, 12, 5, 6, 0, 0, tzinfo=timezone.utc)


class _InMemoryStarSchemaWriter:
    """In-memory test double mimicking PostgreSQL ON CONFLICT DO UPDATE natural keys."""

    def __init__(self) -> None:
        self.dim_locations: dict[str, dict] = {}
        self.dim_devices: dict[str, dict] = {}
        self.dim_times: dict[int, dict] = {}
        self.dim_alert_types: dict[str, dict] = {}
        self.fact_reading_hourly: dict[tuple[int, str], dict] = {}
        self.fact_alerts: dict[str, dict] = {}
        self.fact_cold_chain_daily: dict[tuple, dict] = {}
        self.fact_dq_report: dict[tuple[int, str], dict] = {}
        self.dq_quarantine: dict[str, dict] = {}

    def write(self, payload):
        from src.etl.star_schema import StarSchemaLoadSummary

        for row in payload.dim_locations:
            self.dim_locations[row["location_id"]] = dict(row)
        for row in payload.dim_devices:
            self.dim_devices[row["device_id"]] = dict(row)
        for row in payload.dim_times:
            self.dim_times[int(row["time_key"])] = dict(row)
        for row in payload.dim_alert_types:
            self.dim_alert_types[row["alert_code"]] = dict(row)
        for row in payload.fact_reading_hourly:
            self.fact_reading_hourly[(int(row["time_key"]), str(row["device_id"]))] = dict(row)
        for row in payload.fact_alerts:
            self.fact_alerts[str(row["alert_dedup_key"])] = dict(row)
        for row in payload.fact_cold_chain_daily:
            self.fact_cold_chain_daily[(row["date_wib"], str(row["device_id"]))] = dict(row)
        for row in payload.fact_dq_report:
            self.fact_dq_report[(int(row["time_key"]), str(row["anomaly_type"]))] = dict(row)
        for row in payload.dq_quarantine:
            self.dq_quarantine[str(row["quarantine_uid"])] = dict(row)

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


class _MongoCollectionDouble:
    def __init__(self, docs: list[dict]) -> None:
        self._docs = docs

    def find(self, query: dict, projection: dict | None = None):
        results = []
        for doc in self._docs:
            if "ingested_at" in query:
                bounds = query["ingested_at"]
                ts = doc.get("ingested_at")
                if ts is not None:
                    if "$gte" in bounds and ts < bounds["$gte"]:
                        continue
                    if "$lte" in bounds and ts > bounds["$lte"]:
                        continue
            if "time_key" in query and "$in" in query["time_key"]:
                if doc.get("time_key") not in query["time_key"]["$in"]:
                    continue
            item = dict(doc)
            if projection:
                excluded = {k for k, v in projection.items() if v == 0}
                included = {k for k, v in projection.items() if v == 1}
                if included:
                    item = {k: v for k, v in item.items() if k in included}
                else:
                    for k in excluded:
                        item.pop(k, None)
            results.append(item)
        return results


def _run_5_stages(
    *,
    window,
    run_key: str,
    staging_dir,
    raw_collection,
    manifest_collection,
    master,
    writer,
    cadence_sec: float = 60.0,
) -> None:
    from src.etl.pipeline import (
        stage_1_sync_mysql_dimensions,
        stage_2_extract_and_clean_mongodb,
        stage_3_load_fact_reading_hourly,
        stage_4_load_alerts_and_cold_chain_daily,
        stage_5_load_dq_report_and_quarantine,
    )

    stage_1_sync_mysql_dimensions(
        window, run_key=run_key, staging_dir=staging_dir, master=master, writer=writer
    )
    stage_2_extract_and_clean_mongodb(
        run_key=run_key,
        staging_dir=staging_dir,
        raw_collection=raw_collection,
        manifest_collection=manifest_collection,
    )
    stage_3_load_fact_reading_hourly(run_key=run_key, staging_dir=staging_dir, writer=writer)
    stage_4_load_alerts_and_cold_chain_daily(
        run_key=run_key, staging_dir=staging_dir, cadence_sec=cadence_sec, writer=writer
    )
    stage_5_load_dq_report_and_quarantine(run_key=run_key, staging_dir=staging_dir, writer=writer)


def test_five_stage_airflow_etl_is_idempotent_handles_midhour_trigger_and_cross_hour_excursion(
    tmp_path,
) -> None:
    from datetime import date
    from src.etl.pipeline import EtlWindow
    from src.etl.star_schema import build_default_master_snapshot

    # WIB is UTC+7:
    # 09:00 WIB = 02:00Z, 10:00 WIB = 03:00Z, 10:25 WIB = 03:25Z
    h09_start = datetime(2026, 12, 5, 2, 0, 0, tzinfo=timezone.utc)
    h10_start = datetime(2026, 12, 5, 3, 0, 0, tzinfo=timezone.utc)
    midhour_end = datetime(2026, 12, 5, 3, 25, 0, tzinfo=timezone.utc)

    raw_docs = [
        # Hour 09 (2026120509): one null_value anomaly + excursion starting at 09:50 WIB
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T02:10:00Z",
            "ingested_at": datetime(2026, 12, 5, 2, 10, 0, tzinfo=timezone.utc),
            "data": {"temp_c": None, "door_open": False},
        },
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T02:50:00Z",
            "ingested_at": datetime(2026, 12, 5, 2, 50, 0, tzinfo=timezone.utc),
            "data": {"temp_c": 10.5, "door_open": True},
        },
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T02:58:00Z",
            "ingested_at": datetime(2026, 12, 5, 2, 58, 0, tzinfo=timezone.utc),
            "data": {"temp_c": 11.2, "door_open": True},
        },
        # Hour 10 (2026120510): continues excursion across hour boundary until 10:15 WIB (25m total -> WARNING)
        # plus one out_of_range anomaly at 10:05 WIB
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T03:05:00Z",
            "ingested_at": datetime(2026, 12, 5, 3, 5, 0, tzinfo=timezone.utc),
            "data": {"temp_c": -40.0, "door_open": False},
        },
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T03:10:00Z",
            "ingested_at": datetime(2026, 12, 5, 3, 10, 0, tzinfo=timezone.utc),
            "data": {"temp_c": 11.8, "door_open": False},
        },
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T03:15:00Z",
            "ingested_at": datetime(2026, 12, 5, 3, 15, 0, tzinfo=timezone.utc),
            "data": {"temp_c": 5.0, "door_open": False},
        },
        {
            "device_id": "FRG-PHARM-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-PHARM-COLD01",
            "timestamp": "2026-12-05T03:16:00Z",
            "ingested_at": datetime(2026, 12, 5, 3, 16, 0, tzinfo=timezone.utc),
            "data": {"temp_c": 5.0, "door_open": False},
        },
        # Future reading at 10:28 WIB (> midhour_end 10:25 WIB, within +5m MongoDB query margin)
        {
            "device_id": "FRG-ICU-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-ICU-MED01",
            "timestamp": "2026-12-05T03:28:00Z",
            "ingested_at": datetime(2026, 12, 5, 3, 28, 0, tzinfo=timezone.utc),
            "data": {"temp_c": 12.0, "door_open": False},
        },
        # Future null-timestamp reading at 10:27 WIB (must NOT leak via +5m buffer)
        {
            "device_id": "FRG-ICU-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-ICU-MED01",
            "timestamp": None,
            "ingested_at": datetime(2026, 12, 5, 3, 27, 0, tzinfo=timezone.utc),
            "data": {"temp_c": 4.0, "door_open": False},
        },
    ]
    manifest_docs = [
        {"time_key": 2026120509, "anomaly_type": "null_value", "injected_count": 1},
        {"time_key": 2026120510, "anomaly_type": "out_of_range", "injected_count": 1},
    ]

    raw_col = _MongoCollectionDouble(raw_docs)
    manifest_col = _MongoCollectionDouble(manifest_docs)
    writer = _InMemoryStarSchemaWriter()
    master = build_default_master_snapshot()

    def _run(window: EtlWindow, run_key: str) -> None:
        _run_5_stages(
            window=window,
            run_key=run_key,
            staging_dir=tmp_path,
            raw_collection=raw_col,
            manifest_collection=manifest_col,
            master=master,
            writer=writer,
            cadence_sec=60.0,
        )

    # Scheduled run for hour 09
    _run(EtlWindow(h09_start, h10_start, "scheduled"), "sched_h09")
    assert writer.fact_dq_report[(2026120509, "null_value")]["caught_count"] == 1
    assert writer.fact_dq_report[(2026120509, "null_value")]["injected_count"] == 1
    assert len(writer.fact_alerts) == 1  # excursion 09:50..09:58 is 8m (>5m -> WARNING)

    # Manual mid-hour run for hour 10 [10:00, 10:25)
    _run(EtlWindow(h10_start, midhour_end, "manual"), "manual_h10")

    # Hour 09 DQ numbers MUST NOT be overwritten by hour 10 run; future null-ts doc excluded
    assert writer.fact_dq_report[(2026120509, "null_value")]["caught_count"] == 1
    assert writer.fact_dq_report[(2026120510, "out_of_range")]["caught_count"] == 1
    assert writer.fact_dq_report[(2026120510, "out_of_range")]["injected_count"] == 1
    assert writer.fact_dq_report[(2026120510, "null_value")]["caught_count"] == 0

    # Cross-hour excursion (09:50..10:15 WIB = 25m) must remain ONE excursion, not split!
    assert len(writer.fact_alerts) == 1
    alert = next(iter(writer.fact_alerts.values()))
    assert alert["device_id"] == "FRG-PHARM-01"
    assert alert["status"] == "RESOLVED"
    assert alert["severity"] == "WARNING"
    assert alert["duration_sec"] == 1500.0  # 25 minutes
    assert alert["excursion_cause"] == "DOOR_LEFT_OPEN"

    # Future reading at 10:28 WIB (> midhour_end 10:25) must NOT leak in
    assert "FRG-ICU-01" not in {a["device_id"] for a in writer.fact_alerts.values()}
    assert (2026120510, "FRG-ICU-01") not in writer.fact_reading_hourly

    daily_pharm = writer.fact_cold_chain_daily[(date(2026, 12, 5), "FRG-PHARM-01")]
    assert daily_pharm["excursion_count"] == 1
    assert daily_pharm["excursion_sec"] == 1500.0

    # Re-run the exact same mid-hour window twice -> 100% idempotent
    snapshot_before = (
        len(writer.fact_reading_hourly),
        len(writer.fact_alerts),
        len(writer.fact_cold_chain_daily),
        len(writer.fact_dq_report),
        len(writer.dq_quarantine),
        dict(writer.fact_cold_chain_daily[(date(2026, 12, 5), "FRG-PHARM-01")]),
    )
    _run(EtlWindow(h10_start, midhour_end, "manual"), "manual_h10_rerun_1")
    _run(EtlWindow(h10_start, midhour_end, "manual"), "manual_h10_rerun_2")
    snapshot_after = (
        len(writer.fact_reading_hourly),
        len(writer.fact_alerts),
        len(writer.fact_cold_chain_daily),
        len(writer.fact_dq_report),
        len(writer.dq_quarantine),
        dict(writer.fact_cold_chain_daily[(date(2026, 12, 5), "FRG-PHARM-01")]),
    )
    assert snapshot_after == snapshot_before


def test_five_stage_etl_matches_run_shared_etl_window_and_resolves_cross_midnight_alerts(
    tmp_path,
) -> None:
    from src.etl.pipeline import EtlWindow, run_shared_etl_window
    from src.etl.star_schema import build_default_master_snapshot
    from src.simulator.anomaly import AnomalyRates
    from src.simulator.backfill import BackfillConfig, generate_backfill_data

    # Include a cross-midnight excursion: 2026-12-04 23:55 WIB (16:55Z) -> 2026-12-05 00:10 WIB (17:10Z)
    end_ts = datetime(2026, 12, 4, 18, 0, 0, tzinfo=timezone.utc)  # 2026-12-05 01:00 WIB
    start_ts = datetime(2026, 12, 4, 17, 0, 0, tzinfo=timezone.utc)  # 2026-12-05 00:00 WIB
    cfg = BackfillConfig(
        seed=42,
        days=1,
        interval_sec=1800,
        rates=AnomalyRates(null_value=0.02, out_of_range=0.02, duplicate=0.02, inconsistent_format=0.02),
    )
    batch = generate_backfill_data(config=cfg, end_ts=end_ts)
    extra_docs = [
        {
            "device_id": "FRG-LAB-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-LAB-COLD01",
            "timestamp": "2026-12-04T16:55:00Z",
            "ingested_at": datetime(2026, 12, 4, 16, 55, 0, tzinfo=timezone.utc),
            "data": {"temp_c": 11.5, "door_open": False},
        },
        {
            "device_id": "FRG-LAB-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-LAB-COLD01",
            "timestamp": "2026-12-04T17:10:00Z",
            "ingested_at": datetime(2026, 12, 4, 17, 10, 0, tzinfo=timezone.utc),
            "data": {"temp_c": 5.0, "door_open": False},
        },
        {
            "device_id": "FRG-LAB-01",
            "device_type": "medicine_fridge",
            "location_id": "LOC-LAB-COLD01",
            "timestamp": "2026-12-04T17:12:00Z",
            "ingested_at": datetime(2026, 12, 4, 17, 12, 0, tzinfo=timezone.utc),
            "data": {"temp_c": 5.0, "door_open": False},
        },
    ]
    raw_col = _MongoCollectionDouble(batch.documents + extra_docs)
    manifest_docs = [
        {"time_key": tk, "anomaly_type": atype, "injected_count": cnt}
        for (tk, atype), cnt in batch.manifest_deltas.items()
    ]
    manifest_col = _MongoCollectionDouble(manifest_docs)
    master = build_default_master_snapshot()

    shared_writer = _InMemoryStarSchemaWriter()
    run_shared_etl_window(
        start_ts,
        end_ts,
        cadence_sec=1800.0,
        raw_collection=raw_col,
        manifest_collection=manifest_col,
        master=master,
        writer=shared_writer,
    )

    staged_writer = _InMemoryStarSchemaWriter()
    _run_5_stages(
        window=EtlWindow(start_ts, end_ts, "scheduled"),
        run_key="equiv_run",
        staging_dir=tmp_path,
        raw_collection=raw_col,
        manifest_collection=manifest_col,
        master=master,
        writer=staged_writer,
        cadence_sec=1800.0,
    )

    assert staged_writer.fact_reading_hourly == shared_writer.fact_reading_hourly
    assert staged_writer.fact_alerts == shared_writer.fact_alerts
    assert staged_writer.fact_cold_chain_daily == shared_writer.fact_cold_chain_daily
    assert staged_writer.fact_dq_report == shared_writer.fact_dq_report
    assert staged_writer.dq_quarantine == shared_writer.dq_quarantine

    # Verify cross-midnight alert starting 23:55 WIB (16:55Z) and resolving 00:10 WIB (17:10Z)
    lab_alert = next(
        a for a in staged_writer.fact_alerts.values() if a["device_id"] == "FRG-LAB-01"
    )
    assert lab_alert["status"] == "RESOLVED"
    assert lab_alert["duration_sec"] == 900.0


def test_stage_1_exclusive_end_utc_does_not_create_next_wib_day_dim_time(tmp_path) -> None:
    from src.etl.pipeline import EtlWindow, stage_1_sync_mysql_dimensions
    from src.etl.star_schema import build_default_master_snapshot

    # 2026-12-04 23:00..24:00 WIB == [2026-12-04T16:00Z, 2026-12-04T17:00Z)
    writer = _InMemoryStarSchemaWriter()
    stage_1_sync_mysql_dimensions(
        EtlWindow(
            datetime(2026, 12, 4, 16, 0, 0, tzinfo=timezone.utc),
            datetime(2026, 12, 4, 17, 0, 0, tzinfo=timezone.utc),
            "scheduled",
        ),
        run_key="midnight_boundary",
        staging_dir=tmp_path,
        master=build_default_master_snapshot(),
        writer=writer,
    )
    assert 2026120423 in writer.dim_times
    assert 2026120500 not in writer.dim_times


def test_airflow_dag_definition_contract_and_docker_compose_service(monkeypatch) -> None:
    import sys
    import types
    from pathlib import Path
    import yaml

    # Provide lightweight airflow stub so DAG topology & schedule are verified offline
    airflow_mod = types.ModuleType("airflow")
    operators_mod = types.ModuleType("airflow.operators")
    python_op_mod = types.ModuleType("airflow.operators.python")

    active_dags: list[_FakeDAG] = []

    class _FakeDAG:
        def __init__(self, **kwargs) -> None:
            self.kwargs = kwargs
            self.dag_id = kwargs["dag_id"]
            self.schedule = kwargs.get("schedule")
            self.catchup = kwargs.get("catchup")
            self.is_paused_upon_creation = kwargs.get("is_paused_upon_creation")
            self.max_active_runs = kwargs.get("max_active_runs")
            self.tasks: list[_FakePythonOperator] = []

        def __enter__(self):
            active_dags.append(self)
            return self

        def __exit__(self, *_args):
            active_dags.pop()
            return False

    class _FakePythonOperator:
        def __init__(self, *, task_id: str, python_callable, dag=None, **kwargs) -> None:
            self.task_id = task_id
            self.python_callable = python_callable
            self.downstream_task_ids: list[str] = []
            target_dag = dag or (active_dags[-1] if active_dags else None)
            if target_dag is not None:
                target_dag.tasks.append(self)

        def __rshift__(self, other):
            self.downstream_task_ids.append(other.task_id)
            return other

    airflow_mod.DAG = _FakeDAG
    python_op_mod.PythonOperator = _FakePythonOperator
    monkeypatch.setitem(sys.modules, "airflow", airflow_mod)
    monkeypatch.setitem(sys.modules, "airflow.operators", operators_mod)
    monkeypatch.setitem(sys.modules, "airflow.operators.python", python_op_mod)
    sys.modules.pop("src.airflow.dags.hospital_batch_etl_dag", None)

    import src.airflow.dags.hospital_batch_etl_dag as dag_module

    dag = dag_module.dag
    assert dag.dag_id == "hospital_batch_etl_dag"
    assert dag.schedule == "@hourly"
    assert dag.catchup is False
    assert dag.is_paused_upon_creation is False
    assert dag.max_active_runs == 1

    expected_order = [
        "sync_mysql_dimensions",
        "extract_and_clean_mongodb",
        "load_fact_reading_hourly",
        "load_fact_alert_and_cold_chain_daily",
        "load_fact_dq_report_and_quarantine",
    ]
    assert [t.task_id for t in dag.tasks] == expected_order
    for idx in range(len(expected_order) - 1):
        assert expected_order[idx + 1] in dag.tasks[idx].downstream_task_ids

    compose = yaml.safe_load(Path("docker-compose.yml").read_text(encoding="utf-8"))
    airflow_svc = compose["services"]["airflow"]
    assert airflow_svc["build"]["dockerfile"] == "Dockerfile.airflow"
    assert "AIRFLOW_HOST_PORT" in airflow_svc["ports"][0]
    assert "mem_limit" in airflow_svc
    assert airflow_svc["depends_on"]["postgres"]["condition"] == "service_healthy"
    assert airflow_svc["depends_on"]["init-backfill"]["condition"] == "service_completed_successfully"
    assert "healthcheck" in airflow_svc


def test_resolve_etl_window_handles_pendulum_like_datetime_subclass(tmp_path) -> None:
    from src.etl.pipeline import resolve_etl_window, stage_1_sync_mysql_dimensions
    from src.etl.star_schema import build_default_master_snapshot

    class _PendulumLikeDateTime(datetime):
        """Mimics Pendulum 3.x where .replace() after astimezone(timezone.utc) drops tzinfo."""

        def astimezone(self, tz=None):  # type: ignore[override]
            base = super().astimezone(tz)
            return _PendulumLikeDateTime(
                base.year, base.month, base.day, base.hour, base.minute, base.second, base.microsecond, tzinfo=base.tzinfo
            )

        def replace(self, *args, **kwargs):  # type: ignore[override]
            res = super().replace(*args, **kwargs)
            if "tzinfo" not in kwargs:
                return _PendulumLikeDateTime(
                    res.year, res.month, res.day, res.hour, res.minute, res.second, res.microsecond, tzinfo=None
                )
            return res

    anchor = _PendulumLikeDateTime(2026, 12, 5, 9, 56, 12, tzinfo=timezone.utc)
    window = resolve_etl_window(run_type="manual", logical_date=anchor)
    writer = _InMemoryStarSchemaWriter()
    summary = stage_1_sync_mysql_dimensions(
        window,
        run_key="manual_pendulum_test",
        staging_dir=tmp_path,
        master=build_default_master_snapshot(),
        writer=writer,
    )
    assert summary["dim_times"] > 0

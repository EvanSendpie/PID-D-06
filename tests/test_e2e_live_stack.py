"""Seam 2 end-to-end live Docker Compose smoke tests.

Run against a running stack (or with E2E_CLEAN_BOOT=1 for a clean from-scratch boot):
    RUN_E2E_SMOKE=1 pytest tests/test_e2e_live_stack.py -v
"""

from __future__ import annotations

import base64
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import time
from typing import Any, Callable
import urllib.error
import urllib.parse
import urllib.request

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
ENV_PATH = REPO_ROOT / ".env"
ENV_EXAMPLE_PATH = REPO_ROOT / ".env.example"

_RUN_E2E = os.getenv("RUN_E2E_SMOKE", "").strip().lower() in {"1", "true", "yes"}
pytestmark = [
    pytest.mark.e2e,
    pytest.mark.skipif(
        not _RUN_E2E,
        reason="Set RUN_E2E_SMOKE=1 to run live Docker Compose Seam 2 smoke tests",
    ),
]

_LONG_RUNNING_SERVICES = (
    "mysql",
    "mongodb",
    "mosquitto",
    "kafka",
    "postgres",
    "mqtt-kafka-bridge",
    "mongo-sink",
    "simulator",
    "spark-streaming",
    "airflow",
    "grafana",
)
_ONE_SHOT_SERVICES = ("kafka-init", "init-backfill")
_VALID_EXCURSION_CAUSES = {"UPS_POWER_EVENT", "DOOR_LEFT_OPEN", "COOLING_DRIFT"}
_VALID_ANOMALY_TYPES = {"null_value", "out_of_range", "duplicate", "inconsistent_format"}


def _parse_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        values[key.strip()] = val.strip()
    return values


@dataclass(frozen=True)
class StackEnv:
    values: dict[str, str]

    @classmethod
    def load(cls) -> "StackEnv":
        merged = _parse_env_file(ENV_EXAMPLE_PATH)
        merged.update(_parse_env_file(ENV_PATH))
        for key, val in os.environ.items():
            if key in merged or key.startswith(("E2E_", "SIMULATOR_", "AIRFLOW_", "GRAFANA_")):
                merged[key] = val
        return cls(values=merged)

    def get(self, key: str, default: str = "") -> str:
        return self.values.get(key, default)

    def get_int(self, key: str, default: int) -> int:
        raw = self.values.get(key, "").strip()
        return int(raw) if raw else default

    @property
    def compose_env_file(self) -> Path:
        return ENV_PATH if ENV_PATH.exists() else ENV_EXAMPLE_PATH


def _run_cmd(
    args: list[str],
    *,
    env_overrides: dict[str, str] | None = None,
    check: bool = True,
    timeout: int = 120,
) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    if env_overrides:
        env.update(env_overrides)
    return subprocess.run(
        args,
        cwd=str(REPO_ROOT),
        env=env,
        text=True,
        capture_output=True,
        check=check,
        timeout=timeout,
    )


def _compose_cmd(
    stack_env: StackEnv,
    *args: str,
    env_overrides: dict[str, str] | None = None,
    check: bool = True,
    timeout: int = 300,
) -> subprocess.CompletedProcess[str]:
    return _run_cmd(
        ["docker", "compose", "--env-file", str(stack_env.compose_env_file), *args],
        env_overrides=env_overrides,
        check=check,
        timeout=timeout,
    )


def _wait_until(
    predicate: Callable[[], Any],
    *,
    timeout_sec: float,
    interval_sec: float = 2.0,
    description: str,
) -> Any:
    deadline = time.monotonic() + timeout_sec
    last_exc: Exception | None = None
    while True:
        try:
            result = predicate()
            if result:
                return result
        except Exception as exc:  # pragma: no cover - diagnostic capture on retry
            last_exc = exc
        if time.monotonic() >= deadline:
            detail = f" (last error: {last_exc})" if last_exc else ""
            raise AssertionError(f"Timed out after {timeout_sec:.0f}s waiting for {description}{detail}")
        time.sleep(interval_sec)


def _http_json(
    url: str,
    *,
    method: str = "GET",
    payload: dict[str, Any] | None = None,
    username: str | None = None,
    password: str | None = None,
    timeout: int = 15,
) -> tuple[int, Any]:
    headers = {"Accept": "application/json"}
    body: bytes | None = None
    if payload is not None:
        body = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if username is not None and password is not None:
        token = base64.b64encode(f"{username}:{password}".encode("utf-8")).decode("ascii")
        headers["Authorization"] = f"Basic {token}"

    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", errors="replace")
        raise AssertionError(f"HTTP {exc.code} from {method} {url}: {err_body}") from exc


def _run_psql(stack_env: StackEnv, extra_args: list[str], sql: str) -> subprocess.CompletedProcess[str]:
    return _compose_cmd(
        stack_env,
        "exec",
        "-T",
        "-e",
        f"PGPASSWORD={stack_env.get('DW_DB_PASSWORD')}",
        "postgres",
        "psql",
        "-h",
        "127.0.0.1",
        "-U",
        stack_env.get("DW_DB_USER"),
        "-d",
        stack_env.get("DW_DB_NAME"),
        *extra_args,
        "-c",
        sql,
    )


def _psql_query(stack_env: StackEnv, sql: str) -> list[dict[str, Any]]:
    wrapped = f"SELECT COALESCE(json_agg(row_data), '[]'::json) FROM ({sql}) AS row_data"
    proc = _run_psql(stack_env, ["-t", "-A"], wrapped)
    raw = proc.stdout.strip()
    return json.loads(raw) if raw else []


def _psql_exec(stack_env: StackEnv, sql: str) -> None:
    _run_psql(stack_env, ["-v", "ON_ERROR_STOP=1"], sql)


def _mongosh_eval(stack_env: StackEnv, js_expression: str) -> Any:
    db_name = stack_env.get("MONGO_DATABASE", "hospital_raw")
    script = f"const d = db.getSiblingDB({json.dumps(db_name)}); print(JSON.stringify({js_expression}));"
    proc = _compose_cmd(
        stack_env,
        "exec",
        "-T",
        "mongodb",
        "mongosh",
        "--quiet",
        "-u",
        stack_env.get("MONGO_ROOT_USER"),
        "-p",
        stack_env.get("MONGO_ROOT_PASSWORD"),
        "--authenticationDatabase",
        "admin",
        "--eval",
        script,
    )
    lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    return json.loads(lines[-1])


def _mysql_scalar(stack_env: StackEnv, sql: str) -> str:
    proc = _compose_cmd(
        stack_env,
        "exec",
        "-T",
        "-e",
        f"MYSQL_PWD={stack_env.get('MYSQL_PASSWORD')}",
        "mysql",
        "mysql",
        "-h",
        "127.0.0.1",
        "-u",
        stack_env.get("MYSQL_USER"),
        "-D",
        stack_env.get("MYSQL_DATABASE"),
        "-N",
        "-B",
        "-e",
        sql,
    )
    return proc.stdout.strip()


def _parse_mem_usage_mib(mem_usage: str) -> float:
    used_token = mem_usage.split("/", 1)[0].strip()
    match = re.match(r"^([0-9.]+)\s*(B|KiB|MiB|GiB|kB|MB|GB)$", used_token)
    assert match is not None, f"Unrecognized docker stats memory format: {mem_usage!r}"
    val = float(match.group(1))
    unit = match.group(2)
    scale = {
        "B": 1.0 / (1024.0 * 1024.0),
        "KiB": 1.0 / 1024.0,
        "kB": 1000.0 / (1024.0 * 1024.0),
        "MiB": 1.0,
        "MB": 1000.0 * 1000.0 / (1024.0 * 1024.0),
        "GiB": 1024.0,
        "GB": 1000.0 * 1000.0 * 1000.0 / (1024.0 * 1024.0),
    }[unit]
    return val * scale


def _inspect_compose_containers(stack_env: StackEnv) -> dict[str, dict[str, Any]]:
    ps_proc = _compose_cmd(stack_env, "ps", "-a", "-q")
    container_ids = [cid.strip() for cid in ps_proc.stdout.splitlines() if cid.strip()]
    assert container_ids, "No Docker Compose containers found; start the stack first."

    inspected = json.loads(_run_cmd(["docker", "inspect", *container_ids]).stdout)
    by_service: dict[str, dict[str, Any]] = {}
    for item in inspected:
        svc = item.get("Config", {}).get("Labels", {}).get("com.docker.compose.service")
        if svc:
            by_service[svc] = item
    return by_service


@pytest.fixture(scope="session")
def stack_env() -> StackEnv:
    env = StackEnv.load()
    if env.get("E2E_CLEAN_BOOT", "").lower() in {"1", "true", "yes"}:
        _compose_cmd(env, "down", "-v", "--remove-orphans", timeout=180)
        _compose_cmd(
            env,
            "up",
            "-d",
            "--build",
            env_overrides={"SIMULATOR_PREAGED_DEMO": "true"},
            timeout=600,
        )

    def _stack_healthy() -> bool:
        containers = _inspect_compose_containers(env)
        for svc in _ONE_SHOT_SERVICES:
            state = containers.get(svc, {}).get("State", {})
            if state.get("Status") != "exited" or state.get("ExitCode") != 0:
                return False
        for svc in _LONG_RUNNING_SERVICES:
            state = containers.get(svc, {}).get("State", {})
            if not state.get("Running") or state.get("Health", {}).get("Status") != "healthy":
                return False
        return True

    _wait_until(
        _stack_healthy,
        timeout_sec=240,
        interval_sec=5.0,
        description="all 11 long-running services healthy and init jobs exited 0",
    )
    return env


def test_01_all_services_healthy_within_memory_budget_and_spark_ui_up(stack_env: StackEnv) -> None:
    containers = _inspect_compose_containers(stack_env)

    for svc in _ONE_SHOT_SERVICES:
        assert svc in containers, f"Missing one-shot service '{svc}'"
        state = containers[svc]["State"]
        assert state["Status"] == "exited"
        assert state["ExitCode"] == 0
        assert state["OOMKilled"] is False

    running_names: list[str] = []
    for svc in _LONG_RUNNING_SERVICES:
        assert svc in containers, f"Missing service '{svc}'"
        state = containers[svc]["State"]
        assert state["Running"] is True, f"Service '{svc}' is not running"
        assert state["OOMKilled"] is False, f"Service '{svc}' was OOMKilled"
        assert state["Health"]["Status"] == "healthy", f"Service '{svc}' health={state['Health']}"
        running_names.append(containers[svc]["Name"].lstrip("/"))

    stats_proc = _run_cmd(
        ["docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.MemUsage}}", *running_names]
    )
    total_mib = 0.0
    for line in stats_proc.stdout.splitlines():
        if "\t" not in line:
            continue
        _, mem_usage = line.split("\t", 1)
        total_mib += _parse_mem_usage_mib(mem_usage)
    assert total_mib > 0.0
    assert total_mib <= 3584.0, f"Aggregate container memory {total_mib:.1f} MiB exceeds ~3.3 GB budget"

    spark_port = stack_env.get_int("SPARK_UI_HOST_PORT", 4040)
    status, apps = _http_json(f"http://127.0.0.1:{spark_port}/api/v1/applications")
    assert status == 200
    assert isinstance(apps, list) and len(apps) >= 1
    assert any("hospital" in str(app.get("name", "")).lower() for app in apps)


def test_02_mysql_master_mongodb_7d_backfill_manifest_and_live_growth(stack_env: StackEnv) -> None:
    counts = _mysql_scalar(
        stack_env,
        "SELECT (SELECT COUNT(*) FROM hospital_zones), "
        "(SELECT COUNT(*) FROM locations), "
        "(SELECT COUNT(*) FROM devices WHERE is_active = 1), "
        "(SELECT COUNT(*) FROM device_thresholds)",
    )
    zones_cnt, loc_cnt, dev_cnt, thr_cnt = (int(x) for x in counts.split())
    assert zones_cnt == 4
    assert loc_cnt == 20
    assert dev_cnt == 20
    assert thr_cnt == 8

    days = stack_env.get_int("BACKFILL_DAYS", 7)
    interval_sec = stack_env.get_int("BACKFILL_INTERVAL_SEC", 60)
    expected_backfill_docs = 20 * (days * 86400 // interval_sec)

    raw_col = stack_env.get("MONGO_RAW_COLLECTION", "telemetry_raw")
    manifest_col = stack_env.get("MONGO_MANIFEST_COLLECTION", "dq_injection_manifest")
    mongo_summary = _mongosh_eval(
        stack_env,
        f"({{"
        f"backfill_docs: d.getCollection({json.dumps(raw_col)}).countDocuments({{source: 'backfill'}}), "
        f"live_docs: d.getCollection({json.dumps(raw_col)}).countDocuments({{source: {{$ne: 'backfill'}}}}), "
        f"manifest_types: d.getCollection({json.dumps(manifest_col)}).distinct('anomaly_type'), "
        f"manifest_hours: d.getCollection({json.dumps(manifest_col)}).distinct('time_key').length"
        f"}})",
    )
    assert mongo_summary["backfill_docs"] >= int(expected_backfill_docs * 0.99)
    assert _VALID_ANOMALY_TYPES.issubset(set(mongo_summary["manifest_types"]))
    assert mongo_summary["manifest_hours"] >= days * 24

    initial_live = int(mongo_summary["live_docs"])

    def _live_grew() -> bool:
        now_live = int(
            _mongosh_eval(
                stack_env,
                f"d.getCollection({json.dumps(raw_col)}).countDocuments({{source: {{$ne: 'backfill'}}}})",
            )
        )
        return now_live > initial_live

    _wait_until(
        _live_grew,
        timeout_sec=20,
        interval_sec=2.0,
        description="MongoDB raw collection live telemetry growth",
    )


def test_03_serving_windows_1m_15m_and_device_latest_populated(stack_env: StackEnv) -> None:
    def _all_20_latest() -> bool:
        rows = _psql_query(stack_env, "SELECT COUNT(*) AS cnt FROM serving.rt_device_latest")
        return int(rows[0]["cnt"]) == 20

    _wait_until(
        _all_20_latest,
        timeout_sec=35,
        interval_sec=2.0,
        description="all 20 devices in serving.rt_device_latest",
    )

    for table in ("serving.rt_window_1m", "serving.rt_window_15m"):
        def _has_all_types() -> list[dict[str, Any]] | None:
            rows = _psql_query(
                stack_env,
                f"SELECT device_type, COUNT(*) AS cnt, "
                f"COUNT(avg_temp_c) AS temp_cnt, "
                f"COUNT(avg_humidity_pct) AS hum_cnt, "
                f"COUNT(avg_pressure_pa) AS pres_cnt, "
                f"COUNT(avg_load_pct) AS load_cnt, "
                f"COUNT(avg_battery_pct) AS bat_cnt "
                f"FROM {table} GROUP BY device_type",
            )
            return rows if len(rows) == 3 else None

        by_type_rows = _wait_until(
            _has_all_types,
            timeout_sec=35,
            interval_sec=2.0,
            description=f"all 3 device types in {table}",
        )
        by_type = {row["device_type"]: row for row in by_type_rows}
        assert set(by_type.keys()) == {"critical_room", "medicine_fridge", "ups_unit"}

        assert by_type["medicine_fridge"]["temp_cnt"] > 0
        assert by_type["medicine_fridge"]["hum_cnt"] == 0
        assert by_type["medicine_fridge"]["pres_cnt"] == 0
        assert by_type["medicine_fridge"]["load_cnt"] == 0
        assert by_type["medicine_fridge"]["bat_cnt"] == 0

        assert by_type["critical_room"]["temp_cnt"] > 0
        assert by_type["critical_room"]["pres_cnt"] > 0
        assert by_type["critical_room"]["load_cnt"] == 0
        assert by_type["critical_room"]["bat_cnt"] == 0

        assert by_type["ups_unit"]["load_cnt"] > 0
        assert by_type["ups_unit"]["bat_cnt"] > 0
        assert by_type["ups_unit"]["temp_cnt"] == 0
        assert by_type["ups_unit"]["hum_cnt"] == 0
        assert by_type["ups_unit"]["pres_cnt"] == 0


def test_04_preaged_demo_alerts_appear_within_60s_without_duplication(stack_env: StackEnv) -> None:
    containers = _inspect_compose_containers(stack_env)
    sim_env_list = containers["simulator"]["Config"]["Env"]
    sim_preaged = any(entry == "SIMULATOR_PREAGED_DEMO=true" for entry in sim_env_list)

    switched_for_demo = False
    started_mono = time.monotonic()

    try:
        if not sim_preaged:
            # Reset only the two demo MedicineFridge devices' live excursion state so pre-aged timestamps are not rejected as <= last_device_ts.
            _compose_cmd(stack_env, "stop", "simulator", "spark-streaming", timeout=60)
            _psql_exec(
                stack_env,
                "DELETE FROM serving.rt_excursion_state WHERE device_id IN ('FRG-PHARM-01', 'FRG-LAB-01'); "
                "DELETE FROM serving.rt_active_alerts WHERE device_id IN ('FRG-PHARM-01', 'FRG-LAB-01');",
            )
            _compose_cmd(stack_env, "start", "spark-streaming", timeout=60)
            _wait_until(
                lambda: _inspect_compose_containers(stack_env)["spark-streaming"]["State"]["Health"]["Status"]
                == "healthy",
                timeout_sec=90,
                interval_sec=3.0,
                description="spark-streaming healthy before pre-aged demo trigger",
            )
            switched_for_demo = True
            started_mono = time.monotonic()
            _compose_cmd(
                stack_env,
                "up",
                "-d",
                "--no-deps",
                "simulator",
                env_overrides={"SIMULATOR_PREAGED_DEMO": "true"},
                timeout=60,
            )

        def _demo_alerts_ready() -> dict[str, dict[str, Any]] | None:
            rows = _psql_query(
                stack_env,
                "SELECT alert_dedup_key, device_id, alert_code, severity, status, "
                "excursion_cause, duration_sec "
                "FROM serving.rt_active_alerts "
                "WHERE device_id IN ('FRG-PHARM-01', 'FRG-LAB-01') "
                "AND alert_code = 'FRIDGE_TEMP_EXCURSION' "
                "AND status IN ('ACTIVE', 'ESCALATED')",
            )
            by_dev = {row["device_id"]: row for row in rows}
            pharm = by_dev.get("FRG-PHARM-01")
            lab = by_dev.get("FRG-LAB-01")
            if (
                pharm
                and pharm["severity"] in ("WARNING", "CRITICAL")
                and lab
                and lab["severity"] == "CRITICAL"
            ):
                return by_dev
            return None

        demo_alerts = _wait_until(
            _demo_alerts_ready,
            timeout_sec=60.0,
            interval_sec=2.0,
            description="FRG-PHARM-01 (WARNING/CRITICAL) & FRG-LAB-01 (CRITICAL) alerts within 60s",
        )
        elapsed_sec = time.monotonic() - started_mono
        assert elapsed_sec <= 60.0, f"Pre-aged demo alerts took {elapsed_sec:.1f}s (> 60s)"

        for device_id in ("FRG-PHARM-01", "FRG-LAB-01"):
            alert = demo_alerts[device_id]
            assert alert["excursion_cause"] in _VALID_EXCURSION_CAUSES
            assert float(alert["duration_sec"]) > 300.0

        dups = _psql_query(
            stack_env,
            "SELECT device_id, alert_code, started_at, COUNT(*) AS cnt "
            "FROM serving.rt_active_alerts "
            "GROUP BY device_id, alert_code, started_at "
            "HAVING COUNT(*) > 1",
        )
        assert dups == [], f"Duplicate rows found in serving.rt_active_alerts: {dups}"
    finally:
        if switched_for_demo:
            _compose_cmd(stack_env, "up", "-d", "--no-deps", "simulator", timeout=60)


def test_05_airflow_manual_trigger_idempotent_and_dw_populated(stack_env: StackEnv) -> None:
    airflow_port = stack_env.get_int("AIRFLOW_HOST_PORT", 8080)
    airflow_user = stack_env.get("AIRFLOW_ADMIN_USER", "admin")
    airflow_pass = stack_env.get("AIRFLOW_ADMIN_PASSWORD", "hospital_airflow_dev_pass")
    base_url = f"http://127.0.0.1:{airflow_port}"

    status, health = _http_json(f"{base_url}/health")
    assert status == 200
    assert health["metadatabase"]["status"] == "healthy"
    assert health["scheduler"]["status"] == "healthy"

    _, dag_info = _http_json(
        f"{base_url}/api/v1/dags/hospital_batch_etl_dag",
        username=airflow_user,
        password=airflow_pass,
    )
    assert dag_info["is_paused"] is False
    assert dag_info["schedule_interval"]["value"] == "@hourly"

    def _dw_counts() -> dict[str, int]:
        rows = _psql_query(
            stack_env,
            "SELECT "
            "(SELECT COUNT(*) FROM dw.dim_device) AS dim_device, "
            "(SELECT COUNT(*) FROM dw.dim_location) AS dim_location, "
            "(SELECT COUNT(*) FROM dw.dim_time) AS dim_time, "
            "(SELECT COUNT(*) FROM dw.dim_alert_type) AS dim_alert_type, "
            "(SELECT COUNT(*) FROM dw.fact_reading_hourly) AS fact_reading_hourly, "
            "(SELECT COUNT(*) FROM dw.fact_alert) AS fact_alert, "
            "(SELECT COUNT(*) FROM dw.fact_cold_chain_daily) AS fact_cold_chain_daily, "
            "(SELECT COUNT(*) FROM dw.fact_dq_report) AS fact_dq_report, "
            "(SELECT COUNT(*) FROM dw.dq_quarantine) AS dq_quarantine",
        )
        return {k: int(v) for k, v in rows[0].items()}

    days = stack_env.get_int("BACKFILL_DAYS", 7)
    initial_counts = _dw_counts()
    assert initial_counts["dim_device"] == 20
    assert initial_counts["dim_location"] == 20
    assert initial_counts["dim_time"] >= days * 24
    assert initial_counts["dim_alert_type"] >= 5
    assert initial_counts["fact_reading_hourly"] >= 20 * days * 24
    assert initial_counts["fact_cold_chain_daily"] >= 8 * days
    assert initial_counts["fact_dq_report"] >= 4 * days * 24
    assert initial_counts["dq_quarantine"] > 0

    def _trigger_and_wait(conf: dict[str, Any]) -> dict[str, Any]:
        # Wait if an @hourly scheduled run is currently active so it doesn't race the idempotency snapshot.
        _wait_until(
            lambda: _http_json(
                f"{base_url}/api/v1/dags/hospital_batch_etl_dag/dagRuns?state=running",
                username=airflow_user,
                password=airflow_pass,
            )[1].get("total_entries", 0)
            == 0,
            timeout_sec=120,
            interval_sec=3.0,
            description="any active hospital_batch_etl_dag run to finish before manual trigger",
        )
        _, created = _http_json(
            f"{base_url}/api/v1/dags/hospital_batch_etl_dag/dagRuns",
            method="POST",
            payload={"conf": conf},
            username=airflow_user,
            password=airflow_pass,
        )
        run_id = created["dag_run_id"]
        encoded_run_id = urllib.parse.quote(run_id, safe="")

        def _finished() -> dict[str, Any] | None:
            _, run_state = _http_json(
                f"{base_url}/api/v1/dags/hospital_batch_etl_dag/dagRuns/{encoded_run_id}",
                username=airflow_user,
                password=airflow_pass,
            )
            if run_state["state"] in ("success", "failed"):
                return run_state
            return None

        result = _wait_until(
            _finished,
            timeout_sec=180,
            interval_sec=3.0,
            description=f"Airflow DAG run {run_id} completion",
        )
        assert result["state"] == "success", f"Airflow DAG run failed: {result}"
        return result

    prior_hours_snapshot = _psql_query(
        stack_env,
        "SELECT time_key, SUM(reading_count) AS total_reads "
        "FROM dw.fact_reading_hourly "
        "GROUP BY time_key "
        "ORDER BY time_key ASC "
        "LIMIT 5",
    )

    # 1) Real mid-hour manual trigger (no explicit conf)
    first_run = _trigger_and_wait({})
    logical_dt = datetime.fromisoformat(first_run["logical_date"].replace("Z", "+00:00")).astimezone(
        timezone.utc
    )
    hour_start = logical_dt.replace(minute=0, second=0, microsecond=0)
    if logical_dt == hour_start:
        hour_start = hour_start - timedelta(hours=1)

    target_wib_dt = (hour_start + timedelta(hours=7))
    target_time_key = int(target_wib_dt.strftime("%Y%m%d%H"))
    current_hour_rows = _psql_query(
        stack_env,
        f"SELECT COUNT(DISTINCT device_key) AS dev_cnt, COALESCE(SUM(reading_count), 0) AS read_cnt "
        f"FROM dw.fact_reading_hourly WHERE time_key = {target_time_key}",
    )
    assert int(current_hour_rows[0]["dev_cnt"]) == 20, (
        f"Expected all 20 devices in dw.fact_reading_hourly for time_key={target_time_key}, got {current_hour_rows}"
    )
    assert int(current_hour_rows[0]["read_cnt"]) > 0

    prior_hours_after = _psql_query(
        stack_env,
        "SELECT time_key, SUM(reading_count) AS total_reads "
        "FROM dw.fact_reading_hourly "
        "GROUP BY time_key "
        "ORDER BY time_key ASC "
        "LIMIT 5",
    )
    assert prior_hours_after == prior_hours_snapshot, "Manual trigger must not overwrite earlier hours"

    counts_after_first = _dw_counts()

    # 2) Re-run exact same ETL window via conf -> must be 100% idempotent with zero row duplication
    _trigger_and_wait(
        {
            "window_start_utc": hour_start.isoformat().replace("+00:00", "Z"),
            "window_end_utc": logical_dt.isoformat().replace("+00:00", "Z"),
        }
    )
    counts_after_second = _dw_counts()
    assert counts_after_second == counts_after_first

    dup_checks = _psql_query(
        stack_env,
        "SELECT "
        "(SELECT COUNT(*) FROM (SELECT time_key, device_key FROM dw.fact_reading_hourly GROUP BY 1, 2 HAVING COUNT(*) > 1) a) AS dup_reading, "
        "(SELECT COUNT(*) FROM (SELECT alert_dedup_key FROM dw.fact_alert GROUP BY 1 HAVING COUNT(*) > 1) b) AS dup_alert, "
        "(SELECT COUNT(*) FROM (SELECT date_wib, device_key FROM dw.fact_cold_chain_daily GROUP BY 1, 2 HAVING COUNT(*) > 1) c) AS dup_daily, "
        "(SELECT COUNT(*) FROM (SELECT time_key, anomaly_type FROM dw.fact_dq_report GROUP BY 1, 2 HAVING COUNT(*) > 1) d) AS dup_dq, "
        "(SELECT COUNT(*) FROM (SELECT quarantine_uid FROM dw.dq_quarantine GROUP BY 1 HAVING COUNT(*) > 1) e) AS dup_q",
    )
    assert all(int(v) == 0 for v in dup_checks[0].values()), f"Duplicate DW rows found: {dup_checks}"


def test_06_grafana_healthy_with_both_provisioned_dashboards_and_queries(stack_env: StackEnv) -> None:
    grafana_port = stack_env.get_int("GRAFANA_HOST_PORT", 3000)
    grafana_user = stack_env.get("GRAFANA_ADMIN_USER", "admin")
    grafana_pass = stack_env.get("GRAFANA_ADMIN_PASSWORD", "hospital_grafana_dev_pass")
    base_url = f"http://127.0.0.1:{grafana_port}"

    status, health = _http_json(f"{base_url}/api/health")
    assert status == 200
    assert health["database"] == "ok"

    ds_status, ds_health = _http_json(
        f"{base_url}/api/datasources/uid/hospital_dw_pg/health",
        username=grafana_user,
        password=grafana_pass,
    )
    assert ds_status == 200
    assert ds_health["status"] == "OK"

    _, search_results = _http_json(
        f"{base_url}/api/search?type=dash-db",
        username=grafana_user,
        password=grafana_pass,
    )
    by_uid = {item["uid"]: item for item in search_results}
    assert "pid-d-1b-realtime" in by_uid
    assert "pid-d-1b-historical-dq" in by_uid
    assert by_uid["pid-d-1b-realtime"]["title"] == "01 - Real-Time Operations & Cold-Chain"
    assert by_uid["pid-d-1b-historical-dq"]["title"] == "02 - Historical Analytics (7 Days) & Data Quality"
    assert by_uid["pid-d-1b-realtime"]["folderTitle"] == "PID-D-1B Hospital"
    assert by_uid["pid-d-1b-historical-dq"]["folderTitle"] == "PID-D-1B Hospital"

    _, query_resp = _http_json(
        f"{base_url}/api/ds/query",
        method="POST",
        payload={
            "queries": [
                {
                    "refId": "A",
                    "datasource": {"uid": "hospital_dw_pg", "type": "postgres"},
                    "rawSql": "SELECT COUNT(*) AS active_devices FROM serving.rt_device_latest",
                    "format": "table",
                },
                {
                    "refId": "B",
                    "datasource": {"uid": "hospital_dw_pg", "type": "postgres"},
                    "rawSql": "SELECT COUNT(*) AS compliance_rows FROM dw.v_cold_chain_compliance_7d",
                    "format": "table",
                },
                {
                    "refId": "C",
                    "datasource": {"uid": "hospital_dw_pg", "type": "postgres"},
                    "rawSql": "SELECT anomaly_type, total_injected, total_caught FROM dw.v_dq_reconciliation_7d ORDER BY anomaly_type",
                    "format": "table",
                },
            ],
            "from": "now-7d",
            "to": "now",
        },
        username=grafana_user,
        password=grafana_pass,
    )
    results = query_resp["results"]
    for ref_id in ("A", "B", "C"):
        assert "error" not in results[ref_id], f"Grafana query {ref_id} errored: {results[ref_id]}"

    active_devices = results["A"]["frames"][0]["data"]["values"][0][0]
    compliance_rows = results["B"]["frames"][0]["data"]["values"][0][0]
    dq_types = results["C"]["frames"][0]["data"]["values"][0]
    assert int(active_devices) == 20
    assert int(compliance_rows) >= 8 * stack_env.get_int("BACKFILL_DAYS", 7)
    assert set(dq_types) == _VALID_ANOMALY_TYPES

"""Seam 1 offline contract tests for Grafana auto-provisioning and Real-Time dashboard."""

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
import re

REPO_ROOT = Path(__file__).resolve().parents[1]
COMPOSE_PATH = REPO_ROOT / "docker-compose.yml"
ENV_EXAMPLE_PATH = REPO_ROOT / ".env.example"
SERVING_SQL_PATH = REPO_ROOT / "src" / "sql" / "postgres" / "02_serving_schema.sql"
DATASOURCE_PROVISIONING_PATH = (
    REPO_ROOT / "src" / "grafana" / "provisioning" / "datasources" / "postgres.yml"
)
DASHBOARD_PROVISIONING_PATH = (
    REPO_ROOT / "src" / "grafana" / "provisioning" / "dashboards" / "dashboards.yml"
)
REALTIME_DASHBOARD_PATH = (
    REPO_ROOT / "src" / "grafana" / "dashboards" / "01_realtime_operations.json"
)


@dataclass(frozen=True)
class _TimeseriesPanelSpec:
    title: str
    table: str
    device_type: str
    metric_col: str
    expected_thresholds: frozenset[float]


def _extract_compose_service_block(compose_text: str, service_name: str) -> str:
    pattern = rf"(?ms)^  {re.escape(service_name)}:\r?\n(.*?)(?=^  [a-zA-Z0-9_-]+:\r?\n|^[a-zA-Z0-9_-]+:\r?\n|\Z)"
    match = re.search(pattern, compose_text)
    assert match is not None, f"Service '{service_name}' not found in docker-compose.yml"
    return match.group(0)


def _flatten_panels(panels: list[dict]) -> list[dict]:
    flat: list[dict] = []
    for panel in panels:
        flat.append(panel)
        if "panels" in panel and isinstance(panel["panels"], list):
            flat.extend(_flatten_panels(panel["panels"]))
    return flat


def _load_realtime_dashboard() -> dict:
    return json.loads(REALTIME_DASHBOARD_PATH.read_text(encoding="utf-8"))


def _parse_serving_schema_columns() -> dict[str, set[str]]:
    ddl = SERVING_SQL_PATH.read_text(encoding="utf-8")
    tables: dict[str, set[str]] = {}
    for match in re.finditer(
        r"CREATE TABLE IF NOT EXISTS serving\.([a-zA-Z0-9_]+)\s*\((.*?)\n\);",
        ddl,
        re.S,
    ):
        table_name, body = match.group(1), match.group(2)
        cols: set[str] = set()
        for raw_line in body.splitlines():
            line = raw_line.strip()
            if not line or line.startswith("--") or line.upper().startswith("CONSTRAINT "):
                continue
            cols.add(line.split()[0])
        tables[table_name] = cols
    return tables


def test_grafana_compose_service_env_and_provisioning_files() -> None:
    compose_text = COMPOSE_PATH.read_text(encoding="utf-8")
    grafana_block = _extract_compose_service_block(compose_text, "grafana")

    assert "image: grafana/grafana-oss:" in grafana_block
    assert "${GRAFANA_HOST_PORT:-3000}:3000" in grafana_block
    assert "${GRAFANA_MEM_LIMIT:-" in grafana_block
    assert "postgres:" in grafana_block
    assert "condition: service_healthy" in grafana_block
    assert "/api/health" in grafana_block
    assert "GF_DATE_TIMEZONE: ${TZ:-Asia/Jakarta}" in grafana_block
    assert "./src/grafana/provisioning/datasources:/etc/grafana/provisioning/datasources:ro" in grafana_block
    assert "./src/grafana/provisioning/dashboards:/etc/grafana/provisioning/dashboards:ro" in grafana_block
    assert "./src/grafana/dashboards:/etc/grafana/dashboards:ro" in grafana_block
    assert "grafana_data:/var/lib/grafana" in grafana_block
    for env_key in ("DW_DB_NAME", "DW_DB_USER", "DW_DB_PASSWORD"):
        assert env_key in grafana_block

    env_text = ENV_EXAMPLE_PATH.read_text(encoding="utf-8")
    for key in (
        "GRAFANA_HOST_PORT=",
        "GRAFANA_MEM_LIMIT=",
        "GRAFANA_ADMIN_USER=",
        "GRAFANA_ADMIN_PASSWORD=",
    ):
        assert key in env_text, f"Missing {key} in .env.example"

    ds_text = DATASOURCE_PROVISIONING_PATH.read_text(encoding="utf-8")
    assert "name: hospital_dw" in ds_text
    assert "uid: hospital_dw_pg" in ds_text
    assert "type: postgres" in ds_text
    assert "${POSTGRES_HOST}:${POSTGRES_PORT}" in ds_text
    assert "${DW_DB_NAME}" in ds_text
    assert "${DW_DB_USER}" in ds_text
    assert "${DW_DB_PASSWORD}" in ds_text
    # Grafana provisioning YAML does not support bash ':-' defaults; values come from container env.
    assert ":-" not in ds_text

    dash_prov_text = DASHBOARD_PROVISIONING_PATH.read_text(encoding="utf-8")
    assert "folder: PID-D-06 Hospital" in dash_prov_text or 'folder: "PID-D-06 Hospital"' in dash_prov_text
    assert "path: /etc/grafana/dashboards" in dash_prov_text


def test_realtime_dashboard_metadata_kpis_and_active_alerts_table() -> None:
    dash = _load_realtime_dashboard()
    assert dash["title"] == "01 - Real-Time Operations & Cold-Chain"
    assert dash["uid"] == "pid-d-06-realtime"
    assert dash["refresh"] == "5s"
    assert dash["timezone"] == "Asia/Jakarta"

    panels = _flatten_panels(dash["panels"])
    query_panels = [p for p in panels if p.get("targets")]
    assert len(query_panels) >= 5

    for panel in query_panels:
        for target in panel["targets"]:
            assert target["datasource"]["uid"] == "hospital_dw_pg"
            sql = target["rawSql"]
            assert "serving." in sql
            assert "dw." not in sql

    by_title = {p["title"]: p for p in query_panels}

    active_dev_sql = by_title["Active Devices"]["targets"][0]["rawSql"]
    assert "serving.rt_device_latest" in active_dev_sql
    assert "COUNT(" in active_dev_sql.upper()

    devices_in_alert_sql = by_title["Devices in Alert"]["targets"][0]["rawSql"]
    assert "COUNT(DISTINCT device_id)" in devices_in_alert_sql
    assert "serving.rt_active_alerts" in devices_in_alert_sql
    assert "'ACTIVE'" in devices_in_alert_sql
    assert "'ESCALATED'" in devices_in_alert_sql

    for sev in ("WARNING", "CRITICAL"):
        sev_sql = by_title[f"Active {sev} Alerts"]["targets"][0]["rawSql"]
        assert "serving.rt_active_alerts" in sev_sql
        assert f"severity = '{sev}'" in sev_sql
        assert "'ACTIVE'" in sev_sql and "'ESCALATED'" in sev_sql

    alert_table = by_title["Active OperationalAlert"]
    assert alert_table["type"] == "table"
    alert_sql = alert_table["targets"][0]["rawSql"]
    assert "serving.rt_active_alerts" in alert_sql
    assert "status IN ('ACTIVE', 'ESCALATED')" in alert_sql
    for col in (
        "device_id",
        "device_name",
        "zone_id",
        "location_id",
        "location_name",
        "severity",
        "status",
        "duration_sec",
        "excursion_cause",
        "started_at",
    ):
        assert re.search(rf"\b{re.escape(col)}\b", alert_sql), f"Active alert table SQL missing {col}"


def test_realtime_dashboard_device_separated_1m_15m_panels_and_thresholds() -> None:
    dash = _load_realtime_dashboard()
    panels = _flatten_panels(dash["panels"])
    by_title = {p["title"]: p for p in panels if p.get("targets")}

    specs = (
        _TimeseriesPanelSpec("MedicineFridge Temperature (1m Window)", "serving.rt_window_1m", "medicine_fridge", "avg_temp_c", frozenset({2, 8.01})),
        _TimeseriesPanelSpec("MedicineFridge Temperature (15m Window)", "serving.rt_window_15m", "medicine_fridge", "avg_temp_c", frozenset({2, 8.01})),
        _TimeseriesPanelSpec("CriticalRoom Temperature (1m Window)", "serving.rt_window_1m", "critical_room", "avg_temp_c", frozenset({20, 24.01})),
        _TimeseriesPanelSpec("CriticalRoom Temperature (15m Window)", "serving.rt_window_15m", "critical_room", "avg_temp_c", frozenset({20, 24.01})),
        _TimeseriesPanelSpec("CriticalRoom Positive Pressure (1m Window)", "serving.rt_window_1m", "critical_room", "avg_pressure_pa", frozenset({0.01, 2.5})),
        _TimeseriesPanelSpec("CriticalRoom Positive Pressure (15m Window)", "serving.rt_window_15m", "critical_room", "avg_pressure_pa", frozenset({0.01, 2.5})),
        _TimeseriesPanelSpec("UpsUnit Load % (1m Window)", "serving.rt_window_1m", "ups_unit", "avg_load_pct", frozenset({80, 95})),
        _TimeseriesPanelSpec("UpsUnit Load % (15m Window)", "serving.rt_window_15m", "ups_unit", "avg_load_pct", frozenset({80, 95})),
        _TimeseriesPanelSpec("UpsUnit Battery % (1m Window)", "serving.rt_window_1m", "ups_unit", "avg_battery_pct", frozenset({20})),
        _TimeseriesPanelSpec("UpsUnit Battery % (15m Window)", "serving.rt_window_15m", "ups_unit", "avg_battery_pct", frozenset({20})),
    )

    for spec in specs:
        assert spec.title in by_title, f"Missing panel '{spec.title}'"
        panel = by_title[spec.title]
        assert panel["type"] == "timeseries"

        target = panel["targets"][0]
        assert target["format"] == "time_series"
        sql = target["rawSql"]
        assert spec.table in sql
        assert f"device_type = '{spec.device_type}'" in sql
        assert re.search(rf"\b{re.escape(spec.metric_col)}\b", sql)
        assert "$__timeFilter(window_start)" in sql
        for other in {"medicine_fridge", "critical_room", "ups_unit"} - {spec.device_type}:
            assert other not in sql

        defaults = panel["fieldConfig"]["defaults"]
        assert defaults["custom"]["thresholdsStyle"]["mode"] in {"line", "line+area"}
        step_values = {
            step["value"]
            for step in defaults["thresholds"]["steps"]
            if step["value"] is not None
        }
        assert spec.expected_thresholds.issubset(step_values), (
            f"Panel '{spec.title}' missing thresholds {spec.expected_thresholds - step_values}"
        )


def test_all_dashboard_sql_queries_reference_valid_serving_tables_and_columns() -> None:
    schema_cols = _parse_serving_schema_columns()
    assert {"rt_window_1m", "rt_window_15m", "rt_device_latest", "rt_active_alerts"}.issubset(
        schema_cols.keys()
    )

    known_serving_columns = set().union(*schema_cols.values())
    dash = _load_realtime_dashboard()
    for panel in _flatten_panels(dash["panels"]):
        for target in panel.get("targets", []):
            sql = target["rawSql"]
            table_matches = re.findall(r"serving\.([a-zA-Z0-9_]+)", sql)
            assert len(table_matches) == 1, f"Expected single serving table in {panel['title']}"
            table_name = table_matches[0]
            assert table_name in schema_cols, f"Unknown table serving.{table_name}"
            valid_cols = schema_cols[table_name]

            # Every identifier in SQL that names any serving column (excluding AS <alias>) must belong to this table.
            sql_no_aliases = re.sub(r"\bAS\s+\"?[a-zA-Z0-9_]+\"?", "", sql, flags=re.IGNORECASE)
            sql_no_strings = re.sub(r"'[^']*'", "", sql_no_aliases)
            for token in re.findall(r"\b([a-z][a-z0-9_]+)\b", sql_no_strings):
                if token in known_serving_columns:
                    assert token in valid_cols, f"Column '{token}' not in serving.{table_name}"

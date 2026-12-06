"""Seam 1 offline contract tests for Grafana Historical 7-Day & Data Quality dashboard (`02 - Historical & DQ`)."""

from __future__ import annotations

import json
from pathlib import Path
import re

REPO_ROOT = Path(__file__).resolve().parents[1]
DW_SCHEMA_SQL_PATH = REPO_ROOT / "src" / "sql" / "postgres" / "03_dw_schema.sql"
ANALYTICS_VIEWS_SQL_PATH = REPO_ROOT / "src" / "sql" / "postgres" / "04_analytics_views.sql"
DASHBOARD_PROVISIONING_PATH = (
    REPO_ROOT / "src" / "grafana" / "provisioning" / "dashboards" / "dashboards.yml"
)
HISTORICAL_DASHBOARD_PATH = (
    REPO_ROOT / "src" / "grafana" / "dashboards" / "02_historical_analytics_dq.json"
)


def _flatten_panels(panels: list[dict]) -> list[dict]:
    flat: list[dict] = []
    for panel in panels:
        flat.append(panel)
        if "panels" in panel and isinstance(panel["panels"], list):
            flat.extend(_flatten_panels(panel["panels"]))
    return flat


def _load_historical_dashboard() -> dict:
    assert HISTORICAL_DASHBOARD_PATH.exists(), (
        f"Missing provisioned dashboard file {HISTORICAL_DASHBOARD_PATH}"
    )
    return json.loads(HISTORICAL_DASHBOARD_PATH.read_text(encoding="utf-8"))


def _parse_dw_tables_and_views() -> tuple[dict[str, set[str]], set[str]]:
    ddl = DW_SCHEMA_SQL_PATH.read_text(encoding="utf-8")
    tables: dict[str, set[str]] = {}
    for match in re.finditer(
        r"CREATE TABLE IF NOT EXISTS dw\.([a-zA-Z0-9_]+)\s*\((.*?)\n\);",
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

    views_sql = ANALYTICS_VIEWS_SQL_PATH.read_text(encoding="utf-8")
    views: dict[str, str] = {}
    for match in re.finditer(
        r"CREATE OR REPLACE VIEW dw\.([a-zA-Z0-9_]+)\s+AS\s+(.*?);",
        views_sql,
        re.S,
    ):
        views[match.group(1)] = match.group(2)
    return tables, set(views.keys())


def test_historical_dashboard_provisioning_metadata_and_dw_isolation() -> None:
    dash_prov_text = DASHBOARD_PROVISIONING_PATH.read_text(encoding="utf-8")
    assert "PID-D-06 Hospital" in dash_prov_text
    assert "/etc/grafana/dashboards" in dash_prov_text

    dash = _load_historical_dashboard()
    assert dash["title"] == "02 - Historical Analytics (7 Days) & Data Quality"
    assert dash["uid"] == "pid-d-06-historical-dq"
    assert dash["timezone"] == "Asia/Jakarta"
    assert dash["time"] == {"from": "now-7d", "to": "now"}
    assert dash["refresh"] in {"15s", "30s", "1m"}

    panels = _flatten_panels(dash["panels"])
    query_panels = [p for p in panels if p.get("targets")]
    assert len(query_panels) >= 12

    for panel in query_panels:
        for target in panel["targets"]:
            assert target["datasource"]["uid"] == "hospital_dw_pg"
            sql = target["rawSql"]
            assert "dw." in sql, f"Panel '{panel['title']}' must query dw.* schema"
            assert "serving." not in sql, f"Panel '{panel['title']}' must not query serving.* schema"


def test_historical_dashboard_cold_chain_compliance_and_excursion_panels() -> None:
    dash = _load_historical_dashboard()
    by_title = {p["title"]: p for p in _flatten_panels(dash["panels"]) if p.get("targets")}

    daily_compliance = by_title["Daily ComplianceRate (%) by MedicineFridge (7 Days)"]
    assert daily_compliance["type"] == "timeseries"
    assert daily_compliance["targets"][0]["format"] == "time_series"
    comp_sql = daily_compliance["targets"][0]["rawSql"]
    assert "dw.v_cold_chain_compliance_7d" in comp_sql
    assert "compliance_rate_pct" in comp_sql
    assert "device_id" in comp_sql
    assert "date_wib" in comp_sql

    daily_excursions = by_title["Daily ColdChainExcursion Count by MedicineFridge (7 Days)"]
    assert daily_excursions["type"] == "timeseries"
    assert daily_excursions["targets"][0]["format"] == "time_series"
    exc_sql = daily_excursions["targets"][0]["rawSql"]
    assert "dw.v_cold_chain_compliance_7d" in exc_sql
    assert "excursion_count" in exc_sql
    assert "device_id" in exc_sql

    summary_table = by_title["MedicineFridge 7-Day ComplianceRate & Excursion Summary"]
    assert summary_table["type"] == "table"
    sum_sql = summary_table["targets"][0]["rawSql"]
    assert "dw.v_cold_chain_compliance_7d" in sum_sql
    assert "AVG(compliance_rate_pct)" in sum_sql
    assert "SUM(excursion_count)" in sum_sql

    daily_breakdown = by_title["Daily MedicineFridge ComplianceRate & ColdChainExcursion Breakdown"]
    assert daily_breakdown["type"] == "table"
    bd_sql = daily_breakdown["targets"][0]["rawSql"]
    for col in (
        "date_wib",
        "device_id",
        "compliance_rate_pct",
        "excursion_count",
        "ups_power_event_count",
        "door_left_open_count",
        "cooling_drift_count",
    ):
        assert col in bd_sql


def test_historical_dashboard_violation_analytics_and_ups_correlation_panels() -> None:
    dash = _load_historical_dashboard()
    by_title = {p["title"]: p for p in _flatten_panels(dash["panels"]) if p.get("targets")}

    top_loc_chart = by_title["Top Violating Locations (7 Days)"]
    assert top_loc_chart["type"] == "barchart"
    assert "dw.v_top_violating_locations_7d" in top_loc_chart["targets"][0]["rawSql"]

    top_loc_table = by_title["Location Violation Ranking & Duration (7 Days)"]
    assert top_loc_table["type"] == "table"
    assert "dw.v_top_violating_locations_7d" in top_loc_table["targets"][0]["rawSql"]

    hour_chart = by_title["Violations by Hour WIB & HospitalShift (7 Days)"]
    assert hour_chart["type"] == "barchart"
    hour_sql = hour_chart["targets"][0]["rawSql"]
    assert "hour_wib" in hour_sql
    assert "hospital_shift" in hour_sql
    assert "dw.fact_alert" in hour_sql

    peak_hour_table = by_title["Peak Violation Hours Ranking (7 Days)"]
    assert peak_hour_table["type"] == "table"
    assert "dw.v_violations_by_hour_shift_7d" in peak_hour_table["targets"][0]["rawSql"]

    zone_chart = by_title["Violations by HospitalZone (7 Days)"]
    assert zone_chart["type"] == "barchart"
    zone_sql = zone_chart["targets"][0]["rawSql"]
    assert "zone_id" in zone_sql
    assert "dw.dim_location" in zone_sql
    assert "LEFT JOIN" in zone_sql

    shift_chart = by_title["Violations by HospitalShift (Pagi, Siang, Malam)"]
    assert shift_chart["type"] == "barchart"
    shift_sql = shift_chart["targets"][0]["rawSql"]
    assert "dw.v_violations_by_hour_shift_7d" in shift_sql
    for shift_name in ("'Pagi'", "'Siang'", "'Malam'"):
        assert shift_name in shift_sql

    cause_chart = by_title["ColdChainExcursion by ExcursionCause & HospitalZone (7 Days)"]
    assert cause_chart["type"] == "barchart"
    cause_sql = cause_chart["targets"][0]["rawSql"]
    assert "dw.v_ups_cold_chain_correlation_7d" in cause_sql
    assert "ups_power_event_excursions" in cause_sql
    assert "door_left_open_excursions" in cause_sql
    assert "cooling_drift_excursions" in cause_sql

    ups_corr_table = by_title["UpsUnit & ColdChainExcursion Correlation by HospitalZone (7 Days)"]
    assert ups_corr_table["type"] == "table"
    corr_sql = ups_corr_table["targets"][0]["rawSql"]
    assert "dw.v_ups_cold_chain_correlation_7d" in corr_sql
    for col in (
        "ups_on_battery_readings",
        "ups_on_battery_hours",
        "ups_power_event_excursions",
        "ups_attributed_excursion_pct",
    ):
        assert col in corr_sql


def test_historical_dashboard_dq_audit_and_quarantine_panels() -> None:
    dash = _load_historical_dashboard()
    by_title = {p["title"]: p for p in _flatten_panels(dash["panels"]) if p.get("targets")}

    dq_bar = by_title["DataQualityAnomaly: Injected vs Caught (7 Days)"]
    assert dq_bar["type"] == "barchart"
    dq_bar_sql = dq_bar["targets"][0]["rawSql"]
    assert "dw.v_dq_reconciliation_7d" in dq_bar_sql
    for anomaly_type in ("'null_value'", "'out_of_range'", "'duplicate'", "'inconsistent_format'"):
        assert anomaly_type in dq_bar_sql

    dq_table = by_title["Data Quality Reconciliation by DataQualityAnomaly Type (7 Days)"]
    assert dq_table["type"] == "table"
    dq_table_sql = dq_table["targets"][0]["rawSql"]
    assert "dw.v_dq_reconciliation_7d" in dq_table_sql
    for col in (
        "total_injected",
        "total_caught",
        "total_quarantined",
        "total_normalized",
        "total_deduplicated",
        "detection_rate_pct",
    ):
        assert col in dq_table_sql

    dq_hourly = by_title["Hourly Data Quality: Injected vs Caught Trend (7 Days)"]
    assert dq_hourly["type"] == "timeseries"
    assert dq_hourly["targets"][0]["format"] == "time_series"
    dq_hourly_sql = dq_hourly["targets"][0]["rawSql"]
    assert "dw.fact_dq_report" in dq_hourly_sql
    assert "dw.dim_time" in dq_hourly_sql

    quarantine_table = by_title["Recent QuarantinedReading Audit Log (Latest 50)"]
    assert quarantine_table["type"] == "table"
    q_sql = quarantine_table["targets"][0]["rawSql"]
    assert "dw.dq_quarantine" in q_sql
    for col in ("anomaly_type", "quarantine_detail", "raw_payload"):
        assert col in q_sql


def test_historical_dashboard_valid_dw_references_unique_ids_and_non_overlapping_grid() -> None:
    dw_tables, dw_views = _parse_dw_tables_and_views()
    valid_dw_objects = set(dw_tables.keys()) | dw_views
    known_dw_table_cols = set().union(*dw_tables.values())
    assert {
        "dim_location",
        "dim_time",
        "fact_alert",
        "fact_cold_chain_daily",
        "fact_dq_report",
        "dq_quarantine",
    }.issubset(dw_tables.keys())
    assert {
        "v_top_violating_locations_7d",
        "v_violations_by_hour_shift_7d",
        "v_ups_cold_chain_correlation_7d",
        "v_cold_chain_compliance_7d",
        "v_dq_reconciliation_7d",
    }.issubset(dw_views)

    dash = _load_historical_dashboard()
    panels = _flatten_panels(dash["panels"])

    panel_ids = [p["id"] for p in panels]
    assert len(panel_ids) == len(set(panel_ids)), "Panel IDs must be unique"

    occupied: set[tuple[int, int]] = set()
    for p in panels:
        gp = p["gridPos"]
        assert 0 <= gp["x"] < 24
        assert gp["x"] + gp["w"] <= 24
        for cx in range(gp["x"], gp["x"] + gp["w"]):
            for cy in range(gp["y"], gp["y"] + gp["h"]):
                assert (cx, cy) not in occupied, f"Overlapping gridPos at ({cx}, {cy}) in panel '{p['title']}'"
                occupied.add((cx, cy))

        for target in p.get("targets", []):
            sql = target["rawSql"]
            refs = set(re.findall(r"dw\.([a-zA-Z0-9_]+)", sql))
            assert refs, f"No dw.* reference found in '{p['title']}'"
            unknown = refs - valid_dw_objects
            assert not unknown, f"Unknown dw objects {unknown} in '{p['title']}'"

            # For single-table dw queries (excluding views/CTEs), verify referenced dw table columns exist.
            table_refs = [r for r in refs if r in dw_tables]
            if len(table_refs) == 1 and not any(r in dw_views for r in refs) and "WITH " not in sql:
                valid_cols = dw_tables[table_refs[0]]
                sql_no_aliases = re.sub(r"\bAS\s+\"?[a-zA-Z0-9_]+\"?", "", sql, flags=re.IGNORECASE)
                sql_no_strings = re.sub(r"'[^']*'", "", sql_no_aliases)
                for token in re.findall(r"\b([a-z][a-z0-9_]+)\b", sql_no_strings):
                    if token in known_dw_table_cols:
                        assert token in valid_cols, f"Column '{token}' not in dw.{table_refs[0]}"

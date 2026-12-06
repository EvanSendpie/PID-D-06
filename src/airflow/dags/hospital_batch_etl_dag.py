"""Hourly idempotent Airflow DAG calling the shared `src/etl/` Pandas pipeline (ADR-0008, ADR-0009)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Mapping

from airflow import DAG
from airflow.operators.python import PythonOperator

from src.etl.pipeline import (
    resolve_etl_window,
    stage_1_sync_mysql_dimensions,
    stage_2_extract_and_clean_mongodb,
    stage_3_load_fact_reading_hourly,
    stage_4_load_alerts_and_cold_chain_daily,
    stage_5_load_dq_report_and_quarantine,
)


def _extract_run_key(context: Mapping[str, Any]) -> str:
    dag_run = context.get("dag_run")
    run_id = context.get("run_id") or getattr(dag_run, "run_id", None)
    return str(run_id or "manual_run")


def _task_sync_mysql_dimensions(**context: Any) -> dict[str, Any]:
    dag_run = context.get("dag_run")
    raw_run_type = getattr(dag_run, "run_type", None)
    run_type = str(getattr(raw_run_type, "value", raw_run_type) or "")
    window = resolve_etl_window(
        run_type=run_type,
        data_interval_start=context.get("data_interval_start"),
        data_interval_end=context.get("data_interval_end"),
        logical_date=context.get("logical_date") or getattr(dag_run, "logical_date", None),
        conf=getattr(dag_run, "conf", None),
    )
    return stage_1_sync_mysql_dimensions(window, run_key=_extract_run_key(context))


def _task_extract_and_clean_mongodb(**context: Any) -> dict[str, Any]:
    return stage_2_extract_and_clean_mongodb(run_key=_extract_run_key(context))


def _task_load_fact_reading_hourly(**context: Any) -> dict[str, Any]:
    return stage_3_load_fact_reading_hourly(run_key=_extract_run_key(context))


def _task_load_fact_alert_and_cold_chain_daily(**context: Any) -> dict[str, Any]:
    return stage_4_load_alerts_and_cold_chain_daily(run_key=_extract_run_key(context))


def _task_load_fact_dq_report_and_quarantine(**context: Any) -> dict[str, Any]:
    return stage_5_load_dq_report_and_quarantine(run_key=_extract_run_key(context))


default_args: dict[str, Any] = {
    "owner": "stefanus",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="hospital_batch_etl_dag",
    description=(
        "Idempotent @hourly hospital ETL (MySQL dims -> MongoDB 4-stage DQ -> "
        "fact_reading_hourly -> full-WIB-date fact_alert & fact_cold_chain_daily -> "
        "hourly fact_dq_report & dq_quarantine) with mid-hour manual trigger support."
    ),
    default_args=default_args,
    schedule="@hourly",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["pid-d-06", "hospital", "etl", "cold-chain"],
) as dag:
    sync_mysql_dimensions = PythonOperator(
        task_id="sync_mysql_dimensions",
        python_callable=_task_sync_mysql_dimensions,
    )

    extract_and_clean_mongodb = PythonOperator(
        task_id="extract_and_clean_mongodb",
        python_callable=_task_extract_and_clean_mongodb,
    )

    load_fact_reading_hourly = PythonOperator(
        task_id="load_fact_reading_hourly",
        python_callable=_task_load_fact_reading_hourly,
    )

    load_fact_alert_and_cold_chain_daily = PythonOperator(
        task_id="load_fact_alert_and_cold_chain_daily",
        python_callable=_task_load_fact_alert_and_cold_chain_daily,
    )

    load_fact_dq_report_and_quarantine = PythonOperator(
        task_id="load_fact_dq_report_and_quarantine",
        python_callable=_task_load_fact_dq_report_and_quarantine,
    )

    (
        sync_mysql_dimensions
        >> extract_and_clean_mongodb
        >> load_fact_reading_hourly
        >> load_fact_alert_and_cold_chain_daily
        >> load_fact_dq_report_and_quarantine
    )

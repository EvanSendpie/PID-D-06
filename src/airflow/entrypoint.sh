#!/usr/bin/env bash
set -euo pipefail

export AIRFLOW_HOME="${AIRFLOW_HOME:-/opt/airflow}"

echo "[airflow-entrypoint] Running Airflow metadata DB migration..."
airflow db migrate

ADMIN_USER="${AIRFLOW_ADMIN_USER:-admin}"
ADMIN_PASS="${AIRFLOW_ADMIN_PASSWORD:-hospital_airflow_dev_pass}"
ADMIN_EMAIL="${AIRFLOW_ADMIN_EMAIL:-admin@hospital.local}"

echo "[airflow-entrypoint] Ensuring Airflow admin user '${ADMIN_USER}' exists with configured credentials..."
airflow users create \
  --username "${ADMIN_USER}" \
  --password "${ADMIN_PASS}" \
  --firstname "Hospital" \
  --lastname "Admin" \
  --role Admin \
  --email "${ADMIN_EMAIL}" 2>/dev/null || \
airflow users reset-password \
  --username "${ADMIN_USER}" \
  --password "${ADMIN_PASS}"

echo "[airflow-entrypoint] Removing any stale PID files..."
rm -f "${AIRFLOW_HOME}/airflow-webserver.pid" "${AIRFLOW_HOME}/airflow-scheduler.pid"

# Start scheduler + webserver directly (skip unused triggerer to stay well within memory budget).
echo "[airflow-entrypoint] Starting Airflow scheduler and webserver..."
airflow scheduler &
SCHEDULER_PID=$!

airflow webserver &
WEBSERVER_PID=$!

cleanup() {
  kill -TERM "${SCHEDULER_PID}" "${WEBSERVER_PID}" 2>/dev/null || true
  wait "${SCHEDULER_PID}" "${WEBSERVER_PID}" 2>/dev/null || true
}
trap cleanup INT TERM

wait -n "${SCHEDULER_PID}" "${WEBSERVER_PID}" || true
echo "[airflow-entrypoint] Airflow subprocess exited unexpectedly; shutting down." >&2
cleanup
exit 1

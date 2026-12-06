#!/bin/bash
set -euo pipefail

# ==============================================================================
# PID-D-06: Hospital Energy & Cold-Chain Monitoring
# PostgreSQL Multi-Database Initialization with Isolated Credentials:
#   1. Airflow metadata database (AIRFLOW_DB_NAME / AIRFLOW_DB_USER)
#   2. Data Warehouse & Real-Time Serving database (DW_DB_NAME / DW_DB_USER)
# ==============================================================================

AIRFLOW_DB_NAME="${AIRFLOW_DB_NAME:-airflow}"
AIRFLOW_DB_USER="${AIRFLOW_DB_USER:-airflow_user}"
AIRFLOW_DB_PASSWORD="${AIRFLOW_DB_PASSWORD:-airflow_dev_pass}"

DW_DB_NAME="${DW_DB_NAME:-hospital_dw}"
DW_DB_USER="${DW_DB_USER:-hospital_dw_user}"
DW_DB_PASSWORD="${DW_DB_PASSWORD:-hospital_dw_dev_pass}"

DDL_DIR="/opt/hospital/sql/postgres"

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "postgres" \
  -v airflow_db="$AIRFLOW_DB_NAME" \
  -v airflow_user="$AIRFLOW_DB_USER" \
  -v airflow_pass="$AIRFLOW_DB_PASSWORD" \
  -v dw_db="$DW_DB_NAME" \
  -v dw_user="$DW_DB_USER" \
  -v dw_pass="$DW_DB_PASSWORD" <<'EOSQL'
SELECT format('CREATE ROLE %I WITH LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE', :'airflow_user', :'airflow_pass')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'airflow_user') \gexec

SELECT format('CREATE ROLE %I WITH LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE', :'dw_user', :'dw_pass')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'dw_user') \gexec

SELECT format('CREATE DATABASE %I OWNER %I ENCODING ''UTF8''', :'airflow_db', :'airflow_user')
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'airflow_db') \gexec

SELECT format('CREATE DATABASE %I OWNER %I ENCODING ''UTF8''', :'dw_db', :'dw_user')
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'dw_db') \gexec

SELECT format('REVOKE ALL ON DATABASE %I FROM PUBLIC', :'airflow_db') \gexec
SELECT format('GRANT ALL PRIVILEGES ON DATABASE %I TO %I', :'airflow_db', :'airflow_user') \gexec

SELECT format('REVOKE ALL ON DATABASE %I FROM PUBLIC', :'dw_db') \gexec
SELECT format('GRANT ALL PRIVILEGES ON DATABASE %I TO %I', :'dw_db', :'dw_user') \gexec
EOSQL

# Restrict default public schema creation on airflow DB to airflow_user
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$AIRFLOW_DB_NAME" \
  -v airflow_user="$AIRFLOW_DB_USER" <<'EOSQL'
SELECT format('ALTER SCHEMA public OWNER TO %I', :'airflow_user') \gexec
GRANT ALL ON SCHEMA public TO CURRENT_USER;
EOSQL

# Initialize schemas `serving` and `dw` inside hospital_dw owned by DW_DB_USER
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$DW_DB_NAME" \
  -v dw_user="$DW_DB_USER" <<'EOSQL'
SELECT format('ALTER SCHEMA public OWNER TO %I', :'dw_user') \gexec
CREATE SCHEMA IF NOT EXISTS serving;
CREATE SCHEMA IF NOT EXISTS dw;
SELECT format('ALTER SCHEMA serving OWNER TO %I', :'dw_user') \gexec
SELECT format('ALTER SCHEMA dw OWNER TO %I', :'dw_user') \gexec
REVOKE ALL ON SCHEMA serving FROM PUBLIC;
REVOKE ALL ON SCHEMA dw FROM PUBLIC;
SELECT format('GRANT ALL ON SCHEMA serving TO %I', :'dw_user') \gexec
SELECT format('GRANT ALL ON SCHEMA dw TO %I', :'dw_user') \gexec
EOSQL

# Execute dual-schema DDL as DW_DB_USER so all tables/sequences belong to DW_DB_USER
PGPASSWORD="$DW_DB_PASSWORD" psql -v ON_ERROR_STOP=1 --username "$DW_DB_USER" --dbname "$DW_DB_NAME" \
  -f "${DDL_DIR}/02_serving_schema.sql"

PGPASSWORD="$DW_DB_PASSWORD" psql -v ON_ERROR_STOP=1 --username "$DW_DB_USER" --dbname "$DW_DB_NAME" \
  -f "${DDL_DIR}/03_dw_schema.sql"

PGPASSWORD="$DW_DB_PASSWORD" psql -v ON_ERROR_STOP=1 --username "$DW_DB_USER" --dbname "$DW_DB_NAME" \
  -f "${DDL_DIR}/04_analytics_views.sql"

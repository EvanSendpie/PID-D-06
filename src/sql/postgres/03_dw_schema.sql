-- ==============================================================================
-- PID-D-06: Hospital Energy & Cold-Chain Monitoring
-- PostgreSQL Star Schema (`dw`) & Quarantine Audit in database `hospital_dw`
-- Populated idempotently via UPSERT by shared `src/etl/` (init-backfill & Airflow).
-- ==============================================================================

CREATE SCHEMA IF NOT EXISTS dw;

-- ------------------------------------------------------------------------------
-- DIMENSIONS (4 tables)
-- ------------------------------------------------------------------------------

-- 1. dim_device
CREATE TABLE IF NOT EXISTS dw.dim_device (
    device_key    SERIAL NOT NULL,
    device_id     VARCHAR(32) NOT NULL,
    device_name   VARCHAR(120) NOT NULL,
    device_type   VARCHAR(32) NOT NULL,
    zone_id       VARCHAR(32) NOT NULL,
    location_id   VARCHAR(32) NOT NULL,
    ups_device_id VARCHAR(32) NULL,
    is_active     BOOLEAN NOT NULL DEFAULT TRUE,
    installed_at  DATE NULL,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_dim_device PRIMARY KEY (device_key),
    CONSTRAINT uq_dim_device_id UNIQUE (device_id),
    CONSTRAINT chk_dim_device_type
        CHECK (device_type IN ('critical_room', 'medicine_fridge', 'ups_unit'))
);

-- 2. dim_location
CREATE TABLE IF NOT EXISTS dw.dim_location (
    location_key  SERIAL NOT NULL,
    location_id   VARCHAR(32) NOT NULL,
    location_name VARCHAR(120) NOT NULL,
    location_type VARCHAR(32) NOT NULL,
    zone_id       VARCHAR(32) NOT NULL,
    zone_name     VARCHAR(100) NOT NULL,
    floor_number  SMALLINT NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_dim_location PRIMARY KEY (location_key),
    CONSTRAINT uq_dim_location_id UNIQUE (location_id),
    CONSTRAINT chk_dim_location_type
        CHECK (location_type IN ('critical_room', 'cold_storage', 'ups_bay')),
    CONSTRAINT chk_dim_location_floor
        CHECK (floor_number >= 1)
);

CREATE INDEX IF NOT EXISTS idx_dim_location_zone
    ON dw.dim_location (zone_id);

-- 3. dim_time (Hourly WIB grain + HospitalShift: Pagi 07-13, Siang 14-20, Malam 21-06)
CREATE TABLE IF NOT EXISTS dw.dim_time (
    time_key       INTEGER NOT NULL, -- YYYYMMDDHH in Asia/Jakarta (WIB)
    hour_start_utc TIMESTAMPTZ NOT NULL,
    hour_start_wib TIMESTAMP NOT NULL,
    date_wib       DATE NOT NULL,
    year_wib       SMALLINT NOT NULL,
    month_wib      SMALLINT NOT NULL,
    day_wib        SMALLINT NOT NULL,
    hour_wib       SMALLINT NOT NULL,
    day_of_week    SMALLINT NOT NULL, -- 0=Monday .. 6=Sunday
    day_name       VARCHAR(16) NOT NULL,
    is_weekend     BOOLEAN NOT NULL,
    hospital_shift VARCHAR(16) NOT NULL,
    CONSTRAINT pk_dim_time PRIMARY KEY (time_key),
    CONSTRAINT uq_dim_time_hour_utc UNIQUE (hour_start_utc),
    CONSTRAINT uq_dim_time_hour_wib UNIQUE (hour_start_wib),
    CONSTRAINT chk_dim_time_hour_wib CHECK (hour_wib BETWEEN 0 AND 23),
    CONSTRAINT chk_dim_time_dow CHECK (day_of_week BETWEEN 0 AND 6),
    CONSTRAINT chk_dim_time_shift CHECK (hospital_shift IN ('Pagi', 'Siang', 'Malam'))
);

CREATE INDEX IF NOT EXISTS idx_dim_time_date_hour
    ON dw.dim_time (date_wib, hour_wib);

CREATE INDEX IF NOT EXISTS idx_dim_time_shift
    ON dw.dim_time (hospital_shift);

-- 4. dim_alert_type
CREATE TABLE IF NOT EXISTS dw.dim_alert_type (
    alert_type_key   SERIAL NOT NULL,
    alert_code       VARCHAR(64) NOT NULL,
    device_type      VARCHAR(32) NOT NULL,
    metric_name      VARCHAR(64) NOT NULL,
    default_severity VARCHAR(16) NOT NULL,
    description      VARCHAR(255) NOT NULL,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_dim_alert_type PRIMARY KEY (alert_type_key),
    CONSTRAINT uq_dim_alert_type_code UNIQUE (alert_code),
    CONSTRAINT chk_dim_alert_type_device
        CHECK (device_type IN ('critical_room', 'medicine_fridge', 'ups_unit')),
    CONSTRAINT chk_dim_alert_type_severity
        CHECK (default_severity IN ('MINOR', 'WARNING', 'CRITICAL', 'DURATION_BASED'))
);

-- ------------------------------------------------------------------------------
-- FACTS (4 tables)
-- ------------------------------------------------------------------------------

-- 1. fact_reading_hourly
CREATE TABLE IF NOT EXISTS dw.fact_reading_hourly (
    reading_hourly_key     BIGSERIAL NOT NULL,
    time_key               INTEGER NOT NULL,
    device_key             INTEGER NOT NULL,
    location_key           INTEGER NOT NULL,
    reading_count          INTEGER NOT NULL DEFAULT 0,
    valid_count            INTEGER NOT NULL DEFAULT 0,
    avg_temp_c             DOUBLE PRECISION NULL,
    min_temp_c             DOUBLE PRECISION NULL,
    max_temp_c             DOUBLE PRECISION NULL,
    avg_humidity_pct       DOUBLE PRECISION NULL,
    min_humidity_pct       DOUBLE PRECISION NULL,
    max_humidity_pct       DOUBLE PRECISION NULL,
    avg_pressure_pa        DOUBLE PRECISION NULL,
    min_pressure_pa        DOUBLE PRECISION NULL,
    max_pressure_pa        DOUBLE PRECISION NULL,
    avg_load_pct           DOUBLE PRECISION NULL,
    max_load_pct           DOUBLE PRECISION NULL,
    avg_battery_pct        DOUBLE PRECISION NULL,
    min_battery_pct        DOUBLE PRECISION NULL,
    on_battery_readings    INTEGER NOT NULL DEFAULT 0,
    door_open_readings     INTEGER NOT NULL DEFAULT 0,
    out_of_normal_readings INTEGER NOT NULL DEFAULT 0,
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_fact_reading_hourly PRIMARY KEY (reading_hourly_key),
    CONSTRAINT uq_fact_reading_hourly_nat UNIQUE (time_key, device_key),
    CONSTRAINT fk_fact_reading_time
        FOREIGN KEY (time_key) REFERENCES dw.dim_time (time_key),
    CONSTRAINT fk_fact_reading_device
        FOREIGN KEY (device_key) REFERENCES dw.dim_device (device_key),
    CONSTRAINT fk_fact_reading_location
        FOREIGN KEY (location_key) REFERENCES dw.dim_location (location_key)
);

CREATE INDEX IF NOT EXISTS idx_fact_reading_hourly_device
    ON dw.fact_reading_hourly (device_key, time_key);

CREATE INDEX IF NOT EXISTS idx_fact_reading_hourly_location
    ON dw.fact_reading_hourly (location_key, time_key);

-- 2. fact_alert
CREATE TABLE IF NOT EXISTS dw.fact_alert (
    alert_fact_key          BIGSERIAL NOT NULL,
    alert_dedup_key         VARCHAR(128) NOT NULL,
    time_key                INTEGER NOT NULL,
    device_key              INTEGER NOT NULL,
    location_key            INTEGER NOT NULL,
    alert_type_key          INTEGER NOT NULL,
    date_wib                DATE NOT NULL,
    severity                VARCHAR(16) NOT NULL,
    status                  VARCHAR(16) NOT NULL,
    excursion_cause         VARCHAR(32) NULL,
    started_at              TIMESTAMPTZ NOT NULL,
    ended_at                TIMESTAMPTZ NULL,
    duration_sec            DOUBLE PRECISION NOT NULL DEFAULT 0,
    peak_value              DOUBLE PRECISION NULL,
    min_value               DOUBLE PRECISION NULL,
    is_cold_chain_excursion BOOLEAN NOT NULL DEFAULT FALSE,
    ups_correlated          BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_fact_alert PRIMARY KEY (alert_fact_key),
    CONSTRAINT uq_fact_alert_dedup_key UNIQUE (alert_dedup_key),
    CONSTRAINT uq_fact_alert_natural UNIQUE (device_key, alert_type_key, started_at),
    CONSTRAINT fk_fact_alert_time
        FOREIGN KEY (time_key) REFERENCES dw.dim_time (time_key),
    CONSTRAINT fk_fact_alert_device
        FOREIGN KEY (device_key) REFERENCES dw.dim_device (device_key),
    CONSTRAINT fk_fact_alert_location
        FOREIGN KEY (location_key) REFERENCES dw.dim_location (location_key),
    CONSTRAINT fk_fact_alert_type
        FOREIGN KEY (alert_type_key) REFERENCES dw.dim_alert_type (alert_type_key),
    CONSTRAINT chk_fact_alert_severity
        CHECK (severity IN ('MINOR', 'WARNING', 'CRITICAL')),
    CONSTRAINT chk_fact_alert_status
        CHECK (status IN ('ACTIVE', 'ESCALATED', 'RESOLVED')),
    CONSTRAINT chk_fact_alert_cause
        CHECK (excursion_cause IS NULL OR excursion_cause IN ('UPS_POWER_EVENT', 'DOOR_LEFT_OPEN', 'COOLING_DRIFT'))
);

CREATE INDEX IF NOT EXISTS idx_fact_alert_date_wib
    ON dw.fact_alert (date_wib);

CREATE INDEX IF NOT EXISTS idx_fact_alert_time
    ON dw.fact_alert (time_key);

CREATE INDEX IF NOT EXISTS idx_fact_alert_location
    ON dw.fact_alert (location_key, date_wib);

-- 3. fact_cold_chain_daily
CREATE TABLE IF NOT EXISTS dw.fact_cold_chain_daily (
    cold_chain_daily_key  BIGSERIAL NOT NULL,
    date_wib              DATE NOT NULL,
    device_key            INTEGER NOT NULL,
    location_key          INTEGER NOT NULL,
    observed_sec          DOUBLE PRECISION NOT NULL DEFAULT 86400,
    excursion_sec         DOUBLE PRECISION NOT NULL DEFAULT 0,
    compliant_sec         DOUBLE PRECISION NOT NULL DEFAULT 86400,
    compliance_rate_pct   NUMERIC(6, 2) NOT NULL,
    excursion_count       INTEGER NOT NULL DEFAULT 0,
    minor_count           INTEGER NOT NULL DEFAULT 0,
    warning_count         INTEGER NOT NULL DEFAULT 0,
    critical_count        INTEGER NOT NULL DEFAULT 0,
    ups_power_event_count INTEGER NOT NULL DEFAULT 0,
    door_left_open_count  INTEGER NOT NULL DEFAULT 0,
    cooling_drift_count   INTEGER NOT NULL DEFAULT 0,
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_fact_cold_chain_daily PRIMARY KEY (cold_chain_daily_key),
    CONSTRAINT uq_fact_cold_chain_daily_nat UNIQUE (date_wib, device_key),
    CONSTRAINT fk_fact_cold_chain_device
        FOREIGN KEY (device_key) REFERENCES dw.dim_device (device_key),
    CONSTRAINT fk_fact_cold_chain_location
        FOREIGN KEY (location_key) REFERENCES dw.dim_location (location_key),
    CONSTRAINT chk_fact_cold_chain_compliance_pct
        CHECK (compliance_rate_pct >= 0 AND compliance_rate_pct <= 100),
    CONSTRAINT chk_fact_cold_chain_durations
        CHECK (observed_sec >= 0 AND excursion_sec >= 0 AND compliant_sec >= 0)
);

CREATE INDEX IF NOT EXISTS idx_fact_cold_chain_daily_date
    ON dw.fact_cold_chain_daily (date_wib);

-- 4. fact_dq_report (Hourly grain per ADR-0009: idempotent re-run / manual trigger)
CREATE TABLE IF NOT EXISTS dw.fact_dq_report (
    dq_report_key      BIGSERIAL NOT NULL,
    time_key           INTEGER NOT NULL,
    anomaly_type       VARCHAR(32) NOT NULL,
    total_raw_readings INTEGER NOT NULL DEFAULT 0,
    injected_count     INTEGER NOT NULL DEFAULT 0,
    caught_count       INTEGER NOT NULL DEFAULT 0,
    quarantined_count  INTEGER NOT NULL DEFAULT 0,
    normalized_count   INTEGER NOT NULL DEFAULT 0,
    deduplicated_count INTEGER NOT NULL DEFAULT 0,
    detection_rate_pct NUMERIC(6, 2) NOT NULL DEFAULT 0,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_fact_dq_report PRIMARY KEY (dq_report_key),
    CONSTRAINT uq_fact_dq_report_nat UNIQUE (time_key, anomaly_type),
    CONSTRAINT fk_fact_dq_report_time
        FOREIGN KEY (time_key) REFERENCES dw.dim_time (time_key),
    CONSTRAINT chk_fact_dq_report_type
        CHECK (anomaly_type IN ('null_value', 'out_of_range', 'duplicate', 'inconsistent_format'))
);

CREATE INDEX IF NOT EXISTS idx_fact_dq_report_type
    ON dw.fact_dq_report (anomaly_type);

-- ------------------------------------------------------------------------------
-- AUDIT TABLE: QuarantinedReading (`dw.dq_quarantine`)
-- ------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.dq_quarantine (
    quarantine_key   BIGSERIAL NOT NULL,
    quarantine_uid   VARCHAR(128) NOT NULL,
    time_key         INTEGER NULL,
    device_id        VARCHAR(32) NULL,
    device_type      VARCHAR(32) NULL,
    location_id      VARCHAR(32) NULL,
    event_ts         TIMESTAMPTZ NULL,
    raw_timestamp    TEXT NULL,
    anomaly_type      VARCHAR(32) NOT NULL,
    quarantine_detail TEXT NOT NULL,
    raw_payload       JSONB NOT NULL,
    source_pipeline  VARCHAR(32) NOT NULL DEFAULT 'batch_etl',
    quarantined_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_dq_quarantine PRIMARY KEY (quarantine_key),
    CONSTRAINT uq_dq_quarantine_uid UNIQUE (quarantine_uid),
    CONSTRAINT fk_dq_quarantine_time
        FOREIGN KEY (time_key) REFERENCES dw.dim_time (time_key),
    CONSTRAINT chk_dq_quarantine_anomaly_type
        CHECK (anomaly_type IN ('null_value', 'out_of_range')),
    CONSTRAINT chk_dq_quarantine_source
        CHECK (source_pipeline IN ('batch_etl', 'spark_streaming'))
);

CREATE INDEX IF NOT EXISTS idx_dq_quarantine_time
    ON dw.dq_quarantine (time_key);

CREATE INDEX IF NOT EXISTS idx_dq_quarantine_type
    ON dw.dq_quarantine (anomaly_type);

CREATE INDEX IF NOT EXISTS idx_dq_quarantine_device
    ON dw.dq_quarantine (device_id);

-- ==============================================================================
-- PID-D-1B: Hospital Energy & Cold-Chain Monitoring
-- PostgreSQL Real-Time Serving Schema (`serving`) in database `hospital_dw`
-- Written by Spark Structured Streaming via foreachBatch UPSERT; read by Grafana.
-- ==============================================================================

CREATE SCHEMA IF NOT EXISTS serving;

-- ------------------------------------------------------------------------------
-- 1. 1-Minute Windowed Aggregates per (Location, device_type)
--    Never mixes CriticalRoom (20-24 C) with MedicineFridge (2-8 C).
-- ------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS serving.rt_window_1m (
    window_start     TIMESTAMPTZ NOT NULL,
    window_end       TIMESTAMPTZ NOT NULL,
    location_id      VARCHAR(32) NOT NULL,
    device_type      VARCHAR(32) NOT NULL,
    zone_id          VARCHAR(32) NOT NULL,
    reading_count    BIGINT NOT NULL DEFAULT 0,
    avg_temp_c       DOUBLE PRECISION NULL,
    min_temp_c       DOUBLE PRECISION NULL,
    max_temp_c       DOUBLE PRECISION NULL,
    avg_humidity_pct DOUBLE PRECISION NULL,
    avg_pressure_pa  DOUBLE PRECISION NULL,
    min_pressure_pa  DOUBLE PRECISION NULL,
    avg_load_pct     DOUBLE PRECISION NULL,
    max_load_pct     DOUBLE PRECISION NULL,
    avg_battery_pct  DOUBLE PRECISION NULL,
    min_battery_pct  DOUBLE PRECISION NULL,
    on_battery_count BIGINT NOT NULL DEFAULT 0,
    door_open_count  BIGINT NOT NULL DEFAULT 0,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_rt_window_1m PRIMARY KEY (window_start, location_id, device_type),
    CONSTRAINT chk_rt_window_1m_device_type
        CHECK (device_type IN ('critical_room', 'medicine_fridge', 'ups_unit')),
    CONSTRAINT chk_rt_window_1m_bounds
        CHECK (window_end > window_start)
);

CREATE INDEX IF NOT EXISTS idx_rt_window_1m_end
    ON serving.rt_window_1m (window_end DESC);

CREATE INDEX IF NOT EXISTS idx_rt_window_1m_type_start
    ON serving.rt_window_1m (device_type, window_start DESC);

-- ------------------------------------------------------------------------------
-- 2. 15-Minute Windowed Aggregates per (Location, device_type)
-- ------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS serving.rt_window_15m (
    window_start     TIMESTAMPTZ NOT NULL,
    window_end       TIMESTAMPTZ NOT NULL,
    location_id      VARCHAR(32) NOT NULL,
    device_type      VARCHAR(32) NOT NULL,
    zone_id          VARCHAR(32) NOT NULL,
    reading_count    BIGINT NOT NULL DEFAULT 0,
    avg_temp_c       DOUBLE PRECISION NULL,
    min_temp_c       DOUBLE PRECISION NULL,
    max_temp_c       DOUBLE PRECISION NULL,
    avg_humidity_pct DOUBLE PRECISION NULL,
    avg_pressure_pa  DOUBLE PRECISION NULL,
    min_pressure_pa  DOUBLE PRECISION NULL,
    avg_load_pct     DOUBLE PRECISION NULL,
    max_load_pct     DOUBLE PRECISION NULL,
    avg_battery_pct  DOUBLE PRECISION NULL,
    min_battery_pct  DOUBLE PRECISION NULL,
    on_battery_count BIGINT NOT NULL DEFAULT 0,
    door_open_count  BIGINT NOT NULL DEFAULT 0,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_rt_window_15m PRIMARY KEY (window_start, location_id, device_type),
    CONSTRAINT chk_rt_window_15m_device_type
        CHECK (device_type IN ('critical_room', 'medicine_fridge', 'ups_unit')),
    CONSTRAINT chk_rt_window_15m_bounds
        CHECK (window_end > window_start)
);

CREATE INDEX IF NOT EXISTS idx_rt_window_15m_end
    ON serving.rt_window_15m (window_end DESC);

CREATE INDEX IF NOT EXISTS idx_rt_window_15m_type_start
    ON serving.rt_window_15m (device_type, window_start DESC);

-- ------------------------------------------------------------------------------
-- 3. Latest Valid Telemetry State per Device (20 Devices)
-- ------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS serving.rt_device_latest (
    device_id     VARCHAR(32) NOT NULL,
    device_name   VARCHAR(120) NOT NULL,
    device_type   VARCHAR(32) NOT NULL,
    zone_id       VARCHAR(32) NOT NULL,
    location_id   VARCHAR(32) NOT NULL,
    last_event_ts TIMESTAMPTZ NOT NULL,
    temp_c        DOUBLE PRECISION NULL,
    humidity_pct  DOUBLE PRECISION NULL,
    pressure_pa   DOUBLE PRECISION NULL,
    door_open     BOOLEAN NULL,
    load_pct      DOUBLE PRECISION NULL,
    battery_pct   DOUBLE PRECISION NULL,
    on_battery    BOOLEAN NULL,
    health_status VARCHAR(16) NOT NULL DEFAULT 'NORMAL',
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_rt_device_latest PRIMARY KEY (device_id),
    CONSTRAINT chk_rt_device_latest_type
        CHECK (device_type IN ('critical_room', 'medicine_fridge', 'ups_unit')),
    CONSTRAINT chk_rt_device_latest_health
        CHECK (health_status IN ('NORMAL', 'MINOR', 'WARNING', 'CRITICAL'))
);

CREATE INDEX IF NOT EXISTS idx_rt_device_latest_zone_type
    ON serving.rt_device_latest (zone_id, device_type);

-- ------------------------------------------------------------------------------
-- 4. Persistent Stateful ColdChainExcursion State per MedicineFridge (ADR-0006)
--    Survives Spark container restarts; updated atomically in foreachBatch.
-- ------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS serving.rt_excursion_state (
    device_id              VARCHAR(32) NOT NULL,
    zone_id                VARCHAR(32) NOT NULL,
    location_id            VARCHAR(32) NOT NULL,
    state                  VARCHAR(16) NOT NULL DEFAULT 'NORMAL',
    excursion_id           VARCHAR(128) NULL,
    started_at             TIMESTAMPTZ NULL,
    last_excursion_ts      TIMESTAMPTZ NULL,
    recovery_started_ts    TIMESTAMPTZ NULL,
    last_event_ts          TIMESTAMPTZ NULL,
    duration_sec           DOUBLE PRECISION NOT NULL DEFAULT 0,
    severity               VARCHAR(16) NULL,
    cause                  VARCHAR(32) NULL,
    peak_temp_c            DOUBLE PRECISION NULL,
    min_temp_c             DOUBLE PRECISION NULL,
    last_temp_c            DOUBLE PRECISION NULL,
    last_door_open         BOOLEAN NULL,
    alert_emitted_severity VARCHAR(16) NULL,
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_rt_excursion_state PRIMARY KEY (device_id),
    CONSTRAINT chk_rt_excursion_state_status
        CHECK (state IN ('NORMAL', 'EXCURSION', 'RECOVERING')),
    CONSTRAINT chk_rt_excursion_state_severity
        CHECK (severity IS NULL OR severity IN ('MINOR', 'WARNING', 'CRITICAL')),
    CONSTRAINT chk_rt_excursion_state_cause
        CHECK (cause IS NULL OR cause IN ('UPS_POWER_EVENT', 'DOOR_LEFT_OPEN', 'COOLING_DRIFT')),
    CONSTRAINT chk_rt_excursion_state_emitted_sev
        CHECK (alert_emitted_severity IS NULL OR alert_emitted_severity IN ('WARNING', 'CRITICAL'))
);

-- ------------------------------------------------------------------------------
-- 5. Deduplicated OperationalAlert Table (MedicineFridge, CriticalRoom, UpsUnit)
--    Unique constraints on alert_dedup_key and (device_id, alert_code, started_at)
--    guarantee zero duplicate rows under Spark foreachBatch UPSERT.
-- ------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS serving.rt_active_alerts (
    alert_id        BIGSERIAL NOT NULL,
    alert_dedup_key VARCHAR(128) NOT NULL,
    device_id       VARCHAR(32) NOT NULL,
    device_name     VARCHAR(120) NOT NULL,
    device_type     VARCHAR(32) NOT NULL,
    zone_id         VARCHAR(32) NOT NULL,
    location_id     VARCHAR(32) NOT NULL,
    location_name   VARCHAR(120) NOT NULL,
    alert_code      VARCHAR(64) NOT NULL,
    severity        VARCHAR(16) NOT NULL,
    status          VARCHAR(16) NOT NULL DEFAULT 'ACTIVE',
    last_transition VARCHAR(16) NOT NULL DEFAULT 'OPENED',
    excursion_cause VARCHAR(32) NULL,
    metric_name     VARCHAR(64) NOT NULL,
    current_value   DOUBLE PRECISION NULL,
    threshold_value DOUBLE PRECISION NULL,
    started_at      TIMESTAMPTZ NOT NULL,
    escalated_at    TIMESTAMPTZ NULL,
    last_seen_at    TIMESTAMPTZ NOT NULL,
    resolved_at     TIMESTAMPTZ NULL,
    duration_sec    DOUBLE PRECISION NOT NULL DEFAULT 0,
    message         TEXT NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_rt_active_alerts PRIMARY KEY (alert_id),
    CONSTRAINT uq_rt_active_alerts_dedup_key UNIQUE (alert_dedup_key),
    CONSTRAINT uq_rt_active_alerts_natural UNIQUE (device_id, alert_code, started_at),
    CONSTRAINT chk_rt_active_alerts_device_type
        CHECK (device_type IN ('critical_room', 'medicine_fridge', 'ups_unit')),
    CONSTRAINT chk_rt_active_alerts_severity
        CHECK (severity IN ('WARNING', 'CRITICAL')),
    CONSTRAINT chk_rt_active_alerts_status
        CHECK (status IN ('ACTIVE', 'ESCALATED', 'RESOLVED')),
    CONSTRAINT chk_rt_active_alerts_transition
        CHECK (last_transition IN ('OPENED', 'ESCALATED', 'RESOLVED')),
    CONSTRAINT chk_rt_active_alerts_cause
        CHECK (excursion_cause IS NULL OR excursion_cause IN ('UPS_POWER_EVENT', 'DOOR_LEFT_OPEN', 'COOLING_DRIFT'))
);

CREATE INDEX IF NOT EXISTS idx_rt_active_alerts_status_sev
    ON serving.rt_active_alerts (status, severity);

CREATE INDEX IF NOT EXISTS idx_rt_active_alerts_device_status
    ON serving.rt_active_alerts (device_id, status);

CREATE INDEX IF NOT EXISTS idx_rt_active_alerts_resolved_at
    ON serving.rt_active_alerts (resolved_at DESC);

-- ==============================================================================
-- PID-D-06: Hospital Energy & Cold-Chain Monitoring
-- MySQL Master Data Schema (HospitalZone, Location, 20 Devices, Dual Thresholds)
-- ==============================================================================

SET NAMES utf8mb4;

CREATE TABLE IF NOT EXISTS hospital_zones (
    zone_id VARCHAR(32) NOT NULL,
    zone_name VARCHAR(100) NOT NULL,
    floor_number TINYINT UNSIGNED NOT NULL,
    description VARCHAR(255) NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (zone_id),
    CONSTRAINT chk_hospital_zones_floor CHECK (floor_number >= 1)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS locations (
    location_id VARCHAR(32) NOT NULL,
    zone_id VARCHAR(32) NOT NULL,
    location_name VARCHAR(120) NOT NULL,
    location_type VARCHAR(32) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (location_id),
    UNIQUE KEY uq_locations_id_zone (location_id, zone_id),
    KEY idx_locations_zone (zone_id),
    CONSTRAINT fk_locations_zone
        FOREIGN KEY (zone_id) REFERENCES hospital_zones (zone_id)
        ON UPDATE RESTRICT
        ON DELETE RESTRICT,
    CONSTRAINT chk_locations_type
        CHECK (location_type IN ('critical_room', 'cold_storage', 'ups_bay'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS devices (
    device_id VARCHAR(32) NOT NULL,
    device_name VARCHAR(120) NOT NULL,
    device_type VARCHAR(32) NOT NULL,
    zone_id VARCHAR(32) NOT NULL,
    location_id VARCHAR(32) NOT NULL,
    ups_device_id VARCHAR(32) NULL,
    -- Enforces at most one UpsUnit per HospitalZone (NULLs allowed for non-UPS rows).
    ups_only_zone VARCHAR(32) GENERATED ALWAYS AS (
        CASE WHEN device_type = 'ups_unit' THEN zone_id ELSE NULL END
    ) STORED,
    -- Enforces via fk_devices_ups_zone that ups_device_id can only reference a device with device_type='ups_unit'.
    ups_target_type VARCHAR(32) GENERATED ALWAYS AS (
        CASE WHEN ups_device_id IS NOT NULL THEN 'ups_unit' ELSE NULL END
    ) STORED,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    installed_at DATE NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (device_id),
    UNIQUE KEY uq_devices_id_zone_type (device_id, zone_id, device_type),
    UNIQUE KEY uq_devices_location (location_id),
    UNIQUE KEY uq_devices_one_ups_per_zone (ups_only_zone),
    KEY idx_devices_type (device_type),
    KEY idx_devices_ups (ups_device_id),
    CONSTRAINT fk_devices_location_zone
        FOREIGN KEY (location_id, zone_id) REFERENCES locations (location_id, zone_id)
        ON UPDATE RESTRICT
        ON DELETE RESTRICT,
    CONSTRAINT fk_devices_ups_zone
        FOREIGN KEY (ups_device_id, zone_id, ups_target_type)
        REFERENCES devices (device_id, zone_id, device_type)
        ON UPDATE RESTRICT
        ON DELETE RESTRICT,
    CONSTRAINT chk_devices_type
        CHECK (device_type IN ('critical_room', 'medicine_fridge', 'ups_unit')),
    CONSTRAINT chk_devices_ups_assigned
        CHECK (
            (device_type = 'ups_unit' AND ups_device_id IS NULL)
            OR (device_type <> 'ups_unit' AND ups_device_id IS NOT NULL)
        )
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Dual-threshold catalog explicitly separating:
--   1. Physical plausibility bounds (physical_min..physical_max, inclusive) for 4-stage DQ quarantine
--   2. Operational normal bounds (normal_min..normal_max with explicit inclusivity) & excursion durations
CREATE TABLE IF NOT EXISTS device_thresholds (
    threshold_id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    device_type VARCHAR(32) NOT NULL,
    metric_name VARCHAR(64) NOT NULL,
    metric_kind VARCHAR(16) NOT NULL,
    unit VARCHAR(16) NOT NULL,
    physical_min DECIMAL(10, 2) NOT NULL,
    physical_max DECIMAL(10, 2) NOT NULL,
    normal_min DECIMAL(10, 2) NULL,
    normal_min_inclusive BOOLEAN NOT NULL DEFAULT TRUE,
    normal_max DECIMAL(10, 2) NULL,
    normal_max_inclusive BOOLEAN NOT NULL DEFAULT TRUE,
    warning_duration_sec INT UNSIGNED NOT NULL DEFAULT 0,
    critical_duration_sec INT UNSIGNED NOT NULL DEFAULT 0,
    recovery_grace_sec INT UNSIGNED NOT NULL DEFAULT 0,
    description VARCHAR(255) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (threshold_id),
    UNIQUE KEY uq_device_thresholds_type_metric (device_type, metric_name),
    CONSTRAINT chk_thresholds_device_type
        CHECK (device_type IN ('critical_room', 'medicine_fridge', 'ups_unit')),
    CONSTRAINT chk_thresholds_metric_kind
        CHECK (metric_kind IN ('numeric', 'boolean')),
    CONSTRAINT chk_thresholds_physical_range
        CHECK (physical_min <= physical_max),
    CONSTRAINT chk_thresholds_normal_within_physical
        CHECK (
            (normal_min IS NULL OR normal_min >= physical_min)
            AND (normal_max IS NULL OR normal_max <= physical_max)
            AND (normal_min IS NULL OR normal_max IS NULL OR normal_min <= normal_max)
        ),
    CONSTRAINT chk_thresholds_duration_order
        CHECK (critical_duration_sec = 0 OR critical_duration_sec >= warning_duration_sec)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Declarative alert evaluation rules for dynamic 30s threshold reloading.
CREATE TABLE IF NOT EXISTS operational_alert_rules (
    rule_code VARCHAR(64) NOT NULL,
    device_type VARCHAR(32) NOT NULL,
    metric_name VARCHAR(64) NOT NULL,
    severity VARCHAR(16) NOT NULL,
    comparison_op VARCHAR(16) NOT NULL,
    threshold_value DECIMAL(10, 2) NULL,
    companion_metric VARCHAR(64) NULL,
    companion_op VARCHAR(16) NULL,
    companion_threshold DECIMAL(10, 2) NULL,
    evaluation_priority TINYINT UNSIGNED NOT NULL,
    description VARCHAR(255) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (rule_code),
    KEY idx_alert_rules_device_priority (device_type, evaluation_priority),
    CONSTRAINT fk_alert_rules_metric
        FOREIGN KEY (device_type, metric_name)
        REFERENCES device_thresholds (device_type, metric_name)
        ON UPDATE RESTRICT
        ON DELETE RESTRICT,
    CONSTRAINT fk_alert_rules_companion_metric
        FOREIGN KEY (device_type, companion_metric)
        REFERENCES device_thresholds (device_type, metric_name)
        ON UPDATE RESTRICT
        ON DELETE RESTRICT,
    CONSTRAINT chk_alert_rules_severity
        CHECK (severity IN ('WARNING', 'CRITICAL', 'DURATION_BASED')),
    CONSTRAINT chk_alert_rules_op
        CHECK (comparison_op IN ('OUTSIDE_NORMAL', 'LT', 'LE', 'GT', 'GE', 'EQ_TRUE')),
    CONSTRAINT chk_alert_rules_companion_op
        CHECK (companion_op IS NULL OR companion_op IN ('LT', 'LE', 'GT', 'GE', 'EQ_TRUE', 'EQ_FALSE')),
    CONSTRAINT chk_alert_rules_companion_complete
        CHECK (
            (companion_metric IS NULL AND companion_op IS NULL AND companion_threshold IS NULL)
            OR (companion_metric IS NOT NULL AND companion_op IS NOT NULL AND companion_threshold IS NOT NULL)
        )
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

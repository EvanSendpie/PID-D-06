-- ==============================================================================
-- PID-D-1B: Hospital Energy & Cold-Chain Monitoring
-- MySQL Master Data Seed (4 HospitalZones, 20 Locations, 20 Devices, Thresholds)
-- Idempotent seed script safe to re-run without duplicating rows.
-- ==============================================================================

SET NAMES utf8mb4;

-- ------------------------------------------------------------------------------
-- 1. HospitalZones (exact 4 zones)
-- ------------------------------------------------------------------------------
INSERT INTO hospital_zones (zone_id, zone_name, floor_number, description)
VALUES
    ('ZONE-ICU',   'Intensive Care Unit',   2, '24/7 high-acuity CriticalRoom units and ward MedicineFridge storage'),
    ('ZONE-OK',    'Operating Theater',     3, 'Surgical CriticalRoom suites active 07:00-16:00 weekdays and anesthesia cold storage'),
    ('ZONE-PHARM', 'Central Pharmacy',      1, 'Main hospital pharmacy MedicineFridge cold-chain storage and distribution hub'),
    ('ZONE-LAB',   'Clinical Laboratory',   1, 'Diagnostic laboratory MedicineFridge cold storage with afternoon UpsUnit load spikes')
ON DUPLICATE KEY UPDATE
    zone_name    = VALUES(zone_name),
    floor_number = VALUES(floor_number),
    description  = VALUES(description);

-- ------------------------------------------------------------------------------
-- 2. Locations (20 specific unit locations inside the 4 HospitalZones)
-- ------------------------------------------------------------------------------
INSERT INTO locations (location_id, zone_id, location_name, location_type)
VALUES
    -- ZONE-ICU (Floor 2)
    ('LOC-ICU-R01',      'ZONE-ICU',   'ICU Isolation CriticalRoom 01',       'critical_room'),
    ('LOC-ICU-R02',      'ZONE-ICU',   'ICU Isolation CriticalRoom 02',       'critical_room'),
    ('LOC-ICU-R03',      'ZONE-ICU',   'ICU Intensive Bay CriticalRoom 03',   'critical_room'),
    ('LOC-ICU-R04',      'ZONE-ICU',   'ICU Intensive Bay CriticalRoom 04',   'critical_room'),
    ('LOC-ICU-MED01',    'ZONE-ICU',   'ICU Medication Cold Bay 01',          'cold_storage'),
    ('LOC-ICU-PWR01',    'ZONE-ICU',   'ICU UpsUnit Bay 01',                  'ups_bay'),

    -- ZONE-OK (Floor 3)
    ('LOC-OK-R01',       'ZONE-OK',    'Operating CriticalRoom 01',           'critical_room'),
    ('LOC-OK-R02',       'ZONE-OK',    'Operating CriticalRoom 02',           'critical_room'),
    ('LOC-OK-R03',       'ZONE-OK',    'Operating CriticalRoom 03',           'critical_room'),
    ('LOC-OK-R04',       'ZONE-OK',    'Operating CriticalRoom 04',           'critical_room'),
    ('LOC-OK-MED01',     'ZONE-OK',    'OK Anesthesia Cold Bay 01',           'cold_storage'),
    ('LOC-OK-PWR01',     'ZONE-OK',    'OK UpsUnit Bay 01',                   'ups_bay'),

    -- ZONE-PHARM (Floor 1)
    ('LOC-PHARM-COLD01', 'ZONE-PHARM', 'Pharmacy Cold Storage Bay 01',        'cold_storage'),
    ('LOC-PHARM-COLD02', 'ZONE-PHARM', 'Pharmacy Cold Storage Bay 02',        'cold_storage'),
    ('LOC-PHARM-COLD03', 'ZONE-PHARM', 'Pharmacy Vaccine Vault Bay 03',       'cold_storage'),
    ('LOC-PHARM-COLD04', 'ZONE-PHARM', 'Pharmacy Oncology Cold Bay 04',       'cold_storage'),
    ('LOC-PHARM-PWR01',  'ZONE-PHARM', 'Pharmacy UpsUnit Bay 01',             'ups_bay'),

    -- ZONE-LAB (Floor 1)
    ('LOC-LAB-COLD01',   'ZONE-LAB',   'Lab Reagent Cold Bay 01',             'cold_storage'),
    ('LOC-LAB-COLD02',   'ZONE-LAB',   'Lab Sample Cold Bay 02',              'cold_storage'),
    ('LOC-LAB-PWR01',    'ZONE-LAB',   'Lab UpsUnit Bay 01',                  'ups_bay')
ON DUPLICATE KEY UPDATE
    zone_id       = VALUES(zone_id),
    location_name = VALUES(location_name),
    location_type = VALUES(location_type);

-- ------------------------------------------------------------------------------
-- 3. Devices: exact 20 devices (4 UpsUnit, 8 CriticalRoom, 8 MedicineFridge)
-- ------------------------------------------------------------------------------
-- 3a. Insert the 4 UpsUnits first (1 UpsUnit per HospitalZone; ups_device_id=NULL)
INSERT INTO devices (device_id, device_name, device_type, zone_id, location_id, ups_device_id, is_active, installed_at)
VALUES
    ('UPS-ICU-01',   'ICU Main UpsUnit',       'ups_unit', 'ZONE-ICU',   'LOC-ICU-PWR01',   NULL, TRUE, '2026-01-15'),
    ('UPS-OK-01',    'OK Main UpsUnit',        'ups_unit', 'ZONE-OK',    'LOC-OK-PWR01',    NULL, TRUE, '2026-01-15'),
    ('UPS-PHARM-01', 'Pharmacy Main UpsUnit',  'ups_unit', 'ZONE-PHARM', 'LOC-PHARM-PWR01', NULL, TRUE, '2026-01-15'),
    ('UPS-LAB-01',   'Lab Main UpsUnit',       'ups_unit', 'ZONE-LAB',   'LOC-LAB-PWR01',   NULL, TRUE, '2026-01-15')
ON DUPLICATE KEY UPDATE
    device_name   = VALUES(device_name),
    device_type   = VALUES(device_type),
    zone_id       = VALUES(zone_id),
    location_id   = VALUES(location_id),
    ups_device_id = VALUES(ups_device_id),
    is_active     = VALUES(is_active),
    installed_at  = VALUES(installed_at);

-- 3b. Insert the 8 CriticalRooms and 8 MedicineFridges linked to their zone's Location and UpsUnit
INSERT INTO devices (device_id, device_name, device_type, zone_id, location_id, ups_device_id, is_active, installed_at)
VALUES
    -- ZONE-ICU: 4 CriticalRoom + 1 MedicineFridge -> UPS-ICU-01
    ('ICU-R01',      'ICU Isolation CriticalRoom 01 Sensor',     'critical_room',   'ZONE-ICU',   'LOC-ICU-R01',      'UPS-ICU-01',   TRUE, '2026-01-15'),
    ('ICU-R02',      'ICU Isolation CriticalRoom 02 Sensor',     'critical_room',   'ZONE-ICU',   'LOC-ICU-R02',      'UPS-ICU-01',   TRUE, '2026-01-15'),
    ('ICU-R03',      'ICU Intensive Bay CriticalRoom 03 Sensor', 'critical_room',   'ZONE-ICU',   'LOC-ICU-R03',      'UPS-ICU-01',   TRUE, '2026-01-15'),
    ('ICU-R04',      'ICU Intensive Bay CriticalRoom 04 Sensor', 'critical_room',   'ZONE-ICU',   'LOC-ICU-R04',      'UPS-ICU-01',   TRUE, '2026-01-15'),
    ('FRG-ICU-01',   'ICU Ward MedicineFridge 01',               'medicine_fridge', 'ZONE-ICU',   'LOC-ICU-MED01',    'UPS-ICU-01',   TRUE, '2026-01-15'),

    -- ZONE-OK: 4 CriticalRoom + 1 MedicineFridge -> UPS-OK-01
    ('OK-R01',       'Operating CriticalRoom 01 Sensor',         'critical_room',   'ZONE-OK',    'LOC-OK-R01',       'UPS-OK-01',    TRUE, '2026-01-15'),
    ('OK-R02',       'Operating CriticalRoom 02 Sensor',         'critical_room',   'ZONE-OK',    'LOC-OK-R02',       'UPS-OK-01',    TRUE, '2026-01-15'),
    ('OK-R03',       'Operating CriticalRoom 03 Sensor',         'critical_room',   'ZONE-OK',    'LOC-OK-R03',       'UPS-OK-01',    TRUE, '2026-01-15'),
    ('OK-R04',       'Operating CriticalRoom 04 Sensor',         'critical_room',   'ZONE-OK',    'LOC-OK-R04',       'UPS-OK-01',    TRUE, '2026-01-15'),
    ('FRG-OK-01',    'OK Anesthesia MedicineFridge 01',          'medicine_fridge', 'ZONE-OK',    'LOC-OK-MED01',     'UPS-OK-01',    TRUE, '2026-01-15'),

    -- ZONE-PHARM: 4 MedicineFridge -> UPS-PHARM-01
    ('FRG-PHARM-01', 'Pharmacy Cold-Chain MedicineFridge 01',    'medicine_fridge', 'ZONE-PHARM', 'LOC-PHARM-COLD01', 'UPS-PHARM-01', TRUE, '2026-01-15'),
    ('FRG-PHARM-02', 'Pharmacy Distribution MedicineFridge 02',  'medicine_fridge', 'ZONE-PHARM', 'LOC-PHARM-COLD02', 'UPS-PHARM-01', TRUE, '2026-01-15'),
    ('FRG-PHARM-03', 'Pharmacy Vaccine Vault MedicineFridge 03', 'medicine_fridge', 'ZONE-PHARM', 'LOC-PHARM-COLD03', 'UPS-PHARM-01', TRUE, '2026-01-15'),
    ('FRG-PHARM-04', 'Pharmacy Oncology MedicineFridge 04',       'medicine_fridge', 'ZONE-PHARM', 'LOC-PHARM-COLD04', 'UPS-PHARM-01', TRUE, '2026-01-15'),

    -- ZONE-LAB: 2 MedicineFridge -> UPS-LAB-01
    ('FRG-LAB-01',   'Lab Reagent MedicineFridge 01',            'medicine_fridge', 'ZONE-LAB',   'LOC-LAB-COLD01',   'UPS-LAB-01',   TRUE, '2026-01-15'),
    ('FRG-LAB-02',   'Lab Specimen MedicineFridge 02',           'medicine_fridge', 'ZONE-LAB',   'LOC-LAB-COLD02',   'UPS-LAB-01',   TRUE, '2026-01-15')
ON DUPLICATE KEY UPDATE
    device_name   = VALUES(device_name),
    device_type   = VALUES(device_type),
    zone_id       = VALUES(zone_id),
    location_id   = VALUES(location_id),
    ups_device_id = VALUES(ups_device_id),
    is_active     = VALUES(is_active),
    installed_at  = VALUES(installed_at);

-- ------------------------------------------------------------------------------
-- 4. Dual Thresholds: Physical Plausibility Bounds vs Operational Normal Bounds
-- ------------------------------------------------------------------------------
INSERT INTO device_thresholds (
    device_type,
    metric_name,
    metric_kind,
    unit,
    physical_min,
    physical_max,
    normal_min,
    normal_min_inclusive,
    normal_max,
    normal_max_inclusive,
    warning_duration_sec,
    critical_duration_sec,
    recovery_grace_sec,
    description
)
VALUES
    (
        'medicine_fridge', 'temp_c', 'numeric', 'C',
        -10.00, 50.00,
        2.00, TRUE, 8.00, TRUE,
        300, 1800, 30,
        'MedicineFridge temperature: normal [2.0, 8.0] C; excursion WARNING > 300s, CRITICAL > 1800s, grace 30s; physical [-10.0, 50.0] C'
    ),
    (
        'medicine_fridge', 'door_open', 'boolean', 'bool',
        0.00, 1.00,
        NULL, TRUE, NULL, TRUE,
        0, 0, 0,
        'MedicineFridge door state (false=0, true=1); informs ExcursionCause attribution'
    ),
    (
        'critical_room', 'temp_c', 'numeric', 'C',
        0.00, 50.00,
        20.00, TRUE, 24.00, TRUE,
        0, 0, 0,
        'CriticalRoom temperature: normal [20.0, 24.0] C; physical [0.0, 50.0] C'
    ),
    (
        'critical_room', 'humidity_pct', 'numeric', '%',
        0.00, 100.00,
        40.00, TRUE, 60.00, TRUE,
        0, 0, 0,
        'CriticalRoom relative humidity: normal [40.0, 60.0] %; physical [0.0, 100.0] %'
    ),
    (
        'critical_room', 'pressure_pa', 'numeric', 'Pa',
        -50.00, 100.00,
        2.50, TRUE, NULL, TRUE,
        0, 0, 0,
        'CriticalRoom positive pressure: normal >= 2.5 Pa; physical [-50.0, 100.0] Pa'
    ),
    (
        'ups_unit', 'load_pct', 'numeric', '%',
        0.00, 120.00,
        0.00, TRUE, 80.00, FALSE,
        0, 0, 0,
        'UpsUnit load percentage: normal [0.0, 80.0) %; physical [0.0, 120.0] %'
    ),
    (
        'ups_unit', 'battery_pct', 'numeric', '%',
        0.00, 100.00,
        20.00, TRUE, 100.00, TRUE,
        0, 0, 0,
        'UpsUnit battery charge: normal [20.0, 100.0] %; physical [0.0, 100.0] %'
    ),
    (
        'ups_unit', 'on_battery', 'boolean', 'bool',
        0.00, 1.00,
        0.00, TRUE, 0.00, TRUE,
        0, 0, 0,
        'UpsUnit battery mode (false=0, true=1): normal false'
    )
ON DUPLICATE KEY UPDATE
    metric_kind           = VALUES(metric_kind),
    unit                  = VALUES(unit),
    physical_min          = VALUES(physical_min),
    physical_max          = VALUES(physical_max),
    normal_min            = VALUES(normal_min),
    normal_min_inclusive  = VALUES(normal_min_inclusive),
    normal_max            = VALUES(normal_max),
    normal_max_inclusive  = VALUES(normal_max_inclusive),
    warning_duration_sec  = VALUES(warning_duration_sec),
    critical_duration_sec = VALUES(critical_duration_sec),
    recovery_grace_sec    = VALUES(recovery_grace_sec),
    description           = VALUES(description);

-- ------------------------------------------------------------------------------
-- 5. Declarative OperationalAlert Rules
-- ------------------------------------------------------------------------------
INSERT INTO operational_alert_rules (
    rule_code,
    device_type,
    metric_name,
    severity,
    comparison_op,
    threshold_value,
    companion_metric,
    companion_op,
    companion_threshold,
    evaluation_priority,
    description
)
VALUES
    (
        'FRIDGE_TEMP_EXCURSION', 'medicine_fridge', 'temp_c',
        'DURATION_BASED', 'OUTSIDE_NORMAL', NULL,
        NULL, NULL, NULL,
        10,
        'ColdChainExcursion when temp_c leaves [normal_min, normal_max]; severity scales by warning_duration_sec/critical_duration_sec'
    ),
    (
        'CRITICAL_ROOM_TEMP_OUT_OF_RANGE', 'critical_room', 'temp_c',
        'WARNING', 'OUTSIDE_NORMAL', NULL,
        NULL, NULL, NULL,
        20,
        'CriticalRoom temperature outside [normal_min, normal_max] triggers WARNING'
    ),
    (
        'CRITICAL_ROOM_HUMIDITY_OUT_OF_RANGE', 'critical_room', 'humidity_pct',
        'WARNING', 'OUTSIDE_NORMAL', NULL,
        NULL, NULL, NULL,
        20,
        'CriticalRoom humidity outside [normal_min, normal_max] triggers WARNING'
    ),
    (
        'CRITICAL_ROOM_PRESSURE_LOSS', 'critical_room', 'pressure_pa',
        'CRITICAL', 'LE', 0.00,
        NULL, NULL, NULL,
        10,
        'CriticalRoom positive pressure <= 0.0 Pa triggers CRITICAL'
    ),
    (
        'CRITICAL_ROOM_LOW_PRESSURE', 'critical_room', 'pressure_pa',
        'WARNING', 'LT', 2.50,
        'pressure_pa', 'GT', 0.00,
        20,
        'CriticalRoom positive pressure in (0.0, 2.5) Pa triggers WARNING'
    ),
    (
        'UPS_CRITICAL_LOAD', 'ups_unit', 'load_pct',
        'CRITICAL', 'GE', 95.00,
        NULL, NULL, NULL,
        10,
        'UpsUnit load_pct >= 95.0% triggers CRITICAL'
    ),
    (
        'UPS_HIGH_LOAD', 'ups_unit', 'load_pct',
        'WARNING', 'GE', 80.00,
        'load_pct', 'LT', 95.00,
        20,
        'UpsUnit load_pct in [80.0, 95.0) % triggers WARNING'
    ),
    (
        'UPS_BATTERY_CRITICAL', 'ups_unit', 'on_battery',
        'CRITICAL', 'EQ_TRUE', 1.00,
        'battery_pct', 'LT', 20.00,
        10,
        'UpsUnit on_battery=true with battery_pct < 20.0% triggers CRITICAL'
    ),
    (
        'UPS_ON_BATTERY', 'ups_unit', 'on_battery',
        'WARNING', 'EQ_TRUE', 1.00,
        'battery_pct', 'GE', 20.00,
        20,
        'UpsUnit on_battery=true with battery_pct >= 20.0% triggers WARNING'
    )
ON DUPLICATE KEY UPDATE
    device_type         = VALUES(device_type),
    metric_name         = VALUES(metric_name),
    severity            = VALUES(severity),
    comparison_op       = VALUES(comparison_op),
    threshold_value     = VALUES(threshold_value),
    companion_metric    = VALUES(companion_metric),
    companion_op        = VALUES(companion_op),
    companion_threshold = VALUES(companion_threshold),
    evaluation_priority = VALUES(evaluation_priority),
    description         = VALUES(description);

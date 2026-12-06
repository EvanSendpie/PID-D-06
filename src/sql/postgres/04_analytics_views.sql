-- ==============================================================================
-- PID-D-1B: Hospital Energy & Cold-Chain Monitoring
-- PostgreSQL 7-Day Analytical Views in `dw` schema (Joab / Shared DW Reporting)
-- ==============================================================================

-- 1. Top violating Location & HospitalZone over the latest 7 WIB days
CREATE OR REPLACE VIEW dw.v_top_violating_locations_7d AS
WITH anchor AS (
    SELECT COALESCE(MAX(date_wib), (NOW() AT TIME ZONE 'Asia/Jakarta')::date) AS max_date_wib
    FROM dw.dim_time
)
SELECT
    l.zone_id,
    l.zone_name,
    l.location_id,
    l.location_name,
    l.location_type,
    COUNT(fa.alert_fact_key) AS total_alerts,
    COUNT(*) FILTER (WHERE fa.severity = 'CRITICAL') AS critical_alerts,
    COUNT(*) FILTER (WHERE fa.severity = 'WARNING') AS warning_alerts,
    COUNT(*) FILTER (WHERE fa.is_cold_chain_excursion) AS cold_chain_alerts,
    ROUND(COALESCE(SUM(fa.duration_sec), 0)::numeric / 60.0, 2) AS total_alert_minutes
FROM dw.fact_alert fa
JOIN dw.dim_location l ON l.location_key = fa.location_key
CROSS JOIN anchor a
WHERE fa.date_wib >= a.max_date_wib - INTERVAL '6 days'
GROUP BY l.zone_id, l.zone_name, l.location_id, l.location_name, l.location_type
ORDER BY total_alerts DESC, critical_alerts DESC, total_alert_minutes DESC;

-- 2. Violations by WIB hour and HospitalShift (Pagi 07-13, Siang 14-20, Malam 21-06)
CREATE OR REPLACE VIEW dw.v_violations_by_hour_shift_7d AS
WITH anchor AS (
    SELECT COALESCE(MAX(date_wib), (NOW() AT TIME ZONE 'Asia/Jakarta')::date) AS max_date_wib
    FROM dw.dim_time
)
SELECT
    t.hour_wib,
    t.hospital_shift,
    COUNT(fa.alert_fact_key) AS total_alerts,
    COUNT(*) FILTER (WHERE fa.severity = 'CRITICAL') AS critical_alerts,
    COUNT(*) FILTER (WHERE fa.severity = 'WARNING') AS warning_alerts,
    COUNT(*) FILTER (WHERE fa.is_cold_chain_excursion) AS cold_chain_excursions,
    ROUND(COALESCE(AVG(fa.duration_sec), 0)::numeric / 60.0, 2) AS avg_duration_minutes
FROM dw.fact_alert fa
JOIN dw.dim_time t ON t.time_key = fa.time_key
CROSS JOIN anchor a
WHERE fa.date_wib >= a.max_date_wib - INTERVAL '6 days'
GROUP BY t.hour_wib, t.hospital_shift
ORDER BY total_alerts DESC, t.hour_wib ASC;

-- 3. Correlation between UpsUnit power events and ColdChainExcursion per HospitalZone
CREATE OR REPLACE VIEW dw.v_ups_cold_chain_correlation_7d AS
WITH anchor AS (
    SELECT COALESCE(MAX(date_wib), (NOW() AT TIME ZONE 'Asia/Jakarta')::date) AS max_date_wib
    FROM dw.dim_time
),
ups_hours AS (
    SELECT
        d.zone_id,
        SUM(frh.on_battery_readings) AS ups_on_battery_readings,
        COUNT(*) FILTER (WHERE frh.on_battery_readings > 0) AS ups_on_battery_hours
    FROM dw.fact_reading_hourly frh
    JOIN dw.dim_device d ON d.device_key = frh.device_key
    JOIN dw.dim_time t ON t.time_key = frh.time_key
    CROSS JOIN anchor a
    WHERE d.device_type = 'ups_unit'
      AND t.date_wib >= a.max_date_wib - INTERVAL '6 days'
    GROUP BY d.zone_id
),
fridge_excursions AS (
    SELECT
        l.zone_id,
        SUM(fcd.excursion_count) AS total_excursions,
        SUM(fcd.ups_power_event_count) AS ups_power_event_excursions,
        SUM(fcd.door_left_open_count) AS door_left_open_excursions,
        SUM(fcd.cooling_drift_count) AS cooling_drift_excursions,
        ROUND(AVG(fcd.compliance_rate_pct), 2) AS avg_compliance_rate_pct
    FROM dw.fact_cold_chain_daily fcd
    JOIN dw.dim_location l ON l.location_key = fcd.location_key
    CROSS JOIN anchor a
    WHERE fcd.date_wib >= a.max_date_wib - INTERVAL '6 days'
    GROUP BY l.zone_id
)
SELECT
    fe.zone_id,
    COALESCE(uh.ups_on_battery_readings, 0) AS ups_on_battery_readings,
    COALESCE(uh.ups_on_battery_hours, 0) AS ups_on_battery_hours,
    fe.total_excursions,
    fe.ups_power_event_excursions,
    fe.door_left_open_excursions,
    fe.cooling_drift_excursions,
    ROUND(
        CASE
            WHEN fe.total_excursions > 0
            THEN (fe.ups_power_event_excursions::numeric / fe.total_excursions) * 100.0
            ELSE 0.0
        END,
        2
    ) AS ups_attributed_excursion_pct,
    fe.avg_compliance_rate_pct
FROM fridge_excursions fe
LEFT JOIN ups_hours uh ON uh.zone_id = fe.zone_id
ORDER BY fe.ups_power_event_excursions DESC, fe.total_excursions DESC;

-- 4. 7-day MedicineFridge ComplianceRate summary
CREATE OR REPLACE VIEW dw.v_cold_chain_compliance_7d AS
WITH anchor AS (
    SELECT COALESCE(MAX(date_wib), (NOW() AT TIME ZONE 'Asia/Jakarta')::date) AS max_date_wib
    FROM dw.dim_time
)
SELECT
    fcd.date_wib,
    d.device_id,
    d.device_name,
    l.zone_id,
    l.location_id,
    l.location_name,
    fcd.observed_sec,
    fcd.excursion_sec,
    fcd.compliant_sec,
    fcd.compliance_rate_pct,
    fcd.excursion_count,
    fcd.minor_count,
    fcd.warning_count,
    fcd.critical_count,
    fcd.ups_power_event_count,
    fcd.door_left_open_count,
    fcd.cooling_drift_count
FROM dw.fact_cold_chain_daily fcd
JOIN dw.dim_device d ON d.device_key = fcd.device_key
JOIN dw.dim_location l ON l.location_key = fcd.location_key
CROSS JOIN anchor a
WHERE fcd.date_wib >= a.max_date_wib - INTERVAL '6 days'
ORDER BY fcd.date_wib DESC, fcd.compliance_rate_pct ASC, d.device_id;

-- 5. 7-day Data Quality Injected vs Caught reconciliation by DataQualityAnomaly type
CREATE OR REPLACE VIEW dw.v_dq_reconciliation_7d AS
WITH anchor AS (
    SELECT COALESCE(MAX(date_wib), (NOW() AT TIME ZONE 'Asia/Jakarta')::date) AS max_date_wib
    FROM dw.dim_time
)
SELECT
    fdr.anomaly_type,
    SUM(fdr.total_raw_readings) AS total_raw_readings,
    SUM(fdr.injected_count) AS total_injected,
    SUM(fdr.caught_count) AS total_caught,
    SUM(fdr.quarantined_count) AS total_quarantined,
    SUM(fdr.normalized_count) AS total_normalized,
    SUM(fdr.deduplicated_count) AS total_deduplicated,
    ROUND(
        CASE
            WHEN SUM(fdr.injected_count) > 0
            THEN (SUM(fdr.caught_count)::numeric / SUM(fdr.injected_count)) * 100.0
            ELSE 0.0
        END,
        2
    ) AS detection_rate_pct
FROM dw.fact_dq_report fdr
JOIN dw.dim_time t ON t.time_key = fdr.time_key
CROSS JOIN anchor a
WHERE t.date_wib >= a.max_date_wib - INTERVAL '6 days'
GROUP BY fdr.anomaly_type
ORDER BY total_injected DESC, fdr.anomaly_type;

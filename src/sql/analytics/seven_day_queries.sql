-- ==============================================================================
-- PID-D-1B: Hospital Energy & Cold-Chain Monitoring
-- 7-Day Analytical SQL Query Collection (`hospital_dw`, schema `dw`)
-- ==============================================================================

-- Q1: Location dan HospitalZone mana yang paling sering melanggar dalam 7 hari terakhir?
SELECT
    zone_id,
    zone_name,
    location_id,
    location_name,
    location_type,
    total_alerts,
    critical_alerts,
    warning_alerts,
    cold_chain_alerts,
    total_alert_minutes
FROM dw.v_top_violating_locations_7d
LIMIT 10;

-- Q2: Pada jam WIB dan HospitalShift (Pagi, Siang, Malam) berapa pelanggaran memuncak?
SELECT
    hour_wib,
    hospital_shift,
    total_alerts,
    critical_alerts,
    warning_alerts,
    cold_chain_excursions,
    avg_duration_minutes
FROM dw.v_violations_by_hour_shift_7d
LIMIT 10;

-- Q2b: Ringkasan total pelanggaran per HospitalShift (Pagi, Siang, Malam) dalam 7 hari terakhir
SELECT
    hospital_shift,
    SUM(total_alerts) AS total_alerts,
    SUM(critical_alerts) AS critical_alerts,
    SUM(cold_chain_excursions) AS cold_chain_excursions,
    ROUND(AVG(avg_duration_minutes), 2) AS avg_duration_minutes
FROM dw.v_violations_by_hour_shift_7d
GROUP BY hospital_shift
ORDER BY total_alerts DESC;

-- Q3: Bagaimana korelasi gangguan UpsUnit dengan ColdChainExcursion per HospitalZone?
SELECT
    zone_id,
    ups_on_battery_readings,
    ups_on_battery_hours,
    total_excursions,
    ups_power_event_excursions,
    door_left_open_excursions,
    cooling_drift_excursions,
    ups_attributed_excursion_pct,
    avg_compliance_rate_pct
FROM dw.v_ups_cold_chain_correlation_7d;

-- Q4: Bagaimana ComplianceRate harian seluruh MedicineFridge selama 7 hari?
SELECT
    device_id,
    device_name,
    zone_id,
    ROUND(AVG(compliance_rate_pct), 2) AS avg_7d_compliance_pct,
    MIN(compliance_rate_pct) AS min_daily_compliance_pct,
    SUM(excursion_count) AS total_excursions,
    SUM(critical_count) AS critical_excursions
FROM dw.v_cold_chain_compliance_7d
GROUP BY device_id, device_name, zone_id
ORDER BY avg_7d_compliance_pct ASC, total_excursions DESC;

-- Q5: Rekonsiliasi Data Quality Injected vs Caught 7 hari untuk 4 jenis DataQualityAnomaly
SELECT
    anomaly_type,
    total_raw_readings,
    total_injected,
    total_caught,
    total_quarantined,
    total_normalized,
    total_deduplicated,
    detection_rate_pct
FROM dw.v_dq_reconciliation_7d;

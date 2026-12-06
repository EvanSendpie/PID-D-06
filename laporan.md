# Laporan Proyek Akhir Pengolahan dan Integrasi Data (PID)

**Pipeline Pemantauan Energi & Kepatuhan Rantai Dingin Rumah Sakit (Topik 1 — Varian B)**

| Atribut | Keterangan |
|---|---|
| **Kelompok** | **PID-D-1B** |
| **Topik / Varian** | Topik 1 — Smart Building Energy · Varian B (Rumah Sakit) |
| **Anggota 1** | **Joab Suliyan Purba** (`225150307111061`) |
| **Anggota 2** | **Mochammad Salman Al Farizy** (`245150300111043`) |
| **Anggota 3** | **Stefanus Evan Anggawardhana** (`245150307111039`) |

---

## 1. Ringkasan Eksekutif

Proyek akhir kelompok **PID-D-1B** mengimplementasikan pipeline data *end-to-end* lokal berbasis Docker Compose untuk memantau kondisi lingkungan **CriticalRoom** (ICU dan kamar operasi), kepatuhan suhu **MedicineFridge** (rantai dingin 2,0–8,0 °C), dan keandalan daya cadangan **UpsUnit** pada 4 **HospitalZone** rumah sakit (`ZONE-ICU`, `ZONE-OK`, `ZONE-PHARM`, `ZONE-LAB`). Seluruh 11 layanan aktif dan 2 layanan *one-shot* berjalan sepenuhnya lokal dalam satu perintah `docker compose up -d --build` dengan batas anggaran memori agregat `3.408 MiB` (`3,33 GiB`) dan pemakaian aktual sekitar `~2.315 MiB` (`~2,26 GiB`) RSS.

Pipeline menggabungkan seluruh komponen *core stack* mata kuliah PID: simulator Python 20 perangkat (~1 pembacaan/detik/perangkat pada mode live serta backfill 7 hari deterministik `BACKFILL_SEED=42` menghasilkan **201.600** dokumen mentah), broker MQTT Mosquitto, bridge MQTT→Kafka, Apache Kafka mode KRaft (tanpa Zookeeper), `mongo-sink` mandiri ke MongoDB (arsip mentah + koleksi manifest *ground-truth* terpisah dengan retensi TTL 14 hari), master data MySQL dengan ambang batas ganda (plausibilitas fisik vs operasional normal), Spark Structured Streaming (`local[2]`, window 1m/15m terpisah per `(Location, device_type)` dan mesin status **ColdChainExcursion** persisten), orkestrasi Apache Airflow `@hourly` + paket ETL Pandas bersama, Data Warehouse Star Schema (`dw`) dan real-time serving (`serving`) pada PostgreSQL, serta 2 dashboard Grafana *auto-provisioned*.

Hasil pengujian deterministik 7 hari membuktikan seluruh **12.228** **DataQualityAnomaly** yang disisipkan (`null_value`, `out_of_range`, `duplicate`, `inconsistent_format`) tertangkap **100,00%** tanpa menyertakan label `is_dirty` pada muatan **TelemetryReading**, sementara simulasi demo *pre-aged* memicu transisi **OperationalAlert** bertingkat `WARNING` (> 300 detik) dan `CRITICAL` (> 1800 detik) di Grafana dalam waktu **≤ 1 menit** tanpa mengubah ambang batas produksi MySQL.

---

## 2. Arsitektur Sistem

Sistem dibangun sebagai pipeline *lambda-lite* berbasis peristiwa (*event-driven*) dan batch terjadwal yang memisahkan jalur pemrosesan *real-time* (streaming) dari arsip mentah serta jalur analitik historis 7 hari (mengikuti ADR-0001 hingga ADR-0009).

```mermaid
flowchart LR
    SIM["Simulator Python\n20 Perangkat (~1 Hz)\n+ 4 DataQualityAnomaly"] -->|"MQTT hospital/{zone}/{type}/{id}"| MOSQ["Mosquitto MQTT\n(:1883)"]
    SIM -.->|"Ground-Truth Manifest\n(tanpa is_dirty)"| MONGO[("MongoDB\nhospital_raw\nTTL 14 hari")]
    MOSQ --> BRIDGE["mqtt-kafka-bridge\nPartition key: device_id"]
    BRIDGE -->|"Kafka hospital.telemetry.raw\n(4 partisi)"| KAFKA["Kafka KRaft\nSingle-Broker\n(:9092/:9094)"]
    KAFKA --> MSINK["mongo-sink\nConsumer Mandiri"]
    MSINK -->|"Raw insert apa adanya\n+ ingested_at"| MONGO

    MYSQL[("MySQL 8.0\nhospital_master\n20 Perangkat & Ambang Ganda")] -->|"Refresh <= 30s"| SPARK["Spark Structured Streaming\nlocal[2] (:4040)"]
    KAFKA --> SPARK
    SPARK -->|"Alert Transisi\nOPENED/ESCALATED/RESOLVED"| KALERTS["Kafka hospital.alerts\n(1 partisi)"]
    SPARK -->|"UPSERT 1m, 15m, state,\nrt_active_alerts"| PGSERV[("PostgreSQL\nhospital_dw\nSchema: serving")]

    INIT["init-backfill (one-shot)\nBACKFILL_SEED=42 (7 hari)"] -->|"201.600 raw + manifest"| MONGO
    INIT -->|"Paket ETL Bersama (src/etl/)"| PGDW[("PostgreSQL\nhospital_dw\nSchema: dw (Star Schema)")]
    MONGO -->|"Extract + Manifest"| AIRFLOW["Airflow Scheduler & Webserver\n@hourly + Manual Trigger (:8080)"]
    MYSQL -->|"Sync Dimensi & Batas"| AIRFLOW
    AIRFLOW -->|"5-Stage Idempotent UPSERT"| PGDW

    PGSERV -->|"Dashboard 01 (refresh 5s)"| GRAFANA["Grafana OSS\nAuto-Provisioned (:3000)"]
    PGDW -->|"Dashboard 02 (7 Hari & DQ)"| GRAFANA
```

### Ringkasan Peran Layanan Docker Compose

| Layanan | Citra / Build | Peran Arsitektural | Batas Memori (`mem_limit`) | Port Host Default |
|---|---|---|---:|---:|
| `mysql` | `mysql:8.0` | Master data 4 **HospitalZone**, 20 **Location**, 20 perangkat, dan ambang batas ganda | `288m` | `3306` |
| `mongodb` | `mongo:7.0` | Arsip mentah `telemetry_raw` (TTL 14 hari) dan manifest `dq_injection_manifest` | `288m` | `27017` |
| `mosquitto` | `eclipse-mosquitto:2.0` | Broker MQTT penerima publikasi 20 perangkat dari simulator | `32m` | `1883` |
| `kafka` | `apache/kafka:3.8.1` | Broker Kafka KRaft tanpa Zookeeper (`hospital.telemetry.raw` & `hospital.alerts`) | `480m` | `9094` |
| `postgres` | `postgres:16-alpine` | Database terisolasi `airflow` dan `hospital_dw` (`serving` + `dw`) | `224m` | `5432` |
| `mqtt-kafka-bridge` | `Dockerfile.ingestion` | Meneruskan topik MQTT `hospital/#` ke Kafka dengan partisi `device_id` | `64m` | — |
| `mongo-sink` | `Dockerfile.ingestion` | Consumer Kafka mandiri penyimpan **TelemetryReading** mentah ke MongoDB | `80m` | — |
| `simulator` | `Dockerfile.ingestion` | Simulator live ~20 pembacaan/detik + injeksi 4 anomali + mode demo *pre-aged* | `80m` | — |
| `spark-streaming` | `Dockerfile.spark` | Agregasi window 1m/15m, DQ 4-tahap, state **ColdChainExcursion**, & housekeeping | `960m` | `4040` |
| `airflow` | `Dockerfile.airflow` | Scheduler + webserver Airflow menjalankan `hospital_batch_etl_dag` `@hourly` | `768m` | `8080` |
| `grafana` | `grafana/grafana-oss` | Datasource PostgreSQL `hospital_dw` & 2 dashboard *auto-provisioned* | `144m` | `3000` |
| `kafka-init` *(one-shot)* | `apache/kafka:3.8.1` | Membuat topik `hospital.telemetry.raw` (4 partisi) dan `hospital.alerts` (1 partisi) | `256m` | — |
| `init-backfill` *(one-shot)* | `Dockerfile.etl` | Backfill deterministik 7 hari ke MongoDB & pemuatan awal `dw.*` via `src/etl/` | `512m` | — |

Total batas konfigurasi 11 layanan jangka panjang adalah **3.408 MiB (3,33 GiB)**; pada pengujian stack hidup tiket 13, pemakaian aktual `docker stats --no-stream` tercatat sekitar **~2.315 MiB (~2,26 GiB)** RSS.

---

## 3. Daftar 20 Perangkat, Topologi, & Skema Pesan

### 3.1 Topologi 4 `HospitalZone` dan Katalog 20 Perangkat

Sesuai `src/sql/mysql/02_seed.sql`, setiap **HospitalZone** memiliki tepat satu **UpsUnit** yang melindungi perangkat lain di **HospitalZone** tersebut:

| `device_id` | Nama Perangkat | `device_type` | `zone_id` (Lantai) | `location_id` | `ups_device_id` | Pola Operasional Simulasi |
|---|---|---|---|---|---|---|
| `UPS-ICU-01` | ICU Main UpsUnit | `ups_unit` | `ZONE-ICU` (Lt. 2) | `LOC-ICU-PWR01` | — | Beban dasar ~52%, puncak pergantian **HospitalShift** ~69% |
| `ICU-R01` | ICU Isolation CriticalRoom 01 Sensor | `critical_room` | `ZONE-ICU` (Lt. 2) | `LOC-ICU-R01` | `UPS-ICU-01` | Aktif 24/7; sedikit naik saat pergantian shift (07/14/21 WIB) |
| `ICU-R02` | ICU Isolation CriticalRoom 02 Sensor | `critical_room` | `ZONE-ICU` (Lt. 2) | `LOC-ICU-R02` | `UPS-ICU-01` | Aktif 24/7 dalam batas 20–24 °C, 40–60%, >= 2,5 Pa |
| `ICU-R03` | ICU Intensive Bay CriticalRoom 03 Sensor | `critical_room` | `ZONE-ICU` (Lt. 2) | `LOC-ICU-R03` | `UPS-ICU-01` | Aktif 24/7 dalam batas operasional normal |
| `ICU-R04` | ICU Intensive Bay CriticalRoom 04 Sensor | `critical_room` | `ZONE-ICU` (Lt. 2) | `LOC-ICU-R04` | `UPS-ICU-01` | Aktif 24/7 dalam batas operasional normal |
| `FRG-ICU-01` | ICU Ward MedicineFridge 01 | `medicine_fridge` | `ZONE-ICU` (Lt. 2) | `LOC-ICU-MED01` | `UPS-ICU-01` | Stabil ~4,4 °C (pintu tertutup) |
| `UPS-OK-01` | OK Main UpsUnit | `ups_unit` | `ZONE-OK` (Lt. 3) | `LOC-OK-PWR01` | — | Beban ~66% jam operasi Senin–Jumat 07:00–16:00 WIB, ~28% malam |
| `OK-R01` | Operating CriticalRoom 01 Sensor | `critical_room` | `ZONE-OK` (Lt. 3) | `LOC-OK-R01` | `UPS-OK-01` | Padat jam operasi 07:00–16:00 hari kerja |
| `OK-R02` | Operating CriticalRoom 02 Sensor | `critical_room` | `ZONE-OK` (Lt. 3) | `LOC-OK-R02` | `UPS-OK-01` | Padat jam operasi 07:00–16:00 hari kerja |
| `OK-R03` | Operating CriticalRoom 03 Sensor | `critical_room` | `ZONE-OK` (Lt. 3) | `LOC-OK-R03` | `UPS-OK-01` | Padat jam operasi 07:00–16:00 hari kerja |
| `OK-R04` | Operating CriticalRoom 04 Sensor | `critical_room` | `ZONE-OK` (Lt. 3) | `LOC-OK-R04` | `UPS-OK-01` | Padat jam operasi 07:00–16:00 hari kerja |
| `FRG-OK-01` | OK Anesthesia MedicineFridge 01 | `medicine_fridge` | `ZONE-OK` (Lt. 3) | `LOC-OK-MED01` | `UPS-OK-01` | Stabil ~4,4 °C |
| `UPS-PHARM-01` | Pharmacy Main UpsUnit | `ups_unit` | `ZONE-PHARM` (Lt. 1) | `LOC-PHARM-PWR01` | — | Beban ~54% jam distribusi Senin–Jumat 08:00–15:00 WIB |
| `FRG-PHARM-01` | Pharmacy Cold-Chain MedicineFridge 01 | `medicine_fridge` | `ZONE-PHARM` (Lt. 1) | `LOC-PHARM-COLD01` | `UPS-PHARM-01` | Pembukaan pintu singkat (<= 25s) jam distribusi; target demo `WARNING` |
| `FRG-PHARM-02` | Pharmacy Distribution MedicineFridge 02 | `medicine_fridge` | `ZONE-PHARM` (Lt. 1) | `LOC-PHARM-COLD02` | `UPS-PHARM-01` | Pintu terbuka berulang (siklus 10 menit/20 menit) 08:00–15:00 hari kerja |
| `FRG-PHARM-03` | Pharmacy Vaccine Vault MedicineFridge 03 | `medicine_fridge` | `ZONE-PHARM` (Lt. 1) | `LOC-PHARM-COLD03` | `UPS-PHARM-01` | Pembukaan pintu singkat jam distribusi hari kerja |
| `FRG-PHARM-04` | Pharmacy Oncology MedicineFridge 04 | `medicine_fridge` | `ZONE-PHARM` (Lt. 1) | `LOC-PHARM-COLD04` | `UPS-PHARM-01` | Pembukaan pintu singkat jam distribusi hari kerja |
| `UPS-LAB-01` | Lab Main UpsUnit | `ups_unit` | `ZONE-LAB` (Lt. 1) | `LOC-LAB-PWR01` | — | Lonjakan beban sore 13:00–15:00 WIB (`>= 80%`) & mode baterai |
| `FRG-LAB-01` | Lab Reagent MedicineFridge 01 | `medicine_fridge` | `ZONE-LAB` (Lt. 1) | `LOC-LAB-COLD01` | `UPS-LAB-01` | Suhu naik hingga ~11,2 °C saat `UPS-LAB-01` `on_battery=true`; target demo `CRITICAL` |
| `FRG-LAB-02` | Lab Specimen MedicineFridge 02 | `medicine_fridge` | `ZONE-LAB` (Lt. 1) | `LOC-LAB-COLD02` | `UPS-LAB-01` | Stabil dalam rentang 2,0–8,0 °C |

### 3.2 Skema Pesan Telemetri & Hierarki Topik

Muatan JSON **TelemetryReading** dipertahankan ramping dengan **5 atribut wajib** (enrichment **HospitalZone**, lantai, dan ambang batas berasal dari master data MySQL):

1. `device_id` (`string`) — identitas unik perangkat (digunakan sebagai kunci partisi Kafka).
2. `device_type` (`string`) — `critical_room`, `medicine_fridge`, atau `ups_unit`.
3. `location_id` (`string`) — identitas **Location** spesifik pemasangan perangkat.
4. `timestamp` (`string`) — waktu kejadian dalam ISO-8601 UTC (`...Z`).
5. `data` (`object`) — muatan sensor sesuai tipe perangkat.

```json
{
  "device_id": "FRG-PHARM-02",
  "device_type": "medicine_fridge",
  "location_id": "LOC-PHARM-COLD02",
  "timestamp": "2026-12-05T03:15:00Z",
  "data": { "temp_c": 9.42, "door_open": true }
}
```

- **Hierarki Topik MQTT:** `hospital/{zone_id}/{device_type}/{device_id}` (mis. `hospital/ZONE-PHARM/medicine_fridge/FRG-PHARM-02`).
- **Topik Kafka:** `hospital.telemetry.raw` (4 partisi, key = `device_id`) dan `hospital.alerts` (1 partisi, memancarkan event hanya pada transisi status `OPENED`, `ESCALATED`, `RESOLVED`).

### 3.3 Tabel Ambang Batas Ganda MySQL (`device_thresholds`)

| `device_type` | `metric_name` | Batas Operasional Normal | Batas Plausibilitas Fisik | Aturan Eskalasi & Grace |
|---|---|---|---|---|
| `medicine_fridge` | `temp_c` | `2,0 <= temp_c <= 8,0` °C | `-10,0 .. 50,0` °C | `MINOR` <= 300s, `WARNING` > 300s, `CRITICAL` > 1800s, grace 30s |
| `medicine_fridge` | `door_open` | Boolean (`true`/`false`) | `0 .. 1` | Menentukan `ExcursionCause = DOOR_LEFT_OPEN` |
| `critical_room` | `temp_c` | `20,0 .. 24,0` °C | `0,0 .. 50,0` °C | Di luar normal → `WARNING` |
| `critical_room` | `humidity_pct` | `40,0 .. 60,0` % | `0,0 .. 100,0` % | Di luar normal → `WARNING` |
| `critical_room` | `pressure_pa` | `>= 2,5` Pa | `-50,0 .. 100,0` Pa | `(0, 2,5)` Pa → `WARNING`; `<= 0` Pa → `CRITICAL` |
| `ups_unit` | `load_pct` | `0,0 <= load_pct < 80,0` % | `0,0 .. 120,0` % | `[80, 95)` % → `WARNING`; `>= 95` % → `CRITICAL` |
| `ups_unit` | `battery_pct` | `20,0 .. 100,0` % | `0,0 .. 100,0` % | `< 20` % saat `on_battery=true` → `CRITICAL` |
| `ups_unit` | `on_battery` | `false` (`0`) | `0 .. 1` | `true` (`battery_pct >= 20`) → `WARNING`; memicu `UPS_POWER_EVENT` |

---

## 4. Rancangan Data Warehouse Star Schema (`dw`) & Real-Time Serving (`serving`)

Database PostgreSQL `hospital_dw` (terpisah dari metadata database `airflow`) memisahkan dua schema agar kueri dashboard *real-time* berlatensi rendah tidak bercampur dengan analitik historis Star Schema.

### 4.1 Schema `dw` (Star Schema & Audit Karantina)

```mermaid
erDiagram
    dim_time ||--o{ fact_reading_hourly : "time_key"
    dim_device ||--o{ fact_reading_hourly : "device_key"
    dim_location ||--o{ fact_reading_hourly : "location_key"
    dim_time ||--o{ fact_alert : "time_key"
    dim_device ||--o{ fact_alert : "device_key"
    dim_location ||--o{ fact_alert : "location_key"
    dim_alert_type ||--o{ fact_alert : "alert_type_key"
    dim_device ||--o{ fact_cold_chain_daily : "device_key"
    dim_location ||--o{ fact_cold_chain_daily : "location_key"
    dim_time ||--o{ fact_dq_report : "time_key"
    dim_time ||--o{ dq_quarantine : "time_key"
```

- **4 Tabel Dimensi (`dw`):**
  1. `dw.dim_device` (`20` baris): `device_key`, `device_id`, `device_name`, `device_type`, `zone_id`, `location_id`, `ups_device_id`, `is_active`, `installed_at`.
  2. `dw.dim_location` (`20` baris): `location_key`, `location_id`, `location_name`, `location_type`, `zone_id`, `zone_name`, `floor_number`.
  3. `dw.dim_time` (`168` baris untuk 7 hari × 24 jam): granularitas jam `Asia/Jakarta` (`time_key = YYYYMMDDHH`), `hour_start_utc`, `hour_start_wib`, `date_wib`, `hour_wib`, `day_of_week`, `is_weekend`, dan `hospital_shift` (**HospitalShift**: `Pagi` 07:00–13:59, `Siang` 14:00–20:59, `Malam` 21:00–06:59 WIB).
  4. `dw.dim_alert_type` (`9` baris): katalog aturan dari `operational_alert_rules` (`FRIDGE_TEMP_EXCURSION`, 4 aturan `critical_room`, 4 aturan `ups_unit`).
- **4 Tabel Fakta + 1 Tabel Audit (`dw`):**
  1. `dw.fact_reading_hourly` (`3.360` baris): agregat per jam × 20 perangkat (`reading_count`, `valid_count`, rata-rata/min/maks suhu, kelembapan, tekanan, beban UPS, baterai, `on_battery_readings`, `door_open_readings`, `out_of_normal_readings`).
  2. `dw.fact_alert` (`196` baris): riwayat **OperationalAlert** lengkap dengan `alert_dedup_key`, `severity`, `status`, `excursion_cause`, `started_at`, `ended_at`, `duration_sec`, `is_cold_chain_excursion`, dan `ups_correlated`.
  3. `dw.fact_cold_chain_daily` (`56` baris = 8 **MedicineFridge** × 7 hari WIB): `observed_sec`, `excursion_sec`, `compliant_sec`, `compliance_rate_pct`, `excursion_count`, jumlah per **ExcursionSeverity** (`minor_count`, `warning_count`, `critical_count`), serta jumlah per **ExcursionCause** (`ups_power_event_count`, `door_left_open_count`, `cooling_drift_count`).
  4. `dw.fact_dq_report` (`672` baris = 168 jam × 4 jenis anomali): rekonsiliasi per jam `injected_count`, `caught_count`, `quarantined_count`, `normalized_count`, `deduplicated_count`, dan `detection_rate_pct` (ADR-0009).
  5. `dw.dq_quarantine` (`6.157` baris): audit **QuarantinedReading** (`null_value` dan `out_of_range`) lengkap dengan `quarantine_detail` dan `raw_payload` JSONB.

### 4.2 Schema `serving` (Real-Time Serving Layer)

Diperbarui via `foreachBatch` UPSERT oleh Spark Structured Streaming:
- `serving.rt_window_1m` dan `serving.rt_window_15m`: agregat jendela 1 menit dan 15 menit per `(location_id, device_type)` (menjaga suhu **CriticalRoom** 20–24 °C tidak pernah tercampur dengan **MedicineFridge** 2–8 °C; dipangkas otomatis setelah 24 jam).
- `serving.rt_device_latest`: status pembacaan valid terakhir seluruh 20 perangkat.
- `serving.rt_excursion_state`: state mesin status **ColdChainExcursion** per **MedicineFridge** yang persisten terhadap restart kontainer Spark (ADR-0006).
- `serving.rt_active_alerts`: daftar **OperationalAlert** terdeduplikasi via `UNIQUE(alert_dedup_key)` dan `UNIQUE(device_id, alert_code, started_at)`.

---

## 5. Audit Kualitas Data (*Injected vs Caught*)

### 5.1 Arsitektur Validasi 4-Tahap & Manifest Terpisah

Simulator menyisipkan 4 jenis **DataQualityAnomaly** secara **saling eksklusif** (maksimal 1 jenis per pembacaan, laju default `1,5%` per jenis) tanpa pernah menyertakan atribut `is_dirty` di muatan JSON. Ringkasan injeksi *ground-truth* ditulis langsung ke koleksi terpisah `dq_injection_manifest` di MongoDB (ADR-0005). Baik `src/etl/dq.py` (batch ETL) maupun Spark Streaming mengeksekusi validasi deterministik 4 tahap secara berurutan agar tidak terjadi penghitungan ganda:

1. **Tahap 1 — Normalisasi `inconsistent_format`:** Menyeragamkan casing `device_type` (mis. `MedicineFridge` → `medicine_fridge`), format waktu non-ISO ke UTC ISO-8601, dan string boolean (`"YES"`/`"0"`) ke boolean.
2. **Tahap 2 — Deduplikasi `duplicate`:** Menghapus **TelemetryReading** duplikat berdasarkan pasangan `(device_id, normalized_timestamp)` sambil mempertahankan kemunculan pertama.
3. **Tahap 3 — Karantina `null_value`:** Menolak **TelemetryReading** yang kehilangan field wajib atau bernilai `null`/`NaN` ke `dw.dq_quarantine`.
4. **Tahap 4 — Karantina `out_of_range`:** Menolak nilai di luar batas plausibilitas fisik MySQL (mis. suhu lemari `-40 °C` di luar `[-10, 50] °C` atau baterai `-12%`) ke `dw.dq_quarantine` sebelum evaluasi **ColdChainExcursion**.

### 5.2 Ringkasan Rekonsiliasi 7 Hari (`BACKFILL_SEED=42`)

Pada jendela deterministik 7 hari penuh WIB (`2026-11-29` s.d. `2026-12-05`, total **201.600** dokumen mentah, menghasilkan **192.405** pembacaan bersih setelah `6.157` dikarantina dan `3.038` dideduplikasi):

| Jenis `DataQualityAnomaly` | `total_raw_readings` | `injected_count` | `caught_count` | `quarantined_count` | `normalized_count` | `deduplicated_count` | `detection_rate_pct` |
|---|---:|---:|---:|---:|---:|---:|---:|
| `null_value` | 201.600 | 3.125 | 3.125 | 3.125 | 0 | 0 | **100,00%** |
| `duplicate` | 201.600 | 3.038 | 3.038 | 0 | 0 | 3.038 | **100,00%** |
| `inconsistent_format` | 201.600 | 3.033 | 3.033 | 0 | 3.033 | 0 | **100,00%** |
| `out_of_range` | 201.600 | 3.032 | 3.032 | 3.032 | 0 | 0 | **100,00%** |
| **Total 7 Hari** | **201.600** | **12.228** | **12.228** | **6.157** | **3.033** | **3.038** | **100,00%** |

**Contoh nyata `QuarantinedReading` dari `dw.dq_quarantine`:**
- `null_value` (`OK-R03`, `2026-11-28T17:00:00Z`): `Missing or null required field(s): temp_c` pada muatan `{"temp_c": null, "humidity_pct": 46.81, "pressure_pa": 7.0}`.
- `out_of_range` (`UPS-LAB-01`, `2026-11-28T17:00:00Z`): `battery_pct=-12.0 outside physical bounds [0.0, 100.0]`.

---

## 6. Hasil Tantangan Signature: *Cold-Chain Compliance*

### 6.1 Mesin Status, Anti-Flapping, & Atribusi Akar Masalah

Mesin domain pada `src/etl/domain.py` mengevaluasi setiap **MedicineFridge** terhadap rentang inklusif **2,0–8,0 °C** setelah pembersihan DQ 4-tahap:
- **Perhitungan Durasi Berbasis *Event-Time*:** Durasi dihitung dari selisih timestamp kejadian sehingga konsisten baik untuk cadangan backfill 1-menit maupun live 1-detik (ADR-0002).
- **Klasifikasi `ExcursionSeverity`:** `MINOR` (<= 300 detik / <= 5 menit, tercatat di laporan harian tanpa memicu **OperationalAlert**), `WARNING` (> 300 s.d. 1800 detik / > 5 s.d. 30 menit), dan `CRITICAL` (> 1800 detik / > 30 menit).
- **Anti-Flapping (`recovery_grace_sec = 30s`):** Suatu **ColdChainExcursion** baru berstatus `RESOLVED` setelah suhu kembali ke rentang 2,0–8,0 °C secara stabil melewati masa pemulihan (`>= 30 detik` di aliran live, atau `>= 1` pembacaan normal pada cadangan 1-menit), sehingga fluktuasi sesaat tidak memecah satu **ColdChainExcursion** menjadi banyak baris.
- **Atribusi `ExcursionCause` Lintas-Perangkat:** Prioritas `UPS_POWER_EVENT` (ketika **UpsUnit** zona terkait dalam status `on_battery=true`) → `DOOR_LEFT_OPEN` (ketika `door_open=true`) → `COOLING_DRIFT` (pintu tertutup dan daya normal).
- **Pemecahan Lintas Tengah Malam WIB:** Untuk **ComplianceRate**, durasi **ColdChainExcursion** yang melintasi pukul `00:00 WIB` dipecah proporsional ke masing-masing tanggal pada `dw.fact_cold_chain_daily`.

### 6.2 Ringkasan Kepatuhan 7 Hari per `MedicineFridge` (`BACKFILL_SEED=42`)

| `device_id` | `zone_id` | Rata-Rata `ComplianceRate` 7H | `ComplianceRate` Harian Min | Total Excursion | `MINOR` | `WARNING` | `CRITICAL` | `ExcursionCause` Dominan | Total Durasi Excursion (menit) |
|---|---|---:|---:|---:|---:|---:|---:|---|---:|
| `FRG-PHARM-02` | `ZONE-PHARM` | **89,61%** | 85,35% | 105 | 0 | 105 | 0 | `DOOR_LEFT_OPEN` (105) | 1.047,0 |
| `FRG-LAB-01` | `ZONE-LAB` | **96,72%** | 96,67% | 14 | 0 | 14 | 0 | `UPS_POWER_EVENT` (14) | 331,0 |
| `FRG-PHARM-04` | `ZONE-PHARM` | **99,26%** | 98,89% | 70 | 70 | 0 | 0 | `DOOR_LEFT_OPEN` (70) | 75,0 |
| `FRG-PHARM-01` | `ZONE-PHARM` | **99,29%** | 98,82% | 69 | 69 | 0 | 0 | `DOOR_LEFT_OPEN` (69) | 72,0 |
| `FRG-PHARM-03` | `ZONE-PHARM` | **99,30%** | 98,96% | 69 | 69 | 0 | 0 | `DOOR_LEFT_OPEN` (69) | 71,0 |
| `FRG-ICU-01` | `ZONE-ICU` | **100,00%** | 100,00% | 0 | 0 | 0 | 0 | — | 0,0 |
| `FRG-OK-01` | `ZONE-OK` | **100,00%** | 100,00% | 0 | 0 | 0 | 0 | — | 0,0 |
| `FRG-LAB-02` | `ZONE-LAB` | **100,00%** | 100,00% | 0 | 0 | 0 | 0 | — | 0,0 |

### 6.3 Verifikasi Demo Real-Time *Pre-Aged Excursion* (<= 1 Menit)

Untuk mendemokan transisi `WARNING` (> 300 detik) dan `CRITICAL` (> 1800 detik) pada sesi presentasi maksimal 5 menit tanpa mengubah ambang batas produksi di MySQL, mode `SIMULATOR_PREAGED_DEMO=true` (ADR-0004) menyuntikkan riwayat *event-time* mundur bagi `FRG-PHARM-01` (`t - 270s`, suhu 9,5 °C) dan `FRG-LAB-01` (`t - 1770s`, suhu 9,5 °C). Pada eksekusi *clean-boot* Seam 2 (`tests/test_e2e_live_stack.py`), kedua **OperationalAlert** (`WARNING` untuk `FRG-PHARM-01` dan `CRITICAL` untuk `FRG-LAB-01`) muncul di `serving.rt_active_alerts` dan Dashboard 01 Grafana dalam **<= 1 menit** dengan nol baris duplikat.

---

## 7. Tiga Temuan Berbasis Data (Analisis 7 Hari — `src/sql/analytics/seven_day_queries.sql`)

Seluruh temuan berikut diturunkan langsung dari view `dw.v_top_violating_locations_7d`, `dw.v_violations_by_hour_shift_7d`, `dw.v_ups_cold_chain_correlation_7d`, dan `dw.v_cold_chain_compliance_7d` pada `src/sql/analytics/seven_day_queries.sql`:

### Temuan 1 — `LOC-PHARM-COLD02` (`FRG-PHARM-02`, `ZONE-PHARM`) adalah Sumber Pelanggaran Terbanyak akibat Pintu Terbuka Berulang Saat Distribusi Hari Kerja
- **Bukti Data:** Dari **196** total **OperationalAlert** di `dw.fact_alert`, `LOC-PHARM-COLD02` (`FRG-PHARM-02`) menyumbang **105** peringatan (**53,57%** dari seluruh peringatan rumah sakit, seluruhnya `FRIDGE_TEMP_EXCURSION` tingkat `WARNING`, total durasi **1.047,0 menit**).
- **Pola Harian:** `FRG-PHARM-02` mencatat **ComplianceRate** terendah sebesar **89,61%** selama 7 hari: pada akhir pekan (`2026-11-29` dan `2026-12-05`) kepatuhan mencapai **100,00%** (0 excursion), sedangkan pada lima hari kerja (`2026-11-30` s.d. `2026-12-04`) kepatuhan turun ke **85,35%–85,62%** dengan tepat **21** `WARNING` excursion per hari (207–211 menit/hari), **100%** disebabkan oleh `DOOR_LEFT_OPEN`. Sebaliknya, tiga **MedicineFridge** lain di `ZONE-PHARM` (`FRG-PHARM-01`, `FRG-PHARM-03`, `FRG-PHARM-04`) yang hanya mengalami bukaan pintu singkat mencatat 69–70 `MINOR` excursion dengan rata-rata **ComplianceRate** **99,26%–99,30%**.
- **Rekomendasi Operasional:** Pasang penutup pintu otomatis (*self-closing latch*) atau alarm lokal buzzer pintu terbuka > 2 menit pada `FRG-PHARM-02` serta terapkan SOP pengambilan obat terjadwal berkelompok.

### Temuan 2 — Pelanggaran Memuncak pada Jam 13:00–14:00 WIB dan Terkonsentrasi di `HospitalShift` `Pagi` (69,39%) serta `Siang` (30,61%)
- **Bukti Data:** Agregasi `dw.v_violations_by_hour_shift_7d` menunjukkan distribusi **196** peringatan berdasarkan **HospitalShift**:
  - **Pagi (07:00–13:59 WIB):** **136** **OperationalAlert** (**69,39%**, terdiri atas **97** **ColdChainExcursion** — yaitu 90 pada `FRG-PHARM-02` dan 7 pada `FRG-LAB-01` — serta **39** `UPS-LAB-01`).
  - **Siang (14:00–20:59 WIB):** **60** **OperationalAlert** (**30,61%**, terdiri atas **22** **ColdChainExcursion** — yaitu 15 pada `FRG-PHARM-02` dan 7 pada `FRG-LAB-01` — serta **38** `UPS-LAB-01`).
  - **Malam (21:00–06:59 WIB):** **0** **OperationalAlert** (**0,00%**).
- **Puncak Per Jam WIB:** Puncak tajam terjadi tepat pada **pukul 13:00 WIB (`Pagi`, 61 peringatan)** dan **pukul 14:00 WIB (`Siang`, 60 peringatan)** — gabungan dua jam tersebut menghasilkan **121 dari 196 peringatan (61,73%)** karena tumpang tindih antara jam distribusi akhir farmasi dan lonjakan beban sore laboratorium. Pada jam `08:00–12:00 WIB`, jumlah peringatan stabil di angka **15 peringatan/jam** (seluruhnya `FRG-PHARM-02`).
- **Rekomendasi Operasional:** Jadwalkan inspeksi keliling teknisi fasilitas sebelum pukul `12:45 WIB` dan pisahkan aktivitas pengujian alat berdaya tinggi di laboratorium dari jam puncak distribusi farmasi.

### Temuan 3 — Korelasi Kuat Gangguan `UpsUnit` (`UPS-LAB-01`) terhadap `ColdChainExcursion` pada `ZONE-LAB`, Sementara `CriticalRoom` Tetap Stabil 100%
- **Bukti Data:** Kueri `dw.v_ups_cold_chain_correlation_7d` membuktikan bahwa `ZONE-LAB` adalah satu-satunya **HospitalZone** yang mengalami mode baterai (`on_battery=true`), yakni sebanyak **292** pembacaan tersebar pada **14** jam berbeda selama 7 hari (`UPS-LAB-01`: rata-rata beban 46,06%, puncak beban **93,44%**, baterai minimum **62,54%**, memicu **77** peringatan = 63 `UPS_HIGH_LOAD` + 14 `UPS_ON_BATTERY` dengan total durasi **1.079,0 menit**).
- **Dampak Lintas-Perangkat:** Seluruh **14** **ColdChainExcursion** pada `FRG-LAB-01` (**ComplianceRate** **96,72%**, total **331,0 menit**, 2 **ColdChainExcursion** per hari pada pukul 13:18 & 14:18 WIB) teratribusi **100,00%** ke `UPS_POWER_EVENT`. Sementara itu, **CriticalRoom** pada `ZONE-ICU` (rata-rata `21,64 °C`, `49,17%`, `5,72 Pa`) dan `ZONE-OK` (rata-rata `21,18 °C`, `47,71%`, `6,37 Pa`) serta `FRG-ICU-01`, `FRG-OK-01`, dan `FRG-LAB-02` mempertahankan kepatuhan **100,00%** tanpa satu pun **OperationalAlert**.
- **Rekomendasi Operasional:** Pindahkan beban non-kritis dari sirkuit `UPS-LAB-01` atau tambahkan kapasitas UPS khusus untuk rak reagen `FRG-LAB-01` agar pemindahan ke mode baterai tidak mengganggu kompresor pendingin.

---

## 8. Visualisasi Grafana, Reprodusibilitas, & Suite Pengujian Otomatis (Bonus)

1. **Dashboard Grafana Auto-Provisioned (Folder `PID-D-1B Hospital`):**
   - `01 - Real-Time Operations & Cold-Chain` (`pid-d-1b-realtime`, *auto-refresh* 5 detik): menampilkan 4 panel KPI (20 perangkat aktif, jumlah perangkat unik dalam alert, peringatan `WARNING`, peringatan `CRITICAL`), tabel `Active OperationalAlert` bebas duplikasi lengkap dengan `excursion_cause` dan durasi berjalan, serta grafik *timeseries* window 1 menit dan 15 menit terpisah untuk **MedicineFridge**, **CriticalRoom**, dan **UpsUnit**.
   - `02 - Historical Analytics (7 Days) & Data Quality` (`pid-d-1b-historical-dq`, *refresh* 30 detik): menampilkan **ComplianceRate** 7 hari per **MedicineFridge**, ranking **Location** dan jam/**HospitalShift** pelanggaran terbanyak, korelasi `UpsUnit` vs **ColdChainExcursion**, perbandingan *Injected vs Caught* 4 jenis **DataQualityAnomaly**, serta log 50 **QuarantinedReading** terbaru.
2. **Pengujian Otomatis (`pytest`, Fitur Bonus):**
   - **Seam 1 (Offline, Tanpa Kontainer):** menguji kontrak 4-tahap DQ, mesin status **ColdChainExcursion**, aturan `CriticalRoom`/`UpsUnit`, backfill & idempotensi Star Schema, struktur provisioning & SQL panel Grafana, kontrak Airflow DAG, anggaran memori, kebersihan repositori, serta kelengkapan paket pengumpulan. Eksekusi offline pada `.venv` lokal melewati seluruh 10 berkas uji yang tidak bergantung pada paket host opsional (`test_airflow_etl.py`, `test_backfill_etl.py`, `test_domain_engine.py`, `test_dq_engine.py`, `test_grafana_historical.py`, `test_grafana_realtime.py`, `test_reproducibility_contracts.py`, `test_stateful_alerts.py`, `test_streaming_serving.py`, dan `test_submission_package.py`) dengan hasil **`60 passed, 6 skipped, 1 deselected`** (6 *skipped* adalah tes Seam 2 live stack dan 1 *deselected* + `test_simulator_bridge.py` membutuhkan `pyyaml`/`confluent_kafka` yang terpasang di kontainer Docker).
   - **Seam 2 (Live Stack Smoke Test — `tests/test_e2e_live_stack.py`):** diverifikasi pada tiket 13 melalui *clean-boot* (`RUN_E2E_SMOKE=1 E2E_CLEAN_BOOT=1`) dengan hasil **`6 passed in 176.14s`**, membuktikan seluruh 11 layanan *healthy*, 2 job *one-shot* `Exited (0)`, backfill 7 hari + pertumbuhan live MongoDB, window `serving` 1m/15m, alert demo `FRG-PHARM-01` (`WARNING`) & `FRG-LAB-01` (`CRITICAL`) muncul `<= 60s` bebas duplikasi, *manual trigger* tengah jam Airflow `hospital_batch_etl_dag` berjalan idempoten, dan kedua dashboard Grafana sehat.

---

## 9. Pernyataan Penggunaan AI Generatif

Sesuai kebijakan mata kuliah PID mengenai transparansi penggunaan AI generatif, kelompok **PID-D-1B** menyatakan bahwa alat AI generatif (asisten pengkodean berbasis LLM di lingkungan Antigravity/IDE) digunakan sebagai **alat bantu kolaborasi teknis** pada bagian-bagian berikut:

1. **Perancangan Arsitektur & Dokumentasi Keputusan:** Membantu menyusun dokumen spesifikasi teknis (`.scratch/hospital-cold-chain-pipeline/spec.md`), *Architecture Decision Records* (`docs/adr/0001`–`0009`), serta diagram Mermaid pada laporan ini.
2. **Boilerplate Kode & Konfigurasi Infrastruktur:** Membantu menghasilkan kerangka kode Python (simulator, bridge MQTT→Kafka, `mongo-sink`, `src/streaming/`, `src/etl/`), konfigurasi `docker-compose.yml` (penyetelan batas memori dan *entrypoint* Airflow), struktur JSON dashboard Grafana, serta suite pengujian `pytest` (Seam 1 & Seam 2).
3. **Verifikasi & Penyuntingan Laporan/Slide:** Membantu mengekstrak statistik deterministik dari backfill `BACKFILL_SEED=42` dan merapikan struktur Bahasa Indonesia pada `laporan.md`, slide, dan skrip demo.

Seluruh logika domain, skema database, ambang batas, validasi hasil terhadap kontainer Docker Compose nyata, serta peninjauan ulang kode dan refleksi individu dilakukan, diuji, dan dipertanggungjawabkan penuh oleh ketiga anggota kelompok (**Joab Suliyan Purba**, **Mochammad Salman Al Farizy**, dan **Stefanus Evan Anggawardhana**) sesuai pembagian komponen masing-masing:
- **Evan :** simulator, bridge, `mongo-sink`, Spark Structured Streaming, shared ETL + Airflow DAG, DDL Star Schema `dw`, `docker-compose.yml`, dan suite `pytest`.
- **Joab :** skema & seed master data MySQL (`01_schema.sql`, `02_seed.sql`), inisialisasi & indeks TTL MongoDB (`init_mongo.js`), serta view & kueri analitik 7 hari (`04_analytics_views.sql`, `seven_day_queries.sql`).
- **Salman :** provisioning datasource & kedua dashboard Grafana (`01_realtime_operations.json`, `02_historical_analytics_dq.json`), panduan `README.md`, slide presentasi (`slides.pdf`), dan naskah video demo (`docs/demo-script.md`).

# Refleksi Individu Proyek Akhir PID — Stefanus Evan Anggawardhana

| Atribut | Keterangan |
|---|---|
| **Nama Lengkap** | Stefanus Evan Anggawardhana |
| **NIM** | `245150307111039` |
| **Kelompok / Topik** | PID-D-1B — Topik 1 Varian B (Rumah Sakit) |

---

## 1. Kontribusi Komponen

Pada proyek akhir kelompok PID-D-1B, saya menangani komponen inti pemrosesan data dan orkestrasi infrastruktur:

1. **Simulator, Backfill Deterministik, Injeksi Anomali, & Demo *Pre-Aged* (`src/simulator/`):**
   - Membangun `HospitalTelemetryGenerator` (`telemetry.py`) untuk 20 perangkat dengan pola operasional realistis per **HospitalZone** (ICU 24/7 dengan puncak pergantian **HospitalShift**, OK jam kerja 07:00–16:00, Farmasi siklus pintu terbuka `FRG-PHARM-02` di jam distribusi, dan lonjakan beban sore `UPS-LAB-01` yang memicu kenaikan suhu `FRG-LAB-01`).
   - Mengimplementasikan `AnomalyInjector` (`anomaly.py`) dan `manifest_store.py` untuk menyisipkan 4 jenis **DataQualityAnomaly** (`null_value`, `out_of_range`, `duplicate`, `inconsistent_format`) secara saling eksklusif tanpa menaruh field `is_dirty` di **TelemetryReading**, serta backfill 7 hari deterministik (`backfill.py`, `BACKFILL_SEED=42`, ~201.600 dokumen).
   - Membangun skenario *pre-aged excursion* (`demo.py`, ADR-0004) agar transisi `WARNING` (> 300s) dan `CRITICAL` (> 1800s) teramati live dalam <= 1 menit tanpa mengubah ambang produksi MySQL.

2. **Ingesti Streaming, Arsip Mentah Mandiri, & Spark Structured Streaming (`src/bridge/`, `src/mongo/raw_sink.py`, `src/streaming/`):**
   - Membangun `mqtt_kafka_bridge.py` (topik MQTT `hospital/#` → Kafka `hospital.telemetry.raw` 4 partisi dengan key `device_id`) dan `raw_sink.py` (consumer mandiri MongoDB yang menyimpan **TelemetryReading** mentah apa adanya beserta `ingested_at`).
   - Membangun job Spark Structured Streaming `local[2]` (`spark_job.py`, `pipeline.py`, `alerts.py`, `master_data.py`, `serving_store.py`) untuk agregasi window 1m dan 15m terpisah per `(location_id, device_type)`, pembersihan 4-tahap, evaluasi mesin status **ColdChainExcursion** persisten di `serving.rt_excursion_state`, deduplikasi `serving.rt_active_alerts` (`ACTIVE` → `ESCALATED` → `RESOLVED`), refresh ambang MySQL <= 30 detik, dan housekeeping 24 jam.

3. **Paket ETL Bersama, Airflow DAG, Star Schema DDL, Docker Compose, & Suite `pytest` (`src/etl/`, `src/airflow/`, `src/sql/postgres/01..03`, `docker-compose.yml`, `tests/`):**
   - Menyatukan logika validasi 4-tahap (`dq.py`), mesin domain (`domain.py` dengan grace pemulihan 30s, atribusi **ExcursionCause**, pemecahan lintas tengah malam WIB untuk **ComplianceRate**), dan loader Star Schema (`star_schema.py`, `pipeline.py`) agar `init-backfill` dan `hospital_batch_etl_dag` (`@hourly` + *manual trigger* tengah jam) identik dan 100% idempoten.
   - Mengorkestrasi seluruh kontainer di `docker-compose.yml` dan membangun suite pengujian otomatis `pytest` Seam 1 (offline) dan Seam 2 (`tests/test_e2e_live_stack.py` live Docker Compose smoke test).

---

## 2. Kendala Teknis dan Solusi

1. **OOM / Crash Subproses `airflow standalone` pada Anggaran RAM ~3,3 GiB:**
   - *Kendala:* Saat uji *clean-boot* Seam 2 di tiket 13, `airflow standalone` memakan memori berlebih karena memuat 7 paket *provider* cloud yang tidak terpakai dan menyalakan proses `triggerer`, sehingga *webserver* kadang mati tanpa membuat kontainer keluar.
   - *Solusi:* Menghapus 7 paket *provider* cloud yang tidak dipakai pada `Dockerfile.airflow`, menyetel `WORKER_REFRESH_INTERVAL=0`, `WEB_SERVER_MASTER_TIMEOUT=300`, dan `MALLOC_ARENA_MAX=2`, serta mengganti `src/airflow/entrypoint.sh` agar menjalankan `airflow scheduler` dan `airflow webserver` secara langsung dengan `wait -n`. Pemakaian RAM aktual seluruh 11 kontainer turun menjadi **~2,26 GiB RSS** (jauh di bawah batas 3,33 GiB).

2. **Menjamin *Manual Trigger* Airflow Tengah Jam Tetap Idempoten Lintas Tengah Malam WIB:**
   - *Kendala:* Memicu DAG di tengah jam berisiko memotong **ColdChainExcursion** yang dimulai pada hari sebelumnya atau menduplikasi hitungan jam bila dijalankan berulang kali.
   - *Solusi:* Menerapkan strategi ADR-0009 pada `src/etl/pipeline.py`: menarik *carry-over* mulai `00:00 WIB` hari sebelumnya (`H-1`), mengevaluasi ulang tanggal WIB terdampak secara utuh untuk `fact_alert` dan `fact_cold_chain_daily`, menjaga `fact_dq_report` pada granularitas per jam, serta memakai `ON CONFLICT DO UPDATE` di seluruh tabel `dw.*`.

3. **Menjaga Kesamaan Perilaku Antara Backfill 1-Menit dan Live Stream 1-Detik:**
   - *Kendala:* Jika durasi **ColdChainExcursion** dihitung dari jumlah baris, cadangan 60 detik/baris tidak akan cocok dengan aliran 1 detik/baris.
   - *Solusi:* Seluruh perhitungan durasi pada `DomainEngine` memakai selisih *event-time* (ADR-0002), sehingga ambang `300s`/`1800s` berlaku konsisten di batch ETL maupun Spark Streaming.

---

## 3. Pembelajaran dan Kesiapan Tanya Jawab

- **Pembelajaran Utama:**
  - Pengujian di dua seam (*Seam 1 offline domain/DQ contracts* dan *Seam 2 clean-boot Docker Compose smoke test*) sangat krusial untuk menemukan *regression* nyata seperti crash Airflow saat *cold start* dan memastikan idempotensi *manual trigger* sebelum sistem didemokan.
  - Menyimpan state **ColdChainExcursion** secara persisten di `serving.rt_excursion_state` (ADR-0006) membuat pemrosesan *single-node* Spark `local[2]` tetap tangguh terhadap restart tanpa kompleksitas klaster besar.
- **Kesiapan Tanya Jawab & Modifikasi Kecil:**
  - Saya siap menjelaskan alur kode di `src/simulator/`, `src/bridge/`, `src/mongo/raw_sink.py`, `src/streaming/`, `src/etl/`, `src/airflow/`, dan suite `tests/`. Saat sesi tanya jawab, saya siap mengubah laju injeksi `DQ_*_RATE`, memodifikasi parameter skenario *pre-aged demo*, mendemokan perubahan ambang batas MySQL yang otomatis terbaca Spark dalam <= 30 detik, atau menambah kasus uji pada `pytest`.

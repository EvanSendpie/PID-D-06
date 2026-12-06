# Refleksi Individu Proyek Akhir PID — Joab Suliyan Purba

| Atribut | Keterangan |
|---|---|
| **Nama Lengkap** | Joab Suliyan Purba |
| **NIM** | `225150307111061` |
| **Kelompok / Topik** | PID-D-06 — Topik 1 Varian B (Rumah Sakit) |

---

## 1. Kontribusi Komponen

Pada proyek akhir kelompok PID-D-06, saya bertanggung jawab atas perancangan dan implementasi lapisan **master data MySQL**, **inisialisasi & indeks arsip mentah MongoDB**, serta **view dan kueri analitik 7 hari di Data Warehouse PostgreSQL**:

1. **Skema & Seed Master Data MySQL (`src/sql/mysql/01_schema.sql` dan `src/sql/mysql/02_seed.sql`):**
   - Merancang 5 tabel relasional pada database `hospital_master`: `hospital_zones`, `locations`, `devices`, `device_thresholds`, dan `operational_alert_rules`.
   - Menambahkan *generated column* `ups_only_zone` (dengan `UNIQUE KEY uq_devices_one_ups_per_zone`) dan `ups_target_type` (dengan *composite foreign key* `fk_devices_ups_zone`) untuk menjamin pada tingkat database bahwa setiap **HospitalZone** (`ZONE-ICU`, `ZONE-OK`, `ZONE-PHARM`, `ZONE-LAB`) dilindungi oleh tepat satu **UpsUnit**, serta seluruh **CriticalRoom** (8 unit) dan **MedicineFridge** (8 unit) hanya merujuk ke **UpsUnit** di **HospitalZone** yang sama.
   - Mengisi 20 **Location** dan 20 perangkat secara idempoten (`ON DUPLICATE KEY UPDATE`), serta memisahkan **batas plausibilitas fisik** (`physical_min..physical_max`) dan **batas operasional normal** (`normal_min..normal_max` + durasi `warning_duration_sec=300`, `critical_duration_sec=1800`, `recovery_grace_sec=30`) pada `device_thresholds` dan 9 aturan deklaratif `operational_alert_rules`.

2. **Inisialisasi & Indeks MongoDB (`src/mongo/init_mongo.js`):**
   - Menulis skrip inisialisasi idempoten (aman dijalankan ulang lewat `mongosh`) untuk koleksi `telemetry_raw` dan koleksi manifest terpisah `dq_injection_manifest` (ADR-0005).
   - Menetapkan indeks TTL 14 hari `idx_telemetry_raw_ingested_at_ttl` pada `{ ingested_at: 1 }` (`expireAfterSeconds` dari `MONGO_RAW_RETENTION_DAYS`) serta indeks komposit `idx_telemetry_raw_device_timestamp` pada `{ device_id: 1, timestamp: 1 }` untuk mempercepat pencarian dan deduplikasi.

3. **View & Kueri Analitik 7 Hari (`src/sql/postgres/04_analytics_views.sql` dan `src/sql/analytics/seven_day_queries.sql`):**
   - Menyusun 5 view analitik berbasis jendela 7 hari kalender WIB (`MAX(date_wib) - INTERVAL '6 days'`): `dw.v_top_violating_locations_7d`, `dw.v_violations_by_hour_shift_7d`, `dw.v_ups_cold_chain_correlation_7d`, `dw.v_cold_chain_compliance_7d`, dan `dw.v_dq_reconciliation_7d`.
   - Menyediakan 6 kueri siap pakai di `src/sql/analytics/seven_day_queries.sql` untuk menjawab **Location** dan **HospitalZone** pelanggar terbanyak, puncak jam WIB dan **HospitalShift** (`Pagi`, `Siang`, `Malam`), korelasi gangguan **UpsUnit** terhadap **ColdChainExcursion**, dan rekonsiliasi *Injected vs Caught*.

---

## 2. Kendala Teknis dan Solusi

1. **Menjaga Relasi Ketat 1 `UpsUnit` per `HospitalZone` di MySQL Tanpa Trigger Kompleks:**
   - *Kendala:* Pada desain awal, relasi `devices.ups_device_id` ke `devices.device_id` saja masih memungkinkan dua **UpsUnit** berada di satu **HospitalZone** yang sama atau sebuah **MedicineFridge** menunjuk **UpsUnit** di **HospitalZone** lain.
   - *Solusi:* Menggunakan dua *stored generated column* di `src/sql/mysql/01_schema.sql`: `ups_only_zone` (diikuti `UNIQUE KEY`) memastikan paling banyak satu `ups_unit` per `zone_id`, sedangkan `ups_target_type` + `fk_devices_ups_zone` memaksa referensi `ups_device_id` cocok pada `(device_id, zone_id, 'ups_unit')`.

2. **Konsistensi Retensi 14 Hari MongoDB Saat Variabel Lingkungan Diubah:**
   - *Kendala:* Apabila `MONGO_RAW_RETENTION_DAYS` diubah setelah indeks TTL terlanjur dibuat, `createIndex` ulang di MongoDB akan gagal jika opsi `expireAfterSeconds` berbeda.
   - *Solusi:* Menambahkan fungsi `ensureIndex` di `src/mongo/init_mongo.js` yang mengecek indeks eksisting dan memanggil perintah `collMod` apabila nilai `expireAfterSeconds` berubah, sehingga skrip tetap idempoten.

3. **Menjaga Kueri Analitik 7 Hari Tetap Akurat untuk Data Historis Deterministik:**
   - *Kendala:* Menggunakan `NOW()` langsung pada view 7 hari bisa menggeser rentang tanggal apabila backfill dijalankan dengan `BACKFILL_END_TS` tertentu atau melintasi batas UTC vs WIB.
   - *Solusi:* Seluruh view di `src/sql/postgres/04_analytics_views.sql` memakai CTE `anchor` berbasis `COALESCE(MAX(date_wib), (NOW() AT TIME ZONE 'Asia/Jakarta')::date)` sehingga hasil 7 hari selalu sinkron dengan dimensi `dw.dim_time`.

---

## 3. Pembelajaran dan Kesiapan Tanya Jawab

- **Pembelajaran Utama:**
  - Memahami mengapa **master data** tidak boleh sekadar menjadi tabel statis: pemisahan batas plausibilitas fisik vs batas operasional normal di MySQL memungkinkan Spark dan ETL Pandas memisahkan **QuarantinedReading** (`DataQualityAnomaly`) dari **ColdChainExcursion** secara dinamis (termasuk uji ubah batas MySQL <= 30 detik tanpa restart Spark).
  - Memahami bagaimana indeks TTL MongoDB bekerja pada tipe data BSON `Date` (`ingested_at`) dan pentingnya memisahkan koleksi manifest *ground-truth* agar audit *Injected vs Caught* tetap jujur tanpa label `is_dirty`.
- **Kesiapan Tanya Jawab & Modifikasi Kecil:**
  - Saya siap menjelaskan seluruh skema `01_schema.sql`, `02_seed.sql`, `init_mongo.js`, dan kueri `04_analytics_views.sql` / `seven_day_queries.sql`, serta melakukan modifikasi langsung saat sesi tanya jawab—seperti menambah baris ambang batas di MySQL (`device_thresholds` / `operational_alert_rules`), menyesuaikan `MONGO_RAW_RETENTION_DAYS`, atau menambahkan filter/agregasi baru pada view `dw.v_*_7d`.

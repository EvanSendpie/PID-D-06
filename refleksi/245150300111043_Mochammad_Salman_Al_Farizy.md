# Refleksi Individu Proyek Akhir PID — Mochammad Salman Al Farizy

| Atribut | Keterangan |
|---|---|
| **Nama Lengkap** | Mochammad Salman Al Farizy |
| **NIM** | 245150300111043 |
| **Kelompok / Topik** | PID-D-06 — Topik 1 Varian B (Rumah Sakit) |

---

## 1. Kontribusi Komponen

Pada proyek akhir kelompok `PID-D-06`, saya berfokus pada lapisan visualisasi **Grafana (auto-provisioned)**, penyusunan **panduan reprodusibilitas dari nol**, serta **materi presentasi dan naskah demo**:

### A. Provisioning Grafana Otomatis (`src/grafana/provisioning/`)
- Menyiapkan `src/grafana/provisioning/datasources/postgres.yml` untuk menghubungkan Grafana secara otomatis ke PostgreSQL `hospital_dw` menggunakan kredensial variabel lingkungan (`DW_DB_USER`, `DW_DB_PASSWORD`, `DW_DB_NAME`) dengan konfigurasi *connection pooling* yang aman.
- Menyiapkan `src/grafana/provisioning/dashboards/dashboards.yml` agar kedua dashboard JSON langsung terpasang di folder **PID-D-06 Hospital** begitu `docker compose up` selesai dijalankan tanpa perlu konfigurasi manual di antarmuka Grafana.

### B. Dashboard 01 — *01 - Real-Time Operations & Cold-Chain* (`src/grafana/dashboards/01_realtime_operations.json`)
- Mengonfigurasi *auto-refresh* setiap **5 detik** yang membaca schema `serving`:
  - **4 panel KPI:** *Active Devices*, *Devices in Alert* (berbasis `COUNT(DISTINCT device_id) WHERE status IN ('ACTIVE', 'ESCALATED')`), *Active WARNING Alerts*, dan *Active CRITICAL Alerts*.
  - **Tabel `OperationalAlert` aktif** yang bebas duplikasi lengkap dengan `excursion_cause` dan durasi berjalan.
  - **Grafik time-series window 1 menit dan 15 menit** yang dipisahkan secara tegas antara `MedicineFridge` (2,0–8,0 °C), `CriticalRoom` (20–24 °C dan tekanan positif ≥ 2,5 Pa), dan `UpsUnit` (beban % dan baterai %).

### C. Dashboard 02 — *02 - Historical Analytics (7 Days) & Data Quality* (`src/grafana/dashboards/02_historical_analytics_dq.json`)
- Menghubungkan seluruh panel analitik ke view dan tabel warehouse: `dw.v_cold_chain_compliance_7d`, `dw.v_top_violating_locations_7d`, `dw.v_violations_by_hour_shift_7d`, `dw.v_ups_cold_chain_correlation_7d`, `dw.v_dq_reconciliation_7d`, `dw.fact_dq_report`, dan `dw.dq_quarantine`.
- Menampilkan grafik harian `ComplianceRate` dan jumlah `ColdChainExcursion` per `MedicineFridge`, peringkat `Location` dan jam WIB/`HospitalShift` (*Pagi*, *Siang*, *Malam*), perbandingan *Injected vs. Caught* untuk 4 jenis `DataQualityAnomaly`, serta tabel audit 50 `QuarantinedReading` terbaru.

### D. Panduan Reprodusibilitas, Slide, & Naskah Demo (`README.md`, `docs/slides.html`, `slides.pdf`, `docs/demo-script.md`, `video-demo.link`)
- Menyusun panduan langkah demi langkah di `README.md`: menyalin `.env.example` → `.env`, menjalankan `docker compose down -v` dan `docker compose up -d --build`, daftar URL & kredensial layanan, cara memicu mode demo (`SIMULATOR_PREAGED_DEMO=true`), manual trigger Airflow, penyesuaian `*_HOST_PORT` bila terjadi bentrok port, serta cara menjalankan pengujian `pytest` Seam 1 & Seam 2.
- Menyusun dek presentasi 12 slide (`docs/slides.html` → `slides.pdf`) beserta naskah demo berdurasi tepat ≤ 5 menit (`docs/demo-script.md`).

---

## 2. Kendala Teknis dan Solusi

1. **Mencegah Pencampuran Skala Suhu & Penghitungan KPI Ganda di Dashboard Real-Time**
   - **Kendala:** Jika grafik suhu menggabungkan seluruh perangkat dalam satu kueri, suhu `CriticalRoom` (20–24 °C) dan `MedicineFridge` (2–8 °C) berada pada rentang yang jauh berbeda sehingga batas kepatuhan rantai dingin sulit dibaca. Selain itu, satu perangkat dapat memenuhi lebih dari satu aturan alert pada saat bersamaan.
   - **Solusi:** Memisahkan panel dan filter SQL berdasarkan `device_type` pada `serving.rt_window_1m` dan `serving.rt_window_15m`, serta menerapkan `COUNT(DISTINCT device_id)` untuk panel KPI *Devices in Alert* dan `UNIQUE(alert_dedup_key)` pada tabel `serving.rt_active_alerts`.

2. **Menampilkan Timestamp Lokal WIB Secara Konsisten di Panel PostgreSQL**
   - **Kendala:** PostgreSQL menyimpan `TIMESTAMPTZ` dalam UTC sehingga pengelompokan jam pada grafik historis berisiko bergeser 7 jam apabila tidak dikonversi secara eksplisit.
   - **Solusi:** Menggunakan kolom berbasis WIB pada `dim_time` (`hour_wib`, `date_wib`, `hospital_shift`) serta konversi zona waktu eksplisit ke `Asia/Jakarta` pada kueri panel *time-series* dan tabel audit di `02_historical_analytics_dq.json`.

3. **Memastikan Ekspor Slide PDF 16:9 Tidak Meluber ke Halaman Kosong Tambahan**
   - **Kendala:** Saat mengekspor HTML presentasi menjadi `slides.pdf`, kontainer slide tanpa tinggi tetap mudah meluber beberapa piksel dan menghasilkan halaman ekstra kosong.
   - **Solusi:** Menetapkan ukuran `@page { size: 13.333in 7.5in; margin: 0; }` dan `height: 7.5in; overflow: hidden;` pada setiap elemen `.slide` di `docs/slides.html`, lalu memverifikasi bahwa jumlah halaman PDF tepat 12 halaman.

---

## 3. Pembelajaran dan Kesiapan Tanya Jawab

### Pembelajaran Utama
- Memahami alur *provisioning as code* pada Grafana (datasource YAML + dashboard JSON) agar lingkungan visualisasi langsung siap pakai di komputer penguji tanpa langkah klik manual.
- Memahami keterkaitan langsung antara tabel `serving` (latensi rendah 5 detik untuk pemantauan operasional) dan Star Schema `dw` (agregasi historis 7 hari & audit kualitas data) sehingga setiap metrik pada grafik dapat ditelusuri kembali ke kueri SQL sumbernya.

### Kesiapan Tanya Jawab & Modifikasi Kecil
Saya siap menjelaskan seluruh kueri SQL panel pada `01_realtime_operations.json` dan `02_historical_analytics_dq.json`, konfigurasi *provisioning* YAML Grafana, serta panduan eksekusi dari nol pada `README.md`. Pada sesi tanya jawab, saya juga siap melakukan modifikasi kecil secara langsung, seperti mengubah interval *refresh* dashboard, menyesuaikan atau menambah garis ambang batas (*threshold line*) maupun panel baru di Grafana, serta memperbarui konfigurasi port pada `.env` dan `README.md`.

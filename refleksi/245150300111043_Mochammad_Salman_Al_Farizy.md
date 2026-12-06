# Refleksi Individu Proyek Akhir PID — Mochammad Salman Al Farizy

| Atribut | Keterangan |
|---|---|
| **Nama Lengkap** | Mochammad Salman Al Farizy |
| **NIM** | `245150300111043` |
| **Kelompok / Topik** | PID-D-1B — Topik 1 Varian B (Rumah Sakit) |

---

## 1. Kontribusi Komponen

Pada proyek akhir kelompok PID-D-1B, saya berfokus pada lapisan **visualisasi Grafana (*auto-provisioned*)**, **panduan reprodusibilitas dari nol**, serta **penyusunan materi presentasi dan skrip demo**:

1. **Provisioning Grafana Otomatis (`src/grafana/provisioning/`):**
   - Menyiapkan `src/grafana/provisioning/datasources/postgres.yml` untuk menghubungkan Grafana secara otomatis ke PostgreSQL `hospital_dw` menggunakan kredensial variabel lingkungan (`DW_DB_USER`, `DW_DB_PASSWORD`, `DW_DB_NAME`) dengan *connection pooling* aman.
   - Menyiapkan `src/grafana/provisioning/dashboards/dashboards.yml` agar kedua dashboard JSON langsung terpasang di folder `PID-D-1B Hospital` begitu `docker compose up` selesai tanpa konfigurasi manual di UI.

2. **Dashboard 01 — `01 - Real-Time Operations & Cold-Chain` (`src/grafana/dashboards/01_realtime_operations.json`):**
   - Mengonfigurasi *auto-refresh* `5s` membaca schema `serving`: 4 panel KPI (`Active Devices`, `Devices in Alert` berbasis `COUNT(DISTINCT device_id) WHERE status IN ('ACTIVE', 'ESCALATED')`, `Active WARNING Alerts`, dan `Active CRITICAL Alerts`), tabel `Active OperationalAlert` bebas duplikasi lengkap dengan `excursion_cause` dan durasi berjalan, serta grafik *timeseries* window `1m` dan `15m` yang dipisah ketat antara **MedicineFridge** (2,0–8,0 °C), **CriticalRoom** (20–24 °C dan tekanan positif >= 2,5 Pa), dan **UpsUnit** (beban % dan baterai %).

3. **Dashboard 02 — `02 - Historical Analytics (7 Days) & Data Quality` (`src/grafana/dashboards/02_historical_analytics_dq.json`):**
   - Menghubungkan panel-panel analitik ke `dw.v_cold_chain_compliance_7d`, `dw.v_top_violating_locations_7d`, `dw.v_violations_by_hour_shift_7d`, `dw.v_ups_cold_chain_correlation_7d`, `dw.v_dq_reconciliation_7d`, `dw.fact_dq_report`, dan `dw.dq_quarantine`.
   - Menampilkan grafik harian **ComplianceRate** & jumlah **ColdChainExcursion** per **MedicineFridge**, ranking **Location** dan jam WIB/**HospitalShift** (`Pagi`, `Siang`, `Malam`), perbandingan *Injected vs Caught* 4 jenis **DataQualityAnomaly**, serta tabel audit 50 **QuarantinedReading** terbaru.

4. **Panduan Reprodusibilitas, Slide, & Naskah Demo (`README.md`, `docs/slides.html`, `slides.pdf`, `docs/demo-script.md`, `video-demo.link`):**
   - Menyusun panduan langkah demi langkah di `README.md` (salin `.env.example` → `.env`, `docker compose down -v`, `docker compose up -d --build`, URL & kredensial layanan, cara memicu mode demo `SIMULATOR_PREAGED_DEMO=true`, *manual trigger* Airflow, penyesuaian `*_HOST_PORT` bila bentrok, dan menjalankan `pytest` Seam 1 & Seam 2).
   - Menyusun dek presentasi 12 slide (`docs/slides.html` → `slides.pdf`) beserta skrip demo berdurasi tepat <= 5 menit (`docs/demo-script.md`).

---

## 2. Kendala Teknis dan Solusi

1. **Mencegah Pencampuran Skala Suhu & Penghitungan KPI Ganda di Dashboard Real-Time:**
   - *Kendala:* Jika grafik suhu menggabungkan seluruh perangkat dalam satu query, suhu **CriticalRoom** (20–24 °C) dan **MedicineFridge** (2–8 °C) berada pada rentang yang berbeda jauh sehingga batas rantai dingin sulit dibaca. Selain itu, satu perangkat bisa mengalami lebih dari satu aturan alert aktif bersamaan.
   - *Solusi:* Memisahkan panel dan filter SQL berdasarkan `device_type` pada `serving.rt_window_1m` dan `serving.rt_window_15m`, serta memakai `COUNT(DISTINCT device_id)` untuk panel KPI *Devices in Alert* dan `UNIQUE(alert_dedup_key)` pada tabel `serving.rt_active_alerts`.

2. **Menampilkan Timestamp Lokal WIB Secara Konsisten di Panel PostgreSQL:**
   - *Kendala:* PostgreSQL menyimpan `TIMESTAMPTZ` dalam UTC sehingga pengelompokan jam pada grafik historis bisa bergeser 7 jam bila tidak dikonversi eksplisit.
   - *Solusi:* Mengandalkan `dim_time` berbasis WIB (`hour_wib`, `date_wib`, `hospital_shift`) serta konversi eksplisit ke `Asia/Jakarta` pada kueri panel time-series dan tabel audit di `02_historical_analytics_dq.json`.

3. **Memastikan Slide PDF 16:9 Tidak Meluber ke Halaman Kosong Tambahan:**
   - *Kendala:* Saat mengekspor HTML presentasi menjadi `slides.pdf`, kontainer slide tanpa tinggi tetap mudah meluber beberapa piksel menjadi halaman ekstra.
   - *Solusi:* Menetapkan ukuran `@page { size: 13.333in 7.5in; margin: 0; }` dan `height: 7.5in; overflow: hidden;` per elemen `.slide` di `docs/slides.html`, lalu memverifikasi jumlah halaman PDF tepat 12 halaman.

---

## 3. Pembelajaran dan Kesiapan Tanya Jawab

- **Pembelajaran Utama:**
  - Memahami alur *provisioning as code* pada Grafana (datasource + dashboard JSON) agar lingkungan visualisasi langsung siap pakai di komputer penguji tanpa langkah klik manual.
  - Memahami keterkaitan langsung antara desain tabel `serving` (latensi rendah 5 detik untuk operasi) dan Star Schema `dw` (agregasi 7 hari & audit DQ) sehingga setiap angka di grafik Grafana dapat ditelusuri kembali ke SQL sumbernya.
- **Kesiapan Tanya Jawab & Modifikasi Kecil:**
  - Saya siap menjelaskan seluruh panel SQL pada `01_realtime_operations.json` dan `02_historical_analytics_dq.json`, konfigurasi provisioning YAML, serta alur eksekusi dari nol di `README.md`. Saat sesi tanya jawab, saya siap mengubah interval *refresh*, menambah ambang garis (*threshold line*) atau panel baru di Grafana, maupun memperbarui parameter port pada `.env` dan `README.md`.

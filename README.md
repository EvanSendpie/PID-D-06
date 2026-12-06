# PID-D-1B: Hospital Energy & Cold-Chain Monitoring Pipeline

Pipeline data *end-to-end* berbasis Docker Compose untuk pemantauan ruang kritis rumah sakit (**CriticalRoom**), kepatuhan rantai dingin lemari obat/vaksin (**MedicineFridge**), dan keandalan daya cadangan (**UpsUnit**) di 4 **HospitalZone** (`ZONE-ICU`, `ZONE-OK`, `ZONE-PHARM`, `ZONE-LAB`), lengkap dengan audit kualitas data 4-tahap (*Injected vs Caught*), Star Schema Data Warehouse, orkestrasi Apache Airflow `@hourly`, dan dua dashboard Grafana *auto-provisioned*.

---

## Arsitektur Singkat & Layanan

- **Simulasi & Ingesti:** `simulator` (20 perangkat @ ~1 Hz + 4 jenis `DataQualityAnomaly` + manifest *ground-truth*), `mosquitto` (MQTT), `mqtt-kafka-bridge`, `kafka` (KRaft single-broker), `mongo-sink` -> `mongodb` (arsip mentah + manifest, TTL 14 hari).
- **Master Data & Warehouse:** `mysql` (4 zona, 20 lokasi/perangkat, ambang batas ganda), `postgres` (database terpisah `airflow` dan `hospital_dw` dengan schema `serving` + `dw`).
- **Stream & Batch ETL:** `spark-streaming` (`local[2]`, window 1m/15m, state *cold-chain excursion*, housekeeping 24 jam), `init-backfill` (*one-shot* idempoten 7 hari deterministik `BACKFILL_SEED=42`), `airflow` (scheduler + webserver, DAG `hospital_batch_etl_dag` `@hourly` & *Manual Trigger* tengah jam).
- **Visualisasi:** `grafana` (datasource PostgreSQL `hospital_dw` + 2 dashboard *auto-provisioned* dalam folder `PID-D-1B Hospital`).

---

## Prasyarat

- **Docker Engine / Docker Desktop** dengan **Docker Compose v2** (`docker compose version`)
- Alokasi RAM minimal **4 GB** untuk Docker (anggaran penggunaan aktual seluruh 11 layanan aktif sekitar **~2,3–3,3 GB**).
- **Python 3.11+** dengan `pytest` (opsional di host hanya untuk menjalankan pengujian otomatis `pytest` Seam 1 & Seam 2).

---

## 1. Salin Konfigurasi Lingkungan

Salin berkas konfigurasi contoh `.env.example` menjadi `.env` sebelum menyalakan stack. Seluruh nilai di `.env.example` adalah *placeholder* pengembangan lokal (bukan kredensial pribadi).

**Linux / macOS (Bash):**
```bash
cp .env.example .env
```

**Windows (PowerShell):**
```powershell
Copy-Item .env.example .env
```

> [!IMPORTANT]
> Jangan pernah meng-commit `.env`, direktori volume database lokal, atau kredensial pribadi ke repositori.

---

## 2. Menjalankan Sistem dari Kondisi Bersih

Untuk memastikan inisialisasi bersih tanpa sisa volume lama:

```bash
docker compose down -v
docker compose up -d --build
```

Setelah `docker compose up -d --build` dijalankan:
1. `mysql`, `mongodb`, `mosquitto`, `kafka`, dan `postgres` menyala serta membuat skema & master data secara otomatis.
2. Kontainer *one-shot* `kafka-init` membuat topik `hospital.telemetry.raw` (4 partisi) dan `hospital.alerts` (1 partisi), lalu keluar dengan kode `0`.
3. Kontainer *one-shot* `init-backfill` membangkitkan **7 hari data historis deterministik** (`BACKFILL_SEED=42`, default 1 pembacaan/menit/perangkat ≈ 201.600 dokumen mentah) beserta manifest DQ ke MongoDB, lalu memuat seluruh dimensi dan fakta Star Schema `dw.*` di PostgreSQL.
4. `airflow`, `spark-streaming`, `mqtt-kafka-bridge`, `mongo-sink`, `simulator`, dan `grafana` otomatis menyala dan menjadi `healthy` tanpa intervensi manual.

Pantau status kesehatan dan pemakaian memori kontainer:
```bash
docker compose ps
docker stats --no-stream
```

---

## 3. URL Layanan & Kredensial Default

| Layanan | URL Default | Variabel Port | Kredensial Default (`.env.example`) |
|---|---|---|---|
| **Grafana** | `http://localhost:3000` | `GRAFANA_HOST_PORT` | `admin` / `hospital_grafana_dev_pass` *(Viewer anonim aktif)* |
| **Apache Airflow** | `http://localhost:8080` | `AIRFLOW_HOST_PORT` | `admin` / `hospital_airflow_dev_pass` |
| **Spark UI** | `http://localhost:4040` | `SPARK_UI_HOST_PORT` | Tanpa login |
| **PostgreSQL (`hospital_dw`)** | `localhost:5432` | `POSTGRES_HOST_PORT` | `hospital_dw_user` / `hospital_dw_dev_pass` |
| **MySQL (`hospital_master`)** | `localhost:3306` | `MYSQL_HOST_PORT` | `hospital_master_user` / `hospital_master_dev_pass` |
| **MongoDB (`hospital_raw`)** | `localhost:27017` | `MONGO_HOST_PORT` | `hospital_mongo_admin` / `hospital_mongo_dev_pass` |
| **Mosquitto MQTT** | `localhost:1883` | `MOSQUITTO_HOST_PORT` | Tanpa autentikasi lokal |
| **Kafka External** | `localhost:9094` | `KAFKA_HOST_PORT` | `PLAINTEXT` lokal |

Di Grafana, buka menu **Dashboards → PID-D-1B Hospital**:
- **`01 - Real-Time Operations & Cold-Chain`** (*auto-refresh* 5 detik, sumber `serving`): KPI 20 perangkat aktif, perangkat dalam alert, tabel `OperationalAlert` bebas duplikasi, dan grafik window 1m/15m terpisah untuk `MedicineFridge`, `CriticalRoom`, serta `UpsUnit`.
- **`02 - Historical Analytics (7 Days) & Data Quality`** (sumber `dw`): **ComplianceRate** harian per `MedicineFridge`, lokasi & jam pelanggaran terbanyak 7 hari, distribusi per `HospitalZone` & `HospitalShift` (`Pagi`, `Siang`, `Malam`), korelasi `UpsUnit`, dan audit *Injected vs Caught* 4 jenis `DataQualityAnomaly`.

---

## 4. Memicu Skenario Demo & Verifikasi Interaktif

### A. Skenario Demo *Pre-Aged Excursion* (`WARNING` & `CRITICAL` ≤ 1 Menit)
Ambang batas produksi MySQL tetap **300 detik (`WARNING`)** dan **1800 detik (`CRITICAL`)**. Mode demo memancarkan deret *event-time* historis untuk `FRG-PHARM-01` (`t - 270s`) dan `FRG-LAB-01` (`t - 1770s`) sehingga keduanya bertransisi menjadi `WARNING` dan `CRITICAL` secara nyata dalam **≤ 1 menit**:

**Cara termudah (dari kondisi bersih):**

*Linux / macOS (Bash):*
```bash
docker compose down -v
SIMULATOR_PREAGED_DEMO=true docker compose up -d
```

*Windows (PowerShell):*
```powershell
docker compose down -v
$env:SIMULATOR_PREAGED_DEMO = "true"
docker compose up -d
```

> [!TIP]
> Jika ingin mengaktifkan demo tanpa menghapus data backfill 7 hari di MongoDB/DW, hentikan `simulator` dan `spark-streaming`, hapus baris `FRG-PHARM-01` dan `FRG-LAB-01` di `serving.rt_excursion_state` serta `serving.rt_active_alerts` agar *event-time* mundur tidak ditolak oleh `last_device_ts`, nyalakan `spark-streaming`, lalu nyalakan `simulator` dengan `SIMULATOR_PREAGED_DEMO=true`.

Untuk kembali ke mode operasional normal, atur `SIMULATOR_PREAGED_DEMO=false` (default) lalu jalankan `docker compose up -d --no-deps simulator`.

### B. *Manual Trigger* Airflow DAG Tengah Jam
1. Buka Airflow UI di `http://localhost:8080` dan masuk menggunakan kredensial dari `.env`.
2. Pilih DAG **`hospital_batch_etl_dag`** (aktif, jadwal `@hourly`) lalu klik **Trigger DAG**.
3. DAG menjalankan 5 tahap ETL secara idempoten terhadap data live jam berjalan hingga waktu saat ini (`stage_1` s.d. `stage_5`), dan hasilnya langsung terlihat di dashboard Grafana `02 - Historical Analytics (7 Days) & Data Quality`.

---

## 5. Mengatasi Konflik Port di Host

Jika salah satu port host sudah dipakai aplikasi lain di komputer penguji, ubah hanya variabel `*_HOST_PORT` pada berkas `.env` tanpa menyentuh `docker-compose.yml` maupun port internal antar-kontainer:

```dotenv
GRAFANA_HOST_PORT=13000
AIRFLOW_HOST_PORT=18080
SPARK_UI_HOST_PORT=14040
POSTGRES_HOST_PORT=15432
MYSQL_HOST_PORT=13306
MONGO_HOST_PORT=27018
MOSQUITTO_HOST_PORT=11883
KAFKA_HOST_PORT=19094
```

Lalu terapkan ulang dengan `docker compose up -d`.

---

## 6. Menjalankan Suite Pengujian Otomatis (`pytest`)

### Seam 1 — Pengujian Kontrak Domain, DQ, & Konfigurasi (100% Offline, Tanpa Kontainer)
```bash
pytest -m "not e2e" -v
```
*(Catatan: jika lingkungan Python host tidak menginstal `confluent-kafka` atau `pyyaml`, tambahkan `--ignore=tests/test_simulator_bridge.py -k "not test_airflow_dag_definition_contract_and_docker_compose_service"` atau pasang dependensi dari `requirements/`.)*

### Seam 2 — Smoke Test End-to-End Stack Hidup (`tests/test_e2e_live_stack.py`)
Suite Seam 2 hanya membutuhkan Python standar + `pytest` + `docker` CLI dan memverifikasi kesehatan 11 kontainer + 2 job *one-shot*, anggaran memori, Spark UI, master data MySQL, backfill 7 hari & pertumbuhan live MongoDB, tabel `serving` 1m/15m, kemunculan `OperationalAlert` demo `WARNING`/`CRITICAL` ≤ 1 menit bebas duplikasi, *manual trigger* idempoten `hospital_batch_etl_dag`, serta API & kedua dashboard Grafana.

**Terhadap stack yang sedang berjalan:**

*Linux / macOS (Bash):*
```bash
RUN_E2E_SMOKE=1 pytest tests/test_e2e_live_stack.py -v
```

*Windows (PowerShell):*
```powershell
$env:RUN_E2E_SMOKE = "1"
pytest tests/test_e2e_live_stack.py -v
```

**Menjalankan dari nol secara otomatis (`docker compose down -v` + clean boot dengan demo aktif):**

*Linux / macOS (Bash):*
```bash
RUN_E2E_SMOKE=1 E2E_CLEAN_BOOT=1 pytest tests/test_e2e_live_stack.py -v
```

*Windows (PowerShell):*
```powershell
$env:RUN_E2E_SMOKE = "1"
$env:E2E_CLEAN_BOOT = "1"
pytest tests/test_e2e_live_stack.py -v
```

---

## 7. Pembersihan Lingkungan

Untuk menghentikan stack sekaligus menghapus seluruh volume sementara:
```bash
docker compose down -v
```
Pastikan tidak ada berkas `.env`, volume database lokal, virtual environment (`.venv/`), atau kredensial pribadi yang ikut terarsip saat pengumpulan proyek.

---

## 8. Berkas Pengumpulan Proyek Akhir (PID-D-1B)

| Berkas | Keterangan |
|---|---|
| `laporan.md` | Laporan akhir lengkap (arsitektur, 20 perangkat, skema pesan, Star Schema, DQ *Injected vs Caught*, *cold-chain compliance*, 3 temuan berbasis data, dan pernyataan AI generatif). |
| `slides.pdf` | Dek presentasi 12 slide (sumber HTML di `docs/slides.html`). |
| `video-demo.link` | Tautan video demo maksimal 5 menit sesuai naskah di `docs/demo-script.md`. |
| `refleksi/` | Tiga berkas refleksi individu (`225150307111061_Joab_Suliyan_Purba.md`, `245150300111043_Mochammad_Salman_Al_Farizy.md`, `245150307111039_Stefanus_Evan_Anggawardhana.md`). |
| `docs/git-submission-guide.md` | Panduan penataan cabang/commit jujur per anggota dan checklist kebersihan pra-push GitHub. |

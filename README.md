# PID-D-06: Hospital Energy & Cold-Chain Monitoring Pipeline

**Proyek Akhir Mata Kuliah Pengolahan dan Integrasi Data (PID)**  
**Topik 1 — Smart Building Energy · Varian B (Rumah Sakit)**

Pipeline data *end-to-end* berbasis **Docker Compose** untuk pemantauan lingkungan ruang kritis rumah sakit (**CriticalRoom**), kepatuhan rantai dingin lemari obat/vaksin (**MedicineFridge**), dan keandalan daya cadangan (**UpsUnit**) pada 4 **HospitalZone** (`ZONE-ICU`, `ZONE-OK`, `ZONE-PHARM`, `ZONE-LAB`). Sistem ini mengintegrasikan seluruh komponen *core stack* PID: simulasi IoT, ingesti MQTT → Kafka, *stream processing* Apache Spark, arsip mentah MongoDB, master data MySQL, orkestrasi Apache Airflow + ETL Pandas dengan audit kualitas data 4-tahap (*Injected vs Caught*), Data Warehouse Star Schema PostgreSQL, serta dua dashboard Grafana *auto-provisioned*.

---

## Anggota Kelompok (PID-D-06)

| NIM | Nama Lengkap | Berkas Refleksi |
|---|---|---|
| `225150307111061` | Joab Suliyan Purba | [225150307111061_Joab_Suliyan_Purba.md](refleksi/225150307111061_Joab_Suliyan_Purba.md) |
| `245150300111043` | Mochammad Salman Al Farizy | [245150300111043_Mochammad_Salman_Al_Farizy.md](refleksi/245150300111043_Mochammad_Salman_Al_Farizy.md) |
| `245150307111039` | Stefanus Evan Anggawardhana | [245150307111039_Stefanus_Evan_Anggawardhana.md](refleksi/245150307111039_Stefanus_Evan_Anggawardhana.md) |

---

## Arsitektur Sistem & Komponen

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

### Ringkasan *Core Stack* & Tantangan Signature

- **Simulasi & Ingesti:** `simulator` (20 perangkat @ ~1 Hz + 4 jenis `DataQualityAnomaly`: `null_value`, `out_of_range`, `duplicate`, `inconsistent_format` + manifest *ground-truth*), `mosquitto` (MQTT), `mqtt-kafka-bridge`, `kafka` (KRaft single-broker tanpa Zookeeper), `mongo-sink` → `mongodb` (arsip mentah + manifest, retensi TTL 14 hari).
- **Master Data & Warehouse:** `mysql` (4 zona, 20 lokasi/perangkat, ambang batas ganda: batas plausibilitas fisik & batas operasional normal), `postgres` (database terpisah `airflow` dan `hospital_dw` dengan schema `serving` untuk *real-time* dan `dw` untuk Star Schema).
- **Stream & Batch ETL:** `spark-streaming` (`local[2]`, window 1m/15m terpisah per tipe perangkat, mesin status *cold-chain excursion*, housekeeping 24 jam), `init-backfill` (*one-shot* idempoten 7 hari deterministik `BACKFILL_SEED=42`), `airflow` (scheduler + webserver, DAG `hospital_batch_etl_dag` `@hourly` & *Manual Trigger* tengah jam).
- **Tantangan Signature:** Deteksi *cold-chain excursion* bertingkat pada `MedicineFridge` berbasis durasi deviasi suhu (`WARNING` > 300 detik dan `CRITICAL` > 1800 detik) serta analisis korelasi antara kejadian gangguan daya / `UpsUnit` dan kenaikan suhu ruang/lemari obat.
- **Visualisasi:** `grafana` (datasource PostgreSQL `hospital_dw` + 2 dashboard *auto-provisioned* di folder **PID-D-06 Hospital**).

---

## Struktur Repositori

Struktur repositori disusun mengikuti format pengumpulan proyek akhir:

```text
PID-D-06/
├── docker-compose.yml        # Sistem berjalan dengan `docker compose up -d --build`
├── README.md                 # Langkah menjalankan sistem dari nol
├── laporan.md                # Arsitektur, skema, temuan data quality, dan analisis
├── slides.pdf                # Dek presentasi proyek akhir
├── video-demo.link           # Tautan video demo (maksimal 5 menit)
├── refleksi/                 # Satu berkas per anggota: NIM_Nama.md
│   ├── 225150307111061_Joab_Suliyan_Purba.md
│   ├── 245150300111043_Mochammad_Salman_Al_Farizy.md
│   └── 245150307111039_Stefanus_Evan_Anggawardhana.md
├── src/                      # Kode sumber seluruh komponen pipeline
│   ├── simulator/            # Simulator 20 perangkat + injeksi DQ + backfill 7 hari
│   ├── bridge/               # Bridge MQTT -> Kafka
│   ├── streaming/            # Aplikasi Spark Structured Streaming
│   ├── mongo/                # Consumer mandiri mongo-sink & inisialisasi TTL
│   ├── sql/                  # Skema DDL & seed master data MySQL/PostgreSQL
│   ├── etl/                  # Paket ETL Pandas & audit Data Quality bersama
│   ├── airflow/              # DAG hospital_batch_etl_dag (@hourly)
│   ├── grafana/              # Provisioning datasource & 2 dashboard JSON
│   └── mosquitto/            # Konfigurasi broker MQTT
├── .env.example              # Template variabel lingkungan & kredensial lokal
├── Dockerfile.*              # Image build untuk ingestion, spark, etl, dan airflow
├── requirements/             # Daftar dependensi Python per layanan & pengujian
└── tests/                    # Suite pengujian otomatis pytest (Seam 1 & Seam 2)
```

---

## Prasyarat

- **Git** untuk mengunduh repositori.
- **Docker Engine / Docker Desktop** dengan **Docker Compose v2** (`docker compose version`).
- Alokasi RAM minimal **4 GB** untuk Docker (anggaran batas agregat sekitar `3,3 GiB`, pemakaian aktual seluruh layanan aktif sekitar **~2,3–3,3 GB**).
- **Python 3.11+** dengan `pytest` *(opsional di host, hanya jika ingin menjalankan suite pengujian otomatis `pytest`)*.

---

## Langkah Menjalankan Sistem dari Nol

### 1. Clone Repositori

Unduh repositori dan masuk ke direktori proyek:

```bash
git clone <url-repositori-github>
cd ProjectAkhir
```

### 2. Salin Konfigurasi Lingkungan (`.env`)

Salin berkas konfigurasi contoh `.env.example` menjadi `.env` sebelum menyalakan stack. Seluruh nilai di `.env.example` adalah konfigurasi pengembangan lokal.

**Linux / macOS (Bash):**
```bash
cp .env.example .env
```

**Windows (PowerShell):**
```powershell
Copy-Item .env.example .env
```

> [!IMPORTANT]
> Jangan pernah meng-commit berkas `.env`, direktori volume database lokal, atau kredensial pribadi ke repositori.

### 3. Bangun Image & Jalankan Stack dari Kondisi Bersih

Untuk memastikan inisialisasi bersih tanpa sisa volume atau state lama, jalankan:

```bash
docker compose down -v
docker compose up -d --build
```

Setelah perintah dijalankan, seluruh proses inisialisasi berjalan otomatis tanpa intervensi manual:
1. `mysql`, `mongodb`, `mosquitto`, `kafka`, dan `postgres` menyala serta membuat skema & master data secara otomatis.
2. Kontainer *one-shot* `kafka-init` membuat topik `hospital.telemetry.raw` (4 partisi) dan `hospital.alerts` (1 partisi), lalu berhenti dengan status `Exited (0)`.
3. Kontainer *one-shot* `init-backfill` membangkitkan **7 hari data historis deterministik** (`BACKFILL_SEED=42`, ±201.600 dokumen mentah) beserta manifest DQ ke MongoDB, lalu memuat seluruh dimensi dan fakta Star Schema `dw.*` di PostgreSQL sebelum berhenti dengan status `Exited (0)`.
4. `airflow` (webserver + scheduler), `spark-streaming`, `mqtt-kafka-bridge`, `mongo-sink`, `simulator`, dan `grafana` otomatis menyala dan menjadi `healthy`.

### 4. Verifikasi Status Layanan

Tunggu sekitar 1–2 menit hingga proses *build* dan *backfill* awal selesai, lalu periksa status kontainer:

```bash
docker compose ps
docker stats --no-stream
```

Pastikan `kafka-init` dan `init-backfill` berstatus `Exited (0)`, sedangkan 11 layanan lainnya berstatus `Up` / `healthy`.

### 5. Akses Dashboard & Layanan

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

Di Grafana (`http://localhost:3000`), buka menu **Dashboards → PID-D-06 Hospital**:
- **`01 - Real-Time Operations & Cold-Chain`** (*auto-refresh* 5 detik, sumber `serving`): menampilkan KPI 20 perangkat aktif, perangkat dalam alert, tabel `OperationalAlert` bebas duplikasi, dan grafik window 1m/15m terpisah untuk `MedicineFridge`, `CriticalRoom`, serta `UpsUnit`.
- **`02 - Historical Analytics (7 Days) & Data Quality`** (sumber `dw`): menampilkan **ComplianceRate** harian per `MedicineFridge`, lokasi & jam pelanggaran terbanyak 7 hari, distribusi per `HospitalZone` & `HospitalShift` (`Pagi`, `Siang`, `Malam`), korelasi `UpsUnit`, dan audit *Injected vs Caught* untuk 4 jenis `DataQualityAnomaly`.

---

## Skenario Demo & Verifikasi Interaktif

### A. Skenario Demo *Pre-Aged Excursion* (`WARNING` & `CRITICAL` ≤ 1 Menit)

Ambang batas produksi MySQL tetap **300 detik (`WARNING`)** dan **1800 detik (`CRITICAL`)**. Mode demo memancarkan deret *event-time* historis untuk `FRG-PHARM-01` (`t - 270s`) dan `FRG-LAB-01` (`t - 1770s`) sehingga keduanya bertransisi menjadi `WARNING` dan `CRITICAL` secara nyata dalam **≤ 1 menit**:

**Linux / macOS (Bash):**
```bash
docker compose down -v
SIMULATOR_PREAGED_DEMO=true docker compose up -d
```

**Windows (PowerShell):**
```powershell
docker compose down -v
$env:SIMULATOR_PREAGED_DEMO = "true"
docker compose up -d
```

> [!TIP]
> Jika ingin mengaktifkan demo tanpa menghapus data backfill 7 hari di MongoDB/DW, hentikan `simulator` dan `spark-streaming`, hapus baris `FRG-PHARM-01` dan `FRG-LAB-01` pada `serving.rt_excursion_state` serta `serving.rt_active_alerts`, nyalakan kembali `spark-streaming`, lalu nyalakan `simulator` dengan `SIMULATOR_PREAGED_DEMO=true`.

Untuk kembali ke mode operasional normal, atur `SIMULATOR_PREAGED_DEMO=false` (default) lalu jalankan:
```bash
docker compose up -d --no-deps simulator
```

### B. *Manual Trigger* Airflow DAG Tengah Jam

1. Buka Airflow UI di `http://localhost:8080` dan masuk menggunakan kredensial dari `.env`.
2. Pilih DAG **`hospital_batch_etl_dag`** (aktif, jadwal `@hourly`) lalu klik **Trigger DAG**.
3. DAG menjalankan 5 tahap ETL secara idempoten terhadap data live jam berjalan hingga waktu saat ini (`stage_1` s.d. `stage_5`), dan hasilnya langsung terlihat di dashboard Grafana `02 - Historical Analytics (7 Days) & Data Quality`.

---

## Mengatasi Konflik Port di Host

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

Lalu terapkan ulang dengan:
```bash
docker compose up -d
```

---

## Menjalankan Suite Pengujian Otomatis (`pytest`)

### Seam 1 — Pengujian Kontrak Domain, DQ, & Konfigurasi (Offline, Tanpa Kontainer)

```bash
pytest -m "not e2e" -v
```

*(Catatan: jika lingkungan Python host belum menginstal `confluent-kafka` atau `pyyaml`, tambahkan `--ignore=tests/test_simulator_bridge.py -k "not test_airflow_dag_definition_contract_and_docker_compose_service"` atau pasang dependensi dari direktori `requirements/`.)*

### Seam 2 — Smoke Test End-to-End Stack Hidup (`tests/test_e2e_live_stack.py`)

Suite Seam 2 hanya membutuhkan Python standar + `pytest` + `docker` CLI dan memverifikasi kesehatan 11 kontainer + 2 job *one-shot*, anggaran memori, Spark UI, master data MySQL, backfill 7 hari & pertumbuhan live MongoDB, tabel `serving` 1m/15m, kemunculan `OperationalAlert` demo `WARNING`/`CRITICAL` ≤ 1 menit bebas duplikasi, *manual trigger* idempoten `hospital_batch_etl_dag`, serta API dan kedua dashboard Grafana.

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

## Pembersihan Lingkungan

Untuk menghentikan seluruh layanan sekaligus menghapus volume data sementara:

```bash
docker compose down -v
```

---

## Berkas Pengumpulan Proyek Akhir (PID-D-06)

| Berkas | Keterangan |
|---|---|
| [laporan.md](laporan.md) | Laporan akhir lengkap (arsitektur, 20 perangkat, skema pesan, Star Schema, DQ *Injected vs Caught*, tantangan signature, 3 temuan berbasis data, dan pernyataan AI generatif). |
| [slides.pdf](slides.pdf) | Dek presentasi proyek akhir. |
| [video-demo.link](video-demo.link) | Tautan video demo maksimal 5 menit. |
| `refleksi/` | Tiga berkas refleksi individu anggota kelompok (`225150307111061_Joab_Suliyan_Purba.md`, `245150300111043_Mochammad_Salman_Al_Farizy.md`, `245150307111039_Stefanus_Evan_Anggawardhana.md`). |

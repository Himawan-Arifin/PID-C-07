# Panduan Hand-Off & Kontrak Integrasi — PID-C-07

> **Catatan:** Berkas ini bersifat sementara sebagai panduan kerja paralel antar-anggota selama pengerjaan W2–W5, dan **akan dihapus** sebelum pengumpulan akhir (W6) agar struktur repositori tetap bersih sesuai ketentuan.

---

## 1. Status Sistem Saat Ini (Branch `main`)

Jalur **Ingestion & Streaming** (Topik 3 — Varian A: Greenhouse Hidroponik) sudah selesai dan berjalan melalui Docker Compose:
* **Simulator Python (`src/simulator/`):** 20 perangkat (`8 nutrient`, `8 climate`, `4 pump`), skenario *drift* pada `BED-01` s.d. `BED-04`, injeksi 4 jenis data kotor terkontrol (`DIRTY_RATE=0.05`), serta mode `--mode backfill`.
* **Mosquitto + Bridge + Kafka KRaft (`src/bridge/`):** Meneruskan payload JSON mentah (termasuk data kotor) ke topik Kafka `greenhouse.telemetry.raw`.
* **Spark Structured Streaming (`src/spark/`):** Agregasi *window* 5 & 30 menit, deteksi *alert* real-time, serta Tantangan Signature (rekomendasi *dosing* 10 menit + *cooldown* 15 menit).

---

## 2. Langkah Awal untuk Anggota 2 & 3

1. **Clone repositori dan buat branch masing-masing:**
   ```bash
   git clone https://github.com/Himawan-Arifin/PID-C-07.git
   cd PID-C-07

   # Anggota 2 (Storage, ETL & Data Quality):
   git checkout -b etl

   # Anggota 3 (Data Warehouse, Dashboard & Integration):
   git checkout -b dashboard
   ```
2. **Siapkan environment lokal & tes jalankan stack saat ini:**
   ```bash
   cp .env.example .env
   docker compose up -d --build
   ```
3. **Pastikan seluruh layanan baru** (MongoDB, MySQL, Airflow, PostgreSQL DW, Grafana) nantinya terhubung ke network Docker yang sama: **`pid-network`**.

---

## 3. Kontrak Integrasi — Anggota 2 (Branch `etl`)

Fokus: **MongoDB (Raw Storage), MySQL (Master Data), Airflow DAG, dan ETL Pandas (Data Quality)**.

### 3.1 Raw Storage (MongoDB)
* **Sumber data:** Topik Kafka `greenhouse.telemetry.raw` (`bootstrap_servers: kafka:29092`).
* **Aturan penting:** Simpan payload JSON **mentah apa adanya** (jangan dibersihkan sebelum masuk MongoDB) agar seluruh data kotor tetap tercatat dan dapat dideteksi/dihitung oleh skrip ETL Pandas.
* **Konfigurasi env:** Gunakan variabel `MONGO_USER`, `MONGO_PASSWORD`, `MONGO_DB` dari `.env.example` (port `27017`).

### 3.2 Generator Backfill 7 Hari (untuk ETL & Data Warehouse)
Untuk menghasilkan data historis 7 hari beserta *ground truth* jumlah data kotor, jalankan simulator dalam mode *backfill*:
```bash
python3 src/simulator/simulator.py --mode backfill --days 7 --step-seconds 60
```
* **Output data:** `data/backfill_7days.jsonl`
* **Log ground truth data kotor:** `logs/dirty_backfill.json` (gunakan angka di file ini sebagai pembanding untuk tabel *Data Quality* di `laporan.md`).

### 3.3 Master Data Tanaman (MySQL) — *Kontrak untuk Spark*
Spark (`src/spark/streaming_job.py`) membaca ambang batas tanaman dari database **`greenhouse_master`** (host: `mysql`, port: `3306`) melalui view `master_crop` dan `master_zone`. Tabel utama saat ini didefinisikan di **`src/sql/mysql_init.sql`** (`master_crops`, `master_zones`, `master_devices`); view kompatibilitas Spark berada di **`src/sql/mysql/02_spark_compat_views.sql`**. Kolom yang dibutuhkan Spark adalah:

* **View `master_crop`** (dari tabel `master_crops`):
  * `crop_id` (PK)
  * `crop_name` (VARCHAR)
  * `ph_min`, `ph_max` (DOUBLE)
  * `ec_min`, `ec_max` (DOUBLE)
  * `water_temp_min`, `water_temp_max` (DOUBLE)
  * `air_temp_min`, `air_temp_max` (DOUBLE)
  * `humidity_min`, `humidity_max` (DOUBLE)
* **View `master_zone`** (dari tabel `master_zones`):
  * `zone_id` (PK, isi: `BED-01` s.d. `BED-08`)
  * `crop_id` (FK ke `master_crop.crop_id`)
  * *(opsional: `zone_name`, `tank_capacity_l`)*

*(Selama container `mysql` belum aktif, Spark otomatis menggunakan ambang default Topik 3A.)*

### 3.4 Airflow DAG & ETL Pandas (`src/dags/`)
* Baca data mentah dari MongoDB (dan/atau hasil *backfill*).
* Deteksi dan bersihkan 4 jenis data kotor: *out-of-range*, `null`, format waktu tidak konsisten (ISO UTC / WIB `+07:00` / Unix epoch), dan duplikat `(device_id, timestamp)`.
* Catat metrik jumlah data kotor yang tertangkap per kategori, lalu *load* data bersih ke tabel Star Schema Data Warehouse milik Anggota 3.

---

## 4. Kontrak Integrasi — Anggota 3 (Branch `dashboard`)

Fokus: **Data Warehouse (Star Schema), Dashboard Real-Time & Historis (Grafana/Flask), dan Integrasi Penuh `docker-compose.yml`**.

### 4.1 Output Real-Time dari Spark (Topik Kafka)
Seluruh hasil pemrosesan *streaming* sudah tersedia secara real-time pada `kafka:29092`:

| Topik Kafka | Isi Data | Field Utama |
| :--- | :--- | :--- |
| `greenhouse.agg.5m` | Agregasi *window* 5 menit per zona | `zone_id`, `window_start`, `window_end`, `avg_ph`, `avg_ec_ms_cm`, `avg_water_temp_c`, `avg_air_temp_c`, `avg_humidity_pct`, `avg_light_lux`, `total_dose_ml`, `ph_oor_minutes`, `ec_oor_minutes` |
| `greenhouse.agg.30m` | Agregasi *window* 30 menit per zona | Sama seperti `greenhouse.agg.5m` |
| `greenhouse.alerts` | Peringatan real-time keluar ambang | `alert_id`, `timestamp`, `zone_id`, `crop_name`, `metric`, `value`, `threshold_min`, `threshold_max`, `status`, `severity` |
| `greenhouse.recommendations` | Event Tantangan Signature (*dosing* + *cooldown*) | `recommendation_id`, `timestamp`, `zone_id`, `crop_name`, `action`, `recommendation`, `trigger_metric`, `trigger_avg_10m`, `threshold_limit`, `window_start`, `window_end`, `cooldown_seconds` |

### 4.2 Desain Data Warehouse (Star Schema)
* Simpan DDL pada berkas **`src/sql/dw/02_dw_star_schema.sql`**, terpisah dari DDL MySQL milik Anggota 2.
* Gunakan kredensial PostgreSQL dari `.env.example` (`POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB`, port `5432`).
* Rancangan tabel utama:
  * **Fakta:** `fact_zone_hourly`, `fact_recommendation`, `fact_alert`
  * **Dimensi:** `dim_zone`, `dim_crop`, `dim_device`, `dim_time`
* **Segera bagikan skema final tabel fakta & dimensi** setelah selesai dibuat agar:
  * Anggota 2 bisa menyesuaikan target *load* pada Airflow/Pandas.
  * Dashboard dapat menyimpan output Kafka (`alerts`, `recommendations`, `agg_5m`, `agg_30m`) langsung ke warehouse untuk panel real-time dan historis.

### 4.3 Dashboard (`src/dashboard/`)
* **Tampilan Real-Time:** Status pH, EC, suhu, kelembaban, dan cahaya per bed dari window 5 menit, daftar *alert* dan **rekomendasi *dosing* nutrisi/pompa** terbaru.
* **Tampilan Historis:** Tren hingga 7 hari dari Data Warehouse, serta ringkasan kualitas data dari audit ETL.
* **Implementasi:** Aplikasi Flask berada di `src/dashboard/`; consumer Kafka-nya menyimpan agregat window, alert, dan rekomendasi ke PostgreSQL. Seluruh layanan lokal diintegrasikan melalui `docker-compose.yml`.

---

## 5. Aturan Kolaborasi Git (Anti-Konflik)

1. **Kerjakan di branch masing-masing** (`streaming`, `etl`, `dashboard`). Jangan *push* langsung ke `main`.
2. **Pisahkan file kerja:**
   * Anggota 1: `src/simulator/`, `src/bridge/`, `src/spark/`
   * Anggota 2: `src/dags/`, `src/sql/01_mysql_master.sql`
   * Anggota 3: `src/dashboard/`, `src/sql/02_dw_star_schema.sql`
3. **Sinkronisasi rutin:** Setiap kali ada Pull Request yang di-*merge* ke `main`, segera jalankan `git pull origin main` di branch masing-masing.
4. **Jangan commit berkas sensitif atau sementara:** `.env`, `logs/`, `data/`, dan volume database sudah otomatis diabaikan oleh `.gitignore`.
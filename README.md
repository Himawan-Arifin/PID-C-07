# PID-C-07 — Smart Greenhouse Hidroponik

Proyek akhir Pengolahan dan Integrasi Data, Topik 3 Varian A. Sistem ini mensimulasikan 20 perangkat pada delapan bed hidroponik, memproses telemetri secara streaming, menyimpan data mentah dan historis, serta menampilkan alert dan rekomendasi dosing.

## Arsitektur

```text
Simulator → Mosquitto MQTT → Bridge → Kafka → Spark Structured Streaming
                                       ├── MongoDB (raw) → Airflow + Pandas → PostgreSQL DW
                                       └── Agregat / alert / rekomendasi → Dashboard + PostgreSQL DW
MySQL (master data tanaman, zona, perangkat, audit data quality)
```

Komponen dashboard dibuat dengan Flask. Consumer Kafka di dashboard menyimpan window agregat 5/30 menit, alert, dan rekomendasi ke PostgreSQL. Dashboard membaca data live dari fakta window dan data historis per jam dari fakta yang diisi ETL.

## Menjalankan lokal

Persyaratan: Docker Desktop aktif dan Docker Compose v2 tersedia. Jalankan perintah berikut dari folder repositori.

1. Siapkan konfigurasi lokal:

   **PowerShell:**

   ```powershell
   Copy-Item .env.example .env
   ```

   **Linux/macOS/WSL:**

   ```bash
   cp .env.example .env
   ```

   Compose membaca `.env`, bukan `.env.example`. Password dalam contoh adalah kredensial lokal untuk development saja, bukan rahasia atau untuk produksi. Ganti nilainya di `.env` sebelum menyalakan layanan jika ingin memakai password sendiri, dan jangan commit `.env`.

2. Validasi konfigurasi dan bangun/jalankan stack:

   ```powershell
   docker compose config --quiet
   docker compose up -d --build
   docker compose ps
   ```

   Build Spark mengunduh Kafka connector saat pembuatan image, sehingga build pertama memerlukan koneksi internet. Tunggu layanan berstatus sehat/berjalan.

3. Buka antarmuka:

   | Layanan | URL lokal | Login default dari `.env.example` |
   |---|---|---|
   | Dashboard | http://localhost:3000 | Tidak perlu login |
   | Airflow | http://localhost:8080 | `admin` / `pidc07_local_airflow_2026` |
   | Kafka | `localhost:9092` | — |
   | MongoDB | `localhost:27017` | User/password di `.env` |
   | MySQL master | `localhost:3306` | User/password di `.env` |
   | PostgreSQL warehouse | `localhost:5432` | User/password di `.env` |

   Dashboard live menampilkan window 5 menit dari Spark; metrik akan muncul setelah Spark memproses pesan dan mengirim hasil ke Kafka. Tren historis per jam terisi setelah ada data di MongoDB dan Airflow ETL berhasil dijalankan.

## Membuat dan memuat backfill 7 hari

Backfill historis dibuat terpisah dari simulator streaming agar pengguna dapat memilih kapan menjalankan beban data yang lebih besar.

1. Buat berkas JSONL (interval 60 detik menghasilkan kira-kira 201 ribu baris untuk 7 hari):

   ```powershell
   docker compose run --rm simulator python -u simulator.py --mode backfill --days 7 --step-seconds 60 --output /app/data/backfill_7days.jsonl --log-file /app/logs/dirty_backfill.json
   ```

2. Muat berkas backfill ke koleksi raw MongoDB:

   ```powershell
   docker compose run --rm mongo-sink python -u mongo_sink.py --jsonl-file /app/data/backfill_7days.jsonl
   ```

3. Default `ETL_BATCH_LIMIT=250000` cukup untuk satu batch backfill 7 hari dengan interval 60 detik. Jika mengubah nilainya di `.env`, jalankan ulang `docker compose up -d` agar scheduler menerima konfigurasi baru. Buka Airflow, jalankan DAG `greenhouse_hydroponic_etl_dq` secara manual, lalu pantau task `clean_transform_and_load_dw`. DAG juga dijadwalkan setiap jam. Hasil ringkasan audit muncul di dashboard setelah ETL sukses.

File backfill dan log berada di folder lokal `data` dan `logs` (diabaikan Git). Spark menggunakan checkpoint lokal container; ETL historis membaca dokumen MongoDB yang belum diproses.

## Warehouse dan dashboard

DDL PostgreSQL ada di `src/sql/dw/02_dw_star_schema.sql`. Star schema menyediakan dimensi `dim_zone`, `dim_crop`, `dim_device`, `dim_time` serta fakta `fact_zone_hourly`, `fact_zone_window`, `fact_recommendation`, dan `fact_alert`. `fact_zone_hourly` mempertahankan bentuk kolom yang digunakan skrip ETL Pandas.

Sumber kanonis master data dan audit MySQL adalah `src/sql/mysql_init.sql` (tabel plural `master_crops`, `master_zones`, `master_devices`, dan `dq_audit_logs`). View kompatibilitas Spark berada di `src/sql/mysql/02_spark_compat_views.sql`. Compose menjalankan kedua skrip tersebut berurutan pada inisialisasi MySQL baru.

Dashboard menampilkan:

- status pH, EC, suhu air/udara, kelembapan, dan cahaya per bed dari window 5 menit;
- estimasi durasi pH dan EC di luar rentang (menit per window 5 menit) per bed;
- tren historis pH dan EC per jam hingga 7 hari;
- alert dan rekomendasi dosing terbaru, termasuk nilai pemicu dan cooldown;
- jumlah data kotor dari audit ETL terakhir di MySQL.

Durasi pH/EC di luar rentang dihitung Spark dari jumlah sampel abnormal dibagi 60, dengan asumsi sensor nutrisi mengirim kira-kira satu sampel per detik. Nilai ini merupakan estimasi pada window live, bukan pengukuran paparan kontinu; tren historis per jam saat ini menampilkan parameter rata-rata.

## Menghentikan dan menyimpan data

```powershell
docker compose down
```

Volume MongoDB, MySQL, PostgreSQL, dan metadata Airflow tetap disimpan. Perintah `docker compose down -v` menghapus semua volume persisten termasuk data database; gunakan hanya bila memang ingin menginisialisasi ulang database.

## Struktur utama

```text
docker-compose.yml
src/
├── airflow/       # image dan inisialisasi Airflow
├── bridge/        # MQTT-to-Kafka
├── dashboard/     # Flask, consumer output Kafka, UI dan API
├── dags/          # Airflow DAG
├── etl/           # MongoDB sink dan ETL Pandas
├── simulator/     # simulator 20 perangkat dan backfill
├── spark/         # Spark Structured Streaming dan rekomendasi dosing
└── sql/
    ├── dw/        # DDL PostgreSQL star schema
    ├── mysql_init.sql
    └── mysql/     # compatibility views untuk lookup threshold Spark
```

## Tim dan pengungkapan AI

Peran dan anggota kelompok tercantum di bagian informasi kelompok dalam `laporan.md`. Bagian proyek yang dibantu AI generatif serta alat yang digunakan juga diungkapkan di laporan.

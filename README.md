# PID-C-07 — Smart Greenhouse Hidroponik (Topik 3 — Varian A)

Pipeline data *end-to-end* untuk pemantauan lingkungan dan rekomendasi *dosing* nutrisi otomatis pada *greenhouse* hidroponik berbasis simulasi IoT.

## Informasi Kelompok

* **Kode Kelompok:** `PID-C-07`
* **Topik & Varian:** Topik 3 — Smart Greenhouse / Precision Agriculture (**Varian A: Greenhouse Hidroponik**)

| Peran | Anggota (Nama / NIM) | Branch Git | Komponen Utama |
| :--- | :--- | :--- | :--- |
| **Ingestion & Streaming** | `[Muhammad Himawan Arifin / 245150300111029]` | `Ingestion & Real-time Stream` | Simulator Python (stream & backfill 7 hari), injeksi data kotor + *logging*, Mosquitto MQTT, Bridge MQTT→Kafka, Spark Structured Streaming (window 5 & 30 mnt, alert, rekomendasi *dosing* + *cooldown*) |
| **Storage, ETL & Data Quality** | `[Muhammad Arya Rajendra / 245150300111032]` | `Storage, Batch ETL & Data Quality` | Konfigurasi MongoDB (*raw*) & MySQL (*master data* tanaman), Airflow DAG, skrip ETL Pandas untuk deteksi & pembersihan data kotor |
| **Data Warehouse, Dashboard & Integration** | `[Muhammad Fadly Nur Hidayat / 245150300111050]` | `Data Warehouse, Dashboard & Infra` | Desain dan implementasi Star Schema Data Warehouse, perancangan dashboard real-time dan historis (Grafana/Flask), integrasi penuh `docker-compose.yml`, pengujian reprodusibilitas |

## Ringkasan Arsitektur

```text
Simulator Python (20 perangkat) ──MQTT──▶ Bridge ──▶ Kafka ──▶ Spark Structured Streaming ──▶ Alert & Rekomendasi Dosing
                                                       │                                              │
                                                       ▼                                              ▼
                                                 MongoDB (raw)                                    Dashboard
                                                       │                                       (Grafana / Flask)
                                                       ▼                                              ▲
  MySQL (master data) ──▶ Airflow DAG: ETL Pandas + Data Quality ──▶ Data Warehouse (Star Schema) ────┘
```

## Struktur Repositori

```text
PID-C-07/
├── docker-compose.yml       # Orkestrasi seluruh layanan core stack
├── .env.example             # Template variabel lingkungan (tanpa password asli)
├── README.md                # Dokumentasi dan panduan menjalankan sistem
├── laporan.md               # Proposal W1 & laporan akhir proyek
├── slides.pdf               # Slide presentasi (W6)
├── video-demo.link          # Tautan video demo maks. 5 menit (W6)
├── refleksi/                # Refleksi individu (NIM_Nama.md)
└── src/
    ├── simulator/           # Simulator 20 perangkat & generator backfill 7 hari
    ├── bridge/              # MQTT-to-Kafka bridge
    ├── spark/               # Spark Structured Streaming & rule-based dosing
    ├── dags/                # Airflow DAG & skrip ETL Pandas (data quality)
    ├── sql/                 # DDL MySQL (master data) & Data Warehouse (star schema)
    └── dashboard/           # Konfigurasi Grafana / aplikasi Flask
```

## Cara Menjalankan (Target Integrasi)

> **Status W1:** Kerangka repositori dan simulator telah disiapkan. Integrasi penuh `docker compose up` akan diperbarui bertahap pada W3 dan W5.

1. Salin berkas konfigurasi lingkungan:
   ```bash
   cp .env.example .env
   ```
2. Jalankan seluruh layanan dengan Docker Compose:
   ```bash
   docker compose up -d --build
   ```
3. Daftar port layanan lokal *(kontrak awal)*:
   * **MQTT Broker (Mosquitto):** `1883`
   * **Kafka:** `9092`
   * **MongoDB:** `27017`
   * **MySQL (Master Data):** `3306`
   * **PostgreSQL (Data Warehouse):** `5432`
   * **Airflow Webserver:** `8080`
   * **Dashboard (Grafana / Flask):** `3000`

# Laporan Proyek Akhir Pengolahan dan Integrasi Data
## Topik 3 — Varian A: Smart Greenhouse Hidroponik

* **Kelompok:** `PID-C-07`
* **Anggota:**
  1. `Muhammad Himawan Arifin` (`245150300111029`) — Ingestion & Streaming
  2. `Muhammad Arya Rajendra` (`245150300111032`) — Storage, ETL & Data Quality
  3. `Muhammad Fadly Nur Hidayat` (`245150300111050`) — Data Warehouse, Dashboard & Integration

---

## 1. Varian yang Dikerjakan dan Ringkasan Sistem

Kelompok kami mengerjakan **Topik 3 — Varian A (Greenhouse Hidroponik)** yang memantau kondisi larutan nutrisi, iklim mikro, dan aktivitas pompa *dosing* pada 8 bed tanaman hidroponik secara *real-time* sekaligus analitik historis.

* **Skala Data:** 20 perangkat simulasi (~1 pesan/detik/perangkat) ditambah *backfill* historis minimal 7 hari untuk kebutuhan Data Warehouse dan Airflow DAG.
* **Tantangan Signature:** Rekomendasi *dosing* nutrisi dan pompa berbasis aturan (*rule-based*) dengan mekanisme *cooldown*:
  * **Aturan pH:** Rata-rata 10 menit pH > batas atas (default `6.5`) → rekomendasi *pH down*; pH < batas bawah (default `5.5`) → rekomendasi *pH up*.
  * **Aturan EC:** Rata-rata 10 menit EC < batas bawah (default `1.2 mS/cm`) → rekomendasi *tambah nutrisi*; EC > batas atas (default `2.4 mS/cm`) → rekomendasi *tambah air*.
  * Ambang batas optimal per jenis tanaman disimpan pada **MySQL**. Setiap rekomendasi dicatat sebagai *event*, ditampilkan di dashboard, dan dilindungi *cooldown* (mis. 15 menit per zona dan jenis aksi) agar tidak terjadi rekomendasi berulang setiap detik.

---

## 2. Diagram Arsitektur Sistem

```mermaid
flowchart LR
    SIM["Simulator Python<br/>(20 Perangkat + Data Kotor)"] -->|MQTT JSON| MQTT["Mosquitto<br/>MQTT Broker"]
    MQTT --> BRIDGE["MQTT-to-Kafka<br/>Bridge"]
    BRIDGE --> KAFKA["Apache Kafka<br/>(greenhouse.telemetry.raw)"]

    KAFKA --> SPARK["Spark Structured Streaming<br/>(Window 5 & 30 mnt +<br/>Rule Dosing & Cooldown)"]
    KAFKA --> MONGO["MongoDB<br/>(Raw Storage)"]

    MYSQL["MySQL<br/>(Master Data &<br/>Ambang Tanaman)"] -.->|Lookup Ambang| SPARK
    MYSQL --> AIRFLOW["Airflow DAG<br/>(ETL Pandas +<br/>Data Quality)"]
    MONGO --> AIRFLOW

    AIRFLOW --> DW["Data Warehouse<br/>(Star Schema:<br/>PostgreSQL)"]
    SPARK -->|Alert & Rekomendasi| DW
    SPARK -->|Metrik Real-Time| DASH["Dashboard<br/>(Grafana / Flask)"]
    DW -->|Analitik Historis| DASH
```

---

## 3. Daftar Perangkat, Skema Pesan, dan Rencana Data Kotor

### 3.1 Daftar 20 Perangkat Simulasi

| No | Kategori Perangkat | Jumlah | Pola `device_id` | `device_type` | `zone_id` | Parameter (`data`) | Rentang Normal |
| :-: | :--- | :-: | :--- | :--- | :--- | :--- | :--- |
| 1 | Sensor Larutan Nutrisi | 8 | `BED-01-NUT` s.d. `BED-08-NUT` | `nutrient` | `BED-01` s.d. `BED-08` | `ph`, `ec_ms_cm`, `water_temp_c` | pH 5.5–6.5, EC 1.2–2.4 mS/cm, 18–26 °C |
| 2 | Sensor Iklim Mikro | 8 | `BED-01-CLM` s.d. `BED-08-CLM` | `climate` | `BED-01` s.d. `BED-08` | `air_temp_c`, `humidity_pct`, `light_lux` | 18–30 °C, 50–80 %, siklus siang-malam |
| 3 | Pompa Dosing / Sirkulasi | 4 | `PUMP-01` s.d. `PUMP-04` | `pump` | `BED-01` s.d. `BED-04` | `pump_on`, `dose_ml` | Boolean & volume dosis (ml) |

* **Topik MQTT:** `greenhouse/{zone_id}/{device_type}` (contoh: `greenhouse/BED-02/nutrient`)
* **Topik Kafka:** `greenhouse.telemetry.raw`
* **Skenario Pola Data:** Sensor iklim mengikuti kurva sinusoidal siang-malam (suhu dan cahaya puncak siang hari, kelembaban berbanding terbalik). Bed 01–04 diberi *drift* terarah (pH tinggi, EC rendah, pH rendah, EC tinggi) agar keempat kondisi aturan *dosing* teruji secara alami.

### 3.2 Skema Pesan JSON

Seluruh pesan wajib menyertakan field `device_id`, `device_type`, `zone_id`, `timestamp`, dan `data`.

**a. Sensor Larutan Nutrisi (`nutrient`)**
```json
{
  "device_id": "BED-02-NUT",
  "device_type": "nutrient",
  "zone_id": "BED-02",
  "timestamp": "2026-11-20T09:15:02Z",
  "data": {
    "ph": 6.1,
    "ec_ms_cm": 1.8,
    "water_temp_c": 22.4
  }
}
```

**b. Sensor Iklim Mikro (`climate`)**
```json
{
  "device_id": "BED-02-CLM",
  "device_type": "climate",
  "zone_id": "BED-02",
  "timestamp": "2026-11-20T09:15:02Z",
  "data": {
    "air_temp_c": 26.4,
    "humidity_pct": 64.2,
    "light_lux": 32450.5
  }
}
```

**c. Pompa Dosing / Sirkulasi (`pump`)**
```json
{
  "device_id": "PUMP-02",
  "device_type": "pump",
  "zone_id": "BED-02",
  "timestamp": "2026-11-20T09:15:02Z",
  "data": {
    "pump_on": true,
    "dose_ml": 12.5
  }
}
```

### 3.3 Rencana Penyisipan Data Kotor Terkontrol

Simulator menyisipkan 4 jenis data kotor secara terkontrol (default `DIRTY_RATE=0.05`, dapat diatur melalui `.env`) dan mencatat jumlah pastinya ke berkas log (`logs/dirty_injected.json` / `logs/dirty_backfill.json`):

1. **Nilai di luar rentang fisik (*Out-of-Range*):** pH `15.0` / `-2.5`, kelembaban `120.0%`, atau `dose_ml` negatif (`-50.0`).
2. **Nilai hilang (*Missing* / `null`):** Salah satu parameter di dalam `data` bernilai `null` (simulasi baterai sensor lemah).
3. **Format waktu tidak konsisten:** Campuran antara ISO 8601 UTC (`Z`), ISO 8601 WIB (`+07:00`), dan Unix *epoch* integer.
4. **Pesan duplikat:** Pengiriman ulang payload identik secara berurutan (simulasi duplikasi *gateway*).

---

## 4. Pembagian Peran Anggota

| Anggota | Peran | Tanggung Jawab Utama | Branch Git |
| :--- | :--- | :--- | :--- |
| `Muhammad Himawan Arifin / 245150300111029` | Ingestion & Streaming | Simulator Python (stream & backfill 7 hari), injeksi data kotor + *logging*, Mosquitto MQTT, Bridge MQTT→Kafka, Spark Structured Streaming (window 5 & 30 mnt, alert, rekomendasi *dosing* + *cooldown*) | `streaming` |
| `Muhammad Arya Rajendra / 245150300111032` | Storage, ETL & Data Quality | Konfigurasi MongoDB (*raw*) & MySQL (*master data* tanaman), Airflow DAG, skrip ETL Pandas untuk deteksi & pembersihan data kotor | `etl` |
| `Muhammad Fadly Nur Hidayat / 245150300111050` | Data Warehouse, Dashboard & Integration | Desain dan implementasi Star Schema Data Warehouse, Perancangan dashboard real-time dan historis (Grafana/Flask), integrasi penuh `docker-compose.yml`, pengujian reprodusibilitas | `dashboard` |

---

## 5. Rancangan Awal Data Warehouse (Star Schema)

* **Tabel Fakta:**
  * `fact_zone_hourly`: Agregasi rata-rata parameter per zona per jam, total dosis, aktivasi pompa, dan jumlah alert dari ETL Pandas.
  * `fact_zone_window`: Agregasi streaming per zona untuk window 5 dan 30 menit, termasuk nilai rata-rata, total dosis, dan hitungan sampel.
  * `fact_recommendation`: Riwayat *event* rekomendasi *dosing* (*pH up/down*, *tambah nutrisi/air*), nilai pemicu, dan durasi *cooldown*.
  * `fact_alert`: Riwayat peringatan *real-time* saat parameter melampaui ambang batas tanaman.
* **Tabel Dimensi:**
  * `dim_zone` (`zone_id`, nama bed, `crop_id`, `crop_name`)
  * `dim_crop` (`crop_id`, nama tanaman, ambang pH/EC/suhu/kelembapan)
  * `dim_device` (`device_id`, `device_type`, `zone_id`)
  * `dim_time` (`time_id`, tanggal, jam, hari dalam minggu)

DDL star schema PostgreSQL berada di `src/sql/dw/02_dw_star_schema.sql`. Tabel `fact_zone_hourly` mempertahankan kolom yang digunakan ETL Pandas; output Kafka dari Spark disimpan dashboard ke `fact_zone_window`, `fact_alert`, dan `fact_recommendation`. Dashboard Flask menampilkan window live, tren historis per jam, event alert/rekomendasi, serta audit data quality terakhir dari MySQL.

Untuk KPI Varian A, Spark juga menghitung `ph_oor_minutes` dan `ec_oor_minutes` pada window 5 dan 30 menit berdasarkan jumlah sampel di luar ambang dibagi 60 (asumsi satu sampel sensor nutrisi per detik). Nilai window 5 menit disimpan pada `fact_zone_window` dan ditampilkan per bed pada tabel live dashboard. Karena dihitung dari sampel, nilainya adalah estimasi durasi dalam window, bukan pengukuran kontinu.

Snapshot window live yang tersimpan di warehouse dengan `time_id` 6 Desember 2026 pukul 13.25 UTC (20.25 WIB):

| Bed | pH di luar rentang (menit/5m) | EC di luar rentang (menit/5m) |
| :--- | ---: | ---: |
| BED-01 | 3,00 | 0,00 |
| BED-02 | 0,00 | 2,97 |
| BED-03 | 2,92 | 0,00 |
| BED-04 | 0,00 | 3,00 |
| BED-05–BED-08 | 0,00 | 0,00 |

---

## 6. Ringkasan Data Quality

Hasil backfill tujuh hari (`logs/dirty_backfill.json`, interval 60 detik): 201.620 event dibuat dan 204.131 pesan dikirim, termasuk pesan duplikat. Audit dry-run Pandas pada file backfill yang sama menghasilkan 196.642 record bersih dan menangkap seluruh 10.034 injeksi data kotor.

| Jenis Data Kotor | Jumlah Disisipkan (Ground Truth Simulator) | Jumlah Tertangkap (ETL Pandas, dry-run backfill) | Penanganan |
| :--- | :---: | :---: | :--- |
| Nilai di luar rentang fisik (*Out-of-Range*) | 2.465 | 2.465 | Dikarantina dan tidak dimuat ke fakta bersih |
| Nilai hilang (`null`) | 2.513 | 2.513 | Dikarantina karena parameter wajib perangkat hilang |
| Format waktu tidak konsisten (Epoch / WIB) | 2.545 | 2.545 | Diparse dan dinormalisasi ke UTC; record tetap dapat dipakai |
| Pesan duplikat | 2.511 | 2.511 | Dihapus dengan deduplikasi `(device_id, timestamp_utc)`, simpan kemunculan pertama |

Jumlah kategori yang tertangkap berjumlah 10.034. Dari 204.131 pesan backfill, 7.489 record dikarantina/dihapus (2.465 out-of-range, 2.513 null, 2.511 duplikat), sedangkan 2.545 timestamp nonstandar berhasil dinormalisasi dan dipertahankan; hasilnya 196.642 record bersih. Angka audit ETL Airflow yang membaca MongoDB saat streaming berlangsung mencakup data streaming dan backfill, sehingga angka pembanding ground truth backfill di tabel ini diambil dari dry-run pada file backfill saja.

---

## 7. Hasil Tantangan Signature

Dashboard dan `fact_recommendation` menerima event hasil aturan Spark untuk keempat kondisi signature: `PH_DOWN` di BED-01, `ADD_NUTRIENT` di BED-02, `PH_UP` di BED-03, dan `ADD_WATER` di BED-04. Pada snapshot warehouse tanggal 6 Desember 2026 (pengelompokan berdasarkan tanggal UTC), tercatat 203 rekomendasi pada tanggal tersebut: 52 `PH_DOWN` di BED-01, 47 `ADD_NUTRIENT` di BED-02, 52 `PH_UP` di BED-03, dan 52 `ADD_WATER` di BED-04. Secara keseluruhan, terdapat 383 event pada tanggal 5–6 Desember yang tersimpan saat pemeriksaan; event terbaru saat itu bertimestamp 6 Desember 2026 pukul 13.33.45 UTC. Setiap event membawa nilai pemicu rata-rata 10 menit, ambang, waktu window, dan `cooldown_seconds=900`; log Spark memperlihatkan event berulang ditahan selama cooldown. Jumlah ini merupakan snapshot runtime yang terus berubah saat simulator berjalan. Presentasi PDF dipertahankan sesuai permintaan kelompok dan menampilkan snapshot pengujian lebih awal sebanyak delapan event.

---

## 8. Tiga Temuan Berbasis Data

Snapshot warehouse saat verifikasi runtime (backfill tujuh hari, agregat per jam; hitungan rekomendasi menggunakan tanggal UTC):

1. **Zona dengan kondisi nutrisi paling sering di luar rentang:** BED-04 mencatat 8.235 sampel pH/EC di luar rentang; berikutnya BED-03 sebanyak 8.185, BED-01 sebanyak 7.928, dan BED-02 sebanyak 5.259. BED-05 sampai BED-08 tidak memiliki sampel pH/EC di luar rentang pada snapshot ini.
2. **Rekomendasi dosing per zona per hari:** query `fact_recommendation` menunjukkan 180 event pada 5 Desember UTC (BED-01: 45, BED-02: 42, BED-03: 47, BED-04: 46) dan 203 event pada 6 Desember UTC sampai event terakhir yang tersimpan ketika snapshot diambil (BED-01: 52, BED-02: 47, BED-03: 52, BED-04: 52). Keempat aksi sesuai bed drift dan memakai cooldown 900 detik.

   ```sql
   SELECT (event_time AT TIME ZONE 'UTC')::date AS event_day_utc,
          zone_id, action, COUNT(*) AS recommendations
   FROM fact_recommendation
   GROUP BY (event_time AT TIME ZONE 'UTC')::date, zone_id, action
   ORDER BY event_day_utc, zone_id, action;
   ```
3. **Perbedaan pola siang dan malam:** rata-rata suhu udara pada jam lokal 06.00–17.59 adalah 26,22 °C, dibanding 20,56 °C pada 18.00–05.59. Kelembapan rata-rata turun dari 77,80% malam menjadi 62,76% siang, sementara cahaya rata-rata naik dari 7,8 lux malam menjadi 28.898,2 lux siang, sesuai pola harian simulator.

---

## 9. Pernyataan Penggunaan AI Generatif

AI generatif digunakan dengan pengungkapan pada bagian-bagian berikut:
* **Gemini:** membantu penyusunan kerangka awal `README.md` dan `laporan.md`, serta rancangan awal struktur simulator.
* **Microsoft Copilot:** membantu implementasi dashboard Flask, consumer output Kafka ke warehouse, DDL star schema PostgreSQL, integrasi Docker Compose, dan penyempurnaan dokumentasi teknis.

Anggota bertanggung jawab meninjau dan memahami komponen yang menjadi bagiannya serta mengungkapkan penggunaan alat AI tambahan apabila ada.

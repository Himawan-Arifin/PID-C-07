# Laporan Proyek Akhir Pengolahan dan Integrasi Data
## Topik 3 — Varian A: Smart Greenhouse Hidroponik

* **Kelompok:** `PID-C-07`
* **Anggota:**
  1. `[Muhammad Himawan Arifin]` (`[245150300111029]`) — Ingestion & Streaming
  2. `[Muhammad Arya Rajendra]` (`245150300111032`) — Storage, ETL & Data Quality
  3. `[Muhammad Fadly Nur Hidayat]` (`[245150300111050]`) — Data Warehouse, Dashboard & Integration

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

    AIRFLOW --> DW["Data Warehouse<br/>(Star Schema:<br/>PostgreSQL / MySQL)"]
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
| `[Muhammad Himawan Arifin / 245150300111029]` | Ingestion & Streaming | Simulator Python (stream & backfill 7 hari), injeksi data kotor + *logging*, Mosquitto MQTT, Bridge MQTT→Kafka, Spark Structured Streaming (window 5 & 30 mnt, alert, rekomendasi *dosing* + *cooldown*) | `streaming` |
| `[Muhammad Arya Rajendra / 245150300111032]` | Storage, ETL & Data Quality | Konfigurasi MongoDB (*raw*) & MySQL (*master data* tanaman), Airflow DAG, skrip ETL Pandas untuk deteksi & pembersihan data kotor | `etl` |
| `[Muhammad Fadly Nur Hidayat / 245150300111050]` | Data Warehouse, Dashboard & Integration | Desain dan implementasi Star Schema Data Warehouse, Perancangan dashboard real-time dan historis (Grafana/Flask), integrasi penuh `docker-compose.yml`, pengujian reprodusibilitas | `dashboard` |

---

## 5. Rancangan Awal Data Warehouse (Star Schema)

* **Tabel Fakta:**
  * `fact_zone_hourly`: Agregasi rata-rata parameter per zona per jam dan durasi (menit) pH/EC di luar rentang normal.
  * `fact_recommendation`: Riwayat *event* rekomendasi *dosing* (*pH up/down*, *tambah nutrisi/air*), nilai pemicu, dan status *cooldown*.
  * `fact_alert`: Riwayat peringatan *real-time* saat parameter melampaui ambang batas tanaman.
* **Tabel Dimensi:**
  * `dim_zone` (`zone_id`, nama bed, kapasitas tangki)
  * `dim_crop` (`crop_id`, nama tanaman, `ph_min`, `ph_max`, `ec_min`, `ec_max`, disinkronkan dari MySQL)
  * `dim_device` (`device_id`, `device_type`, `zone_id`)
  * `dim_time` (`time_id`, tanggal, jam, hari, siang/malam)

---

## 6. Ringkasan Data Quality *(Diisi pada W5–W6)*

| Jenis Data Kotor | Jumlah Disisipkan (Log Simulator) | Jumlah Tertangkap (ETL Pandas) | Penanganan |
| :--- | :---: | :---: | :--- |
| Nilai di luar rentang fisik (*Out-of-Range*) | *TBD* | *TBD* | *Filter / flagging* |
| Nilai hilang (`null`) | *TBD* | *TBD* | *Imputasi / drop* |
| Format waktu tidak konsisten (Epoch / WIB) | *TBD* | *TBD* | *Normalisasi ke ISO UTC* |
| Pesan duplikat | *TBD* | *TBD* | *Deduplikasi berdasarkan `(device_id, timestamp)`* |

---

## 7. Hasil Tantangan Signature *(Diisi pada W5–W6)*

*(Akan diisi dengan bukti eksekusi rekomendasi dosing nutrisi/pompa, penelusuran ke data pemicu 10 menit, dan validasi mekanisme cooldown.)*

---

## 8. Tiga Temuan Berbasis Data *(Diisi pada W6)*

1. *(Temuan 1 — mis. zona yang paling sering berada di luar rentang optimal)*
2. *(Temuan 2 — mis. total rekomendasi dosing per zona per hari)*
3. *(Temuan 3 — mis. korelasi pola iklim siang-malam terhadap stabilitas nutrisi)*

---

## 9. Pernyataan Penggunaan AI Generatif

Bagian berikut dalam proyek ini menggunakan bantuan alat AI generatif (`[Gemini]`):
* Penyusunan kerangka awal dokumentasi (`README.md`, `laporan.md`) dan desain struktur simulator.
* *(Tambahkan komponen lain yang dibantu AI selama pengerjaan W2–W6; seluruh kode telah direview, diuji, dan dipahami oleh masing-masing penanggung jawab komponen.)*
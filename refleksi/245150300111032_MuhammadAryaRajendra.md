# Refleksi Pribadi — Proyek Akhir PID-C-07 (Greenhouse Hidroponik)

- **Nama:** Muhammad Arya Rajendra
- **NIM:** 245150300111032
- **Kelompok:** PID-C-07
- **Peran:** Data Engineer (Storage, Data Quality, dan Batch Orchestration)

## Kontribusi Teknis

Pada proyek akhir **PID-C-07**, saya berperan sebagai **Data Engineer** yang menangani lapisan *storage*, *data quality*, dan *batch orchestration* pada sistem telemetri greenhouse hidroponik. Pekerjaan ini mencakup pengelolaan skema master dan log audit di MySQL (`greenhouse_master` dan `dq_audit_logs`), penyimpanan data mentah ke MongoDB (`greenhouse_raw.raw_telemetry` serta pemisahan anomali ke `quarantine_telemetry`), pembersihan data melalui `clean_and_transform.py` ke tabel agregasi per jam `fact_zone_hourly` di PostgreSQL Data Warehouse, hingga penjadwalan DAG `greenhouse_hydroponic_etl_dq` di Apache Airflow.

## Pembelajaran Teknis

Salah satu pembelajaran teknis terbesar bagi saya adalah menjaga konsistensi skema, kredensial, dan lingkungan lintas *container* saat mengintegrasikan pipeline dari hulu ke hilir. Hal-hal kecil seperti perbedaan kredensial antar layanan, penamaan kolom antar tabel audit dan tabel fakta, serta *line ending* (`LF` vs `CRLF`) pada skrip `src/airflow/init.sh` di lingkungan Windows sempat menghambat proses *initialization* dan pengecekan awal. Dari situ saya semakin menyadari bahwa kontrak skema data, konfigurasi environment yang seragam, dan verifikasi bertahap di tiap *stage* sangat menentukan kelancaran integrasi sistem secara keseluruhan.

## Kolaborasi Tim

Selain aspek teknis, kolaborasi tim juga menjadi bagian penting dari proses ini. Bekerja berdampingan dengan rekan satu tim yang memegang *ingestion/streaming* serta infrastruktur Docker, *star schema* DW, dan *dashboard* menuntut kejelasan alur data dan komunikasi yang rapi agar *output* dari satu tahap langsung siap dikonsumsi tahap berikutnya. Pengujian *end-to-end* yang berhasil mengalirkan data mentah, mencatat anomali di `dq_audit_logs`, memisahkan data karantina, dan mengisi `fact_zone_hourly` memberikan keyakinan bahwa arsitektur yang dirancang sudah bekerja sesuai alurnya.

## Rencana Pengembangan ke Depan

Ke depannya, saya ingin membawa kebiasaan dokumentasi kontrak data, pengujian *end-to-end* yang terukur, dan ketelitian *debugging* lintas layanan ke proyek rekayasa data, sistem paralel, maupun pengembangan perangkat lunak berikutnya.
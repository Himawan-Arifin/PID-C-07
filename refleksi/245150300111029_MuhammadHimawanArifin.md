# Refleksi Pribadi - Proyek Akhir PID-C-07 (Greenhouse Hidroponik)

- **Nama:** Muhammad Himawan Arifin
- **NIM:** 245150300111029
- **Kelompok:** PID-C-07
- **Peran:** Ingestion & Streaming (Simulator, MQTT-Kafka, dan Spark Structured Streaming)

## Kontribusi Teknis

Pada proyek akhir **PID-C-07**, saya berperan menangani lapisan *ingestion* dan *stream processing* pada sistem telemetri greenhouse hidroponik. Pekerjaan ini diawali dengan inisiasi struktur repositori serta pengembangan `src/simulator/simulator.py` untuk 20 perangkat simulasi (sensor nutrisi, iklim mikro, dan pompa *dosing*) yang dilengkapi skenario *drift* pada `BED-01` hingga `BED-04`, penyisipan 4 jenis data kotor terkontrol beserta *logging* *ground truth*, serta mode *backfill* 7 hari. Selanjutnya, saya membangun jalur aliran data menggunakan Mosquitto MQTT, `src/bridge/bridge.py`, dan Apache Kafka mode KRaft ke topik `greenhouse.telemetry.raw`, lalu memprosesnya melalui `src/spark/streaming_job.py` untuk agregasi *window* 5 dan 30 menit (`greenhouse.agg.5m`, `greenhouse.agg.30m`), deteksi *alert* real-time (`greenhouse.alerts`), serta tantangan *signature* berupa rekomendasi *dosing* 10 menit dengan mekanisme *cooldown* 900 detik (`greenhouse.recommendations`) yang terhubung ke ambang batas tanaman di MySQL.

## Pembelajaran Teknis

Pembelajaran teknis terbesar bagi saya adalah memahami pemisahan peran antara menjaga keutuhan data mentah dan melakukan sanitasi di jalur *streaming*. Melalui arsitektur *decoupling* berbasis Kafka, saya melihat langsung bagaimana payload mentah dari `bridge.py` harus diteruskan apa adanya agar tim ETL dapat memvalidasi akurasi *data quality* terhadap *ground truth* simulator, sementara Spark tetap perlu menerapkan normalisasi *timestamp* campuran, *watermarking*, deduplikasi, dan filter batas fisik agar agregasi *windowed* tidak rusak oleh *outlier*. Selain itu, implementasi *sliding window* 10 menit beserta *stateful cooldown* dan pengemasan JAR konektor Kafka pada fase *build* Docker mengajarkan bahwa stabilitas *startup*, *healthcheck*, dan kesesuaian tipe data lintas layanan sangat menentukan keandalan pipeline *real-time*.

## Kolaborasi Tim

Karena aliran data dimulai dari sisi *ingestor*, saya berinisiatif menyiapkan fondasi repositori, strategi *branching* (`main`, `streaming`, `etl`, `dashboard`), serta panduan *hand-off* berisi kontrak skema JSON, daftar topik output Kafka, dan ekspektasi tabel ambang MySQL agar rekan yang menangani *storage/ETL* maupun *data warehouse/dashboard* dapat langsung bekerja paralel.

## Rencana Pengembangan ke Depan

Ke depannya, saya ingin terus menerapkan kebiasaan perancangan kontrak data sejak awal, pemisahan jalur *streaming* dan *batch* yang terukur, serta eksplorasi pengelolaan *state* persisten di luar memori *driver* (seperti penyimpanan *state* *cooldown* pada Redis/database dan validasi skema otomatis) pada proyek rekayasa data maupun sistem terdistribusi berikutnya.
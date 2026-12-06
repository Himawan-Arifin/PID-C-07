# Refleksi Pribadi — Proyek Akhir PID-C-07 (Greenhouse Hidroponik)

- **Nama:** Muhammad Fadly Nur Hidayat
- **NIM:** 245150300111050
- **Kelompok:** PID-C-07
- **Peran:** Data Warehouse, Dashboard, dan Integrasi

## Kontribusi Teknis

Pada proyek akhir PID-C-07, saya bertanggung jawab pada bagian data warehouse, dashboard, dan integrasi sistem. Saya merancang star schema PostgreSQL yang mencakup fakta historis per jam, window streaming, alert, dan rekomendasi dosing. Saya juga mengerjakan dashboard Flask untuk menampilkan kondisi delapan bed, tren historis, alert, rekomendasi, audit data quality, dan estimasi durasi pH/EC di luar rentang pada window live. Untuk menghubungkan hasil stream dan batch, saya mengintegrasikan consumer Kafka dashboard, layanan Docker Compose, serta konfigurasi image yang dibutuhkan Airflow. Perubahan dashboard dan integrasi utama saya dikirim melalui branch `dashboard` dan telah digabungkan ke `main` melalui PR #6.

## Pembelajaran Teknis

Pembelajaran terbesar saya adalah menjaga kontrak data antara komponen batch dan streaming agar keduanya dapat menyimpan hasil ke warehouse yang sama tanpa mencampur tujuan datanya. Hasil window, alert, dan rekomendasi dari Spark masuk sebagai data streaming, sedangkan ETL Pandas mengisi agregat historis per jam dari MongoDB. Saya juga belajar bahwa kesesuaian skema, tipe data, kredensial lokal, urutan startup, health check, dan dependency image merupakan bagian penting dari integrasi, bukan sekadar konfigurasi tambahan. Pemeriksaan query warehouse dan dashboard membantu saya menelusuri apakah angka yang ditampilkan memang berasal dari tabel yang tepat.

## Kolaborasi Tim

Pekerjaan saya bergantung pada kontrak payload dan topik Kafka dari anggota ingestion, serta struktur master data dan keluaran ETL dari anggota storage. Saya menghubungkan hasil-hasil tersebut ke star schema dan dashboard, lalu mencatat instruksi menjalankan stack agar anggota lain dapat menguji alur end-to-end. Proses review dan penggabungan melalui pull request membantu menjaga perubahan tiap anggota tetap terpisah sekaligus membuat hasil akhirnya tersedia di `main`.

## Rencana Pengembangan ke Depan

Pada proyek berikutnya, saya ingin menyiapkan pengujian integrasi otomatis untuk memvalidasi skema dan alur data sejak awal, serta membuat checkpoint streaming lebih persisten agar restart layanan tidak memicu pemrosesan ulang yang tidak diinginkan. Saya juga ingin memperluas analitik historis sehingga KPI operasional dapat dibandingkan per zona dan per hari, bukan hanya ditampilkan sebagai nilai live.

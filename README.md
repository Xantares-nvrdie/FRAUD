# Real-Time Banking Fraud Detection

Phase 1 menyiapkan lingkungan pengembangan untuk transaksi sintetis dalam rupiah.
Kafka menerima pesan uji, Spark membaca satu offset yang ditentukan, dan PostgreSQL
menyimpan skema awal. Simulator, ingestion kontinu, scoring XGBoost dan dashboard
masuk fase berikutnya.

```mermaid
flowchart LR
    Probe[Python] -->|bank.health.v1| K[Kafka KRaft]
    K -->|satu offset| S[Spark local 2]
    Probe -->|baca offset yang sama| K
    M[Alembic] -->|direct| P[(Neon atau PostgreSQL lokal)]
    H[Health check] -->|read only| P
```

## Verifikasi lokal

Dari root proyek, gunakan Python 3.11, JDK 17 atau 21, Make, dan Docker Desktop
yang sudah aktif. Pada M1 8 GB, mulai dengan 2 CPU dan 2,5 GB RAM untuk Docker.
Koneksi internet diperlukan saat mengunduh paket, image dan konektor Spark.

```sh
export JAVA_HOME="$(/usr/libexec/java_home -v 21)"
make verify
make benchmark
make down
```

Jika yang terpasang JDK 17, ganti angka 21 menjadi 17. Untuk direktori yang
belum punya riwayat Git, tersedia `make init`. Tidak ada push otomatis.

`make verify` menjalankan langkah berikut secara berurutan.

1. Memasang uv di `.tools/uv` bila belum tersedia, menyinkronkan `.venv`,
   dan menyalin `.env.example` jika `.env` belum ada. Sinkronisasi pertama
   menghasilkan `uv.lock`. Simpan lock tersebut di Git. Sinkronisasi berikutnya
   memakai `--locked`.
2. Menjalankan Ruff, mypy, tes unit dan validasi konfigurasi Compose.
3. Menjalankan Kafka dan PostgreSQL lokal, lalu membuat topik transaksi dan
   topik pemeriksaan terpisah.
4. Memigrasikan database lokal `fraud_detection` dan `fraud_test`. Tes tulis
   memakai transaksi yang dibatalkan di `fraud_test`. Migrasi turun dan naik
   hanya dijalankan di database uji kosong setelah semua tes integrasi lulus.
5. Menguji kirim dan baca Kafka, DataFrame Spark serta pembacaan Kafka dari
   Spark. Memulai ulang kedua container lokal dan mengecek kembali offset
   pesan, revisi Alembic dan struktur tabel.

Pengujian lokal memaksa kedua URL database ke port `55432` dan Kafka ke
`127.0.0.1:9092`, termasuk saat konfigurasi harian menggunakan Neon. Database
lain di port `5432` tetap terpisah. Jalankan verifikasi saat tidak ada pekerjaan
lain yang memakai kedua container proyek ini.

## Pengembangan dengan Neon

1. Jalankan `make setup`. Bila sudah ada proyek Neon, gunakan database atau
   branch kosong khusus pengembangan. Untuk membuat proyek **baru** dengan
   [Neon CLI](https://neon.com/docs/cli/projects) yang sudah login, jalankan
   `make provision-neon` sekali di organisasi yang dipilih. Target ini meminta
   PostgreSQL 17 di Singapore dan memakai kuota akun. Pilih organisasi Free
   sebelum membuat proyek. Alternatifnya, pakai konsol Neon.
2. Ikuti [konfigurasi PostgreSQL](docs/database.md). Isi `DATABASE_URL`
   dengan URL pooler dan `MIGRATION_DATABASE_URL` dengan URL langsung
   pada branch dan database yang sama di `.env`. Gunakan `sslmode=verify-full`
   dan `sslrootcert=system`. Gunakan nama database sebenarnya dari Neon.
   Jika memakai dua role, siapkan grant setelah migrasi sesuai panduan.
3. Jalankan `make down` untuk menghentikan profil lokal bila aktif, lalu
   `make neon` untuk memulai Kafka, menerapkan migrasi dan melakukan health check.
   Perintah ini tidak membuat proyek cloud tambahan. Untuk menjalankan migrasi
   saja, gunakan `make migrate MODE=neon`.
4. Jalankan `make benchmark` untuk membandingkan latensi dengan mode lokal.
   Hentikan container dengan `make down` setelah selesai.

URL dan kredensial hanya untuk proses yang memerlukannya. Simpan di `.env`
atau secret manager. Jangan menempelkan kredensial ke chat, commit, atau log.
Gunakan data sintetis. Kafka lokal memakai plaintext di loopback.

## Perintah harian

| Perintah | Fungsi |
| --- | --- |
| `make setup` | Menyiapkan dependency serta file konfigurasi |
| `make up` / `make up-local` | Menjalankan Kafka saja atau Kafka dan PostgreSQL |
| `make local` / `make neon` | Menyiapkan layanan, migrasi, dan pemeriksaan mode terpilih |
| `make health` | Memeriksa DB, Kafka dan Spark sesuai environment aktif |
| `make check` | Ruff, mypy, unit test dan validasi Compose |
| `make integration` | Tes database uji, Kafka, Spark dan siklus migrasi lokal |
| `make persistence` | Memeriksa persistensi setelah restart layanan lokal |
| `make benchmark` | Latensi koneksi, median dan p95 dari 20 query, statistik container |
| `make status` / `make logs` | Memeriksa status dan 100 baris log terbaru |
| `make down` | Menghentikan container dengan mempertahankan volume |

`make local` mengubah target hanya untuk perintah tersebut. `make health` dan
`make benchmark` membaca kembali environment dan `.env`. Variabel shell
mengalahkan nilai file. Hasil benchmark mengukur round trip `SELECT 1` pada
satu koneksi dan pemakaian container saat itu. Ukur memori JVM native lewat
Activity Monitor ketika uji Spark berjalan.

## Referensi proyek

- [Kafka, Spark dan batas memori](docs/streaming.md)
- [Migrasi, role dan database uji](docs/database.md)
- [Kontrak transaksi v1](docs/contract.md) dan [contoh JSON](contracts/examples/transaction_v1.json)
- [Verifikasi Phase 1 pada Mac](docs/verification.md)
- [Workflow CI lokal di runner Linux](.github/workflows/foundation.yml)

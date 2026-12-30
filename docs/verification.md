# Verifikasi Phase 1

Catatan pengujian lokal pada 30 Desember 2026. Status ini memisahkan
pemeriksaan berkas dan tes unit dari pengujian yang membutuhkan layanan aktif.

## Lingkungan

| Komponen | Hasil audit |
| --- | --- |
| Host | macOS, Apple M1 ARM64, 8 core, RAM 8 GB |
| Ruang tersedia pada saat audit | Sekitar 30 GiB |
| Python target | 3.11.15, virtual environment dibuat |
| Java | Temurin 21.0.8 ARM64 |
| Docker | CLI 29.1.2, Compose 2.40.3 |
| Git | 2.98.0 |
| PostgreSQL host | Socket 5432 sudah ada, Compose memakai 55432 |

## Hasil yang teramati

| Pengujian | Status |
| --- | --- |
| Kompilasi Python 3.11 untuk src, migrations, tests | Lulus |
| Unit test | 84 lulus dengan Python 3.11.15 di `.venv` |
| Kontrak v1, konfigurasi, redaksi log | Lulus |
| Alembic upgrade dan downgrade offline | SQL berhasil dibuat, enam tabel dan empat skema diperiksa |
| Ruff check dan format | Lulus |
| Compose default, local dan tools | Konfigurasi valid, profil default hanya Kafka |
| Verifikasi lokal | Pengembang melaporkan `make verify` berhasil. Lima tes integrasi tercatat di cache pytest |
| Mypy | Lulus pada 15 berkas sumber |
| Sinkronisasi uv | Lulus dengan `uv.lock` dan 43 paket terpasang |
| Git init | Repositori tersedia |
| Migrasi Neon | `make migrate MODE=neon` lulus termasuk pemeriksaan skema melalui koneksi aplikasi |

## Pemeriksaan layanan di MacBook M1

Hasil berikut berasal dari terminal pengembang pada 30 Desember 2026.
Setelah percobaan awal `make neon` terhenti pada migrasi, pengembang menjalankan
ulang tahap itu secara terpisah. Migrasi berhasil pukul 18.10 WIB, dilanjutkan
dengan `make benchmark` dan `make health`.

| Pemeriksaan | Hasil | Durasi |
| --- | --- | ---: |
| PostgreSQL dan Alembic | Revisi, skema, kolom dan indeks sesuai | 0,79 detik |
| Kafka | Kirim dan baca kembali pesan uji pada offset yang sama | 0,75 detik |
| Spark 4.0.4 dan Kafka | DataFrame lokal dan pembacaan satu pesan dari Kafka berhasil | 6,78 detik |

Produser Kafka sempat mencoba ulang saat koordinator masih memuat status.
Pemeriksaan berhasil tanpa intervensi. Durasi Spark mencakup inisialisasi
sesi, pembacaan dan penghentian sesi. Pengujian menggunakan topik
`bank.health.v1`. Latensi deteksi fraud per transaksi belum diukur.

## Pengukuran awal

| Metrik | Nilai |
| --- | ---: |
| Pembukaan koneksi Neon melalui SQLAlchemy | 405,52 ms |
| Median `SELECT 1` | 22,19 ms |
| p95 `SELECT 1` | 44,61 ms |
| Memori container Kafka | 365,1 MiB dari 1 GiB (35,65%) |
| CPU container Kafka | 3,01% |

Latensi kueri diukur dari 20 eksekusi berurutan pada satu koneksi yang sama.
Statistik Kafka adalah satu pengamatan sebelum pemeriksaan Spark. Untuk
mengukur penggunaan memori seluruh sistem saat streaming, pantau juga JVM
lokal dan tekanan memori macOS saat menjalankan beban transaksi.

## Reproduksi

- `make verify` menjalankan tes integrasi dan pemeriksaan setelah restart
  pada profil lokal. Perintah ini memulai ulang container proyek.
- Untuk profil Neon, jalankan `make down` bila profil lokal masih aktif,
  lalu `make neon` dan `make benchmark`. Jika Kafka sudah aktif, gunakan
  `make migrate MODE=neon` diikuti `make health`.
- Lihat [panduan database](database.md) untuk konfigurasi koneksi.
  Simpan kredensial hanya di environment lokal atau secret manager.

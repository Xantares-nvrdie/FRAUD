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
| Unit test | 72 lulus dengan Python 3.13.7 dan dependency lokal yang tersedia |
| Kontrak v1, konfigurasi, redaksi log | Lulus |
| Alembic upgrade dan downgrade offline | SQL berhasil dibuat, enam tabel dan empat skema diperiksa |
| Ruff check dan format | Lulus |
| Compose default, local dan tools | Konfigurasi valid, profil default hanya Kafka |
| Integrasi PostgreSQL, Kafka dan Spark | Lima tes terdeteksi, belum dijalankan |
| Mypy, sinkronisasi uv, pembuatan lock | Belum selesai, PyPI tidak dapat diakses |
| Git init | Penulisan ke direktori .git ditolak |
| Restart layanan, benchmark dan verifikasi Neon | Belum dijalankan |

Runtime pengujian sementara memakai SQLAlchemy 2.0.44, Alembic 1.17.1 dan
psycopg 3.3.10 dari paket serta cache yang sudah ada. Runtime ini tidak
menjadi bagian dari konfigurasi aplikasi. Verifikasi di Python 3.11 tetap
diperlukan. Koneksi ke Docker daemon ditolak oleh sandbox. Inisialisasi
PostgreSQL sementara yang terisolasi juga ditolak pada alokasi shared memory.
Health check langsung mendeteksi PostgreSQL tidak tersedia dan dependency
Kafka serta Spark belum terpasang. Koneksi Neon belum tersedia saat pengujian.

## Kriteria penerimaan yang tersisa

- Jalankan `make init` di direktori baru dan `make verify` dengan akses
  Docker, PyPI dan Maven. Pastikan lock dibuat, mypy lulus dan kelima tes
  integrasi dijalankan tanpa skip. Commit `uv.lock` bersama kode proyek.
- Pastikan pemeriksaan sesudah restart melaporkan offset dan skema yang benar.
  Catat latensi dari `make benchmark` serta memory pressure macOS ketika
  Spark aktif. Profil lokal memakai volume persisten.
- Hentikan layanan menggunakan `make down`. Hubungkan database Neon sesuai
  [panduan database](database.md), lalu jalankan `make neon` dan
  `make benchmark` untuk memverifikasi TLS, migrasi dan latensi cloud.
  Jangan menyimpan kredensial dalam laporan.

# PostgreSQL untuk Phase 1

Jalankan perintah dari root repositori. Pilih satu database aktif. Gunakan
data sintetis saja. Alembic mengelola perubahan struktur dalam transaksi
PostgreSQL. Aplikasi membaca dan menulis lewat SQLAlchemy Core dan psycopg 3.

## Lokal

Profil Compose `local` membuka PostgreSQL 17 di `127.0.0.1:55432`. Pada volume
baru, skrip inisialisasi membuat role `fraud_app` sebagai pemilik database
`fraud_detection` dan `fraud_test`. Role ini tidak memiliki hak superuser.
Kata sandi contoh hanya untuk pengembangan di loopback. Mengubah nilai di
`.env` setelah inisialisasi tidak mengubah kata sandi role di volume lama.

Gunakan nilai lokal dari [contoh konfigurasi](../.env.example) saat menjalankan perintah berikut.

```sh
docker compose --profile local up -d --wait postgres
uv run alembic upgrade head
uv run alembic current
uv run alembic check
```

## Neon

Gunakan database khusus proyek atau branch development yang kosong.
Role migrasi harus bisa membuat skema dan tabel versi di `public`.
Pilih URL dari branch dan database yang sama di panel koneksi Neon.
Simpan URL sebagai rahasia lokal di `.env`. Variabel shell memiliki prioritas.

- `DATABASE_URL` memakai endpoint pooler untuk proses aplikasi. Pool
  SQLAlchemy tiap proses dibatasi ke tiga koneksi tetap dan satu tambahan.
- `MIGRATION_DATABASE_URL` memakai endpoint langsung dan role pemilik.
  Jika kosong, Alembic memakai `DATABASE_URL`. Pastikan kedua nilai
  diperbarui saat beralih lingkungan agar migrasi menuju database yang tepat.
- Gunakan `sslmode=verify-full`, `sslrootcert=system` dan password yang
  sudah di-URL-encode. Format `postgresql://` dinormalisasi ke driver psycopg.
  Lokasi CA bawaan [libpq](https://www.postgresql.org/docs/18/libpq-connect.html#LIBPQ-CONNECT-SSLROOTCERT)
  bisa berbeda dari lokasi yang dikenali Python. Untuk nilai `system`, aplikasi
  memakai [berkas CA bawaan Python](https://docs.python.org/3.11/library/ssl.html#ssl.get_default_verify_paths)
  bila tersedia, kecuali jika `SSL_CERT_FILE` atau `SSL_CERT_DIR` sudah diatur.
  Jalur CA eksplisit di URL tetap diutamakan.

Untuk menguji migrasi Neon tanpa memulai ulang Kafka, jalankan
`make migrate MODE=neon`. Perintah ini menerapkan migrasi yang tertunda
melalui endpoint langsung, lalu memeriksa skema melalui koneksi aplikasi.
Jika berhasil, log menampilkan `PASS migration and schema check`.

Jika gagal, periksa tahap pada baris `FAIL`. Tahap `PostgreSQL migration connection`
menunjukkan masalah membuka koneksi langsung. Tahap `Alembic migration` berarti
koneksi sudah dibuka dan migrasi mengalami kendala. Pada tahap
`post-migration check via DATABASE_URL`, migrasi telah selesai dan pemeriksaan
melalui koneksi aplikasi gagal. Periksa akses role aplikasi sebelum mengubah skema.

Periksa SQL tanpa koneksi melalui `uv run alembic upgrade head --sql`.
Setelah memastikan endpoint tujuan, jalankan `uv run alembic upgrade head`.
Untuk dua role terpisah, jalankan SQL berikut sebagai pemilik setelah migrasi
dan ganti `fraud_reader` dengan nama role aplikasi yang sudah dibuat. Hak ini
cukup untuk pemeriksaan baca Phase 1. Tambahkan hak tulis terbatas hanya pada
tabel yang diperlukan ketika layanan ingestion dikembangkan.

```sql
GRANT USAGE ON SCHEMA public, core, ops, fraud, ml TO fraud_reader;
GRANT SELECT ON public.alembic_version TO fraud_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA core, ops TO fraud_reader;
```

Pemeriksaan database memakai transaksi read-only. Ia membandingkan revisi
Alembic, empat skema, keberadaan kolom dan indeks dengan metadata aplikasi.
Jalankan `uv run alembic check` untuk pemeriksaan tambahan dengan role migrasi.
Jangan membagikan URL, mencetak kredensial atau menyimpan `.env` ke Git.

## Struktur dan integritas

| Tabel | Tujuan |
|---|---|
| `core.customers` | Segmen dan kota asal pelanggan sintetis |
| `core.accounts` | Akun IDR dengan referensi ke pelanggan |
| `core.merchants` | Identitas merchant dan kategori |
| `core.transactions` | ID unik, nominal rupiah positif, akun, tujuan, waktu, batch, versi dan hash payload |
| `ops.pipeline_batches` | Identitas query Spark dan nomor batch unik, offset, status, durasi serta jumlah baris |
| `ops.rejected_events` | Koordinat Kafka unik, alasan penolakan dan byte asli, termasuk payload non-UTF-8 atau null |

Skema `fraud` dan `ml` dicadangkan untuk fase berikutnya. Saat ingestion,
cocokkan `customer_id` event dengan pemilik `account_id` sebelum menulis.
Kepemilikan disimpan di `core.accounts`. Penerima transfer boleh berada di
luar bank sehingga `beneficiary_id` tidak memiliki foreign key ke akun lokal.
Untuk replay, periksa hash payload pada ID yang sama dan karantina isi
yang berbeda. Kombinasi `query_id` dan `spark_batch_id` harus stabil setelah
restart dari checkpoint yang sama.

Indeks transaksi mencakup riwayat per akun, waktu transaksi terbaru, serta
riwayat perangkat per akun. Snapshot model, agregat historis dan arsip
Parquet akan ditambahkan ketika pipeline tersedia.

## Pengujian lokal terisolasi

Tes berikut memerlukan database khusus `fraud_test` pada profil lokal.
Blok subshell mengesampingkan kedua URL cloud tanpa mengubah shell utama.
Sesuaikan password jika sudah mengganti nilai lokal.

```sh
(
  set -e
  export TEST_DATABASE_URL='postgresql://fraud_app:local_dev_only@127.0.0.1:55432/fraud_test'
  export DATABASE_URL="$TEST_DATABASE_URL"
  export MIGRATION_DATABASE_URL=''
  uv run alembic upgrade head
  uv run pytest -m integration tests/integration/test_postgres_integration.py
  uv run alembic downgrade base
  uv run alembic upgrade head
  uv run alembic check
)
```

Tes melakukan rollback setelah menulis data. Downgrade revisi awal hanya
berlaku untuk database uji kosong. Ia mengambil lock eksklusif tanpa menunggu,
menolak tabel berisi data dan menghapus skema dengan `RESTRICT`. Kegagalan
membatalkan transaksi. Bila lock gagal, hentikan proses uji lain terlebih
dahulu. Bila ada data, gunakan database uji kosong yang berbeda.

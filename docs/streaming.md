# Kafka dan Spark di Mac

Jalankan perintah dari root proyek, dengan Docker Desktop aktif. Gunakan Compose
v2.20.2+ dan Docker Engine 25+ agar `start_interval` tersedia. Docker memilih
arsitektur image sesuai host. Untuk memeriksa image yang sudah diunduh di M1,
jalankan `docker image inspect apache/kafka:4.0.1 --format '{{.Architecture}}'`.
Hasil yang diharapkan adalah `arm64`.

## Menjalankan broker

```sh
docker compose up -d --wait
docker compose run --rm --no-deps kafka-init
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --describe
```

Tambahkan `--profile local` sebelum `up` untuk ikut menjalankan PostgreSQL
lokal di `127.0.0.1:55432`. Inisialisasi topik aman diulang. Jika nama topik
transaksi diganti di `KAFKA_TRANSACTION_TOPIC`, ulangi inisialisasi.

| Klien | Alamat broker |
| --- | --- |
| Python dan Spark di macOS | `127.0.0.1:9092` |
| Service pada jaringan Compose | `kafka:19092` |

Broker KRaft tunggal memakai heap 384–512 MiB dan satu CPU. Replikasi satu
salinan cukup untuk pengembangan lokal dan tidak melindungi data jika volume
hilang. Port plaintext hanya dipublikasikan ke loopback. Gunakan data sintetis.

- `bank.transactions.v1` memiliki dua partisi. Produser transaksi nantinya
  memakai kunci `account_id` untuk menjaga urutan per rekening.
- `bank.health.v1` memiliki satu partisi khusus pengujian. Health check
  menulis nilai acak ke sini agar topik transaksi tetap bersih.

Batas retensi adalah 24 jam atau 256 MiB per partisi. Kafka menghapus segmen
lama secara berkala sehingga ruang disk dapat melampaui batas itu sementara.
`docker compose --profile local down` mempertahankan volume. Hindari opsi
`--volumes` jika data masih dibutuhkan.

## Uji konektivitas

Gunakan Python 3.11 dan JDK 17 atau 21 native. Pastikan `JAVA_HOME` menunjuk ke
direktori JDK dan `java -version` sesuai. Contoh untuk JDK 21 terdaftar di macOS:

```sh
export JAVA_HOME="$(/usr/libexec/java_home -v 21)"
uv run --group spark pytest -m integration tests/integration/test_streaming.py
```

Uji Kafka memeriksa jumlah partisi dan leader, lalu membaca pesan berdasarkan
offset yang dikonfirmasi broker. Uji Spark menggunakan pesan baru yang dibaca
oleh konsumen Python dan Spark pada rentang `[offset, offset + 1)`. Pengujian
selesai setelah satu pembacaan batch dan tidak memajukan offset aplikasi.

Spark lokal memakai dua thread, heap driver 1 GiB, empat partisi shuffle, zona
waktu UTC dan UI nonaktif. Saat pertama dijalankan, Spark perlu mengunduh
`org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.4` dan dependensinya dari Maven.
Pertahankan versi konektor yang sesuai dengan [PySpark dan Scala](https://spark.apache.org/docs/4.0.4/streaming/structured-streaming-kafka-integration.html).

Jika uji gagal, periksa `docker compose logs --tail 60 kafka`. Bila broker siap
tetapi topik belum tersedia, ulangi `kafka-init`. Jika unduhan konektor gagal,
periksa jaringan dan sertifikat Java yang dipakai untuk koneksi ke Maven.

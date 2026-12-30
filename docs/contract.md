# Kontrak transaksi v1

Topik `bank.transactions.v1` memakai `account_id` sebagai key Kafka. Value berupa
JSON UTF-8 yang mengikuti [JSON Schema 2020-12](../contracts/transaction_v1.json).
[Contoh transfer](../contracts/examples/transaction_v1.json) memakai data sintetis.
ID di contoh belum tentu ada di tabel referensi.

## Aturan

- `schema_version` bernilai integer 1. Produsen mengirim `transaction_id` yang
  stabil untuk setiap transaksi, termasuk saat mengirim ulang.
- `transaction_id`, `account_id`, `customer_id`, dan ID opsional memakai UUID
  dengan tanda hubung. Hubungan kepemilikan akun diperiksa terpisah di pipeline.
- `amount_minor` berupa integer positif hingga 9.223.372.036.854.775.807.
  Pada v1, `currency` selalu `IDR` dan 1 unit berarti Rp1. Contoh memakai
  `2500000` untuk Rp2.500.000. Kirim angka bulat tanpa tanda desimal atau eksponen.
- `event_time` mencatat waktu transaksi, `ingested_at` mencatat waktu masuk.
  Keduanya memakai RFC 3339 UTC dengan akhiran `Z` atau `+00:00`, maksimal
  enam digit pecahan detik. Urutan kedatangan bisa berbeda dari waktu transaksi.
- `channel` wajib diisi sesuai enum di schema. `device_id` dan `city` opsional.
- `TRANSFER` membutuhkan `beneficiary_id`. `CARD_PAYMENT`, `ECOMMERCE` dan
  `QR_PAYMENT` membutuhkan `merchant_id`. `ATM_WITHDRAWAL` dapat dikirim tanpa
  keduanya.
- Field tambahan seperti `is_fraud` ditolak. Label untuk training dikelola
  terpisah dan dihubungkan melalui `transaction_id`.

## Validasi dan perubahan kontrak

Gunakan `TransactionV1.model_validate_json(payload)` dari
`fraud_detection.common.events` sebelum menerbitkan atau memproses event.
Validator JSON Schema eksternal perlu mengaktifkan pemeriksaan `format`.
Pydantic juga memeriksa bentuk integer secara ketat karena JSON Schema
dapat menerima bilangan desimal bernilai bulat.

Uji `tests/unit/test_contract.py` memeriksa kesesuaian schema yang dipublikasikan
dengan hasil `TransactionV1.model_json_schema()`, contoh valid, dan kasus yang
ditolak oleh kedua validator. Bila field wajib, tipe, unit, atau enum berubah,
terbitkan versi kontrak dan topik baru agar consumer v1 tetap berjalan.

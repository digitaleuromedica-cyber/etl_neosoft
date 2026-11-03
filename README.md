# Neosoft ETL

Dokumentasi pipeline ETL Neosoft dari MariaDB ke BigQuery.

## Ringkasan

- Script: `etl_neosoft.py`
- Target dataset: `euromedica-495509.neosoft`
- Jumlah tabel target: **29**
- Metode load: **full refresh harian** per tabel
- Sumber: MariaDB Neosoft via koneksi langsung
- Tidak memakai Tailscale
- `neosoft_skin_plus` **tidak dipakai** karena user `euro` tidak memiliki akses SELECT

## Sumber Database

| Database sumber | Brand |
|---|---|
| `neosoft_esc` | `ESC` |
| `neosoft_eurohairlab` | `EHL` |
| `neosoft_euroskinlab` | `ESL` |

## Tabel yang Dimuat

### Anamnesa (8 tabel)

| Tabel | Primary key |
|---|---|
| `intentions` | `id` |
| `anamnesa_diagnosas` | `id` |
| `packages` | `id_package` |
| `product_treatments` | `id_product_treatment` |
| `items` | `id` |
| `anamnesas` | `id_anamnesa` |
| `anamnesa_details` | `id_anamnesa_detail` |
| `anamnesa_boms` | `id` |


### Customer (13 tabel)

| Tabel | Primary key |
|---|---|
| `religions` | `id` |
| `greetings` | `id` |
| `occupations` | `id` |
| `marketing_sources` | `id_marketing_source` |
| `new_provinces` | `id` |
| `cities` | `id` |
| `districts` | `id` |
| `villages` | `id` |
| `users` | `id` |
| `outlets` | `id_outlet` |
| `customers` | `id_customer` |
| `customer_outlets` | `id_customer_outlet` |
| `customer_relationships` | `id` |


### Appointment (8 tabel)

| Tabel | Primary key |
|---|---|
| `appointment_color` | `id` |
| `rooms` | `id_room` |
| `appointment_purpose` | `id` |
| `therapists` | `id_therapist` |
| `appointments` | `id_appointments` |
| `appointment_therapists` | `id_appointment_therapists` |
| `log_appointments` | `id_log_appointment` |
| `log_appointment_therapists` | `id` |


## Struktur Target BigQuery

Setiap tabel target memakai nama tabel sumber:

```text
euromedica-495509.neosoft.<nama_tabel>
```

Kolom tambahan:

| Kolom | Tipe | Keterangan |
|---|---|---|
| `source_database` | STRING | Nama database sumber |
| `source_brand` | STRING | `ESC`, `EHL`, atau `ESL` |
| `_extracted_at` | TIMESTAMP | Waktu ekstraksi UTC |

Primary key logis: `(source_database, <primary key sumber>)`.

## Mapping Tipe Data

| MySQL | BigQuery |
|---|---|
| `int`, `bigint`, `smallint`, `mediumint`, `tinyint` | `INT64` |
| `float`, `double` | `FLOAT64` |
| `char`, `varchar`, `text`, `mediumtext`, `longtext`, `enum`, `set`, `json` | `STRING` |
| `date` | `DATE` |
| `datetime`, `timestamp` | `TIMESTAMP` (WIB → UTC) |
| `time` | `STRING` (`HH:MM:SS`) |

Catatan:

- Server MariaDB memakai timezone **WIB**.
- `timestamp`/`datetime` dilokalisasi ke `Asia/Jakarta`, lalu dikonversi ke UTC.
- Nilai tanggal tidak valid seperti `0000-01-01` diubah menjadi `NULL`.
- `json` disimpan sebagai string JSON.
- `time` disimpan sebagai string agar tidak bergantung pada tipe TIME BigQuery.

## Kolom Sensitif

Kolom berikut **tidak dimuat** ke BigQuery:

- `users.password`
- `users.api_token`
- `users.remember_token`
- `users.pin`
- `customers.password`

DDL dan script memakai projection kolom eksplisit agar kolom tersebut tidak ikut.

## Menjalankan Script

Environment yang dibutuhkan:

```bash
export NEOSOFT_MYSQL_HOST=...
export NEOSOFT_MYSQL_PORT=3306
export NEOSOFT_MYSQL_USER=...
export NEOSOFT_MYSQL_PASSWORD=...
```

Jalankan per grup:

```bash
python etl_neosoft.py --group anamnesa
python etl_neosoft.py --group appointment
python etl_neosoft.py --group customer
```

Atau semua:

```bash
python etl_neosoft.py --group all
```

Untuk uji extract tanpa load ke BigQuery:

```bash
python etl_neosoft.py --group anamnesa --no-load
```

## Workflow

| Workflow | Cron UTC | WIB | Command |
|---|---|---|---|
| `neosoft_anamnesa_etl.yml` | `30 18 * * *` | 01:30 | `--group anamnesa` |
| `neosoft_appointment_etl.yml` | `35 18 * * *` | 01:35 | `--group appointment` |
| `neosoft_customer_etl.yml` | `40 18 * * *` | 01:40 | `--group customer` |

Semua workflow mendukung `workflow_dispatch`.

Secret GitHub yang dibutuhkan:

| Secret | Keterangan |
|---|---|
| `NEOSOFT_MYSQL_HOST` | Host MariaDB Neosoft |
| `NEOSOFT_MYSQL_PORT` | Port MariaDB |
| `NEOSOFT_MYSQL_USER` | User database |
| `NEOSOFT_MYSQL_PASSWORD` | Password database |
| `GCP_SA_KEY` | Service account BigQuery |

## Full Refresh

Setiap run:

1. Extract seluruh isi tabel sumber dari 3 database.
2. Gabungkan dengan `source_database` dan `source_brand`.
3. Konversi tipe.
4. Load ke tabel target dengan `WRITE_TRUNCATE`.

Tabel sumber kosong akan membuat target di-`TRUNCATE` sehingga tetap konsisten dengan kondisi source.

## Validasi

Setelah load, script melakukan:

- Cek jumlah baris target = jumlah baris source.
- Cek duplikat `(source_database, primary_key)`.
- Cek schema target sesuai dengan schema ETL.
- Cek `source_database` dan `source_brand`.
- Set expiration target 2099.

Validasi manual yang disarankan:

```sql
SELECT source_database, COUNT(*) AS rows
FROM `euromedica-495509.neosoft.customers`
GROUP BY source_database
ORDER BY source_database;
```

```sql
SELECT source_database, source_brand, COUNT(*) AS rows
FROM `euromedica-495509.neosoft.appointments`
GROUP BY source_database, source_brand
ORDER BY source_database;
```

Cek timestamp:

```sql
SELECT MIN(created_at), MAX(created_at), MIN(_extracted_at), MAX(_extracted_at)
FROM `euromedica-495509.neosoft.customers`;
```

## Troubleshooting

### Koneksi MySQL gagal

- Pastikan host `NEOSOFT_MYSQL_HOST` dapat diakses dari runner.
- Cek `NEOSOFT_MYSQL_PORT`, `NEOSOFT_MYSQL_USER`, dan `NEOSOFT_MYSQL_PASSWORD`.
- Jalankan step `Verify Neosoft MySQL Connectivity`.

### Tabel target belum ada

Jalankan DDL yang sudah disiapkan di dataset `euromedica-495509.neosoft`. Script akan berhenti dengan pesan yang jelas jika tabel belum ada.

### Schema target berbeda

Jika DDL berubah, schema target dan schema ETL harus disamakan. Script membandingkan nama dan tipe kolom sebelum load.

### Tanggal `0000-00-00`

Script mengubah tanggal dengan tahun 0 menjadi `NULL`.

### Data terlalu besar / proses lama

- Pecah per grup menggunakan `--group`.
- Kurangi concurrent run.
- Untuk kebutuhan jangka panjang, pertimbangkan incremental merge.


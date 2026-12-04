# Final Project — Real-Time Crypto Market Data Pipeline

Dokumen ini menjelaskan **seluruh isi workspace** `final_project`: struktur folder, daftar file,
isi tiap file, kegunaan, arsitektur, cara menjalankan, serta catatan teknis/temuan.

> Terakhir diperbarui: 4 Desember 2026
> Lokasi: `/Users/quipper/Desktop/final_project`
> Total ukuran: **179 MB** — 99,98% di antaranya adalah `.venv` (library Python), kode proyek asli hanya **±36 KB** (14 file).

---

## Daftar Isi

1. [Ringkasan Proyek](#1-ringkasan-proyek)
2. [Arsitektur](#2-arsitektur)
3. [Struktur Workspace](#3-struktur-workspace)
4. [Detail File](#4-detail-file)
5. [Skema Data ClickHouse](#5-skema-data-clickhouse)
6. [Cara Menjalankan](#6-cara-menjalankan)
7. [Endpoint & Kredensial](#7-endpoint--kredensial)
8. [Dependensi](#8-dependensi)
9. [Temuan & Catatan Teknis](#9-temuan--catatan-teknis)
10. [Rencana Pengembangan](#10-rencana-pengembangan)

---

## 1. Ringkasan Proyek

Proyek ini adalah **pipeline data pasar kripto real-time** yang meniru arsitektur *medallion*
(lapisan **bronze**). Data harga ditangkap dari **yfinance WebSocket**, dikirim ke **Apache Kafka**,
disimpan di **ClickHouse**, lalu divisualisasikan di **Grafana** — seluruhnya diorkestrasi dengan
**Docker Compose**.

| Aspek | Keterangan |
|---|---|
| **Domain** | Pasar keuangan / cryptocurrency (BTC-USD, ETH-USD) |
| **Sumber data** | `yfinance` WebSocket (data tick dari Yahoo Finance) |
| **Message broker** | Apache Kafka 3.6.1 (mode KRaft, tanpa ZooKeeper) |
| **Penyimpanan** | ClickHouse 25.8 (database `bronze`) |
| **Visualisasi** | Grafana 11.4.0 + plugin `grafana-clickhouse-datasource` |
| **Bahasa** | Python 3 (producer), SQL (transformasi), YAML/JSON (konfigurasi) |
| **Orkestrasi** | Docker Compose (`name: final-project`, network `bigdata`) |
| **Status** | Prototipe / MVP — jalur utama (Kafka → ClickHouse → Grafana) berfungsi; jalur OHLCV via Spark belum lengkap |

**Pola arsitektur:** *streaming ingestion* dengan pemisahan tegas antara **lapisan mentah**
(Kafka engine table) dan **lapisan penyimpanan permanen** (MergeTree), dihubungkan oleh
**Materialized View** yang sekaligus mengubah timestamp dari *epoch milliseconds* menjadi
`DateTime64(3, 'UTC')`.

---

## 2. Arsitektur

```
┌──────────────┐    WebSocket     ┌────────────────┐
│  yfinance    │ ───────────────► │  producer.py   │
│ (Yahoo Fin.) │   tick harga     │  (Python 3.11) │
└──────────────┘                  └───────┬────────┘
                                          │ JSON (key = symbol)
                                          ▼
                              ┌───────────────────────┐
                              │  Kafka 3.6.1 (KRaft)  │
                              │  topic: stock-ticks   │
                              │  1 partition, RF=1    │
                              └───────────┬───────────┘
                                          │ Kafka Engine + MV
                                          ▼
                     ┌────────────────────────────────────────┐
                     │  ClickHouse 25.8                       │
                     │                                        │
                     │  bronze.stock_data        (Kafka)      │
                     │        │                               │
                     │        ▼  MV (konversi timestamp)      │
                     │  bronze.stock_data_storage (MergeTree) │
                     └───────────┬────────────────────────────┘
                                 │ SQL (OHLC 1 menit + MA)
                                 ▼
                     ┌────────────────────────────────────────┐
                     │  Grafana 11.4.0  (:3000)               │
                     │  • Real-Time Crypto Dashboard          │
                     │  • Stock OHLCV Live                    │
                     └────────────────────────────────────────┘

   Jalur paralel (belum lengkap, hanya rujukan di tests/catetan.sh):
   Kafka ──► Spark job ──► topic stock-ohlcv-live ──► Grafana (Kafka datasource)
```

### Alur data langkah demi langkah

1. **Ingest** — `producer.py` membuka WebSocket yfinance, berlangganan simbol dari env
   `STOCK_SYMBOLS` (default `BTC-USD`; di Compose: `ETH-USD,BTC-USD`).
2. **Normalisasi** — setiap tick diubah menjadi dict JSON 23 field; tick tanpa harga valid
   (`price is None or price <= 0`) dibuang.
3. **Publish** — dikirim ke topik `stock-ticks` dengan **key = simbol** (menjamin urutan per simbol).
4. **Broker** — Kafka menyimpan pesan; topik dibuat otomatis oleh container `kafka-init`.
5. **Consume** — tabel `bronze.stock_data` (engine `Kafka`, group `clickhouse_engine`) membaca
   pesan bertipe `JSONEachRow`.
6. **Transform + simpan** — `bronze.stock_data_mv` mengubah `source_event_time` dan
   `producer_received_at` dari epoch-ms ke `DateTime64(3,'UTC')`, menambah
   `clickhouse_ingested_at = now64(3,'UTC')`, lalu menulis ke `bronze.stock_data_storage`
   (MergeTree, `ORDER BY (symbol, source_event_time)`).
7. **Visualisasi** — Grafana membaca ClickHouse via SQL dan mengagregasi tick menjadi candle
   OHLC (bucket 1, 5, dan 15 menit) beserta moving average 5/20/50.

---

## 3. Struktur Workspace

```
final_project/
├── .venv/                                  # 179 MB — virtualenv lokal (Python 3.14.6)
├── .vscode/
│   └── settings.json                       # 66 B    — konfigurasi editor
├── clickhouse/
│   └── init.sql                            # 3,7 KB  — DDL: database, Kafka table, MV, storage
├── dashboard/
│   └── grafana/
│       ├── dashboards.yml                  # 277 B   — provisioning provider Grafana
│       └── real-time-cryptocurrency-dashboard.json  # dashboard OHLC (1/5/15 menit)
├── producer/
│   ├── Dockerfile                          # 259 B   — image producer (python:3.11-slim)
│   ├── producer.py                         # 2,7 KB  — entrypoint produksi
│   ├── test.py                             # 2,5 KB  — skrip debug (cetak tick, tanpa Kafka)
│   ├── requirements-producer.txt           # 36 B    — dependensi untuk image Docker
│   ├── sample_data.json                    # 567 B   — contoh payload tick
│   └── __pycache__/                        # artefak bytecode (boleh dihapus)
├── tests/
│   └── catetan.sh                          # 486 B   — catatan perintah manual (bukan test otomatis)
├── docker-compose.yml                      # 4,0 KB  — definisi 7 service
└── requirements.txt                        # 36 B    — dependensi untuk venv lokal
```

### Statistik ukuran (terberat → terringan)

| Item | Ukuran | Porsi | Keterangan |
|---|---:|---:|---|
| `.venv/` | 179 MB | ~99,98% | Virtualenv, bukan bagian kode; bisa dibuat ulang |
| `producer/` | 28 KB | 0,02% | Kode + Dockerfile + sample |
| `dashboard/` | 24 KB | 0,01% | JSON dashboard Grafana |
| `tests/` | 4 KB | — | Satu skrip catatan |
| `requirements.txt` | 4 KB | — | 2 baris |
| `docker-compose.yml` | 4 KB | — | 165 baris |
| `clickhouse/` | 4 KB | — | `init.sql` |
| `.vscode/` | 4 KB | — | 1 file |

**Jumlah file:** 8.192 total → **8.178 di `.venv`**, hanya **14 file milik proyek**.
> Angka 4 KB adalah satuan blok minimum `du` di macOS, bukan ukuran sebenarnya.

### Isi `.venv` (179 MB) — 10 paket terbesar

| Paket | Versi | Ukuran |
|---|---|---:|
| pandas | 3.1.1 | 81 MB |
| numpy | 2.5.4 | 38 MB |
| pip | 26.1.2 | 13 MB |
| lxml | 6.1.3 | 11 MB |
| curl_cffi | 0.17.0 | 8,1 MB |
| kafka-python | 3.0.13 | 5,3 MB |
| protobuf | 7.36.2 | 2,9 MB |
| pytz | 2026.6 | 2,7 MB |
| tzdata | 2026.6 | 2,6 MB |
| websockets | 17.4 | 1,9 MB |

---

## 4. Detail File

### 4.1 `docker-compose.yml` — 165 baris, 4,0 KB

Jantung orkestrasi. Mendefinisikan **7 service**, 4 volume, dan 1 network.

| Service | Image | Port host | Peran |
|---|---|---|---|
| `kafka` | `bitnamilegacy/kafka:3.6.1` | 9092 | Broker KRaft (controller + broker dalam satu node) |
| `kafka-init` | `bitnamilegacy/kafka:3.6.1` | — | One-shot: buat topik `stock-ticks` (1 partisi, RF 1) |
| `akhq` | `tchiotludo/akhq:latest` | 8081 | Web UI inspeksi topik/pesan Kafka |
| `producer` | *build* `./producer` | — | Jalankan `producer.py`, restart `unless-stopped` |
| `clickhouse` | `clickhouse/clickhouse-server:25.8` | 8123, 9000 | Database OLAP; healthcheck `SELECT 1` |
| `clickhouse-init` | `clickhouse/clickhouse-server:25.8` | — | One-shot: jalankan `clickhouse/init.sql` |
| `grafana` | `grafana/grafana:11.4.0` | 3000 | Dashboard; auto-install plugin ClickHouse |

**Detail Kafka (mode KRaft):**
- `KAFKA_CFG_NODE_ID=0`, `PROCESS_ROLES=controller,broker`, quorum voter `0@kafka:9093`
- Listener: `PLAINTEXT://:29092` (internal), `CONTROLLER://:9093`, `EXTERNAL://:9092` (host)
- Advertised: `PLAINTEXT://kafka:29092`, `EXTERNAL://localhost:9092`
- Auto-create topic aktif; replication factor 1 (cocok untuk single node)

**Urutan dependensi (startup):**
```
kafka (healthy) ──┬─► kafka-init (completed) ──► producer
                  ├─► akhq
                  └─► clickhouse (healthy) ──► clickhouse-init
```
Grafana berdiri sendiri (tidak menunggu Kafka).

**Environment penting:**

| Service | Variabel | Nilai |
|---|---|---|
| `producer` | `KAFKA_BOOTSTRAP_SERVERS` | `kafka:29092` |
| `producer` | `STOCK_SYMBOLS` | `ETH-USD,BTC-USD` |
| `clickhouse` | `CLICKHOUSE_DB` / `USER` / `PASSWORD` | `btc` / `admin` / `admin` |
| `grafana` | `GF_SECURITY_ADMIN_USER` / `PASSWORD` | `admin` / `admin` |
| `grafana` | `GF_INSTALL_PLUGINS` | `grafana-clickhouse-datasource` |

**Volume:** `kafka_data`, `grafana_data`, `clickhouse_data`, `clickhouse_logs` (named) —
plus bind-mount `./dashboard/grafana → /etc/grafana/provisioning/dashboards`.

**Mengapa begini:** semua port Kafka dibedakan internal/eksternal agar producer di container
memakai `kafka:29092`, sementara producer yang dijalankan di host memakai `localhost:9092`.

---

### 4.2 `producer/producer.py` — 89 baris, 2,7 KB ⭐ *file inti*

Skrip Python yang mengambil tick dan mempublikasikannya ke Kafka.

**Konfigurasi (env):**

| Variabel | Default | Fungsi |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Alamat broker |
| `KAFKA_TICKS_TOPIC` | `stock-ticks` | Nama topik tujuan |
| `STOCK_SYMBOLS` | `BTC-USD` | Daftar simbol, dipisah koma |

**Fungsi utama:**

1. `make_producer()` → `KafkaProducer` dengan:
   - `value_serializer` = JSON UTF-8
   - `key_serializer` = string UTF-8
   - `acks="all"` (tahan kehilangan pesan), `retries=3`
2. `publish_tick(producer, symbol, data)` →
   - guard: lewati tick dengan `price` kosong atau ≤ 0
   - menyusun payload **23 field** lalu `producer.send(topic, key=symbol, value=msg)`
3. `main()` →
   - membuat `KafkaProducer` dan `yf.Ticker` per simbol
   - membuat `yf.WebSocket()`, `subscribe(s)` per simbol
   - `ws.listen(handle)`; `handle()` memfilter `msg["id"]` agar hanya simbol terdaftar
   - `KeyboardInterrupt` → berhenti rapi; `finally` → `flush()` + `close()`

**Skema pesan yang dikirim:**

```json
{
  "symbol": "BTC-USD",
  "price": 59341.15,
  "source_event_time": "1796222420000",
  "producer_received_at": 1796222420123,
  "currency": "USD",
  "exchange": "CCC",
  "day_volume": "25581324288",
  "source": "yfinance",
  "ws_time": "1796222420000",
  "quote_type": 41,
  "market_hours": 1,
  "change_percent": -2.7599664,
  "change": -1684.2812,
  "open_price": 59632.45,
  "day_high": 60433.883,
  "day_low": 59298.98,
  "last_size": "25581324288",
  "price_hint": "2",
  "vol_24hr": "25581324288",
  "vol_all_currencies": "25581324288",
  "from_currency": "BTC",
  "circulating_supply": 20119924.0,
  "market_cap": 1194217050000.0
}
```

**Catatan:** beberapa field dari sumber berupa **string angka** (`day_volume`, `last_size`,
`price_hint`, `vol_24hr`) sehingga ClickHouse harus mengonversinya (`Int64`/`Int32`) —
hal ini diserap oleh `JSONEachRow` secara implisit, jadi pastikan tipenya konsisten.

---

### 4.3 `producer/test.py` — 78 baris, 2,5 KB

Versi **debug** dari producer. Perbedaannya:

| Aspek | `producer.py` | `test.py` |
|---|---|---|
| Pengiriman ke Kafka | Aktif | **Dinonaktifkan** (di-comment) |
| Output | Log `sent ...` | `print(json.dumps(msg, indent=4))` |
| `acks` | `"all"` | `1` |
| Timestamp | `producer_received_at` (epoch ms) | `event_time` (string ISO-8601 UTC) |

Kegunaan: memverifikasi bahwa koneksi WebSocket yfinance berjalan dan melihat bentuk
payload asli sebelum menyentuh Kafka. **Jangan dijalankan sebagai service.**

---

### 4.4 `producer/Dockerfile` — 14 baris, 259 B

```dockerfile
FROM python:3.11-slim
WORKDIR /app
COPY requirements-producer.txt .
RUN pip install --no-cache-dir -r requirements-producer.txt
COPY producer.py .
USER 1000
CMD ["python", "-u", "producer.py"]
```

- Base `python:3.11-slim` (ramping), dependensi dipasang lebih dulu agar layer caching efektif.
- `-u` = stdout tanpa buffer → log langsung muncul di `docker compose logs`.
- `USER 1000` = berjalan sebagai non-root (praktik keamanan yang baik).
- Hanya `producer.py` yang dicopy — `test.py`/`sample_data.json` tidak masuk image.

---

### 4.5 `clickhouse/init.sql` — 134 baris, 3,7 KB ⭐ *inti transformasi*

Dijalankan sekali oleh container `clickhouse-init` dengan `--multiquery`. Empat blok:

**① Buat database**
```sql
CREATE DATABASE IF NOT EXISTS bronze;
```
Dipakai `bronze` (lapisan mentah medallion), **bukan** `btc` yang di-set di `CLICKHOUSE_DB`.

**② Bersihkan objek lama** — `DROP TABLE IF EXISTS bronze.stock_data_mv` lalu `stock_data`.
Artinya setiap `docker compose up` ulang **me-reset aliran Kafka**, tetapi *tidak* menghapus
`bronze.stock_data_storage` (data historis aman).

**③ Tabel Kafka (`bronze.stock_data`)** — 23 kolom, `ENGINE = Kafka`:
```sql
kafka_broker_list = 'kafka:29092'
kafka_topic_list  = 'stock-ticks'
kafka_group_name  = 'clickhouse_engine'
kafka_format      = 'JSONEachRow'
kafka_num_consumers = 1
```
Timestamp masih berupa `UInt64` (epoch milliseconds) di lapisan ini.

**④ Tabel penyimpanan (`bronze.stock_data_storage`)** — `ENGINE = MergeTree`,
`ORDER BY (symbol, source_event_time)`; menambah kolom `clickhouse_ingested_at` dan
mengubah dua timestamp menjadi `DateTime64(3,'UTC')`.

**⑤ Materialized View (`bronze.stock_data_mv`)** — `TO bronze.stock_data_storage`, berisi
`SELECT ... fromUnixTimestamp64Milli(toInt64(x), 'UTC') ... now64(3,'UTC') AS clickhouse_ingested_at`.

**Kenapa dipisah 3 objek?** Kafka engine hanya bisa *membaca* dan tidak mendukung query
historis/`ORDER BY`, jadi MV memindahkan data ke MergeTree yang bisa di-query cepat
dan dipartisi berdasarkan waktu.

---

### 4.6 `dashboard/grafana/dashboards.yml` — 13 baris

Provisioning provider Grafana (`apiVersion: 1`):

| Field | Nilai | Arti |
|---|---|---|
| `name` | `Stock Pipeline` | Nama provider |
| `type` | `file` | Dashboard dibaca dari folder |
| `path` | `/etc/grafana/provisioning/dashboards` | Sama dengan isi `./dashboard/grafana` (bind-mount) |
| `updateIntervalSeconds` | `10` | Re-scan file tiap 10 detik |
| `allowUiUpdates` | `true` | Perubahan via UI tetap tersimpan |
| `disableDeletion` | `false` | Dashboard boleh dihapus |

Efeknya: file JSON yang ditambahkan ke folder langsung muncul tanpa impor manual.

---

### 4.7 `dashboard/grafana/real-time-cryptocurrency-dashboard.json` — UID `fg532uismcp34f`

Dashboard utama. Isinya diekspor dari Grafana (versi 25) agar file di repo sama dengan
tampilan yang benar-benar dipakai.

**Variabel template:** `symbol` (custom) dengan opsi `BTC-USD` (bitcoin) dan `ETH-USD` (ethereum).

**Panel (3, semuanya candlestick):**

| Panel | Bucket waktu | Isi |
|---|---|---|
| `${symbol} Price - 1 min` | `toStartOfMinute(source_event_time)` | candle 1 menit |
| `${symbol} Price - 5 min` | `toStartOfInterval(..., INTERVAL 5 MINUTE)` | candle 5 menit |
| `${symbol} Price - 15 min` | `toStartOfInterval(..., INTERVAL 15 MINUTE)` | candle 15 menit |

Setiap panel membentuk candle dari `bronze.stock_data_storage`: `argMin(price, source_event_time)`
= open, `argMax(...)` = close, `MIN/MAX(price)` = low/high, `MAX(day_volume)` = volume,
plus MA 5/20/50 memakai window function `ROWS BETWEEN n PRECEDING AND CURRENT ROW`.

**Datasource:** `{"type": "grafana-clickhouse-datasource", "uid": "dg5nh5xn1qcqoe"}`.

> ⚠️ Filter masih `WHERE symbol = ${symbol}` (tanpa kutip). Untuk variabel *custom*, ClickHouse
> membacanya sebagai identifier `BTC-USD` dan query gagal — seharusnya `'${symbol}'`.

---

### 4.8 Catatan restrukturisasi folder dashboard

Folder `dashboards/` sudah dihapus; `dashboards.yml` dan JSON dashboard kini berada langsung di
`dashboard/grafana/`. Karena Grafana hanya membaca file provider dari subfolder
`provisioning/dashboards/`, mount di Compose ikut berubah menjadi
`./dashboard/grafana:/etc/grafana/provisioning/dashboards` (sebelumnya ke `/etc/grafana/provisioning`).
Nilai `path` di `dashboards.yml` **tidak perlu diubah**.

Dashboard kedua `stock-ohlcv-live.json` (sumber Kafka, butuh job Spark) sudah tidak ada di
workspace maupun di Grafana.

---

### 4.9 `producer/sample_data.json` — 21 baris, 567 B

Contoh satu payload tick `BTC-USD` (harga 59.341,15; `time` = `1796222420000` ≈ 2 Des 2026,
change −2,76%, market cap ≈ 1,194 T). Berguna sebagai *fixture* untuk menguji parsing
tanpa koneksi jaringan.

---

### 4.10 `tests/catetan.sh` — 9 baris, 486 B

**Bukan unit test** — ini catatan perintah manual (bahasa campur Indonesia/Inggris):

1. Menjalankan `peek_candles.py` di dalam container `pyspark` untuk memeriksa isi topik
   `stock-ohlcv-live` (dengan `PYTHONPATH`/`SPARK_HOME` manual).
2. Urutan operasional: `docker compose up -d` → `python producer/producer.py` (terminal 1) →
   `ohlcv_job.py` di container `pyspark` (terminal 2).

> ⚠️ Kedua skrip Python (`processing/peek_candles.py`, `processing/ohlcv_job.py`) dan service
> `pyspark` **tidak ada** di repo ini. Folder `tests/` hanya berisi catatan, bukan test suite.

---

### 4.11 `requirements.txt` & `producer/requirements-producer.txt` — 2 baris, 36 B

Isinya **identik**:

```
yfinance==1.8.0
kafka-python==2.0.2
```

- `requirements.txt` → dipakai untuk `.venv` lokal / pengembangan di host.
- `requirements-producer.txt` → dipakai di dalam image Docker.
- Versi di-pin agar build reprodusibel. Perhatikan: `.venv` lokal ternyata berisi
  **kafka-python 3.0.13** (bukan 2.0.2), jadi lingkungan host dan container berbeda.

---

### 4.12 `.vscode/settings.json` — 2 baris, 66 B

```json
{ "python-envs.defaultEnvManager": "ms-python.python:system" }
```
Menetapkan environment manager Python ke interpreter sistem. Tidak memengaruhi runtime.
Disarankan diubah ke `.venv` agar konsisten (`ms-python.python:venv`).

---

### 4.13 `producer/__pycache__/` — artefak

Berisi `producer.cpython-314.pyc` (7,4 KB) — hasil kompilasi bytecode oleh Python 3.14.
Otomatis dibuat ulang; **aman dihapus** dan sebaiknya masuk `.gitignore`.

---

## 5. Skema Data ClickHouse

### `bronze.stock_data` — engine `Kafka` (lapisan ingest)

| # | Kolom | Tipe | Keterangan |
|---:|---|---|---|
| 1 | `symbol` | String | Simbol, juga menjadi key Kafka |
| 2 | `price` | Float64 | Harga terakhir |
| 3 | `source_event_time` | UInt64 | Waktu dari sumber (epoch ms) |
| 4 | `producer_received_at` | UInt64 | Waktu diterima producer (epoch ms) |
| 5 | `currency` | String | Default `USD` |
| 6 | `exchange` | String | Default `UNKNOWN`, mis. `CCC` |
| 7 | `day_volume` | Int64 | Volume harian |
| 8 | `source` | String | `yfinance` |
| 9 | `ws_time` | UInt64 | Waktu menurut WebSocket |
| 10 | `quote_type` | Int32 | Kode tipe kuotasi (mis. 41) |
| 11 | `market_hours` | Int32 | Status jam pasar |
| 12 | `change_percent` | Float64 | Perubahan (%) |
| 13 | `change` | Float64 | Perubahan absolut |
| 14 | `open_price` | Float64 | Harga pembukaan |
| 15 | `day_high` | Float64 | Tertinggi hari ini |
| 16 | `day_low` | Float64 | Terendah hari ini |
| 17 | `last_size` | Int64 | Ukuran transaksi terakhir |
| 18 | `price_hint` | Int32 | Petunjuk presisi harga |
| 19 | `vol_24hr` | Int64 | Volume 24 jam |
| 20 | `vol_all_currencies` | Int64 | Volume seluruh mata uang |
| 21 | `from_currency` | String | Mata uang asal, mis. `BTC` |
| 22 | `circulating_supply` | Float64 | Suplai beredar |
| 23 | `market_cap` | Float64 | Kapitalisasi pasar |

### `bronze.stock_data_storage` — engine `MergeTree` (lapisan permanen)

Sama seperti di atas, dengan perubahan:

| Perubahan | Detail |
|---|---|
| `source_event_time` | `UInt64` → `DateTime64(3,'UTC')` |
| `producer_received_at` | `UInt64` → `DateTime64(3,'UTC')` |
| `clickhouse_ingested_at` | **kolom baru**, `now64(3,'UTC')` |
| Kunci urutan | `ORDER BY (symbol, source_event_time)` |

Kolom `ws_time` tetap `UInt64` (belum dikonversi) — kandidat perbaikan berikutnya.

---

## 6. Cara Menjalankan

### Prasyarat
Docker Desktop + Docker Compose v2, port **3000, 8081, 8123, 9000, 9092** bebas.

### Jalankan seluruh stack

```bash
cd /Users/quipper/Desktop/final_project
docker compose up -d            # build image producer + start 7 service
docker compose ps               # pastikan semua healthy / exited(0)
docker compose logs -f producer # pantau pengiriman tick
```

### Akses

| Layanan | URL | Kredensial |
|---|---|---|
| Grafana | http://localhost:3000 | `admin` / `admin` |
| AKHQ (Kafka UI) | http://localhost:8081 | — |
| ClickHouse HTTP | http://localhost:8123 | `admin` / `admin` |
| ClickHouse native | `localhost:9000` | `admin` / `admin` |

### Jalankan producer dari host (tanpa container)

```bash
source .venv/bin/activate
pip install -r requirements.txt
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
STOCK_SYMBOLS=BTC-USD,ETH-USD \
python producer/producer.py
```

### Cek data masuk

```bash
docker exec -it clickhouse clickhouse-client --user admin --password admin \
  --query "SELECT count(), min(source_event_time), max(source_event_time) FROM bronze.stock_data_storage"

docker exec -it clickhouse clickhouse-client --user admin --password admin \
  --query "SELECT symbol, price, source_event_time FROM bronze.stock_data_storage ORDER BY source_event_time DESC LIMIT 5"
```

### Perintah operasional lain

```bash
docker compose down            # stop, data tetap
docker compose down -v         # stop + hapus volume (data hilang)
docker compose up -d --build   # rebuild setelah ubah kode producer
docker exec -it clickhouse clickhouse-client --user admin --password admin
```

---

## 7. Endpoint & Kredensial

| Item | Nilai |
|---|---|
| Topic Kafka | `stock-ticks` (1 partisi, RF 1, auto-create aktif) |
| Topic konsumen MV | `stock-ohlcv-live` (dibuat job Spark yang belum ada) |
| Consumer group ClickHouse | `clickhouse_engine` |
| Kafka internal | `kafka:29092` |
| Kafka eksternal | `localhost:9092` |
| Database ClickHouse | `bronze` (default compose: `btc`) |
| Network | `bigdata` (bridge) |

> 🔐 Semua kredensial masih default (`admin`/`admin`) dan port terbuka di localhost —
> **jangan dipakai di lingkungan publik** tanpa mengganti password dan menambahkan TLS.

---

## 8. Dependensi

| Paket | Pin | Fungsi |
|---|---|---|
| `yfinance` | 1.8.0 | Sumber data pasar + klien WebSocket (`yf.WebSocket`) |
| `kafka-python` | 2.0.2 | Producer Kafka |
| *pandas 3.1.1* | (transitif) | Analisis data — **tidak dipakai langsung** oleh kode proyek |
| *numpy, lxml, curl_cffi, protobuf, websockets* | (transitif) | Ditarik oleh yfinance |

**Runtime:** image Docker memakai Python **3.11**; `.venv` lokal memakai Python **3.14.6**.
Perbedaan versi ini menjelaskan kenapa `__pycache__` bertanda `cpython-314`.

---

## 9. Temuan & Catatan Teknis

### 🔴 Perlu diperbaiki (fungsional)

1. **Kolom `event_time` tidak ada.** Kedua query di
   `real-time-cryptocurrency-dashboard.json` memakai `toStartOfMinute(event_time)`, padahal
   skema menyimpan **`source_event_time`**. Dashboard akan error saat dijalankan.
2. **Variabel template tidak dikutip.** `WHERE symbol = ${harga}` menghasilkan
   `WHERE symbol = BTC-USD` (interpretasi sebagai ekspresi aritmetika), bukan string.
   Seharusnya `symbol = '${harga}'`.
3. **Datasource UID hardcoded** (`dg5nh5xn1qcqoe`) — di instance Grafana baru UID ini tidak
   ada, sehingga panel gagal memuat. Gunakan variabel datasource atau samakan UID-nya.
4. ~~**Plugin Kafka tidak terpasang.**~~ Sudah tidak relevan — dashboard `stock-ohlcv-live.json`
   dihapus. Plugin Kafka (`hamedkarbasi93-kafka-datasource`) ternyata terpasang lewat UI, tetapi
   topiknya tidak pernah terisi karena job Spark tidak ada.
5. **Service `pyspark` tidak ada.** `tests/catetan.sh` merujuk container `pyspark` dan skrip
   `processing/ohlcv_job.py` + `processing/peek_candles.py` yang tidak ada di repo —
   jalur OHLCV → `stock-ohlcv-live` belum bisa direproduksi.

### 🟡 Inkonsistensi konfigurasi

6. **Nama database.** Compose menetapkan `CLICKHOUSE_DB: btc`, tetapi semua DDL memakai
   `bronze`. Database `btc` jadi tidak terpakai — sebaiknya diseragamkan.
7. **Versi dependensi berbeda.** Pin `kafka-python==2.0.2` vs terpasang `3.0.13`;
   Docker Python 3.11 vs venv 3.14. Build bisa berperilaku berbeda dari mesin lokal.
8. **`init.sql` bersifat destruktif pada objek Kafka.** `DROP TABLE` dijalankan setiap kali
   `clickhouse-init` hidup, sehingga streaming terhenti sesaat dan pesan di topik bisa
   terlewat (tidak *exactly-once*).
9. **`requirements.txt` vs `requirements-producer.txt`** duplikat persis — rawan *drift*;
   cukup satu file dan `COPY` dari root.

### 🟢 Kebersihan & operasional

10. `.venv` (179 MB) dan `__pycache__` ikut di workspace; belum ada `.gitignore`,
    belum ada repo Git (`git status` gagal).
11. Container `producer` tidak me-mount kode — setiap perubahan `producer.py` butuh
    `docker compose up -d --build producer`.
12. Tidak ada test otomatis; folder `tests/` hanya berisi catatan perintah.
13. Logika dedup tidak ada: satu tick yang sama bisa tersimpan berkali-kali bila
    producer di-restart atau pesan di-replay (MergeTree tidak punya *unique key*).
14. `price` bertipe float untuk uang — untuk analitik lanjutan pertimbangkan `Decimal`
    atau simpan sebagai integer berskala.

### Estimasi dampak pembersihan

| Aksi | Hemat |
|---|---|
| Hapus `.venv/` | 179 MB |
| Hapus `producer/__pycache__/` | 7,4 KB |
| **Total** | **±179 MB (99,98%)** |

`.venv` aman dihapus bila hanya ingin menjalankan via Docker; buat ulang dengan
`python -m venv .venv && pip install -r requirements.txt`.

---

## 10. Rencana Pengembangan

| Prioritas | Item |
|---|---|
| P0 | Perbaiki `event_time` → `source_event_time` dan kutipan `'${harga}'` di dashboard |
| P0 | Tambahkan `.gitignore` (`.venv/`, `__pycache__/`, `*.pyc`, `.DS_Store`) + inisialisasi Git |
| P1 | Tambahkan service Spark + `processing/ohlcv_job.py` agar `stock-ohlcv-live` terisi |
| P1 | Pasang `grafana-kafka-datasource` atau ubah dashboard kedua memakai ClickHouse |
| P1 | Samakan nama database (`btc` vs `bronze`) dan versi dependensi |
| P2 | Tambahkan dedup (mis. `ReplacingMergeTree` + `_version`) dan retensi data (TTL) |
| P2 | Pindahkan kredensial ke `.env` (jangan hardcode `admin`/`admin`) |
| P3 | Tulis test nyata (unit test `publish_tick`, integration test Compose) |
| P3 | Tambahkan healthcheck/alerting + CI (lint, build image) |

---

### Ringkasan satu paragraf

`final_project` adalah prototipe **pipeline streaming data crypto** yang bersih secara
konsep: satu producer ringan (yfinance → Kafka), satu broker KRaft, satu database kolumnar
(ClickHouse) dengan pola *Kafka engine + Materialized View + MergeTree* yang tepat, dan
Grafana yang diprovision otomatis. Kekuatannya ada pada **pemisahan lapisan** dan
**konfigurasi Docker yang rapi dengan healthcheck**; kelemahannya ada pada
**dashboard yang belum cocok dengan skema** (`event_time`), **jalur Spark yang belum ada**,
dan **kebersihan repo** (belum ada `.gitignore`/Git, `.venv` 179 MB). Semua temuan tersebut
bersifat perbaikan kecil dan tidak mengubah fondasi arsitektur.

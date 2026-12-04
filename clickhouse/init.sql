
CREATE DATABASE IF NOT EXISTS bronze;

-- ============================================================
-- 1. CLEANUP KAFKA ENGINE & MATERIALIZED VIEW
-- ============================================================

-- DROP TABLE IF EXISTS bronze.stock_data_mv;
-- DROP TABLE IF EXISTS bronze.stock_data;


-- ============================================================
-- 2. KAFKA ENGINE TABLE
-- Timestamp dari Kafka menggunakan Unix Epoch Milliseconds.
-- ============================================================

CREATE TABLE bronze.stock_data
(
    symbol             String,
    price              Float64,
    source_event_time  UInt64,
    producer_received_at UInt64,
    currency           String,
    exchange           String,
    day_volume         Int64,
    source             String,
    ws_time            UInt64,
    quote_type         Int32,
    market_hours       Int32,
    change_percent     Float64,
    change             Float64,
    open_price         Float64,
    day_high           Float64,
    day_low            Float64,
    last_size          Int64,
    price_hint         Int32,
    vol_24hr           Int64,
    vol_all_currencies Int64,
    from_currency      String,
    circulating_supply Float64,
    market_cap         Float64
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:29092',
    kafka_topic_list = 'stock-ticks',
    kafka_group_name = 'clickhouse_engine',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    date_time_input_format = 'best_effort';


-- ============================================================
-- 3. PERMANENT STORAGE TABLE
-- Timestamp disimpan sebagai DateTime64(3, 'UTC').
-- ============================================================

CREATE TABLE IF NOT EXISTS bronze.stock_data_storage
(
    symbol                 String,
    price                  Float64,
    source_event_time      DateTime64(3, 'UTC'),
    producer_received_at   DateTime64(3, 'UTC'),
    clickhouse_ingested_at DateTime64(3, 'UTC'),
    currency               String,
    exchange               String,
    day_volume             Int64,
    source                 String,
    ws_time                UInt64,
    quote_type             Int32,
    market_hours           Int32,
    change_percent         Float64,
    change                 Float64,
    open_price             Float64,
    day_high               Float64,
    day_low                Float64,
    last_size              Int64,
    price_hint             Int32,
    vol_24hr               Int64,
    vol_all_currencies     Int64,
    from_currency          String,
    circulating_supply     Float64,
    market_cap             Float64
)
ENGINE = MergeTree
ORDER BY (symbol, source_event_time);


-- ============================================================
-- 4. MATERIALIZED VIEW
-- Convert Epoch Milliseconds -> DateTime64(3, UTC).
-- Generate clickhouse_ingested_at inside ClickHouse.
-- ============================================================

CREATE MATERIALIZED VIEW bronze.stock_data_mv
TO bronze.stock_data_storage
AS
SELECT
    symbol,
    price,

    fromUnixTimestamp64Milli(
        toInt64(source_event_time),
        'UTC'
    ) AS source_event_time,

    fromUnixTimestamp64Milli(
        toInt64(producer_received_at),
        'UTC'
    ) AS producer_received_at,

    now64(3, 'UTC') AS clickhouse_ingested_at,

    currency,
    exchange,
    day_volume,
    source,
    ws_time,
    quote_type,
    market_hours,
    change_percent,
    change,
    open_price,
    day_high,
    day_low,
    last_size,
    price_hint,
    vol_24hr,
    vol_all_currencies,
    from_currency,
    circulating_supply,
    market_cap

FROM bronze.stock_data;

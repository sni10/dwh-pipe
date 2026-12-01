CREATE DATABASE IF NOT EXISTS dwh;

-- ТЗ п. 5.2: ts_us << 64 | file_idx << 44 | pos << 12 | row
CREATE FUNCTION IF NOT EXISTS make_version AS (ts_us, file, pos, row) ->
    toUInt128(ts_us) * toUInt128('18446744073709551616')
  + toUInt128(toUInt64(splitByChar('.', file)[-1]) * 17592186044416
            + toUInt64(pos) * 4096
            + toUInt64(row) % 4096);
CREATE FUNCTION IF NOT EXISTS version_ts AS (v) ->
    fromUnixTimestamp64Micro(toInt64(intDiv(v, toUInt128('18446744073709551616'))));

-- Разбор полей Debezium (DATETIME(6) → мкс epoch, DECIMAL → строка)
CREATE FUNCTION IF NOT EXISTS j_ts  AS (raw, k) -> fromUnixTimestamp64Micro(JSONExtract(raw, k, 'Nullable(Int64)'));
CREATE FUNCTION IF NOT EXISTS j_dec AS (raw, k) -> toDecimal64(JSONExtractString(raw, k), 2);

-- ===== Источники: топик на сервер MySQL (dwh.cdc.<src>), по одной партиции =====
-- Один читатель на все топики. Новый сервер: топик сюда + строка в dwh.cdc_sources.
CREATE TABLE dwh.cdc_queue (raw String)
ENGINE = Kafka SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list  = 'dwh.cdc.shop,dwh.cdc.wms',
    kafka_group_name  = 'ch_cdc',
    kafka_format      = 'JSONAsString';

CREATE TABLE dwh.cdc_events (
    src       LowCardinality(String),   -- сервер-источник: хвост имени топика
    tbl       LowCardinality(String),
    pk        String,                   -- ключ сообщения Kafka = первичный ключ строки MySQL ({"product_id":569})
    op        LowCardinality(String),
    version   UInt128,
    commit_ts DateTime64(6),
    raw       String
) ENGINE = Null;

CREATE MATERIALIZED VIEW dwh.cdc_events_mv TO dwh.cdc_events AS
SELECT
    splitByChar('.', _topic)[-1]      AS src,
    JSONExtractString(raw, '__table') AS tbl,
    _key                              AS pk,
    JSONExtractString(raw, '__op')    AS op,
    -- ТЗ п. 5.3: снапшот = версия 0
    if(op = 'r', toUInt128(0),
       make_version(JSONExtractUInt(raw, '__source_ts_us'),
                    JSONExtractString(raw, '__source_file'),
                    JSONExtractUInt(raw, '__source_pos'),
                    JSONExtractUInt(raw, '__source_row'))) AS version,
    fromUnixTimestamp64Micro(JSONExtractInt(raw, '__source_ts_us')) AS commit_ts,
    raw
FROM dwh.cdc_queue;

-- ===== Watermark (ТЗ п. 8) =====
-- Свой по каждому источнику: внутри топика порядок binlog сохранён, max(version) = «всё до неё доехало».
CREATE TABLE dwh.cdc_progress (
    src     LowCardinality(String),
    version SimpleAggregateFunction(max, UInt128)
) ENGINE = AggregatingMergeTree ORDER BY src;

CREATE MATERIALIZED VIEW dwh.cdc_progress_mv TO dwh.cdc_progress AS
SELECT src, max(version) AS version FROM dwh.cdc_events GROUP BY src;

-- Ожидаемые источники. Пока хоть один не прислал ни одного события, общий watermark = 0:
-- иначе витрина соберётся без его данных и не пересоберётся.
CREATE TABLE dwh.cdc_sources (src String) ENGINE = MergeTree ORDER BY src;
INSERT INTO dwh.cdc_sources VALUES ('shop'), ('wms');

-- Общий watermark = минимум по источникам: всё до него доехало со всех серверов.
CREATE VIEW dwh.cdc_watermark AS
SELECT if(count() = (SELECT count() FROM dwh.cdc_sources), min(v), toUInt128(0)) AS version
FROM (SELECT src, max(version) AS v FROM dwh.cdc_progress WHERE src IN (SELECT src FROM dwh.cdc_sources) GROUP BY src);

-- ===== Общий слой 1: все таблицы MySQL в одной таблице =====
-- Новая таблица или колонка в MySQL не требуют DDL здесь: строка целиком лежит в data.
-- Одна вставка на пачку из Kafka вместо вставки в каждую *_raw → нет лавины мелких кусков на 150 таблицах.
-- Типизированные *_raw ниже остаются только для таблиц витрины.
CREATE TABLE dwh.cdc_raw (
    src       LowCardinality(String),
    tbl       LowCardinality(String),
    pk        String,
    version   UInt128,
    op        LowCardinality(String),
    is_deleted UInt8,
    commit_ts DateTime64(6),
    data      JSON
) ENGINE = MergeTree
PARTITION BY toYYYYMM(commit_ts)
ORDER BY (src, tbl, pk, version);  -- src в ключе: одноимённые таблицы разных серверов не смешиваются

CREATE MATERIALIZED VIEW dwh.cdc_raw_mv TO dwh.cdc_raw AS
SELECT src, tbl, pk, version, op, op = 'd' AS is_deleted, commit_ts, raw::JSON AS data
FROM dwh.cdc_events
WHERE tbl NOT IN ('debezium_heartbeat', 'debezium_signal');

-- Мониторинг (ТЗ п. 12): лаг каждого источника и общего watermark от now()
CREATE VIEW dwh.cdc_status AS
SELECT src, version_ts(v) AS watermark_ts, dateDiff('millisecond', watermark_ts, now64(6)) / 1000 AS lag_sec
FROM (SELECT src, max(version) AS v FROM dwh.cdc_progress GROUP BY src
      UNION ALL SELECT '*' AS src, version AS v FROM dwh.cdc_watermark)
ORDER BY src;

-- ===== Слой 1 =====
-- Хвост каждой таблицы: version, is_deleted, op, commit_ts (ТЗ п. 6.1)

CREATE TABLE dwh.categories_raw (
    category_id UInt64, parent_id Nullable(UInt64), name String,
    version UInt128, is_deleted UInt8, op LowCardinality(String), commit_ts DateTime64(6)
) ENGINE = MergeTree PARTITION BY toYYYYMM(commit_ts) ORDER BY (category_id, version);
CREATE MATERIALIZED VIEW dwh.categories_raw_mv TO dwh.categories_raw AS
SELECT JSONExtractUInt(raw, 'category_id') AS category_id,
       JSONExtract(raw, 'parent_id', 'Nullable(UInt64)') AS parent_id,
       JSONExtractString(raw, 'name') AS name,
       version, op = 'd' AS is_deleted, op, commit_ts
FROM dwh.cdc_events WHERE tbl = 'categories';

CREATE TABLE dwh.brands_raw (
    brand_id UInt64, name String, country LowCardinality(String),
    version UInt128, is_deleted UInt8, op LowCardinality(String), commit_ts DateTime64(6)
) ENGINE = MergeTree PARTITION BY toYYYYMM(commit_ts) ORDER BY (brand_id, version);
CREATE MATERIALIZED VIEW dwh.brands_raw_mv TO dwh.brands_raw AS
SELECT JSONExtractUInt(raw, 'brand_id') AS brand_id,
       JSONExtractString(raw, 'name') AS name,
       JSONExtractString(raw, 'country') AS country,
       version, op = 'd' AS is_deleted, op, commit_ts
FROM dwh.cdc_events WHERE tbl = 'brands';

CREATE TABLE dwh.suppliers_raw (
    supplier_id UInt64, name String, country LowCardinality(String),
    version UInt128, is_deleted UInt8, op LowCardinality(String), commit_ts DateTime64(6)
) ENGINE = MergeTree PARTITION BY toYYYYMM(commit_ts) ORDER BY (supplier_id, version);
CREATE MATERIALIZED VIEW dwh.suppliers_raw_mv TO dwh.suppliers_raw AS
SELECT JSONExtractUInt(raw, 'supplier_id') AS supplier_id,
       JSONExtractString(raw, 'name') AS name,
       JSONExtractString(raw, 'country') AS country,
       version, op = 'd' AS is_deleted, op, commit_ts
FROM dwh.cdc_events WHERE tbl = 'suppliers';

CREATE TABLE dwh.products_raw (
    product_id UInt64, category_id UInt64, brand_id UInt64, supplier_id UInt64,
    sku String, name String, price Decimal(18, 2), is_active UInt8,
    version UInt128, is_deleted UInt8, op LowCardinality(String), commit_ts DateTime64(6)
) ENGINE = MergeTree PARTITION BY toYYYYMM(commit_ts) ORDER BY (product_id, version);
CREATE MATERIALIZED VIEW dwh.products_raw_mv TO dwh.products_raw AS
SELECT JSONExtractUInt(raw, 'product_id') AS product_id,
       JSONExtractUInt(raw, 'category_id') AS category_id,
       JSONExtractUInt(raw, 'brand_id') AS brand_id,
       JSONExtractUInt(raw, 'supplier_id') AS supplier_id,
       JSONExtractString(raw, 'sku') AS sku,
       JSONExtractString(raw, 'name') AS name,
       j_dec(raw, 'price') AS price,
       JSONExtractUInt(raw, 'is_active') AS is_active,
       version, op = 'd' AS is_deleted, op, commit_ts
FROM dwh.cdc_events WHERE tbl = 'products';

CREATE TABLE dwh.warehouses_raw (
    warehouse_id UInt64, city LowCardinality(String),
    version UInt128, is_deleted UInt8, op LowCardinality(String), commit_ts DateTime64(6)
) ENGINE = MergeTree PARTITION BY toYYYYMM(commit_ts) ORDER BY (warehouse_id, version);
CREATE MATERIALIZED VIEW dwh.warehouses_raw_mv TO dwh.warehouses_raw AS
SELECT JSONExtractUInt(raw, 'warehouse_id') AS warehouse_id,
       JSONExtractString(raw, 'city') AS city,
       version, op = 'd' AS is_deleted, op, commit_ts
FROM dwh.cdc_events WHERE tbl = 'warehouses';

CREATE TABLE dwh.stock_raw (
    product_id UInt64, warehouse_id UInt64, qty Int32,
    version UInt128, is_deleted UInt8, op LowCardinality(String), commit_ts DateTime64(6)
) ENGINE = MergeTree PARTITION BY toYYYYMM(commit_ts) ORDER BY (product_id, warehouse_id, version);
CREATE MATERIALIZED VIEW dwh.stock_raw_mv TO dwh.stock_raw AS
SELECT JSONExtractUInt(raw, 'product_id') AS product_id,
       JSONExtractUInt(raw, 'warehouse_id') AS warehouse_id,
       JSONExtractInt(raw, 'qty') AS qty,
       version, op = 'd' AS is_deleted, op, commit_ts
FROM dwh.cdc_events WHERE tbl = 'stock';

CREATE TABLE dwh.customers_raw (
    customer_id UInt64, email String, city LowCardinality(String), segment LowCardinality(String),
    created_at DateTime64(6),
    version UInt128, is_deleted UInt8, op LowCardinality(String), commit_ts DateTime64(6)
) ENGINE = MergeTree PARTITION BY toYYYYMM(commit_ts) ORDER BY (customer_id, version);
CREATE MATERIALIZED VIEW dwh.customers_raw_mv TO dwh.customers_raw AS
SELECT JSONExtractUInt(raw, 'customer_id') AS customer_id,
       JSONExtractString(raw, 'email') AS email,
       JSONExtractString(raw, 'city') AS city,
       JSONExtractString(raw, 'segment') AS segment,
       j_ts(raw, 'created_at') AS created_at,
       version, op = 'd' AS is_deleted, op, commit_ts
FROM dwh.cdc_events WHERE tbl = 'customers';

CREATE TABLE dwh.orders_raw (
    order_id UInt64, customer_id UInt64, status LowCardinality(String),
    created_at DateTime64(6), updated_at DateTime64(6),
    version UInt128, is_deleted UInt8, op LowCardinality(String), commit_ts DateTime64(6)
) ENGINE = MergeTree PARTITION BY toYYYYMM(commit_ts) ORDER BY (order_id, version);
CREATE MATERIALIZED VIEW dwh.orders_raw_mv TO dwh.orders_raw AS
SELECT JSONExtractUInt(raw, 'order_id') AS order_id,
       JSONExtractUInt(raw, 'customer_id') AS customer_id,
       JSONExtractString(raw, 'status') AS status,
       j_ts(raw, 'created_at') AS created_at,
       j_ts(raw, 'updated_at') AS updated_at,
       version, op = 'd' AS is_deleted, op, commit_ts
FROM dwh.cdc_events WHERE tbl = 'orders';

CREATE TABLE dwh.order_items_raw (
    order_item_id UInt64, order_id UInt64, product_id UInt64, qty Int32, price Decimal(18, 2),
    version UInt128, is_deleted UInt8, op LowCardinality(String), commit_ts DateTime64(6)
) ENGINE = MergeTree PARTITION BY toYYYYMM(commit_ts) ORDER BY (order_item_id, version);
CREATE MATERIALIZED VIEW dwh.order_items_raw_mv TO dwh.order_items_raw AS
SELECT JSONExtractUInt(raw, 'order_item_id') AS order_item_id,
       JSONExtractUInt(raw, 'order_id') AS order_id,
       JSONExtractUInt(raw, 'product_id') AS product_id,
       JSONExtractInt(raw, 'qty') AS qty,
       j_dec(raw, 'price') AS price,
       version, op = 'd' AS is_deleted, op, commit_ts
FROM dwh.cdc_events WHERE tbl = 'order_items';

CREATE TABLE dwh.payments_raw (
    payment_id UInt64, order_id UInt64, method LowCardinality(String), amount Decimal(18, 2),
    status LowCardinality(String), paid_at Nullable(DateTime64(6)),
    version UInt128, is_deleted UInt8, op LowCardinality(String), commit_ts DateTime64(6)
) ENGINE = MergeTree PARTITION BY toYYYYMM(commit_ts) ORDER BY (payment_id, version);
CREATE MATERIALIZED VIEW dwh.payments_raw_mv TO dwh.payments_raw AS
SELECT JSONExtractUInt(raw, 'payment_id') AS payment_id,
       JSONExtractUInt(raw, 'order_id') AS order_id,
       JSONExtractString(raw, 'method') AS method,
       j_dec(raw, 'amount') AS amount,
       JSONExtractString(raw, 'status') AS status,
       j_ts(raw, 'paid_at') AS paid_at,
       version, op = 'd' AS is_deleted, op, commit_ts
FROM dwh.cdc_events WHERE tbl = 'payments';

CREATE TABLE dwh.shipments_raw (
    shipment_id UInt64, order_id UInt64, warehouse_id UInt64, status LowCardinality(String),
    shipped_at Nullable(DateTime64(6)), delivered_at Nullable(DateTime64(6)),
    version UInt128, is_deleted UInt8, op LowCardinality(String), commit_ts DateTime64(6)
) ENGINE = MergeTree PARTITION BY toYYYYMM(commit_ts) ORDER BY (shipment_id, version);
CREATE MATERIALIZED VIEW dwh.shipments_raw_mv TO dwh.shipments_raw AS
SELECT JSONExtractUInt(raw, 'shipment_id') AS shipment_id,
       JSONExtractUInt(raw, 'order_id') AS order_id,
       JSONExtractUInt(raw, 'warehouse_id') AS warehouse_id,
       JSONExtractString(raw, 'status') AS status,
       j_ts(raw, 'shipped_at') AS shipped_at,
       j_ts(raw, 'delivered_at') AS delivered_at,
       version, op = 'd' AS is_deleted, op, commit_ts
FROM dwh.cdc_events WHERE tbl = 'shipments';

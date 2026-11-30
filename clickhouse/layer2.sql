-- ===== Слой 2 (ТЗ п. 7–9) =====
-- Зерно: позиция заказа. Новые строки порождают события orders / order_items / payments / shipments;
-- справочники (товар, категория, бренд, поставщик, клиент, склад, остаток) — только ASOF на момент события.

CREATE FUNCTION IF NOT EXISTS us_to_version AS (us) -> toUInt128(us) * toUInt128('18446744073709551616');

CREATE TABLE dwh.wide_history (
    order_item_id        UInt64,
    version              UInt128,
    event_ts             DateTime64(6),
    event_table          LowCardinality(String),
    is_deleted           UInt8,
    -- заказ
    order_id             UInt64,
    order_status         LowCardinality(Nullable(String)),
    order_created_at     Nullable(DateTime64(6)),
    -- клиент
    customer_id          Nullable(UInt64),
    customer_email       Nullable(String),
    customer_city        LowCardinality(Nullable(String)),
    customer_segment     LowCardinality(Nullable(String)),
    -- позиция
    product_id           UInt64,
    qty                  Int32,
    item_price           Decimal(18, 2),
    item_amount          Decimal(18, 2),
    -- товар и его справочники
    sku                  Nullable(String),
    product_name         Nullable(String),
    product_price        Nullable(Decimal(18, 2)),
    product_is_active    Nullable(UInt8),
    category_id          Nullable(UInt64),
    category_name        Nullable(String),
    parent_category_id   Nullable(UInt64),
    parent_category_name Nullable(String),
    brand_id             Nullable(UInt64),
    brand_name           Nullable(String),
    brand_country        LowCardinality(Nullable(String)),
    supplier_id          Nullable(UInt64),
    supplier_name        Nullable(String),
    supplier_country     LowCardinality(Nullable(String)),
    -- сумма заказа и оплаты на момент события (частичная оплата + доплата → несколько платежей)
    order_total          Decimal(18, 2),
    payments_count       UInt32,
    payments_total       Decimal(18, 2),
    -- последний изменённый платёж
    payment_id           Nullable(UInt64),
    payment_method       LowCardinality(Nullable(String)),
    payment_amount       Nullable(Decimal(18, 2)),
    payment_status       LowCardinality(Nullable(String)),
    paid_at              Nullable(DateTime64(6)),
    -- доставка (последняя по заказу), склад, остаток товара на этом складе
    shipment_id          Nullable(UInt64),
    shipment_status      LowCardinality(Nullable(String)),
    shipped_at           Nullable(DateTime64(6)),
    delivered_at         Nullable(DateTime64(6)),
    warehouse_id         Nullable(UInt64),
    warehouse_city       LowCardinality(Nullable(String)),
    stock_qty            Nullable(Int32)
) ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(event_ts)
ORDER BY (order_item_id, version)
TTL toDateTime(event_ts) + INTERVAL 10 YEAR;
-- TTL только на историю витрины. На слое 1 и wide_current его нет: строка, не менявшаяся 10 лет,
-- потеряла бы единственную версию и выпала бы из актуального состояния.

CREATE TABLE dwh.wide_current AS dwh.wide_history   -- TTL не копируется (ENGINE задан явно)
ENGINE = ReplacingMergeTree(version, is_deleted)
ORDER BY order_item_id;

CREATE MATERIALIZED VIEW dwh.wide_current_mv TO dwh.wide_current AS
SELECT * FROM dwh.wide_history;


-- Прогресс сборщика (layer2/worker.py): следующая несобранная версия драйвера для каждого шарда.
-- Ключ (shards, shard): при смене числа шардов новые ключи стартуют с минимума по старым.
CREATE TABLE dwh.wide_progress (
    shards  UInt16,
    shard   UInt16,
    next_lo UInt128,
    ts      DateTime64(6) DEFAULT now64(6)
) ENGINE = ReplacingMergeTree(next_lo) ORDER BY (shards, shard);

-- Мониторинг (ТЗ п. 12): до какого момента собрана витрина — по самому отстающему шарду текущей конфигурации
CREATE VIEW dwh.wide_status AS
SELECT version_ts(min(m)) AS built_to_ts,
       dateDiff('millisecond', built_to_ts, now64(6)) / 1000 AS lag_sec,
       count() AS shards_running
FROM (
    SELECT max(next_lo) AS m FROM dwh.wide_progress
    WHERE shards = (SELECT argMax(shards, ts) FROM dwh.wide_progress)
    GROUP BY shard
);

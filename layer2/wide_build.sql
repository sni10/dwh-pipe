-- Сборка одной порции слоя 2: драйверы шарда (order_id % shards = shard) с версиями [lo, hi].
-- Параметры подставляет worker.py. Большие таблицы справа читаются только по ключам порции → память ~ размер порции.
INSERT INTO dwh.wide_history
WITH
    {lo:UInt128} AS lo,
    {hi:UInt128} AS hi,
    {shards:UInt16} AS shards,
    {shard:UInt16} AS shard,
    -- Один драйвер на транзакцию заказа — её последнее событие. Промежуточные состояния внутри транзакции
    -- снаружи никто не видел, а строк было бы 1+2+…+N на заказ из N позиций.
    -- Транзакция = время коммита (старшие биты версии, у всех её событий одно); снапшот (версия 0) — один драйвер на заказ.
    -- ev_ts = commit_ts драйвера: у снапшота это время чтения, а не 1970 → TTL и партиции корректны.
    -- ponytail: транзакция, разрезанная границей порции, даст одну лишнюю промежуточную строку — безвредно
    drivers AS (
        SELECT order_id, max(version) AS ev_version, max(commit_ts) AS ev_ts, argMax(tbl, version) AS tbl FROM (
                  SELECT order_id, version, commit_ts, 'orders'      AS tbl FROM dwh.orders_raw      WHERE version BETWEEN lo AND hi AND commit_ts >= version_ts(lo) AND order_id % shards = shard
        UNION ALL SELECT order_id, version, commit_ts, 'order_items' AS tbl FROM dwh.order_items_raw WHERE version BETWEEN lo AND hi AND commit_ts >= version_ts(lo) AND order_id % shards = shard
        UNION ALL SELECT order_id, version, commit_ts, 'payments'    AS tbl FROM dwh.payments_raw    WHERE version BETWEEN lo AND hi AND commit_ts >= version_ts(lo) AND order_id % shards = shard
        UNION ALL SELECT order_id, version, commit_ts, 'shipments'   AS tbl FROM dwh.shipments_raw   WHERE version BETWEEN lo AND hi AND commit_ts >= version_ts(lo) AND order_id % shards = shard
        )
        GROUP BY order_id, version_ts(version)
    ),
    -- ключи порции: по ним фильтруются большие правые таблицы (поиск по первичному ключу)
    batch_orders    AS (SELECT DISTINCT order_id FROM drivers),
    batch_products  AS (SELECT DISTINCT product_id FROM dwh.order_items_raw WHERE order_id IN (SELECT order_id FROM batch_orders)),
    batch_customers AS (SELECT DISTINCT customer_id FROM dwh.orders_raw WHERE order_id IN (SELECT order_id FROM batch_orders)),
    -- проведённые платежи заказа на момент события
    pays AS (
        SELECT order_id, ev_version, count() AS payments_count, sum(amt) AS payments_total
        FROM (
            SELECT d.order_id AS order_id, d.ev_version AS ev_version, pr.payment_id,
                   argMax(pr.amount, pr.version)     AS amt,
                   argMax(pr.status, pr.version)     AS st,
                   argMax(pr.is_deleted, pr.version) AS del
            FROM (SELECT DISTINCT order_id, ev_version FROM drivers) AS d
            INNER JOIN (SELECT * FROM dwh.payments_raw WHERE order_id IN (SELECT order_id FROM batch_orders)) AS pr
                ON pr.order_id = d.order_id
            WHERE pr.version <= d.ev_version
            GROUP BY d.order_id, d.ev_version, pr.payment_id
        )
        WHERE del = 0 AND st = 'captured'
        GROUP BY order_id, ev_version
    ),
    -- состояние позиций заказа на момент события; удалённую позицию выдаём только в транзакции её удаления
    items AS (
        SELECT d.order_id AS order_id, d.ev_version AS ev_version, d.ev_ts AS ev_ts, d.tbl AS event_table,
               i.order_item_id AS order_item_id,
               argMax(i.product_id, i.version) AS product_id,
               argMax(i.qty, i.version)        AS qty,
               argMax(i.price, i.version)      AS item_price,
               argMax(i.is_deleted, i.version) AS item_deleted,
               max(i.version)                  AS item_version
        FROM drivers AS d
        INNER JOIN (SELECT * FROM dwh.order_items_raw WHERE order_id IN (SELECT order_id FROM batch_orders)) AS i
            ON i.order_id = d.order_id
        WHERE i.version <= d.ev_version
        GROUP BY d.order_id, d.ev_version, d.ev_ts, d.tbl, i.order_item_id
        HAVING item_deleted = 0 OR version_ts(item_version) = version_ts(ev_version)
    )
SELECT
    it.order_item_id AS order_item_id,
    it.ev_version    AS version,
    it.ev_ts         AS event_ts,
    it.event_table   AS event_table,
    toUInt8(it.item_deleted OR ifNull(o.is_deleted, 0)) AS is_deleted,
    it.order_id      AS order_id,
    o.status         AS order_status,
    o.created_at     AS order_created_at,
    o.customer_id    AS customer_id,
    cu.email         AS customer_email,
    cu.city          AS customer_city,
    cu.segment       AS customer_segment,
    it.product_id    AS product_id,
    it.qty           AS qty,
    it.item_price    AS item_price,
    toDecimal64(it.qty * it.item_price, 2) AS item_amount,
    p.sku            AS sku,
    p.name           AS product_name,
    p.price          AS product_price,
    p.is_active      AS product_is_active,
    p.category_id    AS category_id,
    c.name           AS category_name,
    c.parent_id      AS parent_category_id,
    pc.name          AS parent_category_name,
    p.brand_id       AS brand_id,
    b.name           AS brand_name,
    b.country        AS brand_country,
    p.supplier_id    AS supplier_id,
    s.name           AS supplier_name,
    s.country        AS supplier_country,
    toDecimal64(sum(if(it.item_deleted = 0, it.qty * it.item_price, 0))
                OVER (PARTITION BY it.order_id, it.ev_version), 2) AS order_total,
    toUInt32(ifNull(pa.payments_count, 0))          AS payments_count,
    toDecimal64(ifNull(pa.payments_total, 0), 2)    AS payments_total,
    pay.payment_id   AS payment_id,
    pay.method       AS payment_method,
    pay.amount       AS payment_amount,
    pay.status       AS payment_status,
    pay.paid_at      AS paid_at,
    sh.shipment_id   AS shipment_id,
    sh.status        AS shipment_status,
    sh.shipped_at    AS shipped_at,
    sh.delivered_at  AS delivered_at,
    sh.warehouse_id  AS warehouse_id,
    w.city           AS warehouse_city,
    st.qty           AS stock_qty
FROM items AS it
LEFT JOIN pays AS pa ON pa.order_id = it.order_id AND pa.ev_version = it.ev_version
ASOF LEFT JOIN (SELECT * FROM dwh.orders_raw    WHERE order_id    IN (SELECT order_id    FROM batch_orders))    AS o
    ON o.order_id = it.order_id AND it.ev_version >= o.version
ASOF LEFT JOIN (SELECT * FROM dwh.customers_raw WHERE customer_id IN (SELECT customer_id FROM batch_customers)) AS cu
    ON cu.customer_id = o.customer_id AND it.ev_version >= cu.version
ASOF LEFT JOIN (SELECT * FROM dwh.products_raw  WHERE product_id  IN (SELECT product_id  FROM batch_products))  AS p
    ON p.product_id = it.product_id AND it.ev_version >= p.version
-- ponytail: малые справочники (категории, бренды, поставщики, склады) читаются целиком; вырастут — фильтровать так же
ASOF LEFT JOIN dwh.categories_raw AS c   ON c.category_id = p.category_id      AND it.ev_version >= c.version
ASOF LEFT JOIN dwh.categories_raw AS pc  ON pc.category_id = c.parent_id       AND it.ev_version >= pc.version
ASOF LEFT JOIN dwh.brands_raw     AS b   ON b.brand_id = p.brand_id            AND it.ev_version >= b.version
ASOF LEFT JOIN dwh.suppliers_raw  AS s   ON s.supplier_id = p.supplier_id      AND it.ev_version >= s.version
ASOF LEFT JOIN (SELECT * FROM dwh.payments_raw  WHERE order_id    IN (SELECT order_id    FROM batch_orders))    AS pay
    ON pay.order_id = it.order_id AND it.ev_version >= pay.version
ASOF LEFT JOIN (SELECT * FROM dwh.shipments_raw WHERE order_id    IN (SELECT order_id    FROM batch_orders))    AS sh
    ON sh.order_id = it.order_id AND it.ev_version >= sh.version
ASOF LEFT JOIN dwh.warehouses_raw AS w   ON w.warehouse_id = sh.warehouse_id   AND it.ev_version >= w.version
ASOF LEFT JOIN (SELECT * FROM dwh.stock_raw     WHERE product_id  IN (SELECT product_id  FROM batch_products))  AS st
    ON st.product_id = it.product_id AND st.warehouse_id = sh.warehouse_id AND it.ev_version >= st.version
SETTINGS join_use_nulls = 1

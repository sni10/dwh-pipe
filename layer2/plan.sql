-- Граница следующей порции шарда: версия N-го драйвера начиная с lo, но не дальше watermark − Δ.
-- Драйверов нет → watermark − Δ: строить нечего, но прогресс двигается (иначе в простое растёт лаг в wide_status).
-- NULL → watermark ещё не готов.
WITH
    {lo:UInt128} AS lo,
    {shards:UInt16} AS shards,
    {shard:UInt16} AS shard,
    us_to_version(5000000) AS delta,                                   -- Δ = 5 с (ТЗ п. 8.2)
    (SELECT version FROM dwh.cdc_watermark) AS wm,                     -- минимум по серверам-источникам
    (SELECT maxOrNull(v) FROM (
        SELECT v FROM (
                  SELECT version AS v FROM dwh.orders_raw      WHERE version >= lo AND commit_ts >= version_ts(lo) AND order_id % shards = shard
        UNION ALL SELECT version AS v FROM dwh.order_items_raw WHERE version >= lo AND commit_ts >= version_ts(lo) AND order_id % shards = shard
        UNION ALL SELECT version AS v FROM dwh.payments_raw    WHERE version >= lo AND commit_ts >= version_ts(lo) AND order_id % shards = shard
        UNION ALL SELECT version AS v FROM dwh.shipments_raw   WHERE version >= lo AND commit_ts >= version_ts(lo) AND order_id % shards = shard
        ) ORDER BY v LIMIT {n:UInt64}
    )) AS nth
SELECT if(wm > delta, if(nth IS NULL, wm - delta, least(wm - delta, nth)), NULL)

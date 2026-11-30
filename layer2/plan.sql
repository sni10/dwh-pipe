-- Граница следующей порции: версия N-го драйвера начиная с lo, но не дальше watermark − Δ.
-- NULL → строить нечего.
WITH
    {lo:UInt128} AS lo,
    us_to_version(5000000) AS delta,                                   -- Δ = 5 с (ТЗ п. 8.2)
    (SELECT max(version) FROM dwh.cdc_progress) AS wm,
    (SELECT maxOrNull(v) FROM (
        SELECT v FROM (
                  SELECT version AS v FROM dwh.orders_raw      WHERE version >= lo AND commit_ts >= version_ts(lo)
        UNION ALL SELECT version AS v FROM dwh.order_items_raw WHERE version >= lo AND commit_ts >= version_ts(lo)
        UNION ALL SELECT version AS v FROM dwh.payments_raw    WHERE version >= lo AND commit_ts >= version_ts(lo)
        UNION ALL SELECT version AS v FROM dwh.shipments_raw   WHERE version >= lo AND commit_ts >= version_ts(lo)
        ) ORDER BY v LIMIT {n:UInt64}
    )) AS nth
SELECT if(wm > delta, least(wm - delta, nth), NULL)

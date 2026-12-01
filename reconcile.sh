#!/usr/bin/env bash
# Сверка MySQL vs ClickHouse (ТЗ п. 12). Строки в каждой паре должны совпасть.
# Запускать, когда нагрузка стихла и lag в dwh.wide_status < 15 с.
set -euo pipefail
cd "$(dirname "$0")"
MY="docker compose exec -T -e MYSQL_PWD=root mysql mysql -uroot shop -N"  # пароль через env: без предупреждения, stderr не прячем
MYW="docker compose exec -T -e MYSQL_PWD=root mysql-wms mysql -uroot wms -N"  # второй сервер: склад
CH="docker compose exec -T clickhouse clickhouse-client -u dwh --password dwh -q"

# из PowerShell `bash` — это WSL: без интеграции Docker Desktop с этим дистрибутивом docker там не работает
if ! docker compose ps --status running -q mysql 2>/dev/null | grep -q .; then
  echo "Docker недоступен из этого shell или стенд не запущен (docker compose up -d)." >&2
  echo "Windows: запускать из Git Bash, или включить Docker Desktop -> Settings -> Resources -> WSL integration." >&2
  exit 1
fi

echo "== слой 1: products / stock / orders (count, сумма, контроль)"
$MY -e "SELECT COUNT(*), SUM(price), SUM(category_id) FROM products;"
$MYW -e "SELECT COUNT(*), SUM(qty), 0 FROM stock;"
$MY -e "SELECT COUNT(*), SUM(status='delivered'), SUM(status='cancelled') FROM orders;"
echo "--"
$CH "SELECT count(), sum(p), sum(c) FROM (SELECT argMax(price,version) p, argMax(category_id,version) c, argMax(is_deleted,version) d FROM dwh.products_raw GROUP BY product_id) WHERE d=0;
     SELECT count(), sum(q), 0 FROM (SELECT argMax(qty,version) q, argMax(is_deleted,version) d FROM dwh.stock_raw GROUP BY product_id, warehouse_id) WHERE d=0;
     SELECT count(), countIf(s='delivered'), countIf(s='cancelled') FROM (SELECT argMax(status,version) s, argMax(is_deleted,version) d FROM dwh.orders_raw GROUP BY order_id) WHERE d=0;" --multiquery

echo "== слой 2: позиции, число оплат, сумма оплат, недоплаченные, сумма заказов"
$MY -e "SELECT COUNT(*), SUM(t.pc), SUM(t.pt), SUM(t.pt < t.tot), SUM(t.tot)
FROM order_items i JOIN (
  SELECT o.order_id,
    (SELECT COUNT(*) FROM payments p WHERE p.order_id = o.order_id AND p.status = 'captured') pc,
    (SELECT COALESCE(SUM(amount), 0) FROM payments p WHERE p.order_id = o.order_id AND p.status = 'captured') pt,
    (SELECT SUM(qty * price) FROM order_items x WHERE x.order_id = o.order_id) tot
  FROM orders o) t USING (order_id)"
echo "--"
$CH "SELECT count(), sum(payments_count), sum(payments_total), countIf(payments_total < order_total), sum(order_total)
     FROM dwh.wide_current FINAL WHERE is_deleted = 0"

echo "== point-in-time (10% товаров): строки истории, неверная цена, неверная категория (ожидается x 0 0)"
$CH "SELECT count(), countIf(w.product_price != x.price), countIf(w.category_id != x.cat)
FROM (SELECT product_id, version, product_price, category_id FROM dwh.wide_history FINAL WHERE product_id % 10 = 0) AS w
INNER JOIN (
    SELECT w2.product_id AS product_id, w2.version AS version,
           argMax(p.price, p.version) AS price, argMax(p.category_id, p.version) AS cat
    FROM (SELECT DISTINCT product_id, version FROM dwh.wide_history WHERE product_id % 10 = 0) AS w2
    INNER JOIN (SELECT * FROM dwh.products_raw WHERE product_id % 10 = 0) AS p ON p.product_id = w2.product_id
    WHERE p.version <= w2.version
    GROUP BY w2.product_id, w2.version
) AS x ON x.product_id = w.product_id AND x.version = w.version"

echo "== point-in-time между серверами: остаток со склада mysql-wms на момент события заказа; строк с остатком, неверный или пустой (ожидается x 0)"
$CH "SELECT count(), countIf(w.stock_qty IS NULL OR w.stock_qty != x.qty)
FROM (SELECT product_id, assumeNotNull(warehouse_id) AS warehouse_id, version, stock_qty FROM dwh.wide_history FINAL
      WHERE warehouse_id IS NOT NULL) AS w
INNER JOIN (
    SELECT w2.product_id AS product_id, w2.warehouse_id AS warehouse_id, w2.version AS version, argMax(s.qty, s.version) AS qty
    FROM (SELECT DISTINCT product_id, assumeNotNull(warehouse_id) AS warehouse_id, version FROM dwh.wide_history
          WHERE warehouse_id IS NOT NULL) AS w2
    INNER JOIN dwh.stock_raw AS s ON s.product_id = w2.product_id AND s.warehouse_id = w2.warehouse_id
    WHERE s.version <= w2.version
    GROUP BY w2.product_id, w2.warehouse_id, w2.version
) AS x ON x.product_id = w.product_id AND x.warehouse_id = w.warehouse_id AND x.version = w.version"

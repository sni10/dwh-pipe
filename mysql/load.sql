-- Нагрузочный тест: CALL shop.seed(100000); затем CALL shop.churn(N) в нескольких сессиях.
-- Схема tools не захватывается Debezium (database.include.list=shop).

CREATE DATABASE IF NOT EXISTS tools;
CREATE TABLE tools.seq (n INT UNSIGNED PRIMARY KEY);
SET SESSION cte_max_recursion_depth = 1000000;
INSERT INTO tools.seq
WITH RECURSIVE s(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM s WHERE n < 999999)
SELECT n FROM s;

USE shop;
DELIMITER //

-- ponytail: tools.seq = 1M строк → потолок ~330k товаров (stock = товары × 3); выше — увеличить seq
CREATE PROCEDURE seed(IN p_products INT)
BEGIN
    DECLARE n_cust  INT DEFAULT p_products DIV 2;
    DECLARE n_ord   INT DEFAULT p_products * 2;

    -- 20 корневых + 480 листовых категорий
    INSERT INTO categories (category_id, parent_id, name)
    SELECT n + 1, IF(n < 20, NULL, 1 + n % 20), CONCAT('Category ', n + 1) FROM tools.seq WHERE n < 500;

    INSERT INTO brands (brand_id, name, country)
    SELECT n + 1, CONCAT('Brand ', n + 1), ELT(1 + n % 5, 'RU', 'CN', 'US', 'DE', 'JP') FROM tools.seq WHERE n < 2000;

    INSERT INTO suppliers (supplier_id, name, country)
    SELECT n + 1, CONCAT('Supplier ', n + 1), ELT(1 + n % 3, 'RU', 'CN', 'TR') FROM tools.seq WHERE n < 1000;

    INSERT INTO warehouses (warehouse_id, city)
    SELECT n + 1, ELT(1 + n % 4, 'Moscow', 'Kazan', 'Novosibirsk', 'Ekaterinburg') FROM tools.seq WHERE n < 20;

    INSERT INTO products (product_id, category_id, brand_id, supplier_id, sku, name, price)
    SELECT n + 1, 21 + n % 480, 1 + (n * 7) % 2000, 1 + (n * 13) % 1000,
           CONCAT('SKU-', LPAD(n + 1, 9, '0')), CONCAT('Product ', n + 1), ROUND(1 + RAND() * 999, 2)
    FROM tools.seq WHERE n < p_products;

    -- каждый товар на 3 разных складах
    INSERT INTO stock (product_id, warehouse_id, qty)
    SELECT n DIV 3 + 1, 1 + ((n DIV 3) * 7 + n % 3) % 20, FLOOR(RAND() * 100)
    FROM tools.seq WHERE n < p_products * 3;

    INSERT INTO customers (customer_id, email, city, segment, created_at)
    SELECT n + 1, CONCAT('user', n + 1, '@example.com'),
           ELT(1 + n % 4, 'Moscow', 'Kazan', 'Novosibirsk', 'Ekaterinburg'),
           ELT(1 + n % 3, 'b2c', 'b2b', 'vip'), NOW(6) - INTERVAL n MINUTE
    FROM tools.seq WHERE n < n_cust;

    INSERT INTO orders (order_id, customer_id, status, created_at)
    SELECT n + 1, 1 + FLOOR(RAND() * n_cust),
           ELT(1 + FLOOR(RAND() * 4), 'created', 'paid', 'shipped', 'delivered'), NOW(6) - INTERVAL n SECOND
    FROM tools.seq WHERE n < n_ord;

    -- 2 позиции на заказ, цена = текущая цена товара
    INSERT INTO order_items (order_id, product_id, qty, price)
    SELECT s.n DIV 2 + 1, p.product_id, 1 + s.n % 3, p.price
    FROM tools.seq s JOIN products p ON p.product_id = 1 + (s.n * 7919) % p_products
    WHERE s.n < n_ord * 2;

    -- каждый 5-й оплаченный заказ — двумя платежами (предоплата 50% + доплата через час)
    INSERT INTO payments (order_id, method, amount, status, paid_at)
    SELECT t.order_id, t.method,
           IF(x.part = 1 AND t.order_id % 5 = 0, ROUND(t.total / 2, 2),
              IF(x.part = 2, t.total - ROUND(t.total / 2, 2), t.total)),
           'captured', t.created_at + INTERVAL (x.part - 1) HOUR
    FROM (SELECT o.order_id, ELT(1 + o.order_id % 3, 'card', 'sbp', 'cash') AS method,
                 SUM(i.qty * i.price) AS total, o.created_at
          FROM orders o JOIN order_items i USING (order_id)
          WHERE o.status <> 'created'
          GROUP BY o.order_id, o.created_at) t
    JOIN (SELECT 1 AS part UNION ALL SELECT 2) x ON x.part = 1 OR t.order_id % 5 = 0;

    INSERT INTO shipments (order_id, warehouse_id, status, shipped_at, delivered_at)
    SELECT order_id, 1 + order_id % 20, IF(status = 'delivered', 'delivered', 'in_transit'),
           created_at, IF(status = 'delivered', created_at, NULL)
    FROM orders WHERE status IN ('shipped', 'delivered');
END //

-- Поток изменений: p_n транзакций со смесью операций по всем таблицам.
CREATE PROCEDURE churn(IN p_n INT)
BEGIN
    DECLARE i INT DEFAULT 0;
    DECLARE k INT;
    DECLARE r DOUBLE;
    DECLARE oid, pid BIGINT;
    DECLARE st VARCHAR(16);
    DECLARE due DECIMAL(14, 2);
    DECLARE max_p, max_c, max_o BIGINT;
    -- параллельные сессии ловят дедлоки на случайных строках — пропускаем транзакцию
    DECLARE CONTINUE HANDLER FOR 1213, 1205 ROLLBACK;

    SELECT MAX(product_id) INTO max_p FROM products;
    SELECT MAX(customer_id) INTO max_c FROM customers;

    WHILE i < p_n DO
        SET i = i + 1, r = RAND(), pid = 1 + FLOOR(RAND() * max_p);
        SELECT MAX(order_id) INTO max_o FROM orders;
        SET oid = 1 + FLOOR(RAND() * max_o);
        START TRANSACTION;

        IF r < 0.35 THEN                                  -- новый заказ с 1–3 позициями
            INSERT INTO orders (customer_id, status) VALUES (1 + FLOOR(RAND() * max_c), 'created');
            SET oid = LAST_INSERT_ID(), k = 1 + FLOOR(RAND() * 3);
            WHILE k > 0 DO
                INSERT INTO order_items (order_id, product_id, qty, price)
                SELECT oid, product_id, 1 + FLOOR(RAND() * 3), price FROM products WHERE product_id = pid;
                SET k = k - 1, pid = 1 + FLOOR(RAND() * max_p);
            END WHILE;

        ELSEIF r < 0.65 THEN                              -- продвижение статуса заказа
            UPDATE orders SET status = CASE status
                WHEN 'created' THEN 'paid' WHEN 'paid' THEN 'shipped' WHEN 'shipped' THEN 'delivered' ELSE status END
            WHERE order_id = oid;
            SELECT status INTO st FROM orders WHERE order_id = oid;
            IF st = 'paid' THEN                           -- 30% платят только половину
                SELECT COALESCE(SUM(qty * price), 0) INTO due FROM order_items WHERE order_id = oid;
                INSERT INTO payments (order_id, method, amount, status, paid_at)
                VALUES (oid, 'card', IF(RAND() < 0.3, ROUND(due / 2, 2), due), 'captured', NOW(6));
            ELSEIF st = 'shipped' THEN                    -- доплата перед отгрузкой
                SELECT COALESCE(SUM(qty * price), 0)
                     - (SELECT COALESCE(SUM(amount), 0) FROM payments WHERE order_id = oid AND status = 'captured')
                INTO due FROM order_items WHERE order_id = oid;
                IF due > 0 THEN
                    INSERT INTO payments (order_id, method, amount, status, paid_at)
                    VALUES (oid, 'sbp', due, 'captured', NOW(6));
                END IF;
                INSERT INTO shipments (order_id, warehouse_id, status, shipped_at)
                VALUES (oid, 1 + FLOOR(RAND() * 20), 'in_transit', NOW(6));
            ELSEIF st = 'delivered' THEN
                UPDATE shipments SET status = 'delivered', delivered_at = NOW(6) WHERE order_id = oid;
            END IF;

        ELSEIF r < 0.85 THEN                              -- изменение цены
            UPDATE products SET price = ROUND(price * (0.9 + RAND() * 0.2), 2) WHERE product_id = pid;

        ELSEIF r < 0.95 THEN                              -- движение остатков
            UPDATE stock SET qty = GREATEST(0, qty + FLOOR(RAND() * 21) - 10) WHERE product_id = pid;

        ELSEIF r < 0.98 THEN                              -- перенос товара в другую категорию
            UPDATE products SET category_id = 21 + FLOOR(RAND() * 480) WHERE product_id = pid;

        ELSEIF r < 0.99 THEN                              -- переименование категории
            UPDATE categories SET name = CONCAT('Category ', category_id, ' v', FLOOR(RAND() * 1000))
            WHERE category_id = 1 + FLOOR(RAND() * 500);

        ELSE                                              -- отмена заказа с удалением позиций
            UPDATE orders SET status = 'cancelled' WHERE order_id = oid AND status IN ('created', 'paid');
            IF ROW_COUNT() > 0 THEN
                DELETE FROM order_items WHERE order_id = oid;
            END IF;
        END IF;

        COMMIT;
    END WHILE;
END //

DELIMITER ;

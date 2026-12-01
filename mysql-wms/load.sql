-- Нагрузка склада: CALL wms.seed_wms(<столько же товаров, сколько в shop.seed>); затем CALL wms.churn_wms(N).

CREATE DATABASE IF NOT EXISTS tools;
CREATE TABLE tools.seq (n INT UNSIGNED PRIMARY KEY);
SET SESSION cte_max_recursion_depth = 1000000;
INSERT INTO tools.seq
WITH RECURSIVE s(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM s WHERE n < 999999)
SELECT n FROM s;

USE wms;
DELIMITER //

CREATE PROCEDURE seed_wms(IN p_products INT)
BEGIN
    INSERT INTO warehouses (warehouse_id, city)
    SELECT n + 1, ELT(1 + n % 4, 'Moscow', 'Kazan', 'Novosibirsk', 'Ekaterinburg') FROM tools.seq WHERE n < 20;

    -- каждый товар на 3 разных складах
    INSERT INTO stock (product_id, warehouse_id, qty)
    SELECT n DIV 3 + 1, 1 + ((n DIV 3) * 7 + n % 3) % 20, FLOOR(RAND() * 100)
    FROM tools.seq WHERE n < p_products * 3;
END //

-- p_n транзакций: движение остатков одного товара
CREATE PROCEDURE churn_wms(IN p_n INT)
BEGIN
    DECLARE i INT DEFAULT 0;
    DECLARE pid, max_p BIGINT;
    DECLARE CONTINUE HANDLER FOR 1213, 1205 ROLLBACK;
    SELECT MAX(product_id) INTO max_p FROM stock;
    WHILE i < p_n DO
        SET i = i + 1, pid = 1 + FLOOR(RAND() * max_p);
        UPDATE stock SET qty = GREATEST(0, qty + FLOOR(RAND() * 21) - 10) WHERE product_id = pid;
    END WHILE;
END //

DELIMITER ;

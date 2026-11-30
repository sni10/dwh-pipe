USE shop;

CREATE TABLE categories (
    category_id BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
    parent_id   BIGINT UNSIGNED NULL,
    name        VARCHAR(255) NOT NULL
);

CREATE TABLE brands (
    brand_id BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
    name     VARCHAR(255) NOT NULL,
    country  CHAR(2) NOT NULL
);

CREATE TABLE suppliers (
    supplier_id BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
    name        VARCHAR(255) NOT NULL,
    country     CHAR(2) NOT NULL
);

CREATE TABLE products (
    product_id  BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
    category_id BIGINT UNSIGNED NOT NULL,
    brand_id    BIGINT UNSIGNED NOT NULL,
    supplier_id BIGINT UNSIGNED NOT NULL,
    sku         VARCHAR(32) NOT NULL,
    name        VARCHAR(255) NOT NULL,
    price       DECIMAL(12, 2) NOT NULL,
    is_active   TINYINT UNSIGNED NOT NULL DEFAULT 1
);

CREATE TABLE warehouses (
    warehouse_id BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
    city         VARCHAR(64) NOT NULL
);

CREATE TABLE stock (
    product_id   BIGINT UNSIGNED NOT NULL,
    warehouse_id BIGINT UNSIGNED NOT NULL,
    qty          INT NOT NULL,
    PRIMARY KEY (product_id, warehouse_id)
);

CREATE TABLE customers (
    customer_id BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
    email       VARCHAR(255) NOT NULL,
    city        VARCHAR(64) NOT NULL,
    segment     VARCHAR(16) NOT NULL,
    created_at  DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
);

CREATE TABLE orders (
    order_id    BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
    customer_id BIGINT UNSIGNED NOT NULL,
    status      VARCHAR(16) NOT NULL,
    created_at  DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at  DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)
);

CREATE TABLE order_items (
    order_item_id BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
    order_id      BIGINT UNSIGNED NOT NULL,
    product_id    BIGINT UNSIGNED NOT NULL,
    qty           INT NOT NULL,
    price         DECIMAL(12, 2) NOT NULL,
    KEY (order_id)
);

CREATE TABLE payments (
    payment_id BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
    order_id   BIGINT UNSIGNED NOT NULL,
    method     VARCHAR(16) NOT NULL,
    amount     DECIMAL(12, 2) NOT NULL,
    status     VARCHAR(16) NOT NULL,
    paid_at    DATETIME(6) NULL,
    KEY (order_id)
);

CREATE TABLE shipments (
    shipment_id  BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
    order_id     BIGINT UNSIGNED NOT NULL,
    warehouse_id BIGINT UNSIGNED NOT NULL,
    status       VARCHAR(16) NOT NULL,
    shipped_at   DATETIME(6) NULL,
    delivered_at DATETIME(6) NULL,
    KEY (order_id)
);

-- Heartbeat → watermark растёт при простое (ТЗ п. 8.3).
-- ponytail: MySQL EVENT, а не Debezium heartbeat.action.query — тот срабатывает только на событиях binlog (в простое ~раз в 48 с)
CREATE TABLE debezium_heartbeat (
    id TINYINT PRIMARY KEY,
    ts DATETIME(6) NOT NULL
);
CREATE EVENT dwh_heartbeat ON SCHEDULE EVERY 5 SECOND
DO REPLACE INTO shop.debezium_heartbeat (id, ts) VALUES (1, NOW(6));

-- Сигналы Debezium: INSERT строки 'execute-snapshot' → инкрементальный снапшот таблицы без остановки потока.
-- Debezium сам пишет сюда отметки окон снапшота, поэтому ему нужен INSERT.
CREATE TABLE debezium_signal (
    id   VARCHAR(64) PRIMARY KEY,
    type VARCHAR(32) NOT NULL,
    data TEXT NULL
);

CREATE USER 'debezium'@'%' IDENTIFIED BY 'dbz';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT, LOCK TABLES ON *.* TO 'debezium'@'%';
GRANT INSERT ON shop.debezium_signal TO 'debezium'@'%';

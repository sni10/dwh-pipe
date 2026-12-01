-- Второй сервер MySQL: складская система (WMS). Свой binlog → свой коннектор debezium/wms.json → топик dwh.cdc.wms.
-- product_id — товары из shop на первом сервере; внешних ключей между серверами нет.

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

-- Heartbeat на каждом сервере: иначе тихий сервер держит общий watermark (минимум по источникам).
CREATE TABLE debezium_heartbeat (
    id TINYINT PRIMARY KEY,
    ts DATETIME(6) NOT NULL
);
CREATE EVENT dwh_heartbeat ON SCHEDULE EVERY 5 SECOND
DO REPLACE INTO wms.debezium_heartbeat (id, ts) VALUES (1, NOW(6));

CREATE TABLE debezium_signal (
    id   VARCHAR(64) PRIMARY KEY,
    type VARCHAR(32) NOT NULL,
    data TEXT NULL
);

CREATE USER 'debezium'@'%' IDENTIFIED BY 'dbz';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT, LOCK TABLES ON *.* TO 'debezium'@'%';
GRANT INSERT ON wms.debezium_signal TO 'debezium'@'%';

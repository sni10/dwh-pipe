# dwh-pipe

[![CI](https://github.com/sni10/dwh-pipe/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/sni10/dwh-pipe/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/sni10/dwh-pipe?sort=semver)](https://github.com/sni10/dwh-pipe/releases)
[![Last commit](https://img.shields.io/github/last-commit/sni10/dwh-pipe)](https://github.com/sni10/dwh-pipe/commits/main)

Забирает все изменения из нескольких серверов MySQL в ClickHouse, не нагружая прод:

- **Слой 1** — каждая версия каждой строки каждой таблицы.
- **Слой 2, витрина** — на каждое событие заказа одна строка, где рядом лежат заказ, товар, его цена, клиент, оплаты, доставка — **такими, какими они были в тот момент**.

## Главное

1. **Версия — из самого binlog** (время коммита + позиция), а не из времени обработки. Порядок событий всегда настоящий, повторные доставки и пересборки ничего не ломают.
2. **Watermark поверх упорядоченных потоков, минимум по серверам.** Строка витрины собирается только тогда, когда все предшествующие изменения со всех серверов точно на месте. Справочник не той версии попасть не может.
3. **Строки создают только события заказа, справочники подставляются по версии.** Каждая строка — честный снимок на момент события, без лавины строк, когда меняется товар или категория.

## Как это работает

1. MySQL пишет каждое изменение в свой журнал (**binlog**) — это он делает и без нас. На стенде два сервера: `mysql` (магазин) и `mysql-wms` (склад).
2. **Debezium** читает binlog каждого сервера и шлёт изменения таблиц из белого списка в **Kafka** — на сервер одна очередь, в порядке коммитов.
3. **ClickHouse** складывает их в **слой 1**: все — в общую `cdc_raw`, таблицы витрины — ещё и в типизированные `*_raw`.
4. **Воркер** собирает из слоя 1 **витрину** `wide_history`.

```mermaid
flowchart LR
    subgraph mysql
        T[(shop.*<br/>9 таблиц + heartbeat)]
    end
    subgraph mysql-wms
        TW[(wms.*<br/>склад + heartbeat)]
    end

    T -- binlog --> DBZ[Debezium: shop]
    TW -- binlog --> DBW[Debezium: wms]
    DBZ --> K[[Kafka<br/>dwh.cdc.shop · 1 партиция]]
    DBW --> KW[[Kafka<br/>dwh.cdc.wms · 1 партиция]]

    subgraph ClickHouse
        Q[cdc_queue<br/>Kafka engine] --> E[cdc_events<br/>Null · version]
        E --> CR[(cdc_raw<br/>белый список · JSON)]
        E --> R1[(orders_raw)]
        E --> R2[(products_raw)]
        E --> R3[(... _raw)]
        E --> P[(cdc_progress<br/>watermark по серверам<br/>общий = минимум)]
        WH[(wide_history<br/>все версии · TTL 10 лет)] --> WC[(wide_current<br/>актуальное)]
        WP[(wide_progress)]
    end

    K & KW --> Q
    R1 & R2 & R3 --> B{{layer2/worker.py<br/>порции · ASOF JOIN}}
    P --> B
    WP <--> B
    B --> WH
```

## Запуск

```bash
docker compose up -d                                                              # всё: схема, коннекторы, слои 1 и 2
docker compose exec mysql mysql -uroot -proot shop -e "CALL seed(100000)"         # тестовые данные: магазин
docker compose exec mysql-wms mysql -uroot -proot wms -e "CALL seed_wms(100000)"  # и склад
docker compose exec mysql mysql -uroot -proot shop -e "CALL churn(3000)"          # нагрузка: 3000 транзакций
docker compose exec mysql-wms mysql -uroot -proot wms -e "CALL churn_wms(1500)"   # движение остатков
bash reconcile.sh                                                                 # сверка MySQL vs ClickHouse
```

MySQL `3306`, склад `3307` (root / root) · ClickHouse `8123`, `9000` (dwh / dwh) · Debezium `8083`. Память: ~2.9 ГБ на пике без MySQL при одном сервере; под два коннектора куча Connect поднята на 256 МБ.

Windows: `reconcile.sh` запускать из **Git Bash**. `bash` в PowerShell — это WSL, там docker работает, только если в Docker Desktop включена WSL integration.

Состояние: `SELECT * FROM dwh.cdc_status` — слой 1 по серверам (`*` — общий watermark), `SELECT * FROM dwh.wide_status` — витрина (`lag_sec` — отставание от MySQL).

## Пример: один заказ

Данные со стенда. Заказ 5143: товар 569 × 3 шт.

| время | что сделали в MySQL |
|---|---|
| 12:22:27.197 | товар создан, цена **900.14** |
| 12:22:34.245 | заказ создан |
| 12:22:37.193 | оплачен **наполовину**: 1350.21 из 2700.42 |
| 12:22:40.067 | товар подешевел до **836.98** |
| 12:22:40.634 | доплата и отгрузка — одной транзакцией |
| 12:22:45.332 | доставлено |

Витрина `dwh.wide_history` — 4 строки, по одной на транзакцию заказа:

| время | статус | `item_price` | `product_price` | сумма заказа | оплачено | доставка |
|---|---|---|---|---|---|---|
| 12:22:34.245 | created | 900.14 | 900.14 | 2700.42 | 0 | — |
| 12:22:37.193 | paid | 900.14 | 900.14 | 2700.42 | **1350.21** | — |
| 12:22:40.634 | shipped | 900.14 | **836.98** | 2700.42 | 2700.42 | in_transit |
| 12:22:45.332 | delivered | 900.14 | **836.98** | 2700.42 | 2700.42 | delivered |

- **Смена цены своей строки не создаёт** — она не событие заказа, а попадает в следующую строку.
- **`item_price`** — по чему купили, не меняется. **`product_price`** — цена в каталоге на момент строки: берётся последнее изменение товара не позже события (12:22:37 — ещё 900.14, 12:22:40.634 — уже 836.98).
- **Недоплата видна в строке:** оплачено меньше суммы заказа.

## Слой 1

| таблица | что в ней |
|---|---|
| `dwh.cdc_raw` | **все** таблицы из белого списка всех серверов; сервер — в `src`, строка целиком в `data` (JSON), ключ — в `pk`. Новая колонка — ничего делать не надо |
| `dwh.<таблица>_raw` | только таблицы витрины, каждая колонка со своим типом — быстрее |

На каждое изменение строки — одна запись с `version`, `op` (`c`/`u`/`d`, `r` — снапшот), `is_deleted`, `commit_ts`. Состояние на любой момент — последняя версия каждой строки:

```sql
SELECT pk, argMax(toDecimal64(data.price::String, 2), version) AS price
FROM dwh.cdc_raw
WHERE src = 'shop' AND tbl = 'products'
  AND version <= us_to_version(toUnixTimestamp64Micro(toDateTime64('2026-11-30 12:00:00', 6)))  -- убрать — текущее
GROUP BY pk
HAVING argMax(is_deleted, version) = 0;
```

**Версия** — `UInt128`: старшие 64 бита — время коммита в мкс, младшие — файл и позиция в binlog и номер строки. Считается из самого события: повторная доставка даёт ту же версию, дубли схлопываются. У снапшота версия **0** — «старее любого изменения», поэтому снапшот никогда не перетрёт свежие данные.

## Watermark

**Watermark** — версия, до которой в ClickHouse доехало всё. Таблицы одного сервера идут одной очередью, поэтому если доехало событие 12:22:40, раньше него с этого сервера тоже всё на месте. Серверов несколько — общий watermark = **минимум** по ним: витрина ждёт самый медленный. Пока какой-то сервер из `dwh.cdc_sources` не прислал ни одного события, watermark = 0.

Зачем: в примере товар подешевел за полсекунды до отгрузки. Если собрать строку отгрузки, пока смена цены ещё в пути, в неё навсегда попадёт старая цена. Поэтому воркер собирает только события старше `watermark − 5 с`, свежие ждут следующего прохода. В тишине watermark двигает heartbeat — на каждом сервере свой.

```mermaid
sequenceDiagram
    participant K as Kafka dwh.cdc.*
    participant R as *_raw
    participant P as cdc_progress
    participant W as worker.py
    participant S as wide_progress

    K->>R: события в порядке binlog (1 партиция)
    K->>P: max(version) по серверу, общий = минимум
    Note over P: heartbeat двигает его и в простое
    loop пока есть что собирать, иначе пауза 5 с
        W->>S: lo = next_lo
        W->>P: hi = min(watermark − Δ, N-й драйвер от lo)
        W->>R: драйверы [lo, hi] + ASOF JOIN → wide_history
        W->>S: next_lo = hi + 1
        Note over W: упал до записи прогресса —<br/>порция пересоберётся, дубли схлопнутся
    end
```

## Витрина

Строка = позиция заказа на момент транзакции с `orders`, `order_items`, `payments` или `shipments`: заказ, клиент, товар и его справочники (категория, бренд, поставщик), оплаты (`order_total`, `payments_total`), доставка, склад и остаток.

`wide_history` — все строки (TTL 10 лет), `wide_current` — последняя по каждой позиции (читать с `FINAL`).

Масштабирование: `SHARDS=8 docker compose up -d layer2` — заказы делятся по `order_id % SHARDS`, без брокера. На нескольких машинах — одинаковый `SHARDS`, разные `SHARD_IDS`.

## Добавить таблицу

В ClickHouse попадают только таблицы из белого списка `table.include.list` в `debezium/<сервер>.json`. Новая таблица:

1. Дописать её в `table.include.list` и обновить коннектор:

```bash
docker compose up connect-init
```

2. Если в таблице **уже лежат данные** — выгрузить их, одна команда в MySQL:

```sql
INSERT INTO shop.debezium_signal (id, type, data)
VALUES (UUID(), 'execute-snapshot', '{"data-collections": ["shop.supplier_ratings"], "type": "incremental"}');
```

Debezium выгрузит таблицу кусками, поток не останавливается. Если строку меняют во время выгрузки, побеждает изменение. Конец — в `docker compose logs connect`: `incremental snapshotting ... finished`. Проверить:

```sql
SELECT count() FROM (SELECT argMax(is_deleted, version) AS d FROM dwh.cdc_raw WHERE tbl = 'supplier_ratings' GROUP BY pk) WHERE d = 0;
-- = SELECT COUNT(*) FROM shop.supplier_ratings в MySQL
```

- Таблица в другой базе того же MySQL — так же, `база.таблица` в `table.include.list`.
- Сигнал — в `debezium_signal` того сервера, где таблица.
- Таблица нужна **в витрине** — до выгрузки создать её типизированную `*_raw` по образцу в `clickhouse/init.sql`, добавить в `layer2/wide_build.sql` и пересобрать витрину: `TRUNCATE TABLE dwh.wide_progress`.

## Добавить сервер MySQL

1. `debezium/<сервер>.json` по образцу `wms.json`: свои `database.hostname`, `database.server.id`, `topic.prefix`, `table.include.list`, сигнальная таблица и маршрут в топик `dwh.cdc.<сервер>`. `connect-init` регистрирует все `debezium/*.json`.
2. На сервере — `debezium_heartbeat` с EVENT и `debezium_signal`, пользователь `debezium` (как в `mysql-wms/init.sql`).
3. Топик `dwh.cdc.<сервер>` — в `kafka-init` (`docker-compose.yml`) и в `kafka_topic_list` (`clickhouse/init.sql`); сервер — в `dwh.cdc_sources`.

Одноимённые таблицы разных серверов не смешиваются: в `cdc_raw` ключ `(src, tbl, pk)`. Порядок между серверами — по времени коммита, поэтому часы серверов — через NTP.

## Файлы

| Файл | Что |
|---|---|
| `mysql/init.sql`, `mysql/load.sql` | магазин: схема, heartbeat, сигналы, пользователь Debezium; `seed()`, `churn()` |
| `mysql-wms/init.sql`, `mysql-wms/load.sql` | склад, второй сервер: то же; `seed_wms()`, `churn_wms()` |
| `debezium/*.json` | коннектор на сервер |
| `clickhouse/init.sql` | версия, приём из Kafka, слой 1, watermark |
| `clickhouse/layer2.sql` | таблицы витрины, прогресс воркера |
| `clickhouse/low-memory*.xml` | настройки памяти ClickHouse |
| `layer2/worker.py`, `plan.sql`, `wide_build.sql` | воркер витрины |
| `reconcile.sh` | сверка MySQL vs ClickHouse, включая остаток со второго сервера на момент события |
| `LOADTEST.md` | нагрузочные тесты |

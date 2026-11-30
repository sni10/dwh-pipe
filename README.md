# dwh-pipe

[![CI](https://github.com/sni10/dwh-pipe/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/sni10/dwh-pipe/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/sni10/dwh-pipe?sort=semver)](https://github.com/sni10/dwh-pipe/releases)
[![Last commit](https://img.shields.io/github/last-commit/sni10/dwh-pipe)](https://github.com/sni10/dwh-pipe/commits/main)

CDC MySQL → ClickHouse: все версии каждой строки (слой 1) + широкая point-in-time витрина (слой 2).
Подробное ТЗ — [TZ.md](TZ.md).

## Главное

Витрина на момент события — верная по построению, а не «примерно»:

1. **Версия — из самого binlog** (время коммита + позиция), а не из времени обработки. Порядок событий всегда настоящий, повторные доставки и пересборки ничего не ломают.
2. **Watermark поверх одного упорядоченного потока.** Строка витрины собирается только тогда, когда все предшествующие изменения точно на месте. Справочник не той версии попасть не может.
3. **Строки создают только события заказа, справочники подставляются по версии.** Каждая строка — честный снимок на момент события, и при этом нет лавины строк, когда меняется товар или категория.

## Схема

```mermaid
flowchart LR
    subgraph MySQL
        T[(shop.*<br/>11 таблиц)]
        HB[(debezium_heartbeat<br/>EVENT раз в 5 с)]
    end

    T -- binlog ROW/FULL, GTID --> DBZ[Debezium]
    HB -- binlog --> DBZ
    DBZ -- unwrap + route --> K[[Kafka<br/>dwh.cdc · 1 партиция]]

    subgraph ClickHouse
        Q[cdc_queue<br/>Kafka engine] --> E[cdc_events<br/>Null · version]
        E --> R1[(orders_raw)]
        E --> R2[(products_raw)]
        E --> R3[(... _raw)]
        E --> P[(cdc_progress<br/>watermark)]
        WH[(wide_history<br/>все версии · TTL 10 лет)] --> WC[(wide_current<br/>актуальное)]
        WP[(wide_progress)]
    end

    K --> Q
    R1 & R2 & R3 --> B{{layer2/worker.py<br/>порции по 50k · ASOF JOIN}}
    P --> B
    WP <--> B
    B --> WH
```

## Запуск

```bash
docker compose up -d                       # всё: схема, коннектор, слои 1 и 2

# нагрузка
docker compose exec mysql mysql -uroot -proot shop -e "CALL seed(100000)"
docker compose exec mysql mysql -uroot -proot shop -e "CALL churn(3000)"   # можно в N сессий параллельно

# состояние
docker compose exec clickhouse clickhouse-client -u dwh --password dwh -q "SELECT * FROM dwh.cdc_status"   # слой 1
docker compose exec clickhouse clickhouse-client -u dwh --password dwh -q "SELECT * FROM dwh.wide_status"  # слой 2
docker compose logs -f layer2
bash reconcile.sh                          # сверка MySQL vs ClickHouse: пары строк должны совпасть
```

| Сервис | Порт | Доступ |
|---|---|---|
| MySQL | 3306 | root / root |
| ClickHouse | 8123, 9000 | dwh / dwh |
| Debezium REST | 8083 | — |

Память: ~2.9 ГБ на пике, ~2 ГБ в простое без MySQL (замер в [TZ.md](TZ.md), п. 14a; лимиты в `docker-compose.yml`, настройки ClickHouse — `clickhouse/low-memory*.xml`).

## Версионирование

Каждое изменение строки получает `version UInt128`. Чем больше — тем позже коммит. **Последняя версия — истина.**

```
 127                     64 63          44 43             12 11       0
┌─────────────────────────┬──────────────┬─────────────────┬──────────┐
│   commit_ts, мкс        │ binlog file  │   binlog pos    │ row idx  │
│   (время коммита)       │  (20 бит)    │   (32 бита)     │ (12 бит) │
└─────────────────────────┴──────────────┴─────────────────┴──────────┘
```

| Часть | Откуда | Зачем |
|---|---|---|
| `commit_ts` | `source.ts_us` (GTID original_commit_timestamp) | порядок между транзакциями, переживает failover |
| `file`, `pos` | позиция события в binlog | порядок внутри одной микросекунды |
| `row` | номер строки в binlog-событии | порядок строк одного `UPDATE ... WHERE` на много строк |

Свойства:
- **Считается из события**, а не из часов обработчика → повторная доставка даёт ту же версию, дубли схлопываются по `(pk, version)`.
- **Снапшот = версия 0.** Debezium ставит снапшоту время чтения, а таблицы читаются по очереди — справочник получил бы версию «позже» заказа и ASOF его не нашёл бы.
- Время из версии: `version_ts(version)`.

Чтение:

```sql
-- актуальное состояние слоя 1
SELECT product_id, argMax(price, version) AS price
FROM dwh.products_raw GROUP BY product_id
HAVING argMax(is_deleted, version) = 0;

-- состояние на момент T
SELECT product_id, argMax(price, version) AS price
FROM dwh.products_raw
WHERE version <= us_to_version(toUnixTimestamp64Micro(toDateTime64('2026-11-30 09:30:00', 6)))
GROUP BY product_id;
```

### Watermark

Watermark = `max(version)` всех событий, доехавших до ClickHouse (`dwh.cdc_progress`). Все таблицы идут одним топиком в порядке binlog, поэтому всё, что случилось раньше watermark, уже лежит в `*_raw`.

Зачем: строка витрины берёт цену товара на момент события. Если смена цены ещё в пути, а строку уже собрали — в неё навсегда попадёт старая цена. Поэтому воркер собирает только события старше `watermark − 5 с` (запас на то, что пачка из Kafka раскладывается по таблицам не одновременно), свежие ждут следующего прохода.

В простое MySQL раз в 5 с пишет служебную строку (heartbeat) — она двигает watermark, иначе последние заказы ждали бы следующего изменения в базе.

Цикл воркера:

1. `lo` — где остановился в прошлый раз (`dwh.wide_progress`).
2. `hi` — до `watermark − 5 с`, но не больше 50 000 событий за проход.
3. Собрать строки витрины для событий от `lo` до `hi` → записать `lo = hi + 1`.
4. Собирать нечего — пауза 5 с.

Витрина собирается только из событий, до которых слой 1 гарантированно полон:

```mermaid
sequenceDiagram
    participant K as Kafka dwh.cdc
    participant R as *_raw
    participant P as cdc_progress
    participant W as worker.py
    participant S as wide_progress

    K->>R: события в порядке binlog (1 партиция)
    K->>P: max(version)
    Note over P: heartbeat двигает его и в простое
    loop пока есть что собирать, иначе пауза 5 с
        W->>S: lo = next_lo
        W->>P: hi = min(watermark − Δ, N-й драйвер от lo)
        W->>R: драйверы [lo, hi] + ASOF JOIN → wide_history
        W->>S: next_lo = hi + 1
        Note over W: упал до записи прогресса —<br/>порция пересоберётся, дубли схлопнутся
    end
```

## Слой 2

- Строка = **позиция заказа** на момент события: заказ, клиент, товар, категория (+родитель), бренд, поставщик, оплаты, доставка, склад, остаток.
- Оплаты: `order_total`, `payments_count`, `payments_total` на момент события — недоплата видна как `payments_total < order_total`.
- Строки порождают события `orders`, `order_items`, `payments`, `shipments`. Справочники новых строк не порождают — только подтягиваются ASOF JOIN'ом (`последняя версия ≤ version события`).
- `wide_history` — все версии, `wide_current` — актуальное (`FINAL` или `argMax`).
- Масштабирование: `SHARDS=8 docker compose up -d layer2` — заказы делятся по `order_id % SHARDS`, по потоку на шард, без брокера. На нескольких машинах — одинаковый `SHARDS`, разные `SHARD_IDS` (например `0,1` и `2,3`).

### Пример: как читать витрину

Все строки одной позиции заказа 69040 в `dwh.wide_history` (часть колонок, данные со стенда):

| время | что изменилось в MySQL | статус | `item_price` | `product_price` | оплачено | доставка |
|---|---|---|---|---|---|---|
| 10:20:20 | `order_items` — добавлена позиция 1 | paid | 717.72 | 717.72 | 0 | — |
| 10:20:20 | `order_items` — добавлена позиция 2 | paid | 717.72 | 717.72 | 0 | — |
| 10:20:28 | `payments` — предоплата | paid | 717.72 | 717.72 | 1112.99 | — |
| 10:20:28 | `payments` — доплата | paid | 717.72 | 717.72 | 2225.98 | — |
| 10:21:50 | `orders` — статус → shipped | shipped | 717.72 | **657.71** | 2225.98 | — |
| 10:21:50 | `shipments` — создана отгрузка | shipped | 717.72 | **657.71** | 2225.98 | in_transit |

**Строка — на каждое событие** в `orders`, `order_items`, `payments`, `shipments`, а не только на смену статуса. Здесь шесть: две позиции, два платежа, смена статуса, отгрузка.

**Две цены:**
- `item_price` — по какой цене клиент купил. Записана в заказе и не меняется.
- `product_price` — цена товара в каталоге на момент события. В 10:20:43 товар подешевел до 657.71 — строки после этого показывают новую цену. Так видно, что у товара позиции сменилась цена, хотя сам заказ её не менял.

Цена товара (и категория, бренд, клиент…) подставляется из истории изменений — последняя смена не позже события:

| Событие | Смены цены товара не позже события | Берётся |
|---|---|---|
| 10:20:20 | 10:19:58 → 717.72 ✔, 10:20:43 → 657.71 ✘ (позже) | 717.72 |
| 10:21:50 | 10:19:58 → 717.72 ✔, 10:20:43 → 657.71 ✔ | 657.71 (последняя) |

Строки `created` здесь нет: заказ из тестового сида, а сид создаёт заказы сразу оплаченными. Заказы из `churn()` проходят все статусы `created → paid → shipped → delivered`.

`dwh.wide_current` — та же таблица, но только последняя строка по каждой позиции (текущее состояние).

## Добавить таблицу

**Таблица новая (создаётся в MySQL сейчас)** — снапшот не нужен: Debezium читает всю базу `shop`, история начнётся с `CREATE TABLE`. Достаточно шага 1.

**В таблице уже есть данные, которых нет в потоке** (раньше не читали, подключаем существующую, перезаливка после сбоя) — инкрементальный снапшот, поток не останавливается:

1. ClickHouse: таблица `<name>_raw` и MV из `dwh.cdc_events` — по образцу любой таблицы в `clickhouse/init.sql` (и туда же, чтобы был при чистом старте).
2. MySQL — сигнал:
   ```sql
   INSERT INTO shop.debezium_signal (id, type, data)
   VALUES (UUID(), 'execute-snapshot', '{"data-collections": ["shop.<name>"], "type": "incremental"}');
   ```
3. Debezium читает таблицу кусками по 10 000 строк и шлёт их как `op='r'` вперемешку с потоком. Конец — в логе: `incremental snapshotting of table 'shop.<name>' finished`.
4. Проверить: `count()` и суммы по последней версии в ClickHouse = MySQL (как в `reconcile.sh`).

Строки снапшота получают **версию 0** — «старее любого изменения». Если строку меняют или удаляют во время снапшота, побеждает версия из потока; снапшот никогда не перетирает свежие данные.

Если таблица нужна в витрине — добавить её в `layer2/wide_build.sql` и пересобрать историю витрины: `TRUNCATE TABLE dwh.wide_progress` → воркер соберёт всё с нуля (безопасно: те же версии схлопываются, новые строки заменяют старые).

## Файлы

| Файл | Что |
|---|---|
| `mysql/init.sql` | схема, heartbeat, пользователь Debezium |
| `mysql/load.sql` | `seed(n)`, `churn(n)` |
| `debezium/shop.json` | коннектор |
| `clickhouse/init.sql` | версия, Kafka, слой 1, watermark |
| `clickhouse/layer2.sql` | таблицы витрины, прогресс, `wide_status` |
| `layer2/worker.py` | сборщик слоя 2 (stdlib) |
| `layer2/plan.sql`, `layer2/wide_build.sql` | граница порции и сборка порции |
| `reconcile.sh` | сверка MySQL vs ClickHouse |

## Разработка

Ветки: `feature/*` → PR в `dev` → PR в `main`. Сообщения коммитов — [Conventional Commits](https://www.conventionalcommits.org/) (проверяет CI).
Push в `main` → тег `vX.Y.Z` и GitHub Release: `fix`/`perf` → patch, `feat` → minor, `!` / `BREAKING CHANGE` → major (пока < 1.0 — minor).

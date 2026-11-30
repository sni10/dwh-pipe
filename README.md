# dwh-pipe

[![CI](https://github.com/sni10/dwh-pipe/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/sni10/dwh-pipe/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/sni10/dwh-pipe?sort=semver)](https://github.com/sni10/dwh-pipe/releases)
[![Last commit](https://img.shields.io/github/last-commit/sni10/dwh-pipe)](https://github.com/sni10/dwh-pipe/commits/main)

CDC MySQL → ClickHouse: все версии каждой строки (слой 1) + широкая point-in-time витрина (слой 2).
Подробное ТЗ — [TZ.md](TZ.md).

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

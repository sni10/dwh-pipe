"""Сборщик слоя 2 (ТЗ п. 9).

Заказы делятся на SHARDS шардов по order_id % SHARDS; шарды не пересекаются, координация не нужна.
Процесс собирает шарды из SHARD_IDS (по умолчанию все) — по потоку на шард. На нескольких машинах:
одинаковый SHARDS, разные SHARD_IDS.

Цикл шарда: next_lo из dwh.wide_progress → граница порции (plan.sql) → INSERT (wide_build.sql) → next_lo = hi + 1.
Падение между INSERT и записью прогресса → порция пересобирается, ReplacingMergeTree схлопнет дубли.
"""
import os
import threading
import time
import urllib.parse
import urllib.request
from pathlib import Path

CH_URL = os.environ.get("CH_URL", "http://localhost:8123")
CH_USER = os.environ.get("CH_USER", "dwh")
CH_PASSWORD = os.environ.get("CH_PASSWORD", "dwh")
BATCH = int(os.environ.get("BATCH", "50000"))  # событий-драйверов на порцию шарда: ограничивает память прохода
IDLE_SEC = float(os.environ.get("IDLE_SEC", "5"))
SHARDS = int(os.environ.get("SHARDS", "1"))
SHARD_IDS = [int(s) for s in os.environ.get("SHARD_IDS", ",".join(map(str, range(SHARDS)))).split(",")]

HERE = Path(__file__).parent
PLAN_SQL = (HERE / "plan.sql").read_text(encoding="utf-8")
BUILD_SQL = (HERE / "wide_build.sql").read_text(encoding="utf-8")

# Свой прогресс шарда; нет (первый запуск / сменили SHARDS) → минимум по всем шардам: ниже него собрано всё.
LO_SQL = """
SELECT if(countIf(shards = {shards:UInt16} AND shard = {shard:UInt16}) > 0,
          maxIf(next_lo, shards = {shards:UInt16} AND shard = {shard:UInt16}),
          (SELECT min(m) FROM (SELECT max(next_lo) AS m FROM dwh.wide_progress GROUP BY shards, shard)))
FROM dwh.wide_progress
"""
SAVE_SQL = "INSERT INTO dwh.wide_progress (shards, shard, next_lo) VALUES ({shards:UInt16}, {shard:UInt16}, {v:UInt128})"


def ch(sql: str, **params) -> str:
    qs = urllib.parse.urlencode({f"param_{k}": v for k, v in params.items()})
    req = urllib.request.Request(
        f"{CH_URL}/?{qs}",
        data=sql.encode(),
        headers={"X-ClickHouse-User": CH_USER, "X-ClickHouse-Key": CH_PASSWORD},
    )
    with urllib.request.urlopen(req, timeout=600) as resp:
        return resp.read().decode().strip()


def step(shard: int) -> bool:
    """Одна порция шарда. True — продвинулись (сразу следующую), False — догнали watermark."""
    key = {"shards": SHARDS, "shard": shard}
    lo = int(ch(LO_SQL, **key))
    hi = ch(PLAN_SQL, lo=lo, n=BATCH, **key)
    if hi in ("", "\\N") or int(hi) < lo:
        return False
    t0 = time.monotonic()
    ch(BUILD_SQL, lo=lo, hi=hi, **key)
    ch(SAVE_SQL, v=int(hi) + 1, **key)
    print(f"shard {shard}/{SHARDS}: built [{lo}, {hi}] in {time.monotonic() - t0:.1f}s", flush=True)
    return True


def run(shard: int) -> None:
    while True:
        try:
            if not step(shard):
                time.sleep(IDLE_SEC)
        except Exception as e:  # ClickHouse недоступен / упал запрос — прогресс не сдвинут, повторим
            print(f"shard {shard}/{SHARDS}: error: {e}", flush=True)
            time.sleep(IDLE_SEC)


def main() -> None:
    threads = [threading.Thread(target=run, args=(s,), daemon=True) for s in SHARD_IDS]
    for t in threads:
        t.start()
    for t in threads:
        t.join()


if __name__ == "__main__":
    main()

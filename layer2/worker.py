"""Сборщик слоя 2 (ТЗ п. 9).

Цикл: next_lo из dwh.wide_progress → граница порции (plan.sql) → INSERT (wide_build.sql) → next_lo = hi + 1.
Падение между INSERT и записью прогресса → порция пересобирается, ReplacingMergeTree схлопнет дубли.
"""
import os
import time
import urllib.parse
import urllib.request
from pathlib import Path

CH_URL = os.environ.get("CH_URL", "http://localhost:8123")
CH_USER = os.environ.get("CH_USER", "dwh")
CH_PASSWORD = os.environ.get("CH_PASSWORD", "dwh")
BATCH = int(os.environ.get("BATCH", "50000"))  # событий-драйверов на порцию: ограничивает память прохода
IDLE_SEC = float(os.environ.get("IDLE_SEC", "5"))

HERE = Path(__file__).parent
PLAN_SQL = (HERE / "plan.sql").read_text(encoding="utf-8")
BUILD_SQL = (HERE / "wide_build.sql").read_text(encoding="utf-8")


def ch(sql: str, **params) -> str:
    qs = urllib.parse.urlencode({f"param_{k}": v for k, v in params.items()})
    req = urllib.request.Request(
        f"{CH_URL}/?{qs}",
        data=sql.encode(),
        headers={"X-ClickHouse-User": CH_USER, "X-ClickHouse-Key": CH_PASSWORD},
    )
    with urllib.request.urlopen(req, timeout=600) as resp:
        return resp.read().decode().strip()


def step() -> bool:
    """Одна порция. True — что-то собрали (сразу следующую), False — догнали watermark."""
    lo = int(ch("SELECT max(next_lo) FROM dwh.wide_progress"))
    hi = ch(PLAN_SQL, lo=lo, n=BATCH)
    if hi in ("", "\\N") or int(hi) < lo:
        return False
    t0 = time.monotonic()
    ch(BUILD_SQL, lo=lo, hi=hi)
    ch("INSERT INTO dwh.wide_progress (next_lo) VALUES ({v:UInt128})", v=int(hi) + 1)
    print(f"built [{lo}, {hi}] in {time.monotonic() - t0:.1f}s", flush=True)
    return True


def main() -> None:
    while True:
        try:
            if not step():
                time.sleep(IDLE_SEC)
        except Exception as e:  # ClickHouse недоступен / упал запрос — прогресс не сдвинут, повторим
            print(f"error: {e}", flush=True)
            time.sleep(IDLE_SEC)


if __name__ == "__main__":
    main()

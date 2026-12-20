"""Bir gün və ya tarix aralığı üçün extract -> transform -> load.

python src/pipeline.py --date 2026-11-03
python src/pipeline.py --start 2026-11-01 --end 2026-11-07
"""
import argparse
import datetime as dt
import sys

from config import BACKOFF_BASE, BACKOFF_CAP, MAX_RETRIES, get_logger
from extract import extract
from load import load
from transform import transform

log = get_logger("pipeline")


def run_day(day: str) -> None:
    log.info("RUN_START date=%s max_retries=%d backoff_base=%.2f backoff_cap=%.1f",
             day, MAX_RETRIES, BACKOFF_BASE, BACKOFF_CAP)
    extract(day)
    transform(day)
    load(day)
    log.info("RUN_END date=%s", day)


def days(start: str, end: str):
    d, e = dt.date.fromisoformat(start), dt.date.fromisoformat(end)
    while d <= e:
        yield d.isoformat()
        d += dt.timedelta(days=1)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--date")
    ap.add_argument("--start")
    ap.add_argument("--end")
    a = ap.parse_args()
    for day in ([a.date] if a.date else days(a.start, a.end)):
        try:
            run_day(day)
        except Exception as e:  # Airflow-da task xətası; CLI-də aydın log və exit code 1
            log.error("RUN_FAILED date=%s error=%s", day, e)
            sys.exit(1)

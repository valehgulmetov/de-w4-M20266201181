"""Extract: etibarsız API-dən bütün səhifələri retry ilə oxuyub bronze-a yazır.

- timeout: hər sorğuda (connect, read)
- status koduna görə qərar: 200 -> ok, 429/5xx -> təkrar, digər 4xx -> dərhal xəta
- eksponensial backoff + full jitter; 429-da Retry-After başlığına hörmət
- səhifələr generatorla oxunur; xam cavab bronze/<tarix>/page_<n>.json
"""
import argparse
import json
import random
import time
from pathlib import Path

import requests

from config import (API_URL, BACKOFF_BASE, BACKOFF_CAP, BRONZE, MAX_RETRIES, PER_PAGE,
                    RETRY_STATUS, TIMEOUT, get_logger)

log = get_logger("extract")


class ApiError(RuntimeError):
    pass


def backoff(attempt: int) -> float:
    """Full jitter: [0, min(cap, base * 2**attempt)] aralığından təsadüfi gözləmə."""
    return random.uniform(0, min(BACKOFF_CAP, BACKOFF_BASE * 2 ** attempt))


def get_page(session: requests.Session, day: str, page: int) -> dict:
    """Bir səhifəni retry ilə oxuyur. Uğursuz olarsa ApiError atır."""
    params = {"date": day, "page": page, "per_page": PER_PAGE}
    for attempt in range(MAX_RETRIES + 1):
        t0 = time.perf_counter()
        try:
            r = session.get(API_URL, params=params, timeout=TIMEOUT)
            status, reason = r.status_code, ""
        except (requests.ConnectionError, requests.Timeout) as e:
            r, status, reason = None, "ERR", type(e).__name__
        ms = (time.perf_counter() - t0) * 1000
        log.info("REQUEST date=%s page=%d attempt=%d status=%s ms=%.0f %s",
                 day, page, attempt + 1, status, ms, reason)

        if status == 200:
            return r.json()
        if status != "ERR" and status not in RETRY_STATUS:
            raise ApiError(f"date={day} page={page}: təkrarlanmayan status {status}")
        if attempt == MAX_RETRIES:
            log.error("GIVEUP date=%s page=%d attempts=%d last_status=%s",
                      day, page, attempt + 1, status)
            raise ApiError(f"date={day} page={page}: {attempt + 1} cəhddən sonra uğursuz")

        wait = backoff(attempt)
        why = "backoff"
        if status == 429 and r.headers.get("Retry-After"):
            # Retry-After minimumdur; üstünə jitter əlavə olunur ki, klientlər eyni anda qayıtmasın
            wait = float(r.headers["Retry-After"]) + wait
            why = f"Retry-After={r.headers['Retry-After']}"
        log.warning("RETRY date=%s page=%d attempt=%d status=%s wait=%.2fs reason=%s",
                    day, page, attempt + 1, status, wait, why)
        time.sleep(wait)


def iter_pages(day: str, session: requests.Session | None = None):
    """Generator: 1-ci səhifədən başlayır, səhifə tam dolmayana qədər davam edir."""
    session = session or requests.Session()
    page = 1
    while True:
        payload = get_page(session, day, page)
        items = payload.get("items", [])
        if items:
            yield page, payload
        if len(items) < PER_PAGE:
            return
        page += 1


def extract(day: str) -> Path:
    """Günün bütün səhifələrini bronze/<day>/ qovluğuna yazır (köhnə fayllar silinir)."""
    out = BRONZE / day
    out.mkdir(parents=True, exist_ok=True)
    for old in out.glob("page_*.json"):
        old.unlink()  # təkrar run köhnə/artıq səhifə saxlamasın
    t0 = time.perf_counter()
    pages = rows = 0
    for page, payload in iter_pages(day):
        tmp = out / f"page_{page}.json.tmp"
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
        tmp.replace(out / f"page_{page}.json")  # atomik yazma
        pages += 1
        rows += len(payload["items"])
    log.info("EXTRACT_DONE date=%s pages=%d rows=%d sec=%.1f",
             day, pages, rows, time.perf_counter() - t0)
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True)
    extract(ap.parse_args().date)

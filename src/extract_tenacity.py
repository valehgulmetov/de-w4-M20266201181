"""Məsləhət: eyni retry məntiqi tenacity dekoratoru ilə (müqayisə üçün, pipeline bunu istifadə etmir).

python src/extract_tenacity.py --date 2026-11-03
"""
import argparse

import requests
from tenacity import (retry, retry_if_exception, stop_after_attempt, wait_exponential_jitter)

from config import API_URL, MAX_RETRIES, PER_PAGE, RETRY_STATUS, TIMEOUT, get_logger

log = get_logger("tenacity")


class Retryable(Exception):
    def __init__(self, status, retry_after=None):
        super().__init__(status)
        self.status, self.retry_after = status, retry_after


def _wait(state):
    """Eksponensial backoff + jitter; 429-da Retry-After minimum kimi."""
    w = wait_exponential_jitter(initial=0.5, max=16, jitter=0.5)(state)
    exc = state.outcome.exception()
    if isinstance(exc, Retryable) and exc.retry_after:
        w = max(w, float(exc.retry_after))
    return w


@retry(retry=retry_if_exception(lambda e: isinstance(e, (Retryable, requests.ConnectionError, requests.Timeout))),
       stop=stop_after_attempt(MAX_RETRIES + 1), wait=_wait, reraise=True,
       before_sleep=lambda s: log.warning("TENACITY retry attempt=%d status=%s wait=%.2fs",
                                          s.attempt_number, getattr(s.outcome.exception(), "status", "ERR"),
                                          s.next_action.sleep))
def get_page(day: str, page: int) -> dict:
    r = requests.get(API_URL, params={"date": day, "page": page, "per_page": PER_PAGE}, timeout=TIMEOUT)
    if r.status_code in RETRY_STATUS:
        raise Retryable(r.status_code, r.headers.get("Retry-After"))
    r.raise_for_status()
    return r.json()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True)
    day, page, n = ap.parse_args().date, 1, 0
    while True:
        items = get_page(day, page)["items"]
        n += len(items)
        if len(items) < PER_PAGE:
            break
        page += 1
    print(f"tenacity: {day} — {page} səhifə, {n} sətir")

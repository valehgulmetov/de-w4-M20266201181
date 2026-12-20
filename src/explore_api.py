"""Tapşırıq 1: API-ni kəşf etmək — status kodlarının paylanması, 429 başlıqları, səhifə sayı.

python src/explore_api.py --date 2026-11-03 --n 100
"""
import argparse
from collections import Counter

import requests

from config import API_URL, PER_PAGE

ap = argparse.ArgumentParser()
ap.add_argument("--date", default="2026-11-03")
ap.add_argument("--n", type=int, default=100)
a = ap.parse_args()

s = requests.Session()
codes, first429 = Counter(), None
for _ in range(a.n):  # retry-sız xam sorğular
    r = s.get(API_URL, params={"date": a.date}, timeout=5)
    codes[r.status_code] += 1
    if r.status_code == 429 and first429 is None:
        first429 = dict(r.headers)
print(f"{a.n} xam sorğu: " + ", ".join(f"{k}: {v}" for k, v in sorted(codes.items())))
print(f"Xəta payı: {1 - codes[200] / a.n:.0%} (kodda FAIL = 0.15 + 20266201181 % 10 / 100 = 0.16)")
print("429 başlıqları:", first429)

page, total = 1, 0
while True:
    while (r := s.get(API_URL, params={"date": a.date, "page": page, "per_page": PER_PAGE}, timeout=5)).status_code != 200:
        pass  # kəşf üçün sadə təkrar; pipeline-da backoff var
    body = r.json()
    n = len(body["items"])
    total += n
    print(f"page={page}: {n} sətir  (city={body['city']})")
    if n < PER_PAGE:
        break
    page += 1
print(f"{a.date}: cəmi {total} sətir, per_page={PER_PAGE} ilə {page if n else page - 1} dolu səhifə")

"""REPORT.md üçün rəqəmlər: logs/pipeline.log faylından sorğu/xəta/retry statistikası
və gold cədvəlindən PM2.5 həddini ən çox aşan sensor və gün."""
import re
from collections import Counter

import duckdb

from config import DB_PATH, LOG_FILE

REQ = re.compile(r"REQUEST date=(\S+) page=(\d+) attempt=(\d+) status=(\S+)")
RETRY = re.compile(r"RETRY date=(\S+) page=(\d+) attempt=(\d+) status=(\S+) wait=([\d.]+)s reason=(\S+)")


def main():
    lines = LOG_FILE.read_text(encoding="utf-8").splitlines()
    status, per_day = Counter(), Counter()
    retries, waits = 0, []
    for ln in lines:
        if m := REQ.search(ln):
            status[m.group(4)] += 1
            per_day[m.group(1)] += 1
        elif m := RETRY.search(ln):
            retries += 1
            waits.append((float(m.group(5)), m.group(1), m.group(2), m.group(4), m.group(6), ln[:23]))
    giveups = sum("GIVEUP" in ln for ln in lines)
    runs = sum("RUN_END" in ln for ln in lines)

    total = sum(status.values())
    print(f"Log faylı: {LOG_FILE.name} ({len(lines)} sətir), tamamlanan run: {runs}")
    print(f"Cəmi sorğu: {total}")
    for s, n in sorted(status.items(), key=lambda x: str(x[0])):
        print(f"  status {s}: {n} ({n / total:.1%})")
    print(f"Təkrar cəhd (RETRY): {retries}, imtina (GIVEUP): {giveups}")
    if waits:
        w = max(waits)
        print(f"Ən uzun gözləmə: {w[0]:.2f} s — {w[5]} date={w[1]} page={w[2]} status={w[3]} ({w[4]})")
        print(f"Cəmi gözləmə: {sum(x[0] for x in waits):.1f} s")
    print("Gün üzrə sorğu sayı:", dict(sorted(per_day.items())))

    with duckdb.connect(str(DB_PATH), read_only=True) as con:
        print("\nGold: PM2.5 > 35 saat sayına görə top-5 (sensor, gün):")
        print(con.sql("""SELECT sensor, day, hours_pm25_over_35, max_pm25, avg_temp_c
                         FROM gold_sensor_day
                         ORDER BY hours_pm25_over_35 DESC, max_pm25 DESC LIMIT 5"""))
        print(con.sql("""SELECT COUNT(*) AS rows, COUNT(DISTINCT day) AS days,
                                COUNT(DISTINCT sensor) AS sensors FROM gold_sensor_day"""))


if __name__ == "__main__":
    main()

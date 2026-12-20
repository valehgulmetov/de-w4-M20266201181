"""İdempotentlik sübutu üçün: gold_sensor_day cədvəlində COUNT(*) və verilən günün sətirləri."""
import argparse

import duckdb

from config import DB_PATH

ap = argparse.ArgumentParser()
ap.add_argument("--date", default="2026-11-03")
day = ap.parse_args().date

with duckdb.connect(str(DB_PATH), read_only=True) as con:
    total = con.execute("SELECT COUNT(*) FROM gold_sensor_day").fetchall()[0][0]
    dup = con.execute("""SELECT COUNT(*) FROM (SELECT sensor, day FROM gold_sensor_day
                         GROUP BY ALL HAVING COUNT(*) > 1)""").fetchall()[0][0]
    print(f"COUNT(*) = {total}   dublikat (sensor, day) = {dup}")
    print(con.sql("""SELECT sensor, day, avg_temp_c, max_pm25, hours_pm25_over_35,
                            strftime(loaded_at, '%H:%M:%S') AS loaded_at
                     FROM gold_sensor_day WHERE day = ? ORDER BY sensor""", params=[day]))

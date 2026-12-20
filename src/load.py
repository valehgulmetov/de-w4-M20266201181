"""İdempotent load: gold Parquet -> DuckDB gold_sensor_day, (sensor, day) açarı ilə upsert."""
import argparse

import duckdb

from config import DATA, DB_PATH, get_logger

log = get_logger("load")
GOLD = DATA / "gold"

DDL = """
CREATE TABLE IF NOT EXISTS gold_sensor_day (
    sensor              VARCHAR  NOT NULL,
    day                 DATE     NOT NULL,
    city                VARCHAR  NOT NULL,
    avg_temp_c          DOUBLE   NOT NULL,
    max_pm25            DOUBLE   NOT NULL,
    hours_pm25_over_35  INTEGER  NOT NULL CHECK (hours_pm25_over_35 BETWEEN 0 AND 24),
    n_readings          INTEGER  NOT NULL,
    loaded_at           TIMESTAMP NOT NULL,
    PRIMARY KEY (sensor, day)
)
"""

UPSERT = """
INSERT INTO gold_sensor_day
SELECT sensor, day, city, avg_temp_c, max_pm25, hours_pm25_over_35, n_readings, now()
FROM read_parquet(?)
ON CONFLICT (sensor, day) DO UPDATE SET
    city               = excluded.city,
    avg_temp_c         = excluded.avg_temp_c,
    max_pm25           = excluded.max_pm25,
    hours_pm25_over_35 = excluded.hours_pm25_over_35,
    n_readings         = excluded.n_readings,
    loaded_at          = excluded.loaded_at
"""


def load(day: str) -> tuple[int, int]:
    src = GOLD / f"date={day}" / "gold.parquet"
    if not src.exists():
        raise FileNotFoundError(f"{src} yoxdur — əvvəl transform işlədin")
    with duckdb.connect(str(DB_PATH)) as con:
        con.execute(DDL)
        before = con.execute("SELECT COUNT(*) FROM gold_sensor_day").fetchall()[0][0]
        con.execute(UPSERT, [str(src)])
        after = con.execute("SELECT COUNT(*) FROM gold_sensor_day").fetchall()[0][0]
        day_rows = con.execute("SELECT COUNT(*) FROM gold_sensor_day WHERE day = ?", [day]).fetchall()[0][0]
    log.info("LOAD date=%s count_before=%d count_after=%d rows_for_day=%d",
             day, before, after, day_rows)
    return before, after


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True)
    load(ap.parse_args().date)

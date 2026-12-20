"""Silver və gold qatlarını göstərir: Parquet sxemi (tiplər), partisiyalar və gold nümunəsi.

python src/show_layers.py --date 2026-11-03
"""
import argparse

import duckdb
import pyarrow.parquet as pq

from config import DATA, SILVER

ap = argparse.ArgumentParser()
ap.add_argument("--date", default="2026-11-03")
day = ap.parse_args().date

f = SILVER / f"date={day}" / "readings.parquet"
print(f"Silver: {f.relative_to(DATA.parent)}")
print(pq.read_schema(f).to_string(show_schema_metadata=False))
parts = sorted(p.parent.name for p in SILVER.glob("date=*/readings.parquet"))
print(f"Silver partisiyaları ({len(parts)}): {', '.join(parts)}")

con = duckdb.connect()
print(con.sql(f"""SELECT day, COUNT(*) AS rows, COUNT(DISTINCT sensor) AS sensors,
                         MIN(ts) AS first_ts, MAX(ts) AS last_ts
                  FROM read_parquet('{(SILVER / '*' / 'readings.parquet').as_posix()}')
                  GROUP BY day ORDER BY day"""))
print(f"Gold ({day}):")
print(con.sql(f"SELECT * FROM read_parquet('{(DATA / 'gold' / f'date={day}' / 'gold.parquet').as_posix()}', hive_partitioning = false) ORDER BY sensor"))

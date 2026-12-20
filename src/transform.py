"""Transform: bronze JSON -> silver Parquet (düzgün tiplər) -> gold (sensor × gün aqreqatı).

silver: data/silver/date=<gün>/readings.parquet
gold:   data/gold/date=<gün>/gold.parquet
"""
import argparse
import json
import time

import pandas as pd

from config import BRONZE, DATA, PM25_LIMIT, SILVER, get_logger

log = get_logger("transform")
GOLD = DATA / "gold"


def read_bronze(day: str) -> pd.DataFrame:
    files = sorted((BRONZE / day).glob("page_*.json"), key=lambda p: int(p.stem.split("_")[1]))
    if not files:
        raise FileNotFoundError(f"bronze/{day} boşdur — əvvəl extract işlədin")
    items = []
    for f in files:
        items.extend(json.loads(f.read_text(encoding="utf-8"))["items"])
    return pd.DataFrame(items)


def to_silver(raw: pd.DataFrame, day: str) -> pd.DataFrame:
    df = raw.astype({"sensor": "string", "city": "string", "temp_c": "float64", "pm25": "float64"})
    df["ts"] = pd.to_datetime(df["ts"], format="%Y-%m-%dT%H:%M:%S")
    df["day"] = df["ts"].dt.date
    before = len(df)
    df = df.drop_duplicates(subset=["sensor", "ts"]).sort_values(["sensor", "ts"]).reset_index(drop=True)
    bad_day = (df["day"].astype(str) != day).sum()
    if bad_day:
        raise ValueError(f"{bad_day} sətir başqa günə aiddir")
    log.info("SILVER date=%s rows=%d duplicates_dropped=%d sensors=%d",
             day, len(df), before - len(df), df["sensor"].nunique())
    return df[["sensor", "city", "ts", "day", "temp_c", "pm25"]]


def to_gold(silver: pd.DataFrame) -> pd.DataFrame:
    g = (silver.assign(over=silver["pm25"] > PM25_LIMIT)
         .groupby(["sensor", "day"], as_index=False)
         .agg(city=("city", "first"),
              avg_temp_c=("temp_c", "mean"),
              max_pm25=("pm25", "max"),
              hours_pm25_over_35=("over", "sum"),
              n_readings=("ts", "count")))
    g["avg_temp_c"] = g["avg_temp_c"].round(2)
    g["hours_pm25_over_35"] = g["hours_pm25_over_35"].astype("int32")
    g["n_readings"] = g["n_readings"].astype("int32")
    return g


def transform(day: str) -> pd.DataFrame:
    t0 = time.perf_counter()
    silver = to_silver(read_bronze(day), day)
    sdir = SILVER / f"date={day}"
    sdir.mkdir(parents=True, exist_ok=True)
    silver.to_parquet(sdir / "readings.parquet", index=False)  # eyni fayl üzərinə yazılır

    gold = to_gold(silver)
    gdir = GOLD / f"date={day}"
    gdir.mkdir(parents=True, exist_ok=True)
    gold.to_parquet(gdir / "gold.parquet", index=False)
    log.info("GOLD date=%s rows=%d sec=%.2f", day, len(gold), time.perf_counter() - t0)
    return gold


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True)
    print(transform(ap.parse_args().date).to_string(index=False))

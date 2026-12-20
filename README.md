# de-w4-M20266201181 — Həftə 4: etibarsız API-dən idempotent pipeline

Fərdi API: `python mock_api_w4.py 20266201181` → şəhər **Gəncə**, 4 sensor, xəta ehtimalı 0.16.

```bash
python -m venv .venv && .venv\Scripts\activate
pip install -r requirements.txt
python mock_api_w4.py 20266201181                              # ayrıca terminalda
python src/explore_api.py --date 2026-11-03                    # 1. API kəşfi
python src/pipeline.py --start 2026-11-01 --end 2026-11-07     # 2–4. extract → transform → load
python src/count_gold.py --date 2026-11-03                     # idempotentlik: COUNT(*)
python src/show_layers.py --date 2026-11-03                    # silver sxemi və gold
python src/log_stats.py                                        # 6. REPORT rəqəmləri (logdan)
python src/extract_tenacity.py --date 2026-11-03               # məsləhət: tenacity
```

Retry parametrləri (müdafiə üçün): `$env:MAX_RETRIES="2"; $env:BACKOFF_BASE="1.0"; $env:BACKOFF_CAP="16"`.
API-nin xəta ehtimalı `mock_api_w4.py`-dəki `FAIL` sətrində dəyişir.

Airflow: `dags/week4_M20266201181.py` (extract → transform → load, `ds`, `retries=3`).

```bash
airflow dags test week4_M20266201181 2026-11-03
airflow backfill create --dag-id week4_M20266201181 --from-date 2026-11-01 --to-date 2026-11-07
```

Qatlar: `data/bronze/<gün>/page_<n>.json` → `data/silver/date=<gün>/readings.parquet` → `data/gold/date=<gün>/gold.parquet` → DuckDB `data/warehouse.duckdb`, cədvəl `gold_sensor_day`.

Log: [logs/pipeline.log](logs/pipeline.log) · Hesabat: [REPORT.md](REPORT.md) · Qərarlar: [DECISIONS.md](DECISIONS.md) · AI: [AI_USAGE.md](AI_USAGE.md) · Ekranlar: `screenshots/`

"""Airflow DAG week4_M20266201181: extract -> transform -> load, hər run öz gününü (ds) emal edir.

Backfill (2026-11-01 – 2026-11-07):
    airflow backfill create --dag-id week4_M20266201181 --from-date 2026-11-01 --to-date 2026-11-07
Bir run-ı UI-sız test:
    airflow dags test week4_M20266201181 2026-11-03
"""
import sys
from datetime import datetime, timedelta
from pathlib import Path

try:  # Airflow 3
    from airflow.sdk import dag, task
except ImportError:  # Airflow 2
    from airflow.decorators import dag, task

SRC = Path(__file__).resolve().parent.parent / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

STUDENT_ID = "M20266201181"

default_args = {
    "owner": STUDENT_ID,
    "retries": 3,                          # task səviyyəsində təkrar (HTTP retry-dan əlavə)
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=5),
}


@dag(
    dag_id=f"week4_{STUDENT_ID}",
    description="Etibarsız API -> bronze JSON -> silver Parquet -> gold DuckDB upsert",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    end_date=datetime(2026, 11, 7),
    catchup=False,             # keçmiş günlər yalnız açıq backfill ilə
    max_active_runs=1,         # DuckDB faylına eyni anda bir yazıcı
    default_args=default_args,
    tags=["week4", STUDENT_ID],
)
def week4_pipeline():
    @task
    def extract(ds=None):
        from extract import extract as run
        return str(run(ds))

    @task
    def transform(bronze_dir: str, ds=None):
        from transform import transform as run
        return len(run(ds))

    @task
    def load(gold_rows: int, ds=None):
        from load import load as run
        before, after = run(ds)
        return {"date": ds, "gold_rows": gold_rows, "count_before": before, "count_after": after}

    load(transform(extract()))


week4_dag = week4_pipeline()

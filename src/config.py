"""Ortaq parametrlər: yollar, API ünvanı, retry parametrləri və logging.

Retry parametrləri mühit dəyişənləri ilə dəyişdirilə bilər (şifahi müdafiə üçün):
    $env:MAX_RETRIES = "2"; $env:BACKOFF_BASE = "1.0"; python src/pipeline.py --date 2026-11-03
"""
import logging
import os
import sys
from pathlib import Path

STUDENT_ID = "M20266201181"
SEED_ID = 20266201181  # mock_api_w4.py ID-ni int() ilə oxuyur (DECISIONS.md, Q0)
DAG_ID = f"week4_{STUDENT_ID}"

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
BRONZE = DATA / "bronze"
SILVER = DATA / "silver"
DB_PATH = DATA / "warehouse.duckdb"
LOG_FILE = ROOT / "logs" / "pipeline.log"

# localhost əvəzinə 127.0.0.1: Windows-da "localhost" əvvəl ::1 (IPv6) yoxlanır, server isə
# yalnız IPv4-də (0.0.0.0) dinləyir -> hər sorğuya ~2 s əlavə olunurdu (DECISIONS.md, Q5)
API_URL = os.getenv("API_URL", "http://127.0.0.1:8000/v1/readings")
PER_PAGE = int(os.getenv("PER_PAGE", "20"))

# Retry / backoff (DECISIONS.md, Q1)
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "6"))        # birinci cəhddən sonra ən çox neçə təkrar
BACKOFF_BASE = float(os.getenv("BACKOFF_BASE", "0.5"))  # saniyə: base * 2**attempt
BACKOFF_CAP = float(os.getenv("BACKOFF_CAP", "16"))     # bir gözləmənin yuxarı həddi
TIMEOUT = (3.05, 10)                                    # (connect, read) saniyə
RETRY_STATUS = {429, 500, 502, 503, 504}

PM25_LIMIT = 35.0


def get_logger(name: str = "pipeline") -> logging.Logger:
    """Həm fayla (logs/pipeline.log), həm ekrana yazan logger."""
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger
    logger.setLevel(logging.INFO)
    LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
    fmt = logging.Formatter("%(asctime)s | %(levelname)-7s | %(name)s | %(message)s")
    fh = logging.FileHandler(LOG_FILE, encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler(sys.stdout)  # PowerShell-də stderr ErrorRecord kimi görünür
    sh.setFormatter(fmt)
    logger.addHandler(fh)
    logger.addHandler(sh)
    logger.propagate = False
    return logger

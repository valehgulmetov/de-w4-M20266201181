# Həftə 4 — Etibarsız API-dən idempotent pipeline · M20266201181

Qrup M656a · API: `python mock_api_w4.py 20266201181` → şəhər **Gəncə**, 4 sensor (`S08-1` … `S08-4`), `FAIL = 0.16`.
Kompüter: Intel Core i5-4590S (4 nüvə), 8 GB RAM, Windows 10 + WSL2 Ubuntu 26.04 (Airflow 3.4.1).
Bütün rəqəmlər [logs/pipeline.log](logs/pipeline.log) faylından `python src/log_stats.py` ilə götürülüb (ekran 10).

## 1. API-nin kəşfi (ekran 01)
- Bir gün = 4 sensor × 24 saat = **96 sətir**; `per_page=20` ilə **5 səhifə** (20, 20, 20, 20, 16). 6-cı səhifə boşdur.
- Görülən status kodları: **200**, **429** (`Retry-After: 2` başlığı ilə), **503**. 100 xam sorğuda: 200 — 82, 429 — 8, 503 — 10.
- Xəta paylanması kodda belədir: `x < FAIL/3` → 429, `x < FAIL` → 503, yəni 429 ≈ 5.3%, 503 ≈ 10.7%.

## 2. Extract (ekran 02, 05)
`src/extract.py`: timeout `(3.05, 10)`; 200 → ok, 429/5xx/şəbəkə xətası → təkrar, digər 4xx → dərhal xəta; full jitter backoff `uniform(0, min(16, 0.5·2^n))`; 429-da `Retry-After + jitter`; səhifələr `iter_pages()` generatoru ilə; xam cavab `data/bronze/<gün>/page_<n>.json` (atomik yazma).

## 3. Transform (ekran 03)
Silver `data/silver/date=<gün>/readings.parquet`: `sensor string, city string, ts timestamp[us], day date32, temp_c double, pm25 double`; 7 gün × 96 sətir, dublikat 0.
Gold: hər sensor və gün üçün `avg_temp_c`, `max_pm25`, `hours_pm25_over_35`.

## 4. İdempotent load (ekran 04)
DuckDB `gold_sensor_day`, `PRIMARY KEY (sensor, day)`, `INSERT … ON CONFLICT (sensor, day) DO UPDATE`.
2026-11-03 iki dəfə ardıcıl yenidən işlədildi: `COUNT(*)` əvvəl **28**, sonra **28**, dublikat (sensor, day) = 0; yalnız `loaded_at` 09:17:42 → 09:18:29 dəyişdi. Logda hər LOAD sətrində `count_before=28 count_after=28`.

## 5. Retry parametrinin dəyişdirilməsi (ekran 05)
- `MAX_RETRIES=0`: 2026-11-04, səhifə 2-də ilk 503 → `GIVEUP`, `RUN_FAILED`, exit code 1; gold dəyişmədi.
- `MAX_RETRIES=6, BACKOFF_BASE=1.0`: səhifə 3-də 429, 429, 503 ardıcıl — 3 təkrardan sonra keçdi (gözləmələr 2.23 s, 3.97 s, 0.81 s), exit 0, `COUNT(*) = 28`.

## 6. Airflow (ekran 06–09)
DAG `week4_M20266201181`: `extract → transform → load`, hər task `ds` ilə öz gününü emal edir, `retries=3`, `retry_delay=30 s` (eksponensial), `max_active_runs=1`, `catchup=False`.
Backfill: `airflow backfill create --dag-id week4_M20266201181 --from-date 2026-11-01 --to-date 2026-11-07`. Nəticə: **7 uğurlu run** (2026-11-01 … 2026-11-07), hər biri ~4 s.
Qeyd: 11-03 və 11-04 üçün əvvəlcə `airflow dags test` ilə run yaratmışdım; backfill mövcud logical date-ləri atlayır, ona görə bu iki gün `--reprocess-behavior completed` ilə yenidən backfill olundu (UI-da Run Type = Backfill).
Windows-da Airflow işləmir (`ModuleNotFoundError: fcntl`), ona görə WSL2 istifadə olundu; kod və log faylı eyni qovluqdadır (`/mnt/c/...`).

## 7. Log statistikası (ekran 10)

| Göstərici | Dəyər |
|---|---|
| Cəmi HTTP sorğu | **115** |
| 200 | 101 (87.8%) |
| 429 | **5** (4.3%) |
| 503 | **9** (7.8%) |
| Təkrar cəhd (RETRY) | **13** |
| İmtina (GIVEUP) | 1 (yalnız `MAX_RETRIES=0` təcrübəsində) |
| Ən uzun gözləmə | **3.97 s** — 2026-11-04, səhifə 3, 429 (Retry-After=2 + jitter 1.97 s) |
| Cəmi gözləmə | 16.3 s |

Sorğular: CLI run-ları (7 günlük ilk yükləmə, idempotentlik və retry təcrübələri), `airflow dags test` (2 run) və 7 backfill run-ı.

## 8. Gold nəticəsi
PM2.5 > 35 olan saat sayı ən çox **8**-dir və üç sensor-gündə təkrarlanır: S08-3 / 2026-11-05 (max 56.7), S08-2 / 2026-11-06 (max 46.9), S08-1 / 2026-11-07 (max 42.5). Bərabərlikdə `max_pm25` ilə sıralayanda həddi ən çox aşan **S08-3, 2026-11-05** (8 saat, max PM2.5 56.7 µg/m³) olur.

## Məsləhətlərdən öyrəndiklərim
- `curl -i`: 429 cavabında `Retry-After: 2` başlığını Python yazmadan gördüm.
- Mock API-nin kodu: xətalar `random.random()` ilə hər sorğuda müstəqil seçilir, data isə `Random(f"{SID}-{day}")` ilə deterministikdir — ona görə təkrar run eyni gold verir.
- tenacity: eyni məntiq 15 sətirlik dekoratorla yazıldı (`src/extract_tenacity.py`), amma `Retry-After`-i nəzərə almaq üçün öz `wait` funksiyamı yazmalı oldum.
- `airflow dags test week4_M20266201181 2026-11-03` bir run-ı UI-sız 21 s-də icra etdi.
- Jitter: minlərlə klient "2 s gözlə" desə, server hər 2 saniyədə bir zirvə yük alır; jitter bu zirvəni zamana yayır.

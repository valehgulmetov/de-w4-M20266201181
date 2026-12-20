# AI istifadəsi

**Alət:** Claude (Anthropic), Claude Code tətbiqi.

**Harada istifadə olunub:**
- Mühitin qurulması (venv, Airflow).
- `src/` kodu: extract (retry, backoff, jitter, Retry-After, generator), transform, upsert load, `log_stats.py`, `extract_tenacity.py`.
- `dags/week4_M20266201181.py` DAG-ı.
- `REPORT.md` və `DECISIONS.md` mətninin qaralaması.
- Ekran görüntülərinin çəkilməsi.

Bütün rəqəmlər bu kompüterdə işlədilən pipeline-ın `logs/pipeline.log` faylından və DuckDB cədvəlindən götürülüb.

**Necə yoxladım:**
- API-ni əvvəl `curl -i` ilə yoxladım: 429 cavabında `Retry-After: 2` başlığı var, gündə 96 sətir = 5 səhifə.
- İdempotentlik: eyni günü iki dəfə işlətdim, `COUNT(*) = 28` və dublikat (sensor, day) = 0 qaldı.
- `MAX_RETRIES=0` ilə pipeline-ın ilk 503-də dayandığını, `MAX_RETRIES=6` ilə keçdiyini gördüm.
- Gold rəqəmlərini silver-dən DuckDB ilə ayrıca hesablayıb müqayisə etdim: 28 sətirin hamısında `max_pm25` və `hours_pm25_over_35` eynidir. `avg_temp_c` 4 sətirdə 0.01 fərqlənir (məs. S08-4, 2026-11-03: orta 10.525 → pandas 10.52, DuckDB 10.53). Səbəb yuvarlaqlaşdırma qaydasıdır: pandas/numpy "half to even", DuckDB `round` "half away from zero" istifadə edir. Gold pandas ilə hesablanır.

**Müdafiədə izah etməli olduğum yerlər:** `get_page()` dövrü (hansı status təkrar olunur, gözləmə necə hesablanır), full jitter-in mənası, `iter_pages()` generatoru və dayanma şərti, `ON CONFLICT … DO UPDATE`, DAG-da `ds`, `retries`, `max_active_runs=1`.

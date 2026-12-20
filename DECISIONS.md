# Qərar jurnalı · M20266201181

## Q0. API-yə hansı ID verilir
- **Seçim:** `python mock_api_w4.py 20266201181`. DAG adı isə tam ID ilə: `week4_M20266201181`.
- **Rədd edilən:** `python mock_api_w4.py M20266201181`.
- **Niyə:** server `SID = int(sys.argv[1])` istifadə edir və "M" ilə `ValueError` verir. 1–3-cü həftələrdə də eyni qayda ilə işlədim. Bu ID ilə: şəhər **Gəncə**, 4 sensor (`S08-1` … `S08-4`), `FAIL = 0.15 + 1/100 = 0.16`.

## Q1. Retry sayı və gecikmə
- **Seçim:** ən çox 6 təkrar (7 cəhd), eksponensial backoff `base = 0.5 s`, `cap = 16 s`, **full jitter**: `wait = uniform(0, min(16, 0.5·2^attempt))`. 429-da `wait = Retry-After + jitter`, yəni `Retry-After` minimumdur. Timeout `(3.05, 10)` saniyə. Təkrar olunan statuslar: 429, 500, 502, 503, 504 və şəbəkə xətaları. Digər 4xx (məs. 404) dərhal xətadır.
- **Rədd edilən:** (a) sabit gecikmə ("2 s gözlə və təkrarla"); (b) jitter-siz eksponensial backoff; (c) 3 təkrar.
- **Niyə:** (a) və (b) minlərlə klient eyni anda xəta alanda hamısı eyni saniyədə geri qayıdır və serveri yenidən boğur (thundering herd). Jitter qayıdışları zamana yayır. (c) Xəta ehtimalı 0.16-dır: 4 cəhddə bir səhifənin tam uğursuzluğu 0.16⁴ ≈ 6.6·10⁻⁴, 7 günlük backfill-də (35 səhifə) ən azı bir imtina ≈ 2.3%. 7 cəhddə bu 0.16⁷ ≈ 2.7·10⁻⁶ olur. Ən pis halda bir səhifə üçün gözləmə < 32 s + 6·2 s (Retry-After), bu Airflow task-ı üçün qəbul ediləndir. Parametrlər mühit dəyişəni ilə dəyişir (`MAX_RETRIES`, `BACKOFF_BASE`, `BACKOFF_CAP`): `MAX_RETRIES=0` ilə pipeline ilk 503-də dayandı (REPORT §5).

## Q2. İdempotentlik üsulu
- **Seçim:** gold cədvəli `gold_sensor_day` DuckDB-dədir, `PRIMARY KEY (sensor, day)`, yükləmə `INSERT … ON CONFLICT (sensor, day) DO UPDATE`. Bronze-da günün köhnə `page_*.json` faylları əvvəl silinir, fayllar `.tmp` + `replace` ilə atomik yazılır. Silver və gold Parquet eyni yola üzərinə yazılır.
- **Rədd edilən:** (a) sadə `INSERT` (append); (b) `DELETE WHERE day = ?` + `INSERT`; (c) bütün cədvəli hər dəfə yenidən qurmaq.
- **Niyə:** (a) ikinci run-da dublikat yaradır, PK ilə isə xəta verir. (b) işləyir, amma iki əmrdir və tranzaksiya olmadan arada cədvəl yarımçıq qalır. (c) backfill-də bir günü yeniləmək üçün bütün tarixi yenidən yükləmək lazım olur. Upsert bir əmrdir, açar səviyyəsində idempotentdir. Sübut: 2026-11-03 iki dəfə yenidən işlədildi, `COUNT(*) = 28` dəyişmədi, yalnız `loaded_at` yeniləndi (ekran 04).

## Q3. Partisiyalama
- **Seçim:** bütün qatlar gün üzrə: `bronze/<gün>/page_<n>.json`, `silver/date=<gün>/readings.parquet`, `gold/date=<gün>/gold.parquet`. Airflow-da bir run = bir gün (`ds`).
- **Rədd edilən:** (a) bütün günlər üçün bir Parquet faylı; (b) sensor üzrə partisiya.
- **Niyə:** API sorğusu gün üzrədir və backfill vahidi gündür, ona görə bir günün təkrar emalı yalnız öz qovluğunu üzərinə yazır, digər günlərə toxunmur. (a) hər run-da bütün faylı oxuyub yazmağı tələb edir. (b) gündə cəmi 24 sətir verərdi: çoxlu kiçik fayl, və bir günün yenilənməsi 4 qovluğa toxunardı. `date=` adı Hive üslubudur: DuckDB `read_parquet('silver/*/…')` ilə onu sütun kimi tanıyır.

## Q4. HTTP retry və Airflow retry
- **Seçim:** iki səviyyə: HTTP səviyyəsində Q1-dəki retry, task səviyyəsində `retries = 3`, `retry_delay = 30 s`, eksponensial. `max_active_runs = 1`.
- **Rədd edilən:** yalnız Airflow retry-ına güvənmək; backfill-də günləri paralel işlətmək.
- **Niyə:** bir 503 üçün bütün task-ı (5 səhifəni) yenidən başlatmaq israfdır, task retry-ı isə uzun kəsintilər üçün ikinci müdafiə xəttidir. DuckDB faylına eyni anda yalnız bir proses yaza bilir, ona görə run-lar ardıcıldır.

## Q5. `localhost` əvəzinə `127.0.0.1`
- **Seçim:** `API_URL = http://127.0.0.1:8000/v1/readings` (mühit dəyişəni ilə dəyişir).
- **Rədd edilən:** `http://localhost:8000`.
- **Niyə:** ilk testdə hər sorğu ~2030 ms çəkdi. Windows-da `localhost` əvvəl `::1` (IPv6) ilə yoxlanır, server isə yalnız IPv4-də (`0.0.0.0`) dinləyir, `requests` ~2 s sonra IPv4-ə keçir. `127.0.0.1` ilə sorğu 10–20 ms-dir.

## Q6. Səhifələmənin dayanma şərti
- **Seçim:** generator `len(items) < per_page` olanda dayanır.
- **Rədd edilən:** boş səhifə gələnə qədər oxumaq.
- **Niyə:** 96 sətir / 20 = 5 səhifə, 5-ci səhifədə 16 sətir var, ona görə 6-cı sorğu lazım deyil. Hər əlavə sorğu daha bir 429/503 riskidir. Sətir sayı 20-yə tam bölünsəydi, sonuncu boş səhifə də düzgün işlənərdi (boş səhifə yazılmır).

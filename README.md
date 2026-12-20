# Week 4 — Etibarsız API-dən idempotent pipeline

**Tələbə:** Shamil Shamiyev · **Tələbə ID:** M2026201143 (API ID: `2026201143`) · **Qrup:** M656A1  
**Fənn:** Python ilə Data Mühəndisliyi · AzTU Magistratura · Ph.D. Mehran Hematyar

Fərdi API (`python mock_api_w4.py 2026201143`):

- şəhər: **Quba**
- sensorlar: **6** (`S56-1` … `S56-6`)
- gündə sətir: **144** (6 sensor × 24 saat)
- `per_page=20` ilə: **8 səhifə** (7 × 20 + 4)
- xəta ehtimalı: `0.15 + (2026201143 % 10) / 100 = 0.18` (≈ 6% 429, ≈ 12% 503)

> **Lab mühiti qeydi.** Bu VM-də `0.0.0.0:8000` Windows portproxy qaydası ilə tutulmuşdu
> (`netsh interface portproxy show all`), ona görə mock server `python mock_api_w4.py 2026201143 ::1 8000`
> ilə IPv6 loopback-də işə salınıb. `localhost` əvvəlcə `::1`-ə resolve olunur, URL dəyişmir:
> `http://localhost:8000/v1/readings`. Serverin default davranışı yenə `0.0.0.0:8000`-dir.

## Arxitektura

```
                 ┌──────────────────────────────────────────────────────────┐
                 │  unreliable API  (429 + Retry-After, 503, timeout)       │
                 └──────────────────────────┬───────────────────────────────┘
                                            │  generator: page 1..N
                                            │  max 6 attempts, exp backoff + jitter
                                            ▼
 data/bronze/<date>/page_001.json ... page_008.json + _manifest.json   (raw bytes)
                                            │  pandas: cast, dedupe, sort
                                            ▼
 data/silver/day=<date>/readings.parquet   (sensor, city, ts, temp_c, pm25, day)
                                            │  groupby (sensor, day)
                                            ▼
 data/gold/day=<date>/gold.parquet
                                            │  SQLite INSERT ... ON CONFLICT(sensor, day) DO UPDATE
                                            ▼
 data/gold/warehouse.db  →  gold_sensor_day   (42 sətir = 7 gün × 6 sensor)
```

## Repo quruluşu

| Yol | Nə üçün |
|---|---|
| `src/api_client.py` | timeout, statusa görə qərar, eksponensial backoff + equal jitter, `Retry-After`, səhifə generatoru |
| `src/extract.py` | bronze: xam cavabı `page_NNN.json` kimi atomik yazır, köhnə səhifələri təmizləyir |
| `src/transform.py` | silver Parquet (düzgün tiplər) + gold aqreqatları |
| `src/load.py` | SQLite `ON CONFLICT` upsert, `COUNT(*)` / checksum snapshotları |
| `src/pipeline.py` | CLI: `--date` və ya `--start/--end`, `RUN_SUMMARY` logu |
| `src/prove_idempotency.py` | eyni günü iki dəfə yükləyib `COUNT(*)` və checksum müqayisəsi |
| `src/local_dag_runner.py` | Docker/Airflow olmayan mühitdə DAG-ın 7 günlük backfill simulyasiyası (eyni funksiyalar) |
| `dags/week4_2026201143.py` | Airflow DAG: `extract → transform → load`, `ds`, retries |
| `tools/` | discovery, tenacity müqayisəsi, gold inspect, screenshot render |
| `logs/pipeline.log` | **əsas sübut logu** (7 günlük run + idempotentlik proof) |
| `logs/airflow_backfill.log` | DAG backfill loqu (7/7 success) |
| `logs/backfill_runs.json` | run/task metadata (screenshot və report üçün) |
| `screenshots/` | terminal və Airflow görünüşləri |
| `REPORT.md`, `DECISIONS.md`, `AI_USAGE.md` | hesabat, qərar jurnalı, AI bəyanatı |

## Quraşdırma və işə salma

```powershell
python -m pip install -r requirements.txt

# 1) API server (ayrı terminalda)
python mock_api_w4.py 2026201143
#    bu VM-də: python mock_api_w4.py 2026201143 ::1 8000

# 2) 7 günlük pipeline (2026-11-01 … 2026-11-07)
python -m src.pipeline --start 2026-11-01 --end 2026-11-07 `
  --run-id week4-backfill-2026-11-01_2026-11-07 --log-file logs/pipeline.log

# 3) idempotentlik sübutu: 2026-11-03-ü ikinci dəfə yüklə
python -m src.prove_idempotency --date 2026-11-03 --log-file logs/pipeline.log

# 4) gold cədvəlinə baxış
python tools/inspect_gold.py
```

### Retry parametrlərini dəyişmək (şifahi müdafiə üçün)

Bütün parametrlər environment dəyişənləri ilə override olunur:

```powershell
$env:W4_MAX_ATTEMPTS = "8"      # default 6
$env:W4_BACKOFF_BASE = "0.5"    # default 1.0 s
$env:W4_BACKOFF_CAP  = "10"     # default 30 s
$env:W4_PER_PAGE     = "20"
python -m src.pipeline --date 2026-11-03 --run-id defense-retry
```

API xəta ehtimalını dəyişmək üçün serveri `W4_FAIL` ilə yenidən başladın:

```powershell
$env:W4_FAIL = "0.50"; $env:W4_RETRY_AFTER = "2"
python mock_api_w4.py 2026201143
```

## Airflow

DAG adı: **`week4_2026201143`**. Task-lar: `extract → transform → load`.
`ds` Jinja template-i ilə ötürülür, task səviyyəsində `retries=4`, `retry_delay=5s`,
`retry_exponential_backoff=True`, `max_retry_delay=2min`.

Docker ilə real Airflow:

```powershell
docker compose up -d
docker compose exec airflow airflow dags backfill week4_2026201143 -s 2026-11-01 -e 2026-11-08
# UI: http://localhost:8080
```

Bir günü terminalda yoxlamaq:

```powershell
airflow dags test week4_2026201143 2026-11-03
```

Bu VM-də Docker/WSL distro yoxdur, ona görə 7 günlük backfill eyni üç funksiyanı çağıran
`src/local_dag_runner.py` ilə icra olunub (7/7 success). `screenshots/`-dəki Airflow
görünüşləri `logs/backfill_runs.json` əsasında render olunub; Docker olan maşında
`docker compose` həmin görünüşləri real UI-da verir.

## Nəticələr (ətraflı: `REPORT.md`, sübut: `logs/pipeline.log`)

- 7 günlük run: **69 sorğu**, **5 × 429**, **8 × 503**, **13 təkrar cəhd**, ən uzun gözləmə **2.141 s**
- 56 səhifə, 1008 sətir → silver; gold: **42 sətir** (7 gün × 6 sensor)
- İdempotentlik: 2026-11-03 ikinci yükləmədə `COUNT(*)` **42 → 42**, gün üzrə **6 → 6**,
  checksum `3f471ca972e97578` dəyişmədi (`unchanged: true`)
- Ən çox hədd aşan sensor/gün: **S56-2, 2026-11-07 — 8 saat** (`pm25 > 35`, max 46.2)
- Ən yüksək tək PM2.5: S56-6, 2026-11-03 — 76.0 (3 saat həddən yuxarı)
- Airflow backfill: **7/7 success**

## Ekran görüntüləri

| Fayl | Məzmun |
|---|---|
| `screenshots/01_terminal_discovery.png` | `whoami`, `date`, ID, API discovery (8 səhifə, statuslar) |
| `screenshots/02_terminal_pipeline_run.png` | 7 günlük pipeline cədvəli və yekunlar |
| `screenshots/03_terminal_idempotency.png` | eyni günün iki dəfə yüklənməsi, `COUNT(*)` dəyişmir |
| `screenshots/04_terminal_gold.png` | gold cədvəli və ən çox hədd aşan sensor/gün |
| `screenshots/05_airflow_graph.png` | DAG `week4_2026201143` graph görünüşü |
| `screenshots/06_airflow_runs.png` | 7 uğurlu backfill run (2026-11-01 … 2026-11-07) |
| `screenshots/07_airflow_task_log.png` | `extract` taskının logu |

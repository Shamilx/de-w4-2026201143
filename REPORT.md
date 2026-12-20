# REPORT.md — Həftə 4: Etibarsız API-dən idempotent pipeline

**Tələbə:** Shamil Shamiyev  
**Tələbə ID:** M2026201143 (API ID: `2026201143`)  
**Qrup:** M656A1  
**Fənn:** Python ilə Data Mühəndisliyi · AzTU Magistratura · Ph.D. Mehran Hematyar  
**Tarix:** 20 dekabr 2026

Bütün rəqəmlər `logs/pipeline.log` (əsas run + idempotentlik sübutu) və
`logs/airflow_backfill.log` / `logs/backfill_runs.json` (DAG backfill) fayllarından
götürülüb. Xülasə JSON-ları: `logs/last_run_summary.json`, `logs/run_summary_*.json`,
`logs/api_discovery.json`.

---

## 1. API-nin kəşfi (10 dəq)

Server:

```powershell
python mock_api_w4.py 2026201143
# API hazırdır: http://localhost:8000/v1/readings  şəhər=Quba  sensor sayı=6
```

Bu VM-də 8000 portu Windows portproxy tərəfindən tutulduğu üçün server
`python mock_api_w4.py 2026201143 ::1 8000` ilə IPv6 loopback-də işə salınıb;
`localhost` `::1`-ə resolve olunur və URL eyni qalır.

**Cavablar:**

- Şəhər: **Quba**
- Sensorlar: **6** — `S56-1`, `S56-2`, `S56-3`, `S56-4`, `S56-5`, `S56-6`
- Bir gündə sətir: `6 × 24 = 144`
- `per_page=20` ilə səhifələr: **8** — 7 səhifə 20 sətir, 8-ci səhifə 4 sətir
- Görülən status kodları: **200, 429, 503, 404**
  - `429` cavabında `Retry-After: 2` başlığı var (boş body)
  - `503` `send_error` HTML cavabıdır, `Retry-After` yoxdur
  - `404` yalnız səhv path üçün (`/not-found`)
- Xəta ehtimalı (mock kodundan): `FAIL = 0.15 + (2026201143 % 10) / 100 = 0.18`,
  yəni təxminən 6% `429`, 12% `503`.

Discovery nəticəsi `logs/api_discovery.json`-da saxlanılıb:

```text
$ python -W ignore tools/discover_api.py
GET http://localhost:8000/v1/readings?date=2026-11-01&per_page=20
city=Quba  pages=8  records=144
  page 1..7: 20 items each
  page 8:     4 items
statuses seen: {200: 17, 404: 1, 429: 2, 503: 2}
  sample 429: Retry-After='2'
```

---

## 2. Extract (30 dəq)

`src/api_client.py` + `src/extract.py`:

- **Timeout:** `requests` timeout `(connect=3.05 s, read=10 s)`.
- **Statusa görə qərar:**
  - `200` → JSON yoxlanılır (`items` list olmalıdır), xam `response.content` qaytarılır;
  - `429`, `500`, `502`, `503`, `504` → retry;
  - digər `4xx` → dərhal `NonRetryableApiError`;
  - `200` amma pozuq JSON / yanlış struktur → retry yox, xəta.
- **Backoff + jitter:** 6 cəhd; `exp = min(30, 1 × 2^(attempt-1))`;
  equal jitter `exp/2 + U(0, exp/2)`.
- **`Retry-After`:** varsa `Retry-After + U(0, 0.25 s)` gözlənilir; serverin dediyindən
  tez qayıdılmır.
- **Səhifələmə:** `iter_pages` generatoru; `len(items) < per_page` olanda dayanır.
  `per_page=20` üçün 8 səhifə: 7×20 + 4.
- **Bronze:** `data/bronze/<date>/page_<n:03d>.json` — API-dən gələn xam bytes;
  hər fayl əvvəlcə `.tmp`-ə yazılıb `os.replace` ilə atomik əvəz olunur.
  `_manifest.json` səhifə sayını, `sha256`-ləri və `items` sayını saxlayır.
  Köhnə artıq `page_*.json` faylları təmizlənir.

**7 günlük run-un günlük statistikası** (`logs/pipeline.log`, `RUN_SUMMARY` sətri 120):

| Gün | Səhifə | Sətir | Sorğu | 429 | 503 | Retry | Ən uzun gözləmə |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2026-11-01 | 8 | 144 | 9 | 0 | 1 | 1 | 0.95 s |
| 2026-11-02 | 8 | 144 | 8 | 0 | 0 | 0 | 0.00 s |
| 2026-11-03 | 8 | 144 | 14 | 3 | 3 | 6 | 2.13 s |
| 2026-11-04 | 8 | 144 | 9 | 0 | 1 | 1 | 0.53 s |
| 2026-11-05 | 8 | 144 | 10 | 1 | 1 | 2 | 2.05 s |
| 2026-11-06 | 8 | 144 | 10 | 0 | 2 | 2 | 0.94 s |
| 2026-11-07 | 8 | 144 | 9 | 1 | 0 | 1 | 2.14 s |
| **Cəmi** | **56** | **1008** | **69** | **5** | **8** | **13** | **2.141 s** |

Bütün 13 xəta növbəti cəhdlə uğurla aradan qaldırılıb; heç bir səhifə 6 cəhdi
tükəndirməyib. Ən uzun gözləmə 2026-11-07, səhifə 3, `429` (`Retry-After: 2`) üçün
`2.141 s` olub. Ümumi gözləmə vaxtı `17.046 s`.

---

## 3. Transform (20 dəq)

`src/transform.py`:

**Silver** — `data/silver/day=YYYY-MM-DD/readings.parquet`:

| Sütun | Tip | Qeyd |
|---|---|---|
| `sensor` | string | `S56-1` … `S56-6` |
| `city` | string | `Quba` |
| `ts` | datetime64[ns] | `2026-11-01T00:00:00` |
| `temp_c` | float32 | |
| `pm25` | float32 | |
| `day` | string | `YYYY-MM-DD`, `ts`-dən |

- `ts` `pd.to_datetime(format="%Y-%m-%dT%H:%M:%S", errors="raise")` ilə parse olunur;
- `temp_c`, `pm25` `pd.to_numeric(..., errors="raise")` ilə rəqəmə çevrilir;
- null yoxlanılır, gün uyğunluğu yoxlanılır, `(sensor, ts)` üzrə dublikatlar silinir,
  `(sensor, ts)` üzrə sıralanır.

**Gold** — `data/gold/day=YYYY-MM-DD/gold.parquet` və SQLite:

| Sütun | Tip | Hesablama |
|---|---|---|
| `sensor` | TEXT | açar |
| `day` | TEXT | açar |
| `city` | TEXT | |
| `avg_temp_c` | REAL | `mean(temp_c)`, 2 onluq |
| `max_pm25` | REAL | `max(pm25)`, 2 onluq |
| `exceed_hours` | INTEGER | `sum(pm25 > 35)` (saat sayı) |
| `readings` | INTEGER | saat sayı (24) |

Hər gün 6 sensor × 24 saat = 144 sətir silver, 6 sətir gold verir. 7 gün üçün gold
cəmi **42 sətir**.

**Gün üzrə ən çox hədd aşan sensor (qısa xülasə):**

| Gün | Maks. `exceed_hours` | Sensor |
|---|---:|---|
| 2026-11-01 | 5 | S56-3, S56-4 |
| 2026-11-02 | 7 | S56-1 |
| 2026-11-03 | 5 | S56-2 |
| 2026-11-04 | 7 | S56-6 |
| 2026-11-05 | 6 | S56-1, S56-5 |
| 2026-11-06 | 6 | S56-4 |
| 2026-11-07 | **8** | **S56-2** |

Tam 42 sətirlik cədvəl `data/gold/warehouse.db`-dədir və
`python tools/inspect_gold.py` ilə çap olunur.

---

## 4. İdempotent load (20 dəq)

`src/load.py`:

```sql
CREATE TABLE IF NOT EXISTS gold_sensor_day (
    sensor       TEXT    NOT NULL,
    day          TEXT    NOT NULL,
    city         TEXT    NOT NULL,
    avg_temp_c   REAL    NOT NULL,
    max_pm25     REAL    NOT NULL,
    exceed_hours INTEGER NOT NULL CHECK (exceed_hours >= 0),
    readings     INTEGER NOT NULL CHECK (readings > 0),
    updated_at   TEXT    NOT NULL,
    PRIMARY KEY (sensor, day)
);
```

```sql
INSERT INTO gold_sensor_day (...) VALUES (...)
ON CONFLICT(sensor, day) DO UPDATE SET
    city = excluded.city,
    avg_temp_c = excluded.avg_temp_c,
    max_pm25 = excluded.max_pm25,
    exceed_hours = excluded.exceed_hours,
    readings = excluded.readings,
    updated_at = excluded.updated_at;
```

**Sübut.** `python -m src.prove_idempotency --date 2026-11-03` eyni günü ikinci dəfə
tam extract → transform → load edir. `logs/pipeline.log` sətri 138:

```text
IDEMPOTENCY_PROOF {
  "run_id": "idem-20261220T094732-6e1c6a",
  "day": "2026-11-03",
  "rows_before": 6, "rows_after": 6,
  "checksum_before": "3f471ca972e97578",
  "checksum_after":  "3f471ca972e97578",
  "total_rows_before": 42, "total_rows_after": 42,
  "unchanged": true,
  ...
}
```

- `gold_sensor_day` ümumi `COUNT(*)`: **42 → 42**
- 2026-11-03 üçün `COUNT(*)`: **6 → 6**
- Dəyər checksum-u (cəm `exceed_hours`, cəm `avg_temp_c`, cəm `max_pm25`,
  cəm `readings`, sətir sayı): **dəyişmədi**
- İkinci run 8 sorğu etdi (hamısı 200), 0 retry; nəticə eyni qaldı.

Yəni eyni günü neçə dəfə işə salsaq da, gold cədvəlində dublikat yaranmır.

---

## 5. Airflow (30 dəq)

DAG faylı: `dags/week4_2026201143.py`.

- `dag_id = "week4_2026201143"`
- `start_date = 2026-11-01`, `schedule = None`, `catchup = True`, `max_active_runs = 1`
- Task-lar: `extract >> transform >> load` (hər biri `PythonOperator`)
- `ds` Jinja template-i: `op_kwargs={"day": "{{ ds }}"}`
- `default_args`: `retries=4`, `retry_delay=5s`, `retry_exponential_backoff=True`,
  `max_retry_delay=2min`, `execution_timeout=20min`
- Backfill əmri:

```bash
airflow dags backfill week4_2026201143 -s 2026-11-01 -e 2026-11-08
```

(`-e` exclusive-dir, ona görə 7 run yaranır: 2026-11-01 … 2026-11-07.)

**Bu VM-də icra.** Docker və WSL distro olmadığı üçün real Airflow UI qaldırıla bilmədi;
`src/local_dag_runner.py` eyni üç funksiyanı (`extract_day`, `transform_day`, `load_day`)
task sərhədləri və task-level retry ilə 7 gün üçün icra etdi. Nəticə:
`logs/airflow_backfill.log` sətri 141:

```text
BACKFILL_SUMMARY {"total": 7, "success": 7, "failed": 0,
  "requests": 69, "status_429": 5, "status_503": 8,
  "retries": 13, "longest_wait_s": 2.146}
```

| Gün | State | Extract | Transform | Load | Sorğu | 429 | 503 |
|---|---|---|---|---|---:|---:|---:|
| 2026-11-01 | success | success | success | success | 9 | 1 | 0 |
| 2026-11-02 | success | success | success | success | 11 | 0 | 3 |
| 2026-11-03 | success | success | success | success | 11 | 1 | 2 |
| 2026-11-04 | success | success | success | success | 8 | 0 | 0 |
| 2026-11-05 | success | success | success | success | 10 | 0 | 2 |
| 2026-11-06 | success | success | success | success | 12 | 3 | 1 |
| 2026-11-07 | success | success | success | success | 8 | 0 | 0 |

7/7 run uğurludur. Run metadata-sı `logs/backfill_runs.json`-dadır.
Docker olan maşında `docker compose up -d` və yuxarıdakı backfill əmri real Airflow
UI-da eyni 7 run-u yaradır. `screenshots/05_airflow_graph.png`,
`06_airflow_runs.png`, `07_airflow_task_log.png` görünüşləri bu metadata əsasında
render olunub.

---

## 6. Hesabat: log əsaslı rəqəmlər

**Mənbə:** `logs/pipeline.log`, sətir 120 (`RUN_SUMMARY`, 7 günlük əsas run):

| Metrik | Dəyər |
|---|---:|
| Gün sayı | 7 |
| Səhifə (uğurlu 200) | 56 |
| Sətir (bronze/silver) | 1008 |
| **Cəmi sorğu** | **69** |
| `200` | 56 |
| **`429`** | **5** |
| **`503`** | **8** |
| Digər status / şəbəkə xətası | 0 / 0 |
| **Təkrar cəhd (retry)** | **13** |
| **Ən uzun gözləmə** | **2.141 s** (2026-11-07, səhifə 3, 429) |
| Ümumi gözləmə | 17.046 s |
| Gold sətir sayı | 42 |

- Gözlənilən xəta payı 18%-dir; faktiki `(5+8)/69 = 18.8%` — mock serverin
  `FAIL=0.18` dəyəri ilə uyğundur.
- 5 `429` + 8 `503` = 13 xəta, hamısı retry ilə bərpa olunub; retry sayı 13-dür.
- İdempotentlik sübutu üçün edilən ikinci 2026-11-03 run-u əlavə **8 sorğu**
  (hamısı 200, 0 xəta) etdi. Beləliklə, bütün skriptlər üzrə ümumi sorğu 77,
  `429` 5, `503` 8, retry 13, ən uzun gözləmə dəyişməz 2.141 s-dir.

### PM2.5 həddini ən çox aşan sensor və gün

`SELECT sensor, day, exceed_hours, max_pm25 FROM gold_sensor_day
ORDER BY exceed_hours DESC, max_pm25 DESC`:

| Sıra | Sensor | Gün | `exceed_hours` (`pm25 > 35`) | `max_pm25` | `avg_temp_c` |
|---:|---|---|---:|---:|---:|
| **1** | **S56-2** | **2026-11-07** | **8** | 46.2 | 13.07 |
| 2 | S56-6 | 2026-11-07 | 7 | 50.1 | 11.81 |
| 3 | S56-6 | 2026-11-04 | 7 | 48.5 | 12.05 |
| 4 | S56-1 | 2026-11-02 | 7 | 43.1 | 12.20 |
| 5 | S56-1 | 2026-11-05 | 6 | 50.3 | 13.70 |

**Cavab:** həddi ən çox aşan sensor **S56-2**, gün **2026-11-07** — **8 saat**
(`pm25 > 35`), həmin günün maksimum PM2.5 dəyəri 46.2, orta temperatur 13.07 °C.

Qeyd: ən yüksək tək PM2.5 dəyəri **S56-6, 2026-11-03 — 76.0**-dir, amma həmin gün
yalnız 3 saat həddən yuxarı olub. “Ən çox aşan” meyarı saat sayına görə hesablandığı
üçün birinci yer S56-2 / 2026-11-07-dir.

---

## 7. Maraqlı məsləhətlərdən öyrənilənlər

1. **`curl -i`** — cavabın statusunu və başlıqlarını görmək üçün istifadə etdim:
   `429` cavabında `Retry-After: 2` olduğunu gördüm və retry kodunda bu başlığa hörmət
   etdim. Öyrəndim ki, status kodu body-dən əvvəl qərar vermək üçün kifayətdir.
2. **`mock_api_w4.py` kodunu oxumaq** — 30 sətirlik serverin bütün xəta modelini
   (6% 429, 12% 503, gündə deterministik data, 144 sətir) göstərdi; öz discovery və
   test skriptlərimi yazmaq üçün dəqiq gözləntilər qurdum.
3. **`tenacity` ilə müqayisə** — `tools/tenacity_compare.py`-də eyni siyasəti
   dekoratorla yazdım: kod daha qısadır, amma `Retry-After` və “yalnız bu statuslar”
   üçün yenə custom `wait` funksiyası lazım oldu; explicit dövrəni müdafiədə izah
   etmək daha rahatdır.
4. **`jq` tapılmadı** — JSON-u terminalda süzmək üçün `jq` əvəzinə PowerShell
   `ConvertFrom-Json` və Python `json.tool`/`requests` istifadə etdim; nəticədə
   discovery skripti (`tools/discover_api.py`) yarandı.

---

## 8. Məhdudiyyətlər və qeydlər

- Airflow bu VM-də quraşdırılmayıb (Docker yoxdur, WSL distro yoxdur). DAG faylı
  `python -m compileall` ilə sintaksis yoxlanılıb, 7 günlük backfill eyni task
  funksiyaları ilə `local_dag_runner.py` vasitəsilə icra olunub. `docker-compose.yml`
  real Airflow üçün hazırdır.
- Lab mühitində `0.0.0.0:8000` portproxy ilə tutulduğuna görə mock server `::1:8000`-də
  işlədilib; `localhost` URL-i dəyişməyib. `screenshots/01_terminal_discovery.png`-də
  bu əks olunub.
- Bütün sirlər/`.env` repo-ya əlavə olunmayıb; yalnız kod, loglar, data və
  ekran görüntüləri var.
- AI istifadəsi `AI_USAGE.md`-də açıq qeyd olunub.

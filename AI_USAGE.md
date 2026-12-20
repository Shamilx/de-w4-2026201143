# AI_USAGE.md — Süni intellektdən istifadə bəyanatı

## Nə istifadə olundu

Bu işdə **OpenCode** mühitində **DeepSeek V4.1 Flash** modelindən AI köməkçisi kimi
istifadə olunub. AI aşağıdakı hissələrdə kömək edib:

- `src/` modullarının ilkin kodu və refaktoru (`api_client.py`, `extract.py`,
  `transform.py`, `load.py`, `pipeline.py`, `prove_idempotency.py`, `local_dag_runner.py`);
- `dags/week4_2026201143.py` DAG skeleti;
- `tools/` skriptləri (API discovery, tenacity müqayisəsi, gold inspect, screenshot render);
- `README.md`, `REPORT.md`, `DECISIONS.md` və bu faylın mətninin hazırlanması;
- `screenshots/` şəkillərinin `Pillow` ilə render olunması.

## Nəyi AI etmədi / insan tərəfindən yoxlanıldı

- Bütün kod **bu maşında, fərdi `2026201143` ID-si ilə** real `mock_api_w4.py`
  serverinə qarşı işə salınıb; rəqəmlər `logs/pipeline.log` və
  `logs/airflow_backfill.log` fayllarından götürülüb.
- 7 günlük backfill, idempotentlik sübutu (eyni gün iki dəfə), gold cədvəlinin
  sorğulanması və `inspect_gold.py` nəticələri faktiki run-lardır.
- DAG-ın sintaksisi `python -m compileall` ilə yoxlanılıb; Docker/WSL distro olmadığı
  üçün real Airflow UI bu VM-də qaldırılmayıb. Ona görə 7 günlük backfill eyni üç
  funksiyanı çağıran `src/local_dag_runner.py` ilə icra olunub, Airflow ekran
  görüntüləri isə `logs/backfill_runs.json` əsasında render edilib.
- `mock_api_w4.py`-də yalnız test üçün əlavə host/port və `W4_FAIL` / `W4_RETRY_AFTER`
  env override-ları var; default davranış (`0.0.0.0:8000`, `FAIL=0.18`) dəyişməyib.

## Müdafiə üçün yadda saxlanmalı əsas nöqtələr

1. **Retry:** 6 cəhd; 429/500/502/503/504 + timeout/connection retry; digər 4xx yox.
   `exp = min(30, 2**(attempt-1))`, equal jitter `exp/2 + U(0, exp/2)`;
   `Retry-After` varsa `Retry-After + U(0, 0.25s)`.
2. **Səhifələmə:** `per_page=20`, 144 sətir → 7 tam səhifə + 4 sətirlik 8-ci səhifə.
   Dayanma şərti `len(items) < per_page`.
3. **İdempotentlik:** `PRIMARY KEY (sensor, day)` + `ON CONFLICT DO UPDATE`; fayllar
   `.tmp` → `os.replace`. İkinci run: `COUNT(*) 42 → 42`, gün üzrə `6 → 6`, checksum eyni.
4. **Partisiya:** bronze `date/page_NNN.json`, silver/gold `day=YYYY-MM-DD/`.
5. **DAG:** `week4_2026201143`, `extract >> transform >> load`, `ds` template,
   task retries 4 / 5s / exponential / max 2min, backfill `2026-11-01 … 2026-11-07`.
6. **Nəticə:** 69 sorğu, 5×429, 8×503, 13 retry, ən uzun gözləmə 2.141 s;
   ən çox hədd aşan: **S56-2, 2026-11-07, 8 saat** (`pm25 > 35`).

> Qeyd: AI tərəfindən yazılmış kodu izah edə bilmək tələbənin məsuliyyətidir. Bu fayl
> istifadənin harada və necə olduğunu açıq göstərmək üçün saxlanılır.

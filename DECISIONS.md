# DECISIONS.md — Qərar jurnalı

Hər qərarda: kontekst, seçim, rədd edilən alternativ(lər) və səbəb.

---

## 1. Retry siyasəti: 6 cəhd, eksponensial backoff + equal jitter, `Retry-After`-a hörmət

**Kontekst.** API təsadüfi olaraq 429 (`Retry-After: 2`) və 503 qaytarır; şəbəkə/timeout
xətaları da mümkündür. Bir səhifə 200 alana qədər yenidən sorğulanmalıdır.

**Qərar.** `src/api_client.py`:

- 429, 500, 502, 503, 504, `Timeout`, `ConnectionError` → retry;
- digər 4xx (400/404 və s.) və 200 gələndə pozulmuş JSON → **retry yox**, dərhal xəta;
- maksimum **6 cəhd** (5 retry), `base=1 s`, `cap=30 s`;
- gözləmə: `exp = min(30, 1 * 2**attempt)` və **equal jitter**:
  `exp/2 + U(0, exp/2)`;
- `Retry-After` varsa: `Retry-After + U(0, 0.25 s)` — yəni serverin tələb etdiyi vaxtdan
  **heç vaxt tez qayıtmırıq**, kiçik jitter klientləri bir anda oyanmaqdan saxlayır;
- timeout: `(connect=3.05 s, read=10 s)`.

**Rədd edilən alternativlər.**

- *Sabit 2 s gözləmə ilə 5 cəhd.* Rədd etdim: 503 zamanı boş yerə 2 s gözləyirik, 429
  zamanı isə `Retry-After`-dan asılı olmadan sabit qalır; bütün klientlər eyni fazada
  qayıdır (thundering herd).
- *Sonsuz / çox böyük retry.* Rədd etdim: bir səhifə əlçatmaz olanda task əbədi ilişib
  qalır, Airflow run-ı heç vaxt bitmir. 6 cəhd 18% xəta ehtimalı üçün kifayətdir:
  eyni səhifənin 6 dəfə ardıcıl uğursuz olma ehtimalı ≈ `0.18^6 ≈ 3.4×10^-5`.
- *Yalnız status koduna baxıb `Retry-After`-ı ignore etmək.* Rədd etdim: 429 serverin
  açıq göstərişidir; ona əməl etməmək rate limit-i daha da gücləndirir.
- *`urllib3.Retry` / `tenacity`-ni birbaşa pipeline-a qoşmaq.* `tenacity` versiyasını
  `tools/tenacity_compare.py`-də yazıb müqayisə etdim; işləyir, amma `Retry-After` və
  “yalnız bu statuslar” qaydası yenə custom funksiya tələb edir. Şifahi müdafiədə hər
  sətri izah etmək üçün explicit dövrəni saxladım.

**Parametrlər override olunur:** `W4_MAX_ATTEMPTS`, `W4_BACKOFF_BASE`, `W4_BACKOFF_CAP`.

---

## 2. İdempotentlik: `(sensor, day)` üzrə SQLite `ON CONFLICT DO UPDATE` + atomik fayl yazıları

**Kontekst.** Eyni gün yenidən işə salındıqda (retry, backfill təkrarı, əl ilə rerun)
gold cədvəlində dublikat olmamalıdır; `COUNT(*)` dəyişməməlidir.

**Qərar.**

- `gold_sensor_day` cədvəlinin `PRIMARY KEY (sensor, day)`.
- Yükləmə: `INSERT INTO gold_sensor_day ... ON CONFLICT(sensor, day) DO UPDATE SET ...`
  (`src/load.py`). Yəni mövcud sətir yenilənir, yeni sətir əlavə olunmur.
- Bronze səhifələri və silver/gold Parquet faylları əvvəlcə `.tmp`-ə yazılır, sonra
  `os.replace` ilə atomik əvəz olunur. Köhnə artıq `page_*.json` faylları extract-dən
  sonra silinir.
- Sübut: `src/prove_idempotency.py` eyni günü ikinci dəfə tam çalışdırır və həm gün
  üzrə, həm də ümumi `COUNT(*)`-u və dəyər checksum-unu müqayisə edir.
  `logs/pipeline.log`-da `IDEMPOTENCY_PROOF`: `rows_before=6`, `rows_after=6`,
  `total_rows_before=42`, `total_rows_after=42`, checksum `3f471ca972e97578` hər iki
  tərəfdə eyni, `unchanged=true`.

**Rədd edilən alternativlər.**

- *Adi `INSERT` (append-only).* Rədd etdim: ikinci run 6 sətir əlavə edir, `COUNT(*)`
  48 olur, gold yanlış olur.
- *`DELETE FROM gold WHERE day=?` sonra `INSERT`.* Rədd etdim: iki əməliyyat arasında
  cədvəldə həmin gün üçün heç bir sətir görünmür; proses yarıda kəsilərsə data itir.
  `ON CONFLICT` bir əməliyyatdır və mövcud sətri yerində yeniləyir.
- *`INSERT OR REPLACE`.* Rədd etdim: SQLite-də bu, əslində `DELETE + INSERT`-dir;
  trigger/foreign key və ya əlavə sütunlar üçün gözlənilməz davranış yarada bilər.
  `ON CONFLICT DO UPDATE` niyyəti açıq ifadə edir.
- *Yalnız fayl səviyyəsində “üstünə yazmaq”.* Rədd etdim: gold-un əsas istehlakçısı
  SQL cədvəlidir; faylın üstünə yazmaq cədvəldəki köhnə sətri yeniləmir.

---

## 3. Partisiyalama: gün üzrə (`day=YYYY-MM-DD`) və səhifə üzrə

**Qərar.**

- Bronze: `data/bronze/<YYYY-MM-DD>/page_001.json … page_008.json` + `_manifest.json`
  (hər faylın `sha256`, `bytes`, `items` sayı).
- Silver: `data/silver/day=YYYY-MM-DD/readings.parquet` (Hive-style partition).
- Gold fayl: `data/gold/day=YYYY-MM-DD/gold.parquet`; SQL cədvəli ayrıca
  `data/gold/warehouse.db`.
- `warehouse.db`-də `idx_gold_sensor_day_day` indeksi gün üzrə sorğuları sürətləndirir.

**Səbəb.** Backfill gün-gün gedir; bir günü təkrar emal etmək üçün yalnız həmin günün
fayllarını oxuyub yazmaq lazımdır. Səhifə səviyyəsi bronze-da API-nin səhifələmə
strukturunu qoruyur və yarımçıq extract-i diaqnoz etməyi asanlaşdırır.

**Rədd edilən alternativlər.**

- *Bir böyük `bronze/all.json` və ya tək `silver.parquet`.* Rədd etdim: hər gün üçün
  bütün faylı yenidən yazmaq lazım gəlir; extract yarıda kəsiləndə hansı səhifənin
  gəldiyi bilinmir; paralel/artımlı emal çətinləşir.
- *Sensor üzrə partisiya (`sensor=S56-1/`).* Rədd etdim: 6 sensor × 7 gün = 42 kiçik
  fayl, metadata yükü artır; əsas sorğu “gün üzrə bütün sensorlar” olduğu üçün gün
  partisiyası daha uyğundur.
- *Aylıq partisiya.* Rədd etdim: backfill dəqiqliyi azalır (bir günü yeniləmək üçün
  bütün ayı yenidən yazmalı oluruq).

---

## 4. Xam cavabın saxlanması: bronze-da dəyişdirilməmiş bytes

**Qərar.** `extract.py` `response.content`-i olduğu kimi `page_NNN.json`-a yazır;
transform yalnız bronze-dan oxuyur, API-yə bir daha müraciət etmir.

**Səbəb.** Audit və replay: transform-da səhv tapsaq, API-ni yenidən narahat etmədən
bronze-dan yenidən qurmaq mümkündür. `_manifest.json` səhifələrin hash-lərini saxlayır.

**Rədd edilən alternativ.** *API-dən birbaşa Parquet-ə yazmaq.* Rədd etdim: xam cavab
itir, schema dəyişəndə və ya transform xətasında mənbəni yenidən əldə etmək lazım olur.

---

## 5. Səhifələmənin dayanma şərti: `len(items) < per_page`

**Qərar.** `iter_pages` generatoru növbəti səhifəni yalnız əvvəlki səhifə tam
(`len(items) == per_page`) olduqda istəyir; qısa və ya boş səhifə kolleksiyanın sonu
deməkdir.

**Rədd edilən alternativlər.**

- *Sabit 8 səhifə.* Rədd etdim: sensor sayı və ya `per_page` dəyişəndə sınar; API
  müqaviləsi səhifə sayını təmin etmir.
- *Boş səhifə gələnə qədər davam etmək.* Rədd etdim: 144 sətir 20-yə tam bölünmür, son
  səhifə 4 sətirdir; boş səhifəni gözləmək əlavə sorğu və xəta riski deməkdir.

---

## 6. Airflow: iki qat retry (API daxilində 6 cəhd + task səviyyəsində 4 retry)

**Qərar.** `dags/week4_2026201143.py`:

- `retries=4`, `retry_delay=5 s`, `retry_exponential_backoff=True`, `max_retry_delay=2 min`;
- `schedule=None`, `catchup=True`, `max_active_runs=1`; backfill `-s 2026-11-01 -e 2026-11-08`;
- hər task `ds`-i `op_kwargs={"day": "{{ ds }}"}` ilə alır;
- task-lar eyni `src` funksiyalarını çağırır (CLI ilə tək kod bazası).

**Səbəb.** API səviyyəsindəki retry qısa transient xətaları (429/503) task-ı ümumiyyətlə
narahat etmədən həll edir. Task səviyyəsindəki retry isə disk/DB/import kimi digər
gözlənilməz xətalar üçün ikinci müdafiə xəttidir.

**Rədd edilən alternativlər.**

- *Yalnız task retry.* Rədd etdim: bir 503 bütün günün extract-ını yenidən başladar,
  artıq yüklənmiş səhifələr boşa gedər.
- *Yalnız API retry.* Rədd etdim: müvəqqəti fayl sistemi və ya DB kilidi xətası task-ı
  dərhal failed edər.
- *`schedule="@daily"` ilə avtomatik gündəlik run.* Rədd etdim: tapşırıq konkret tarix
  aralığı üçün backfill tələb edir; `schedule=None` run-ları yalnız açıq backfill/trigger
  ilə yaradır və müdafiə zamanı nəticə təkrarolunandır.

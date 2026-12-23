<div dir="rtl" lang="fa">

> آخرین مرحله روی شاخهٔ `perf/dedup-long-docs` در [گزارش بهینه‌سازی مقاله‌های بلند](DEDUP_LONG_DOCS.md) ثبت شده است. ۱۴۱ تست و آزمون آفلاین ۱۰ هزار صفحه گذشت. قدم بعدی پایلوت محدود روی VPS است. بخش‌های پایین سوابق مراحل قبلی‌اند.

# تحویل Sarchu · هم‌ارزی کامل کش خزنده و بنچمارک ۸۱٬۷۲۲ رکوردی (`fix/dedup-parity`)

**نقطهٔ ادامه** · شاخهٔ `fix/dedup-parity` بر پایهٔ `test/dedup-review-1` در کامیت `f4cd8e6` ([گزارش بازبینی کش](DEDUP_REVIEW-f1671c0.md)) ساخته شده است. **هیچ ادغام (`merge`)، استقرار یا خزش زندهٔ گسترده‌ای انجام نشده است** و فایل‌های دادهٔ بازیابی‌شده (`data/qa/bench/` و پیوست ZIP) در `.gitignore` مانده و هرگز commit نشده‌اند. طرح پایگاه روی نسخهٔ **۹** است.

**بازیابی و تأیید مجموعهٔ اصلی ۸۱٬۷۲۲ رکوردی (`tools/restore_benchmark.py`)** ·
- از پیوست محلی `Sarchu-benchmark-81722-v9.zip` بازیابی و با `--check` تأیید شد: `documents=81722`، `original_sqlite_bytes=true`، `schema=9`، `questions=16565`.
- هم‌ارزی `level != 'metadata'` و `length(body) > 0` روی کل آرشیو بررسی شد: `mismatch=0` (`with_text=3170`، `last500_with_text=0`).

**سه اصلاح پیاده‌سازی‌شده (`src/sarchu/crawler.py`)** ·
1. **نگاشت چندکلیدی برای نسخه‌های یکسان**: `by_canonical` و `by_lang_digest` از تک‌کلید به `dict[..., set[_SigKey]]` تغییر کردند تا حذف یا ویرایش یکی از کپی‌های یکسان هرگز کپی باقی‌مانده را پنهان نکند (جدیدترین کلید مطابق `ORDER BY id DESC` برگردانده می‌شود).
2. **بازگرداندن دقیق پنجرهٔ ۵۰۰ ردیفی مرجع**: کوئری `_sync_window()` اکنون ابتدا `SELECT id, url, lang, revision, digest, level FROM documents ORDER BY id DESC LIMIT ?` را اجرا و سپس ردیف‌های `metadata` را در پایتون رد می‌کند؛ هم‌ارزی کامل با مرجع حفظ و اسکن ۷۸٬۵۵۲ ردیف کتاب‌ها حذف شد.
3. **حسابداری صادقانه و سقف واقعی حافظه برای متون بلند**: مجموعه‌های شینگل در `retained_shingles` و postings در `inv` هر دو به‌طور مستقل تحت سقف `max_total_shingles` (`250_000`) و `max_indexed_shingles_per_doc` (`4096`) نگه‌داری می‌شوند؛ اسناد بزرگ‌تر یا قدیمی‌تر از سقف حافظه آزاد و فقط فرادادهٔ سبکشان (`shingle_count`) حفظ می‌شود و در صورت نیاز با fallback مرحله‌ای تک‌ردیفی از SQLite (`disk_fallback_reads`) بدون از دست دادن تطبیق نزدیک بررسی می‌شوند. `stats()` مقادیر `retained_docs`، `disk_fallback_docs`، `stored_signature_shingles`، `inverted_index_shingles` و `disk_fallback_reads` را جداگانه گزارش می‌کند.

**نتایج آزمون‌ها (معادل دقیق `tools/check.sh` روی PowerShell به‌دلیل محدودیت MSYS2 `0xC0000022` در sandbox ویندوز)** ·
- `ruff format --check src tools tests`: **۶۹ فایل مطابق قالب‌بندی**
- `ruff check src tools tests`: **All checks passed!**
- `mypy src`: **Success: no issues found in 26 source files**
- `pytest -q`: **۱۳۷/۱۳۷ موفق** (۱۳۴ قبلی + ۲/۲ `tests/test_dedup_review.py` + تست جدید چندکپی، ویرایش، حذف/`noindex` و سقف سخت حافظه در `tests/test_crawl_dedup.py`)؛ تنها هشدار قدیمی `StarletteDeprecationWarning` باقی است.
- `python tools/evaluate.py`: **`dev 21 / 21`**، **`test 9 / 9`** (**۳۰/۳۰**)

**نتایج بنچمارک واقعی (محیط ویندوز، Python `3.12.15`، SQLite `3.53.1`؛ `RSS` در ویندوز `null`)** ·
1. **۱٬۰۰۰ صفحهٔ پیوندی روی کپی آرشیو ۸۱٬۷۲۲ رکوردی (`tools/bench_crawl_search.py --source data/qa/bench/passages.db` · [dedup-parity-81k-1k.json](docs/results/dedup-parity-81k-1k.json))**:
   - تعداد اولیه: **`81,722` سند** → نهایی **`82,722` سند**، `outcomes={"ok": 1000}`، `integrity=ok`، `db_bytes=121,344,000`.
   - `100` صفحه: `5.563 s` کل، `1.234 s` CPU، `http p95=16.0 ms`
   - `500` صفحه: `16.563 s` کل، `4.297 s` CPU، `http p95=16.0 ms`
   - `1,000` صفحه: **`29.328 s` کل**، **`8.281 s` CPU** (مقایسه با `27.04 s` در `dedup-review-f1671c0.json` روی لینوکس و `159.51 s` در پایلوت پایه؛ تفاوت میزبان ویندوز/لینوکس لحاظ شود)، `http requests=139`، `errors=0`، `p50=0.0 ms`، **`p95=p99=max=16.0 ms`**.
2. **ارزیابی کامل ۱۳٬۲۷۳ سؤال نهایی روی آرشیو ۸۱٬۷۲۲ رکوردی (`tools/eval_passages.py` · [dedup-parity-eval-heldout.json](docs/results/dedup-parity-eval-heldout.json))**:
   - فارسی (`n=4,799`): `top1=3853 (80.29%)`، **`Hit@10=0.8758`**، **`MRR@10=0.8336`**، `p50=1.655 ms`، `p95=3.853 ms`، `p99=5.057 ms`.
   - انگلیسی (`n=8,474`): `top1=5088 (60.04%)`، **`Hit@10=0.7778`**، **`MRR@10=0.6673`**، `p50=1.730 ms`، `p95=3.906 ms`، `p99=5.305 ms`.
3. **۱۰٬۰۰۰ صفحهٔ آفلاین از پایگاه خالی (`tools/bench_crawl_10k.py --pages 10000 --hosts 20` · [dedup-parity-10k.json](docs/results/dedup-parity-10k.json) · تعداد اولیه: `0` سند)**:
   - متون بلند فارسی/انگلیسی (`100` سند، `2,216,900` نویسه، ۲۰ جست‌وجو): `1.6915 s` کل، `1.6406 s` CPU (`stored_signature_shingles=inverted_index_shingles=239,600`، `disk_fallback_docs=0`، `1,900` hit / `100` miss).
   - `10,000` صفحه (۲۰ مبدأ، پروفایل `small`): **`345.422 s` کل**، **`139.422 s` CPU** (در برابر `179.625 s` CPU قبلی روی همین میزبان)، `db_bytes=38,476,640`، `search_p95=15.390 ms`، `integrity=ok`، `entries=500`، `retained_docs=500`، `disk_fallback_docs=0`، `stored_signature_shingles=inverted_index_shingles=31,500`، `hits=4,864,751`، `misses=9,999`، `evictions=9,499`.

**محدودیت‌های باقی‌مانده** ·
- سنجش `RSS` فرایند و اجرای `taskset -c 0,1 prlimit --as=2147483648` فقط روی لینوکس موجود است (در ویندوز `null` ثبت شده).
- در آرشیو ۸۱٬۷۲۲ رکوردی فعلی، ۵۰۰ سند آخر همگی فرادادهٔ گوتنبرگ هستند (`last500_with_text=0`)؛ در نتیجه طبق پنجرهٔ دقیق مرجع، `crawl_batch` تا پیش از ورود متن‌های تازه فقط همان ۵۰۰ ردیف آخر را بررسی می‌کند.
- اتصال مستقیم `safe_fetch` روی VPS مقصد، زنجیرهٔ گواهی TLS برای `arXiv` در ویندوز و خزش واقعی گسترده همچنان بازند.

---

## سابقهٔ تحویل قبلی (`perf/crawl-dedup`)

**نقطهٔ ادامه** · شاخهٔ `perf/crawl-dedup` بر پایهٔ `test/crawl-pilot-1` در کامیت `7eff67d` ([گزارش پایلوت](CRAWL_PILOT-a9061a4.md)) ساخته شده است. **هیچ ادغام (`merge`)، استقرار یا خزش زندهٔ گسترده‌ای انجام نشده است** و شاخه‌های `main`، `feat/autonomous-search`، `fix/autonomous-review-1..3`، `fix/autonomous-integration-1..3` و `test/crawl-pilot-1` دست‌نخورده مانده‌اند. طرح پایگاه روی نسخهٔ **۹** باقی مانده است (بدون نیاز به مهاجرت).

**بهینه‌سازی پیاده‌سازی‌شده (`src/sarchu/crawler.py`)** ·
- کلاس `SignatureCache` مقید به حافظه (`max_entries=500`، `max_total_shingles=250_000`، `max_indexed_shingles_per_doc=4096`، `max_databases=4`) و thread-safe اضافه شد و جایگزین بازسازی کامل `digest` و `shingle`های ۵۰۰ سند قبلی در هر صفحه شد.
- کلید هر مدخل `(doc_id, revision, row_digest)` به‌تفکیک مسیر پایگاه است؛ بنابراین به‌روزرسانی، حذف، `noindex` و جایگزینی پایگاه در همان مسیر بلافاصله مدخل کهنه را خارج می‌کنند. فقط برای اسناد غایب در کش `body` خوانده و شینگل ساخته می‌شود.
- برای `same_canonical` و تکرار دقیق (`(lang, digest)`) جست‌وجو `O(1)` است و برای تکرار نزدیک (`jaccard >= 0.80`) از شاخص معکوس دقیق شینگل با کران اصل لانه‌کبوتری (`probe_count = max(1, |A| - floor(t*|A|) + 1)`) استفاده می‌شود (بدون خطای مثبت/منفی کاذب؛ برای اسناد بسیار بزرگ بالای سقف شینگل نیز fallback دقیق وجود دارد).
- سازگاری `tools/bench_crawl_search.py` با ویندوز (فراخوانی مشروط `resource`) اضافه شد و ابزار جدید `tools/bench_crawl_10k.py` برای بنچمارک مرحله‌ای ۱۰٬۰۰۰ صفحه‌ای و متون بلند فارسی/انگلیسی ساخته شد.

**نتایج بنچمارک پیش و پس از بهینه‌سازی** ·
- محیط: ویندوز، Python `3.12.15`، SQLite `3.53.1`، پایگاه خالی اولیه (پیکرهٔ ۸۱٬۷۲۲ سندی `data/qa/bench/passages.db` در این محیط موجود نیست؛ اعداد RSS در ویندوز `null` ثبت شده‌اند). خروجی‌های خام: [crawl-dedup-before-after.json](docs/results/crawl-dedup-before-after.json) و [crawl-dedup-10k.json](docs/results/crawl-dedup-10k.json).
- **`tools/bench_crawl_search.py` (۱٬۰۰۰ صفحهٔ پیوندی فارسی/انگلیسی + جست‌وجوی هم‌زمان HTTP محلی)**:
  - **پیش**: ۵۰۰ صفحه `40.594 s` CPU (`53.813 s` کل) | ۱٬۰۰۰ صفحه **`149.172 s` CPU (`186.406 s` کل)**، `http p50=63.0 ms`، `p95=172.0 ms`، `p99=188.0 ms`، `db_bytes=3,604,480`، `0` خطا.
  - **پس**: ۵۰۰ صفحه `8.844 s` CPU (`21.312 s` کل) | ۱٬۰۰۰ صفحه **`15.750 s` CPU (`37.968 s` کل)**، `http p50=16.0 ms`، `p95=47.0 ms`، `p99=78.0 ms`، `db_bytes=3,604,480`، `0` خطا (**۹٫۵ برابر کاهش CPU**، **۴٫۹ برابر سرعت کل بیشتر**، **۳٫۷ برابر `p95` سریع‌تر**).
- **متون بلند فارسی/انگلیسی (`100` سند، `2,216,900` نویسه)**:
  - **پیش (۱۰ جست‌وجو)**: `12.4795 s` کل، `12.0156 s` CPU.
  - **پس (۱۰ جست‌وجو)**: `2.3654 s` کل، `2.3281 s` CPU (**۵٫۳ برابر سریع‌تر** با احتساب ساخت سرد).
  - **پس (۲۰ جست‌وجو در `bench_crawl_10k.py`)**: `2.3535 s` کل، `2.1719 s` CPU (`1,900` hit / `100` miss / `0` eviction، `239,600` شینگل).
- **بنچمارک مرحله‌ای ۱۰٬۰۰۰ صفحه‌ای آفلاین (`tools/bench_crawl_10k.py --pages 10000 --hosts 20`، پروفایل `small`)**:
  - `100`: `2.047 s` CPU (`7.281 s` کل)، `5,054,472 B`، `search_p95=2.924 ms`
  - `500`: `9.281 s` CPU (`30.984 s` کل)، `7,196,704 B`، `search_p95=1.733 ms`
  - `1,000`: `21.453 s` CPU (`63.343 s` کل)، `10,208,512 B`، `search_p95=2.884 ms`
  - `2,500`: `62.594 s` CPU (`139.843 s` کل)، `15,201,536 B`، `search_p95=7.961 ms`
  - `5,000`: `112.406 s` CPU (`237.015 s` کل)، `23,058,480 B`، `search_p95=7.438 ms`
  - `7,500`: `152.812 s` CPU (`323.250 s` کل)، `30,668,848 B`، `search_p95=12.030 ms`
  - `10,000`: **`179.625 s` CPU (`395.000 s` کل)**، `38,476,640 B` (شامل WAL/SHM)، `search_p95=19.987 ms`، `integrity=ok`، کش `4,864,751` hit / `9,999` miss / `9,499` eviction (سقف `500` سند و `31,500` شینگل، نرخ برخورد **۹۹٫۸۰٪**).

**نتایج آزمون‌ها (معادل دقیق `tools/check.sh` روی PowerShell به‌دلیل محدودیت MSYS2 `0xC0000022` در sandbox ویندوز)** ·
- `ruff format --check src tools tests`: **۶۷ فایل مطابق قالب‌بندی**
- `ruff check src tools tests`: **All checks passed!**
- `mypy src`: **Success: no issues found in 26 source files**
- `pytest -q`: **۱۳۴/۱۳۴ موفق** (۱۳۱ قبلی + ۳ تست جدید هم‌ارزی، محدودیت حافظه، تعویض پایگاه، `noindex` و بازنشر در `tests/test_crawl_dedup.py`)؛ تنها هشدار قدیمی `StarletteDeprecationWarning` باقی است.
- `python tools/evaluate.py`: **`dev 21 / 21`**، **`test 9 / 9`** (**۳۰/۳۰**)

**محدودیت‌های باقی‌مانده** ·
- پیکرهٔ ۸۱٬۷۲۲ سندی و سنجش `RSS` روی لینوکس (`prlimit --as=2147483648` و `taskset -c 0,1`) در این میزبان ویندوزی در دسترس نبودند؛ اجرای مجدد `tools/bench_crawl_search.py --source data/qa/bench/passages.db` روی لینوکس توصیه می‌شود.
- اتصال مستقیم `safe_fetch` روی VPS مقصد (در پایلوت ابری قبلی از پراکسی عبور کرده بود)، زنجیرهٔ گواهی TLS برای `arXiv` در ویندوز و خزش واقعی گسترده همچنان بازند.

---

## سابقهٔ تحویل قبلی (`fix/autonomous-integration-3`)

**نقطهٔ ادامه** · شاخهٔ `fix/autonomous-integration-3` بر پایهٔ `fix/autonomous-review-3` در کامیت `283fbe0` ([گزارش بازبینی سوم](AUTONOMOUS_REVIEW-ea83052.md)) ساخته شده است. **هیچ ادغام (`merge`) یا استقراری انجام نشده است** و شاخه‌های `main`، `feat/autonomous-search`، `fix/autonomous-review-1..3` و `fix/autonomous-integration-1..2` دست‌نخورده مانده‌اند. طرح پایگاه روی نسخهٔ **۹** باقی مانده است (بدون نیاز به مهاجرت جدید).

**رفع کامل سه شکست بازبینی سوم (`tests/test_autonomous_review_3.py` · ۴/۴ سبز)** ·
1. **برداشت اتمی کارهای صف گسترش و بازیابی امن کارهای کهنه (`src/sarchu/expansion.py`، `src/sarchu/__main__.py`)**: تابع `_claim_next_job()` درون یک تراکنش کوتاه `BEGIN IMMEDIATE` (و بسته پیش از فراخوانی شبکه) فقط یک کار `status='pending' AND consented=1` را به‌طور اتمی به `running` تغییر می‌دهد؛ پایان کار نیز با شرط `WHERE id=? AND status='running'` ثبت و `consented=0` می‌شود. به `recover_expansion_jobs()` پارامتر `stale_after_seconds` افزوده شد (و در CLI گزینهٔ `--stale-seconds` با پیش‌فرض `300.0`) تا بازیابی کارهای متوقف‌شده هرگز کار فعال پردازشگر دیگر را دوباره قابل برداشت نکند.
2. **حفظ نشانگر صفحهٔ بعد پس از ذخیرهٔ نتیجهٔ همان درخواست (`src/sarchu/orchestrator.py`)**: وقتی یک درخواست در حالت `auto` با `has_more_local` خودش سند جدیدی ذخیره می‌کند (`persisted_count > 0`) و هیچ نویسندهٔ مستقلی میان خواندن و نوشتن وارد نشده باشد (`before_gen == pre_persist_gen`)، پنجرهٔ مرتب‌شدهٔ پیش از ذخیره از روی snapshot خواندن SQLite ذخیره و یک نشانگر ادامه‌دار محدود (`_MAX_CURSOR_SNAPSHOTS=256`) مقید به `(post_gen, request_signature, db_identity)` صادر می‌شود (`<post_gen>.<sig>.s.<offset>.<token>`). تمام صفحات محلی با ترتیب دقیق اصلی، بدون حذف و بدون تکرار پیمایش می‌شوند و هر تغییر مستقل بعدی ایندکس (یا تغییر پرسش/فیلتر یا راه‌اندازی مجدد سرور) همچنان بلافاصله `409 StaleCursor` می‌دهد.
3. **حذف تماس آنلاین تکراری در صفحات محلی و نمایش بخش مکمل در رابط وب (`src/sarchu/orchestrator.py`، `src/sarchu/web/app.js`، `src/sarchu/web/main.css`)**: در مرحلهٔ ۷ ارکستریتور، ادامهٔ نشانگر محلی (`request.cursor is not None and mode != "online"`) دیگر هرگز ارائه‌دهندهٔ بیرونی را دوباره صدا نمی‌زند. در رابط وب، نتایج غیرتکراری داخل `live_items` در بخش مستقل `#live-supplement` («نتایج مکمل آنلاین» با برچسب موقت و پیوند بیرونی) بدون جابه‌جایی یا تکرار صفحات محلی نمایش داده می‌شوند.

**نتایج آزمون‌ها و بازتولید محلی** ·
- توجه محیطی: در ویندوز پس از راه‌اندازی مجدد سرور، اجرای مستقیم `git bash` داخل sandbox با خطای MSYS2 `0xC0000022` متوقف شد؛ بنابراین دقیقاً همان ۵ دستور داخل `tools/check.sh` مستقیماً با PowerShell روی Python `3.12.15` / SQLite `3.53.1` اجرا شدند:
  - `uv run --frozen ruff format --check src tools tests`: **۶۴ فایل مطابق قالب‌بندی**
  - `uv run --frozen ruff check src tools tests`: **All checks passed!**
  - `uv run --frozen mypy src`: **Success: no issues found in 26 source files**
  - `uv run --frozen pytest -q`: **۱۳۱/۱۳۱ موفق** (۸۷ پایه + ۸/۸ `test_autonomous_review.py` + ۶/۶ `test_autonomous_review_2.py` + ۴/۴ `test_autonomous_review_3.py` + ۱۰/۱۰ `test_autonomous.py` + ۵/۵ `test_autonomous_integration.py` + ۵/۵ `test_autonomous_integration_2.py` + ۴/۴ `test_autonomous_integration_3.py` + مهاجرت‌های `v7→v8` و `v8→v9`)؛ تنها هشدار قدیمی `StarletteDeprecationWarning` باقی است.
  - `uv run --frozen python tools/evaluate.py`: **`dev 21 / 21`**، **`test 9 / 9`** (**۳۰/۳۰**)
- **وضعیت پیکرهٔ دوزبانه (`data/qa/bench/passages.db`)**: روی این محیط محلی موجود نیست و هیچ عدد جدیدی ساخته نشده است. مقادیر مرجع دور سوم ([docs/results/autonomous-review-3.json](docs/results/autonomous-review-3.json)) روی `orchestrate_search` پیش‌فرض: فارسی `3853/4799 (80.29%)`، `Hit@10=87.58%`، `MRR@10=0.8336` و انگلیسی `5088/8474 (60.04%)`، `Hit@10=77.78%`، `MRR@10=0.6673`.
- **محدودیت‌های باقی‌مانده**: نشانگر snapshot ذخیره‌شده پس از self-persist در حافظهٔ همان پردازش نگه‌داری می‌شود (سقف ۲۵۶ مورد؛ با راه‌اندازی مجدد سرور به‌درستی `409 StaleCursor` می‌دهد تا هیچ سند تکراری/حذف‌شده‌ای نمایش داده نشود)، تضمین ارسال دقیقاً یک‌بار در صورت قطع شبکه وسط تماس بیرونی نیازمند پروتکل idempotency سمت ارائه‌دهنده است، آزمون بصری مرورگر روی `#live-supplement` در این دور اجرا نشده (فقط بررسی API و کد `app.js`)، و همچنین `RSS`/`CPU` لینوکس، TLS `arXiv` در ویندوز، دریافت خودکار `robots.txt` و ایستگاه‌های ۵۰۰k/۱M باز هستند.

**فرمان‌های بازتولید**:
```bash
uv sync --frozen
bash tools/check.sh
uv run --frozen pytest -q tests/test_autonomous_review_3.py tests/test_autonomous_integration_3.py
```

---

## سابقهٔ تحویل قبلی (`fix/autonomous-integration-2`)

**نقطهٔ ادامه** · شاخهٔ `fix/autonomous-integration-2` بر پایهٔ `fix/autonomous-review-2` در کامیت `3a5ce08` ([گزارش بازبینی دوم](AUTONOMOUS_REVIEW-b552dad.md)) ساخته شده است. **هیچ ادغام (`merge`) یا استقراری انجام نشده است** و شاخه‌های `main`، `feat/autonomous-search`، `fix/autonomous-review-1`، `fix/autonomous-integration` و `fix/autonomous-review-2` دست‌نخورده مانده‌اند. طرح پایگاه روی نسخهٔ **۹** باقی مانده است (بدون نیاز به مهاجرت تازه).

**رفع کامل پنج شکست بازبینی دوم (`tests/test_autonomous_review_2.py` · ۶/۶ سبز)** ·
1. **حفظ کامل محتوای آرشیو در `online` و worker (`src/sarchu/expansion.py`)**: `persist_storable_live_items()` درون `BEGIN IMMEDIATE` ابتدا سند فعلی و `tombstones` را می‌خواند؛ اگر سند موجود سطح غنی‌تر (`full_text > abstract > metadata`) یا متن هم‌سطح بلندتر/برابر داشته باشد، `title`، `level`، `body` و `license` بازنویسی نمی‌شوند، `aliases` حفظ و `topics` / `published_at` / `doi` فقط تکمیل می‌شوند. حذف‌ها، تغییر مجوز و `noindex` همچنان از مسیر `tombstones` و `delete()` مسدود می‌مانند.
2. **رضایت یک‌باره و جلوگیری از فعال‌سازی مجدد بدون رضایت (`src/sarchu/expansion.py`)**: تکرار یک موضوع با `consent=False` فقط `deficit_count` و `updated_at` را به‌روز می‌کند و هرگز کار `done`/`failed` را به `pending` برنمی‌گرداند یا رضایت قبلی را به ارث نمی‌برد. `run_expansion_pipeline()` هنگام پایان هر کار (`done`/`failed`) مقدار `consented=0` می‌نویسد؛ اجرای دوباره فقط با `consent=True` تازه ممکن است.
3. **مسدودسازی سرویس پولی Brave با قیمت نامعلوم یا بودجهٔ صفر (`src/sarchu/providers.py`)**: سازندهٔ `build_online_providers()` فقط زمانی Brave را فعال می‌کند که `SARCHU_BRAVE_COST_CENTS` یک عدد صحیح مثبت و `daily_cost_cents_limit >= brave_cost_cents` باشد؛ در `ResilientProviderRunner._reserve_attempt()` نیز اگر برای `brave` مقدار `cost_per_call_cents <= 0` باشد پیش از هر فراخوانی با `live-cost-unknown` رد می‌شود.
4. **صداقت فیلتر `available_offline` (`src/sarchu/orchestrator.py`)**: `_matches_search_filters()` همهٔ نتایج `origin_mode == "live"` را هنگام `available_offline=True` رد می‌کند تا فقط سندهای واقعاً ذخیره‌شده در آرشیو محلی برگردند.
5. **حفظ `next_cursor` و صفحه‌بندی بی‌اتلاف در حالت `auto` (`src/sarchu/orchestrator.py`)**: وقتی صفحات محلی بیشتری باقی مانده (`has_more_local`) یا `request.cursor` ارسال شده، فهرست `items` ترتیب دقیق محلی و `next_cursor` را حفظ می‌کند (بدون حذف یا تکرار اسناد محلی) و نتایج زنده در `live_items` جدا می‌مانند؛ تغییر `generation` همچنان `StaleCursor` (`409`) برمی‌گرداند.

**تکمیل صف گسترش اختیاری و اصلاحات رابط وب** ·
- **تنظیمات مدیر (`OnlineConfig` در `providers.py`)**: گزینهٔ `SARCHU_ONLINE_RECORD_GAPS=1` (پیش‌فرض خاموش) اضافه شد.
- **رضایت جداگانه در API، CLI و وب (`api.py`، `__main__.py`، `web/`)**: فیلد `queue_gap` (در CLI پرچم `--queue-gap` و در وب تیک مستقل `#queue-gap` پیش‌فرض خاموش و غیرفعال تا فعال‌سازی مدیر) فقط در حالت غیرمحلی و هنگام ناکافی بودن کیفیت نهایی، موضوع را با یک اتصال نویسندهٔ کوتاه (`quota_db_path`) و با `consented=1` ثبت می‌کند؛ خطای نوشتن به‌صورت `gap-record-failed` در `degraded` اعلام می‌شود.
- **راهنمای وب و پایان جریان (`src/sarchu/web/app.js`)**: متن راهنما حالت پیش‌فرض محلی، رضایت جست‌وجوی بیرونی، مجوز مستقل صف گسترش و سیاست حفظ آرشیو را توضیح می‌دهد؛ برچسب `#stream-pending` در بلوک `finally` پس از پایان جریان پاک می‌شود.

**نتایج آزمون‌ها (`bash tools/check.sh`)** ·
- Python `3.12.15` / SQLite `3.53.1` (ویندوز):
  - `ruff format`: **۶۲ فایل مطابق قالب‌بندی**
  - `ruff check`: **All checks passed!**
  - `mypy src`: **۲۶ فایل منبع بدون خطا**
  - `pytest`: **۱۲۳/۱۲۳ موفق** (۸۷ پایه + ۸/۸ `test_autonomous_review.py` + ۶/۶ `test_autonomous_review_2.py` + ۱۰/۱۰ `test_autonomous.py` + ۵/۵ `test_autonomous_integration.py` + ۵/۵ `test_autonomous_integration_2.py` + مهاجرت‌های `v7→v8` و `v8→v9`)؛ تنها هشدار قدیمی `StarletteDeprecationWarning` باقی است.
  - `tools/evaluate.py`: **`dev 21 / 21`**، **`test 9 / 9`** (**۳۰/۳۰**)
- **وضعیت پیکرهٔ دوزبانه (`data/qa/bench/passages.db`)**: در این محیط محلی موجود نیست و هیچ عدد جدیدی ساخته نشده است. مقادیر مرجع دور دوم ([docs/results/autonomous-review-2.json](docs/results/autonomous-review-2.json)) روی `orchestrate_search` پیش‌فرض: فارسی `3853/4799 (80.29%)`، `Hit@10=87.58%`، `MRR@10=0.8336` و انگلیسی `5088/8474 (60.04%)`، `Hit@10=77.78%`، `MRR@10=0.6673` (هم‌تراز با `retrieve`).
- **محدودیت‌های باقی‌مانده**: اجرای مجدد `tools/eval_passages.py` روی میزبان دارای پیکره، سنجش `RSS`/`CPU` و آزمون بار HTTP روی لینوکس (`small` ۲C/۴G)، بررسی زنجیرهٔ گواهی TLS برای `arXiv` در ویندوز، دریافت/تازه‌سازی خودکار `robots.txt` از طریق CLI، تنظیم وزن‌های اختیاری `ranking.py` فقط روی `dev`، و ایستگاه‌های ۵۰۰k/۱M.

**فرمان‌های استفاده**:
```bash
uv sync --frozen
bash tools/check.sh
# فعال‌سازی اختیاری سمت مدیر (پیش‌فرض همگی خاموش):
# SARCHU_ONLINE_ENABLED=1 SARCHU_ONLINE_PROVIDERS=wikipedia:en,wikipedia:fa
# SARCHU_ONLINE_ALLOW_STORAGE=1 SARCHU_ONLINE_PERSIST_INDEX=1 SARCHU_ONLINE_RECORD_GAPS=1
# برای Brave پولی (اختیاری): SARCHU_BRAVE_COST_CENTS=<positive-int> SARCHU_ONLINE_DAILY_COST_CENTS_LIMIT=<budget>
```

---

## سابقهٔ تحویل قبلی (`fix/autonomous-integration`)

**نقطهٔ ادامه** · شاخهٔ `fix/autonomous-integration` بر پایهٔ شاخهٔ بازبینی `fix/autonomous-review-1` در کامیت `3ae007d` ([گزارش بازبینی](AUTONOMOUS_REVIEW-4cb172e.md)) ساخته شده است. **هیچ ادغام (`merge`) یا استقراری روی سرور انجام نشده است** و شاخه‌های `main`، `feat/autonomous-search` و `fix/autonomous-review-1` دست‌نخورده مانده‌اند.

**تغییر نسخهٔ طرح پایگاه (`v8 → v9`)** · ستون `consented INTEGER NOT NULL DEFAULT 0 CHECK(consented IN (0,1))` با مهاجرت اتمی `migrate_v8` به جدول `expansion_jobs` افزوده شد (`src/sarchu/store.py`، `SCHEMA = 9`). تمام رکوردهای قبلی پس از مهاجرت با `consented=0` علامت می‌خورند تا هیچ موضوع با رضایت نامعلوم هرگز به سرویس خارجی ارسال نشود. `state.generation` در مهاجرت تغییر نمی‌کند. پیش از ارتقای پایگاه‌های نسخهٔ ۱ تا ۸ پشتیبان کامل بگیرید.

**رفع کامل هفت شکست بازبینی (`tests/test_autonomous_review.py` · ۸/۸ سبز)** ·
1. **رزرو اتمی سهمیه و هزینه پیش از هر تلاش/retry** (`providers.py`): `_reserve_attempt()` درون `BEGIN IMMEDIATE` کوتاه (و بسته پیش از فراخوانی شبکه) شمارندهٔ `calls_used` و `cost_cents_used` را رزرو می‌کند؛ `_save_health_status()` فقط سلامت و circuit breaker را به‌روز می‌کند تا شمارنده‌های دو worker هم‌زمان بازنویسی نشوند.
2. **سقف پایدار در برابر بودجهٔ موقت** (`providers.py`): مصرف مؤثر برابر `max(persistent, ProviderBudget)` است، بنابراین ساخت `ProviderBudget()` تازه سهمیه را صفر نمی‌کند ولی بودجهٔ سخت‌گیرانه‌تر می‌تواند محدودیت بیشتری اعمال کند. تغییر روز UTC نیز در `_reserve_attempt()` لحاظ می‌شود.
3. **رضایت مستقل هر کار در صف گسترش** (`expansion.py`، `store.py`): `record_expansion_gap()` مقدار `consented` را مستقل ذخیره می‌کند و `run_expansion_pipeline()` به‌طور پیش‌فرض `consent=False` است و فقط کارهای `status='pending' AND consented=1` را می‌فرستد. `recover_expansion_jobs()` کارهای متوقف‌شده (`running`/`paused`) را بدون اعطای رضایت به `pending` برمی‌گرداند. در `tests/test_autonomous.py::test_p4_p5_expansion_sources_and_multilingual_detection` برای سناریوی مثبتِ ایندکس به‌درستی `consent=True` ثبت و در کنارش آزمون منفی مستقل (`private topic` با `consent=False` → `skipped_consent == 1`) افزوده شد.
4. **رعایت سقف `limit` پس از ادغام و حذف تکراری‌ها** (`orchestrator.py`): خروجی نهایی و `live_items` دقیقاً تا `request.limit` برش می‌خورند.
5. **اعمال فیلترهای زبان و `Filters` روی نتایج زنده** (`orchestrator.py`): `_matches_search_filters()` فیلترهای `languages`، `type`، `available_offline` (`content_level != 'metadata'`) و `topic` را پیش از ادغام/برش اعمال می‌کند.
6. **قرارداد مشترک `Search` در `OrchestrateRequest`** (`api.py`): فیلد `filters: Filters` به `POST /v1/search/orchestrate` و `POST /v1/search/stream` اضافه شد.
7. **عدم سقوط اتصال فقط‌خواندنی در مکمل آنلاین** (`providers.py`، `orchestrator.py`، `api.py`): اگر نوشتن سهمیه ممکن نباشد (`readonly` و نبود `quota_db_path`)، اجرا پیش از تماس با ارائه‌دهنده با `quota-store-unavailable` fail-closed متوقف می‌شود و نتایج محلی حفظ می‌شوند. در حالت فعال‌سازی صریح مدیر، API و CLI از `quota_db_path=path` (تراکنش نوشتن کوتاه پیش از شبکه) استفاده می‌کنند.

**ترتیب پیش‌فرض جست‌وجوی محلی** · برای جلوگیری از افت فارسی (`80.29% → 73.56%` در رتبهٔ یک)، مقدار پیش‌فرض `apply_rerank` در `orchestrate_search` و `orchestrate_stream` به **`False`** تغییر داده شد؛ رتبه‌بندی چندسیگناله فقط با `apply_rerank=True` (اختیاری) فعال می‌شود.

**یکپارچه‌سازی صریح سمت مدیر، API، وب و CLI** ·
- **پیکربندی صریح آنلاین (`OnlineConfig` در `providers.py`)**: به‌صورت پیش‌فرض خاموش (`enabled=False`). فعال‌سازی فقط با متغیرهای محیطی `SARCHU_ONLINE_ENABLED=1` و `SARCHU_ONLINE_PROVIDERS=...` (و به‌صورت اختیاری `SARCHU_ONLINE_DAILY_CALL_LIMIT`، `SARCHU_ONLINE_DAILY_COST_CENTS_LIMIT`، `SARCHU_ONLINE_ALLOW_STORAGE=1`، `SARCHU_ONLINE_PERSIST_INDEX=1`). رضایت کاربر به‌تنهایی هرگز دسترسی آنلاین را فعال نمی‌کند.
- **API و SSE (`api.py`)**: درگاه `POST /v1/search/stream` اضافه شد تا عبارت خصوصی هرگز در URL قرار نگیرد (`GET /v1/search/stream` همچنان فقط محلی/بی‌رضایت می‌ماند). `GET /v1/explore` فقط پرچم‌های `online_available`، `online_providers` و `online_persist_index` را اعلام می‌کند.
- **رابط وب (`src/sarchu/web/`)**: حفظ کامل فیلترهای قبلی (`lang`، `kind`، `offline`، `topic`، `strict`، صفحه‌بندی)، افزودن انتخابگر حالت (`local` پیش‌فرض / `auto` / `online` / `hybrid`) و تیک رضایتِ پیش‌فرض خاموش (غیرفعال در صورت خاموشی سرور)، نمایش فوری فاز `local` و تکمیل آنلاین با `POST /v1/search/stream`، و حفظ کامل نتایج محلی هنگام خطا یا کندی سرویس بیرونی.
- **فرمان‌های جدید CLI (`src/sarchu/__main__.py`)**: `orchestrate` (با فیلترها و پیکربندی محیطی)، `crawl-setup`، `crawl-robots`، `crawl-seed`، `crawl --license-rule origin=license:level` و `expand --recover --consent --allow-full-text --profile`.

**نتایج آزمون‌ها و بازتولید محلی** ·
- `uv run --frozen ruff format src tools tests && bash tools/check.sh` روی Python `3.12.15` / SQLite `3.53.1` (ویندوز):
  - `ruff format`: **۶۰ فایل** مطابق قالب‌بندی
  - `ruff check`: بدون خطا
  - `mypy src`: **۲۶ فایل منبع بدون خطا**
  - `pytest`: **۱۱۲/۱۱۲ موفق** (۸۷ تست پایه + ۸/۸ `test_autonomous_review.py` + ۱۰/۱۰ `test_autonomous.py` + ۵/۵ `test_autonomous_integration.py` + `test_migration_v7_to_v8` + `test_migration_v8_to_v9`)؛ تنها هشدار قدیمی `StarletteDeprecationWarning` باقی است.
  - `tools/evaluate.py`: **`dev 21 / 21`**، **`test 9 / 9`** (**۳۰/۳۰**)
- **وضعیت پیکرهٔ دوزبانه (`data/qa/bench/passages.db`)**: این پیکره **روی این محیط محلی موجود نیست** (`Test-Path data/qa/bench/passages.db` برابر `False`)؛ بنابراین هیچ عدد جدیدی ساخته یا ادعا نشده است. مقادیر مرجع ثبت‌شده در شاخهٔ بازبینی ([docs/results/autonomous-review-1.json](docs/results/autonomous-review-1.json)) برای مقایسه:
  - فارسی (`4,799` پرسش): `retrieve` → رتبهٔ یک `3853/4799` (`80.29%`)، `Hit@10=87.58%`، `MRR@10=0.8336`، `p95=3.94 ms` | `orchestrate` بدون رتبه‌بندی مجدد (پیش‌فرض جدید) → همان رتبهٔ یک **`3853/4799`، `Hit@10=87.58%`، `MRR@10=0.8336`**، `p95=6.01 ms` (در برابر افت قبلی با رتبه‌بندی مجدد: `3530/4799`، `MRR@10=0.7949`).
  - انگلیسی (`8,474` پرسش): `retrieve` → رتبهٔ یک `5088/8474` (`60.04%`)، `Hit@10=77.78%`، `MRR@10=0.6673`، `p95=3.92 ms` | `orchestrate` بدون رتبه‌بندی مجدد (پیش‌فرض جدید) → همان رتبهٔ یک **`5088/8474`، `Hit@10=77.78%`، `MRR@10=0.6673`**، `p95=6.24 ms` (در برابر `5028/8474`، `MRR@10=0.6652` قبلی).
- **محدودیت‌های باقی‌مانده**: اجرای مجدد `tools/eval_passages.py` روی `data/qa/bench/passages.db` پس از ادغام روی میزبان دارای پیکره، سنجش `RSS`/`CPU` و آزمون بار HTTP روی لینوکس (`small` ۲C/۴G)، بررسی زنجیرهٔ گواهی TLS برای `arXiv` در ویندوز (در آزمون زندهٔ قبلی fail-closed شد)، تنظیم وزن‌های `ranking.py` فقط روی `dev`، و بنچمارک ۵۰۰k/۱M و پیکرهٔ واقعی وب باز. هیچ سرویس پولی یا خزش زندهٔ گسترده‌ای اجرا نشده است.

**فرمان‌های بررسی**:
```bash
uv sync --frozen
bash tools/check.sh
```

---

## سابقهٔ تحویل قبلی (`feat/autonomous-search`)

**نقطهٔ ادامه** · شاخهٔ `feat/autonomous-search` بر پایهٔ `feat/bilingual-search` در کامیت `408929f` ساخته شده است (ادغام و استقرار روی VPS انجام نشده‌اند). نقشهٔ معماری ده فاز، وضعیت رسمی APIهای خارجی و محدودیت‌های توکن‌سازی در [AUTONOMOUS_SEARCH_PLAN.md](AUTONOMOUS_SEARCH_PLAN.md) و خروجی خام بنچمارک مصنوعی در [docs/results/autonomous-synthetic-bench.json](docs/results/autonomous-synthetic-bench.json) ثبت شده‌اند.

**تغییر نسخهٔ طرح پایگاه** · نسخهٔ طرح از **۷ به ۸** ارتقا یافته است (`src/sarchu/store.py`). مهاجرت اتمی `migrate_v7` شش جدول `discovered_sources`، `expansion_jobs`، `provider_cache`، `provider_health`، `document_meta` و `document_links` را بدون تغییر `state.generation` اضافه می‌کند؛ `bundle._sanitize_snapshot()` نیز جداول موقت `expansion_jobs`، `provider_cache` و `provider_health` را پیش از انتشار بسته پاک‌سازی می‌کند. **پیش از ارتقای پایگاه‌های نسخهٔ ۱ تا ۷، سرویس را متوقف و پشتیبان کامل تهیه کنید**؛ بسته‌های قدیمی نسخهٔ ۷ توسط نسخهٔ ۸ رد می‌شوند (`incompatible-schema-version`).

**فرمان‌ها و راستی‌آزمایی اجراشده** ·
- `uv sync --frozen` و `bash tools/check.sh` روی Python `3.12.15` و SQLite `3.53.1` (ویندوز): `ruff format` (**۵۸ فایل**)، `ruff check` سبز، `mypy src` (**۲۶ فایل منبع بدون خطا**)، `pytest` **۹۸/۹۸** (تمامی ۸۷ تست پایه + `test_migration_v7_to_v8` + ۱۰ تست جدید `tests/test_autonomous.py` بدون حذف، تضعیف، `skip` یا `xfail`)، و `tools/evaluate.py` (**dev ۲۱/۲۱، test ۹/۹**). یک هشدار قدیمی `StarletteDeprecationWarning` برای `httpx` همچنان بدون تغییر وابستگی‌ها باقی است.
- `uv run --frozen python tools/bench_autonomous.py --counts 10000 50000 100000 --out docs/results/autonomous-synthetic-bench.json` (فقط دادهٔ مصنوعی تفکیک‌شده: ۶۰٪ `metadata`، ۳۰٪ `abstract`، ۱۰٪ `full_text` — جدا از پیکره‌های واقعی و بدون تعمیم به وب باز):
  - **۱۰٬۰۰۰ سند**: ساخت `2.952 s` (`3387.5 docs/s`)، حجم `8,900,608 B` (`890.1 B/doc`)، `p50=0.932 ms`، `p95=p99=6.948 ms`، `Hit@10=MRR@10=nDCG@10=Recall@10=0.8000`، `no_result_rate=0.3333`.
  - **۵۰٬۰۰۰ سند**: ساخت `15.748 s` (`3175.0 docs/s`)، حجم `43,724,800 B` (`874.5 B/doc`)، `p50=1.714 ms`، `p95=p99=44.986 ms`، همان معیارها (`0.8000` / `0.3333`).
  - **۱۰۰٬۰۰۰ سند**: ساخت `31.779 s` (`3146.7 docs/s`)، حجم `87,433,216 B` (`874.3 B/doc`)، `p50=1.733 ms`، `p95=p99=75.172 ms`، همان معیارها (`0.8000` / `0.3333`).
  - دلیل `0.8000` / `0.3333`: در پرسش `mathematics unknown_optional_term?` واژهٔ `mathematics` بیش از سقف ایمنی `MAX_ANCHOR_DOCS = 512` سند را پوشش می‌دهد و `_partial_match` به‌درستی از گسترش واژهٔ بیش‌ازحد عام خودداری می‌کند؛ پرسش `quantum_unobtainium_absent_xyz` نیز عمداً بی‌پاسخ است. ایستگاه‌های `500,000` و `1,000,000` و همچنین سنجش `RSS`/`CPU` روی لینوکس (در ویندوز `null` ثبت شده) هنوز اجرا نشده‌اند.
- آزمون زندهٔ تک‌درخواست روی APIهای آزاد ([docs/results/live-providers-smoke.json](docs/results/live-providers-smoke.json)؛ بدون کلید پولی، بدون خزش گسترده، با `SARCHU_USER_AGENT` دارای پیوند مخزن): **۷ از ۸** پرسش موفق بود — Wikipedia EN (`1004.2 ms`، `3` نتیجه)، Wikipedia FA (`1137.2 ms`، `3` نتیجه)، Wikidata (`963.0 ms`، `3` نتیجه)، OpenAlex (`2591.2 ms`، `3` نتیجه)، Crossref (`8571.7 ms`، `3` نتیجه)، Europe PMC (`2823.3 ms`، `3` نتیجه) و PubMed (`1590.9 ms`، `3` نتیجه). اتصال `arxiv` در این محیط ویندوز به‌دلیل `SSLCertVerificationError: unable to get local issuer certificate` fail-closed متوقف شد (تأیید TLS عمداً خاموش نشد؛ نیازمند بررسی زنجیرهٔ گواهی در محیط مقصد لینوکس).
- **توجه دربارهٔ Crossref / Wikidata**: در خروجی زنده، `sample_url` ویکی‌دیتا `http://www.wikidata.org/entity/Q1771279` بود و در این آزمون فقط تک‌درخواست انجام شده (ادغام گسترده یا خزش زنده اجرا نشده است).

**ماژول‌ها، درگاه‌ها و فرمان‌های جدید (`feat/autonomous-search`)** ·
- ماژول‌های جدید: `resources.py` (P8)، `connectivity.py` (P7)، `sources_registry.py` (P5)، `ranking.py` (P6)، `crawler.py` (P3)، `expansion.py` (P4)، `orchestrator.py` (P1)، `admin.py` (P9)، همراه با توسعهٔ `store.py` (`SCHEMA = 8`)، `bundle.py`، `fetch.py` (`extra_headers`)، `providers.py` (۸ اتصال‌دهنده و `ResilientProviderRunner`)، `api.py` و `__main__.py`.
- درگاه‌های جدید API: `POST /v1/search/orchestrate` و `GET /v1/search/stream` (SSE؛ به‌صورت پیش‌فرض `online_allowed=False` تا هیچ پرسشی بدون پیکربندی صریح سرور به بیرون ارسال نشود) و درگاه‌های محافظت‌شدهٔ مدیریت `/admin`، `/admin/metrics`، `/admin/crawler/pause`، `/admin/crawler/resume`، `/admin/sources/quota` و `/admin/sources/status` (تا زمانی که `SARCHU_ADMIN_TOKEN` تنظیم نشده `403` برمی‌گردانند؛ مقایسه با `hmac.compare_digest`).
- فرمان‌های جدید CLI: `sarchu orchestrate`، `sarchu sources list|add|approve|deny|seed-defaults`، `sarchu crawl`، `sarchu crawl-control pause|resume|recover` و `sarchu status`.
- هیچ وابستگی سنگین یا کتابخانهٔ شخص‌ثالث جدیدی اضافه نشده است.

**وضعیت صادقانهٔ هر فاز (بر اساس کد و آزمایش واقعی)** ·

| فاز / قابلیت | وضعیت |
|---|---|
| P1 · Search Orchestrator (`local`/`online`/`hybrid`/`auto`، ۱۱ مرحله، ۸ سیگنال کیفیت، SSE، تشخیص ۹ زبان شامل اصلاح عربی) | `Implemented and tested` (آفلاین و fixture) |
| P2 · زیرساخت `ResilientProviderRunner` (timeout، backoff+jitter، rate limit، circuit breaker، سهمیه/هزینهٔ SQLite، کش فقط برای `storable`) | `Implemented and tested` (آفلاین و fixture) |
| P2 · اتصال‌دهنده‌های Wikipedia (EN/FA)، Wikidata، OpenAlex، Crossref، Europe PMC، PubMed | `Implemented and tested` (آزمون زندهٔ تک‌درخواست موفق در `live-providers-smoke.json`؛ آزمایش بار/مداوم باز) |
| P2 · اتصال‌دهندهٔ arXiv | `Implemented but unverified` (پارسر با fixture سبز؛ درخواست زنده در ویندوز با `SSLCertVerificationError` fail-closed رد شد) |
| P2 · Google CSE (توقف رسمی ۲۰۲۷-۰۱-۰۱)، Bing Web Search API (بازنشسته ۲۰۲۵-۰۸-۱۱)، Brave Search API (نیازمند کلید پولی و منع ذخیرهٔ دائم) | `Blocked by external dependency` (Brave با `storable=False` پیاده‌سازی و با fixture تست شده است) |
| P3 · Autonomous Crawler (async، تک‌نویسنده، upsert-before-complete، وضعیت‌های `200/304/404/410/429/451/5xx`، `noindex`، SSRF، بازیابی crash) | `Implemented and tested` (آفلاین و fake transport؛ خزش زندهٔ گسترده بدون تأیید اجرا نشده است) |
| P4 · Self-Expanding Index (ثبت شکاف بی‌نام، بررسی مجوز/ذخیره، metadata-only، برنامهٔ تازه‌سازی) | `Implemented and tested` (آفلاین و fixture) |
| P5 · Source Discovery (۱۲ حوزه × ۹ زبان، ۱۸ بذر اولیه همه `'unverified'`، مدیریت CLI) | `Implemented and tested` (محدودیت‌های توکن‌سازی `tr`/`zh` در `AUTONOMOUS_SEARCH_PLAN.md` مستند است) |
| P6 · Ranking (BM25+RRF، سیگنال‌های چندگانه، freshness وابسته به نیت، پنل موجودیت فقط مبتنی بر شاهد) | `Implemented and tested` (آفلاین) |
| P7 · Offline & Connectivity (۵ حالت، سلامت مستقل هر منبع، بازیابی پلکانی `0.25 -> 0.5 -> 1.0`) | `Implemented and tested` (آفلاین) |
| P8 · Resource Management (`small`/`medium`/`large`، کاهش سرعت خزنده پیش از جست‌وجو، توقف ورود داده در فشار دیسک بدون حذف اسناد) | `Implemented and tested` (آزمایش بار واقعی لینوکس/VPS هنوز انجام نشده) |
| P9 · Management & Monitoring (داشبورد RTL بدون دارایی خارجی، ۱۳ سنجهٔ بی‌نام، کنترل خزنده و منابع) | `Implemented and tested` (فقط با `SARCHU_ADMIN_TOKEN`) |
| P10 · آزمون‌های آفلاین جامع و ابزارهای حفظ‌شده (`eval_passages.py`، `load_passages.py`، `eval_200.py`، `check.sh`) | `Implemented and tested` |
| P10 · بنچمارک مقیاس ۱۰k / ۵۰k / ۱۰۰k (مصنوعی) | `Implemented and tested` (فقط دادهٔ مصنوعی و ویندوز؛ `RSS`/`CPU` در لینوکس نامشخص) |
| P10 · بنچمارک مقیاس ۵۰۰k / ۱M و پیکرهٔ واقعی متن کامل وب باز | `Not started` |

مرحلهٔ پیشنهادی بعدی با تأیید کاربر: اجرای `tools/bench_autonomous.py` و `tools/check.sh` روی لینوکس (`small` ۲C/۴G) برای ثبت `RSS`/`CPU` واقعی، آزمون زندهٔ محدود و تک‌درخواست روی APIهای آزاد مجاز (P2)، بررسی ۵۰۰k/۱M در صورت نیاز، و داوری انسانی پرسش‌های بی‌پاسخ/مبهم.

---

## سابقهٔ تحویل شاخهٔ قبلی (`feat/bilingual-search`)

**نقطهٔ ادامه قبلی** · شاخهٔ `feat/bilingual-search` بر پایهٔ اصلاحات دور پنجم در `f545727` ساخته شده است. [گزارش ارزیابی، فرمان‌های بازتولید و محدودیت‌ها](docs/PASSAGES.md) و [نتایج عددی](docs/results/bilingual-passages.json) را بخوانید. برای بررسی سریع `uv sync --frozen` و سپس `bash tools/check.sh` را اجرا کنید. در این شاخه ۸۷ تست و ۳۰ پرسش نمونه موفق شدند. جست‌وجوی نزدیک فقط در نبود نتیجهٔ کامل برای پرسش‌های پایان‌یافته با علامت سؤال فعال می‌شود. `allow_partial=false` در API یا `--strict` در خط فرمان آن را خاموش می‌کند.

مرحلهٔ پیشنهادی بعدی، داوری انسانی پرسش‌های بی‌پاسخ و مبهم، سنجش کیفیت روی مقاله‌های کامل و آزمایش روی VPS مقصد است. داده‌های ارزیابی در نمایهٔ اصلی وارد نشوند. بخش زیر گزارش تاریخی دور پنجم و مبنای توسعه است.

## سابقهٔ تحویل نسخهٔ ۱٫۵

**وضعیت دور پنجم** · شاخهٔ `fix/review-round-5` در [مخزن Sarchu](https://github.com/Zhivar84/Sarchu/tree/fix/review-round-5) (ساخته‌شده از `fix/review-round-4` در کامیت `1fbd071` با گزارش [Sarchu-recheck-1fbd071.md](Sarchu-recheck-1fbd071.md) و [تست‌های دور پنجم](tests/test_sarchu_delta_1fbd071.py)) · هر دو شکست دور پنجم با رفع مشکل مشترک در `apply_delta_bundle()` برطرف و راهنمای بازیابی اصلاح شد. `bash tools/check.sh` با **۷۵/۷۵** آزمون (۷۱ قبلی + ۳ تست دور پنجم + ۱ تست تکمیلی مسیر غیرفعال، وقفهٔ JSON پیش از دلتای بعدی و بازیابی پس از `active-db-stale`) و **۳۰/۳۰** پرسش ارزیابی سبز است. ادغام و استقرار انجام نشده‌اند.

هستهٔ متنی و رابط محلی اجرا می‌شوند. برای شروع جلسهٔ بعد فقط همین فایل را بخوانید، سپس در صورت نیاز [گزارش دور پنجم](Sarchu-recheck-1fbd071.md)، [گزارش دور چهارم](Sarchu-recheck-46028b7.md)، [گزارش دور سوم](Sarchu-recheck-6967417.md)، [گزارش دور دوم](Sarchu-recheck-307493f.md)، [گزارش دور اول](docs/REVIEW-ea8dbab.md)، [فاز ۰۴](README.md#p04) و [سیاست خزش](README.md#collect) را باز کنید. تا زمانی که این شاخه ادغام نشده، شاخه‌های قبلی این اصلاحات را ندارند.

## متن تحویل قبلی در پایان دور پنجم

> روی شاخهٔ `fix/review-round-5` پروژهٔ Zhivar84/Sarchu ادامه بده (بدون ادغام تا تأیید کاربر). ابتدا `HANDOFF.md` را بخوان و `bash tools/check.sh` را اجرا کن (۷۵/۷۵ آزمون و ۳۰/۳۰ پرسش سبز و طرح داده نسخهٔ **۷** است). ایرادهای دور اول (`ea8dbab`) تا دور پنجم (`1fbd071`) همگی رفع شده‌اند. موارد باز شامل یافته‌های تکمیلی `docs/REVIEW-ea8dbab.md` (ماشین وضعیت `tools/real_crawl_pilot.py`، داوری انسانی `tools/eval_200.py`، عدم تعمیم بنچمارک ۸۰ هزار فراداده به وب کامل و عدم اتصال `/v1/suggest` و `hybrid_retrieve` و پژوهش به رابط اصلی) و کارهای واقعی (`P00-3`، `P04-5`، `P05-3..P05-5`، `P06-5`، `P08-3..P08-5` و آزمایش اختیاری `P09`–`P11`) هستند.

## راه‌اندازی از صفر

نیاز به Python 3.12، SQLite با FTS5 و پشتیبانی از RETURNING، ابزار uv و برای اجرای اسکریپت آزمون Bash است. از محیط کار فعلی که تغییر ثبت‌نشده دارد جداگانه clone کنید.

<div dir="ltr">

```bash
git clone --branch fix/review-round-5 https://github.com/Zhivar84/Sarchu.git
cd Sarchu
git log -1 --oneline
uv sync --frozen
bash tools/check.sh
uv run --frozen sarchu import examples/demo.jsonl
uv run --frozen sarchu verify
uv run --frozen sarchu search 'مقاله درباره مریم میرزاخانی'
uv run --frozen sarchu serve
```

</div>

در [مرورگر همان دستگاه](http://127.0.0.1:8790/) نتیجهٔ فارسی و انگلیسی را باز کنید. اگر فقط فایل ZIP سورس را دارید، آن را استخراج کنید و از `uv sync` به بعد اجرا کنید. برای نصب بدون اینترنت، خواندن فایل محلی، دسترسی شخصی به VPS و آزمون کاتالوگ، [راهنمای اجرا](docs/OFFLINE.md) را ببینید.

## چه چیزی واقعاً کار می‌کند؟

| قسمت | وضعیت و محل کد |
|---|---|
| ورود و نسخه‌بندی | `src/sarchu/store.py` و `schema.sql` · ورودی JSONL محدود، پردازش دسته‌ای، منبع، نسخه و digest، حذف پایدار در همان پایگاه و نمایهٔ چندستونی |
| جست‌وجو | `text.py` و `search.py` · فارسی و انگلیسی، گیومه، شناسهٔ DOI، کلمات فنی، BM25، فیلترها، صفحه‌بندی تا صد نتیجه و پیشنهاد از برچسب‌های مشترک |
| رابط و API | `api.py` و `web/` · فقط محلی، رابط راست‌به‌چپ، مطالعهٔ متن موجود، نمایش منبع، نسخهٔ موبایل، دارایی‌ها و فونت داخلی |
| سیاست خزش آفلاین (P04-1) | `src/sarchu/policy.py` و مهاجرت `v2 → v3` در `store.py` · فهرست مجاز `sources`، تصمیم مجوز، User-Agent دارای تماس، ارزیابی RFC 9309 + `Crawl-delay` با اولویت دستور محدودکننده‌تر، سقف روزانهٔ درخواست و بایت بر مبنای UTC، هم‌زمانی ۱ در هر میزبان و ۲ سراسری، کلید توقف سراسری/منبعی و بازیابی `in_flight` بدون تماس شبکه‌ای |
| صف و کشف آفلاین (P04-2) | `src/sarchu/queue.py` و مهاجرت `v3 → v4` در `store.py` · جدول `crawl_queue` مستقل از `state.generation`، نرمال‌سازی/حذف پارامتر ردیابی و مرتب‌سازی پارامتر، کنترل دام‌های خزش، پارسر امن RSS/Atom و Sitemap بدون DTD/ENTITY، جلوگیری از ورود tombstone و منبع ناشناس، انتخاب عادلانهٔ میزبان بدون انسداد سرصف، تلاش مجدد با backoff نمایی و بازیابی `leased` |
| دریافت ایمن (P04-3) | `src/sarchu/fetch.py` · بستن IP غیرعمومی IPv4/IPv6 (شامل loopback، link-local، metadata، CGNAT، mapped/6to4/Teredo)، اتصال مستقیم به IP تأییدشده ضد DNS rebinding، بررسی در هر تغییر مسیر (سقف ۵ و حلقه)، سقف ۲ MiB فشرده و بازشده به‌صورت جریانی، رد encoding ناشناخته، کنترل MIME، `ETag`/`Last-Modified`/`304`/`Retry-After`/`X-Robots-Tag` و مهلت ۱۵ ثانیه |
| استخراج و کیفیت (P04-4) | `src/sarchu/extract.py` · استخراج عنوان/متن اصلی با حذف script/style/boilerplate، دیکد ایمن charset، نگهداری متن اصلی جدا از اثرانگشت، تشخیص زبان `fa`/`ar`/`en`، ادغام سخت‌گیرانهٔ `meta robots` و `X-Robots-Tag` (با پشتیبانی از scope نام ربات)، canonical، پیوندهای خروجی بدون `nofollow` و تشخیص تکرار دقیق/نزدیک بدون ادغام ترجمه و نقل‌قول کوتاه |
| تازگی و outbox (P05-1 / P05-2) | `src/sarchu/refresh.py` و مهاجرت `v4 → v5` در `store.py` · مدیریت `304`/`404`/`410`/`429`/`451`/`5xx` و تغییر سیاست `noindex` (از جمله در پاسخ `304` بدون حذف پاسخ عادی `304`)، جداسازی حالت یک‌باره (`revisit_seconds=None` → `done`) و حالت دوره‌ای (`revisit_seconds` عددی نامنفی → زمان‌بندی مجدد با `attempts=0`)، توقف خودکار منبع پس از خطای مداوم، `crawl_validators`، جدول `outbox` با کلید یکتا و رد نسخهٔ منسوخ، `tombstones_since()` با شمارهٔ ترتیب و `prune_revisions()` |
| بستهٔ انتقال و بازیابی (P07) | `src/sarchu/bundle.py` و مهاجرت `v6 → v7` در `store.py` · جدول `sync_state` (`stream_id` و `applied_seq`)، فایل وضعیت اتمی واحد `active_state.json` و تابع بازیابی `sync_mirror_pointers()`، جداسازی کامل `releases/<id>/` تغییرناپذیر از `work/<slot>/sarchu.sqlite3`، جلوگیری از بازگشت به `releases/` در آینه‌های دارای `work/` یا حذف تطبیق‌نشده (با حفظ سازگاری برای آینه‌های واقعاً قدیمی)، بازنشانی `sqlite_sequence` برای `outbox` هنگام `rotate_stream=True`، حفظ `sync_state.applied_seq` در بازصادرسازی، عدم پیشروی دروغین `applied_seq` و دفتر حذف پایدار `tombstones.jsonl` |
| موجودیت‌ها و شاهدها (P06-1 / P06-2) | `src/sarchu/entities.py` و مهاجرت `v5 → v6` در `store.py` · جدول‌های `entities`، `entity_aliases` و `edges` مستقل از `state.generation`، جداسازی دو شخص همنام با شناسه و توضیح، نام‌های جایگزین چندزبانه با نرمال‌سازی فارسی/عربی، رد نسخهٔ نامطابق شاهد، پنهان‌سازی خودکار یال با تغییر نسخه و حذف آبشاری با حذف سند شاهد |
| کشف، تکمیل و اصلاح املا (P06-3 / P06-4) | `src/sarchu/discovery.py` و `POST /v1/suggest` در `api.py` · پیشنهاد موضوع نادر با وزن IDF، حذف بازنشر بر پایهٔ `content_digest(body)`، تنوع دامنه، تکمیل پیشوندی محلی و اصلاح املایی با فاصلهٔ ۱ بدون دست‌کاری DOI/گیومه |
| سنجه‌های بی‌نام و عملیات (P08-1 / P08-2) | `src/sarchu/metrics.py`، `GET /health/metrics` و `ops/` · ثبت صدک‌های ۵۰/۹۵/۹۹ و خطا بدون متن پرسش/IP، تصمیم خودکار کاهش بار، واحد systemd سخت‌گیرانه، پیکربندی TLS/rate-limit Nginx، آستانه‌های هشدار و `ops/RUNBOOK.md` |
| قراردادهای اختیاری (P09 / P10 / P11) | `hybrid.py` (برداری نسخه‌دار، exact cosine، فیلتر همهٔ قیود پیش از محدود کردن و RRF، نشانگر ترکیبی `.h.<sig>.` متصل به پیکربندی مدل، شناسهٔ یکتای نمونهٔ `_instance_id` و شمارندهٔ تغییر `VectorIndex` و `rrf_k`، واکشی `WINDOW + 1` برای `truncated` دقیق، بازگشت صفحهٔ اول به BM25)، `providers.py` (جست‌وجوی زندهٔ opt-in با افشا، رضایت، سهمیه/هزینه و `allow_storage=False`)، `research.py` (ترکیب استخراجی بدون LLM با گروه‌بندی بازنشر، تشخیص تاریخ و هشدار prompt injection) |
| بررسی | `tests/`، `tools/check.sh`، `tools/evaluate.py` و [نتایج](docs/BASELINE.md) · **۷۵/۷۵** آزمون (۷۱ قبلی + ۳/۳ `test_sarchu_delta_1fbd071.py` + ۱ آزمون تکمیلی در `test_bundle.py`)، `ruff format` (۴۴ فایل)، `ruff check`، `mypy src` (۱۸ فایل) و ۳۰/۳۰ پرسش نمونه |
| نصب و داده | `tools/prepare_offline.sh` و `install_offline.sh` · بستهٔ wheel مخصوص سکوی مقصد. `tools/catalog.py` ورودی CSV معمولی یا فشردهٔ فرادادهٔ گوتنبرگ را می‌خواند |

درگاه‌های فعلی شامل `GET /health/live`، `GET /health/ready`، `GET /health/metrics` (بی‌نام و محلی)، `GET /v1/explore`، `POST /v1/search`، `POST /v1/suggest`، `GET /v1/documents/{id}` و زیرمسیر `/related` است. ورودی حداقلی جست‌وجو `{"query":"مریم میرزاخانی"}` است. در صورت تغییر نمایه، نشانگر قدیمی پاسخ ۴۰۹ می‌گیرد. فهرست کامل قابلیت‌های برنامه‌ریزی‌شده در README به معنی فعال بودن اتصال خارجی یا مدل واقعی نیست.

### وضعیت کارهای باز

- **P00-1 و P00-2** — گزارش خصوصی سخت‌افزار و بنچمارک ایزوله روی یک VPS آزمایشی (Ubuntu `22.04.5`، `x86_64`، `2 vCPU`، حدود `2.5 GiB` رم آزاد بدون swap، `13G` دیسک آزاد، Python `3.12.16`، SQLite `3.55.0`، بدون تغییر در سرویس‌های موجود و بدون ثبت مشخصات سرور در Git) اجرا شد: `tools/check.sh` کامل سبز (`32/32` و `30/30`)، smoke محلی `127.0.0.1:8790` سبز و بنچمارک `ulimit -v 1048576` برای ۱۰ هزار سند (`66.8 MiB`، ساخت `2.23 s`، `common p95 = 1.151 ms`) و ۱۰۰ هزار سند (`651.2 MiB`، ساخت `25.29 s`، `id p95 = 0.15 ms`، `pair p95 = 1.864 ms`، `common p95 = 10.786 ms`) موفق بود. سهمیهٔ ترافیک ماهانه، دسترسی کاربران مقصد و آزمون بار واقعی هم‌زمان همچنان باز هستند.
- **P00-1 تا P04-4 و CRLF** — فایل `.gitattributes` برای حفظ `LF` روی اسکریپت‌های `*.sh` اضافه شد تا انتقال از ویندوز به لینوکس خطای `\r` ندهد.
- **P00-3** — منابع فعلی شامل ۲۱ چکیدهٔ گزینش‌شدهٔ ویکی‌پدیا با ذکر منبع و ابزار فهرست محلی گوتنبرگ است. برای چهار حوزه، بررسی مجوز دو منبع مستقل در هر حوزه هنوز باز است. تا آن زمان پایگاه واقعی وب ایجاد نشده است.
- **P01 تا P03** — مسیر اصلی پیاده‌سازی شده است. آزمایش مقیاس روی ۱۰ هزار رکورد فراداده انجام گرفت. فقط ۲۱ چکیده در مخزن همراه برنامه است. پذیرش نهایی فاز ۰۳ با ۱۰ هزار متن واقعی دارای اجازهٔ مطالعه و کار روی VPS هنوز مانده است. بستهٔ نصب فقط برای لینوکس x86-64 و CPython 3.12 آزمایش شد.
- **P04-1 (هستهٔ آفلاین تأیید شد، اتصال زنده باز)** — مهاجرت سازگار `v2 → v3`، ماژول `src/sarchu/policy.py` و ۵ آزمون `tests/test_policy.py` با ساعت و `robots.txt` شبیه‌سازی‌شده و شبکهٔ بسته اضافه شدند. همچنین `tests/test_search.py::test_offline_restart` برای ساخت `socketpair` داخلی حلقهٔ رویداد asyncio روی ویندوز بدون تضعیف مسدودسازی تماس‌های خارجی و DNS سازگار شد. `bash tools/check.sh` روی Python `3.12.15` و SQLite `3.53.1` با `ruff format` (۱۵ فایل)، `ruff check`، `mypy` (۷ فایل)، `pytest` (۲۱/۲۱ قبول) و `tools/evaluate.py` (dev ۲۱/۲۱، test ۹/۹) سبز شد. اتصال به خزندهٔ زنده تا تکمیل `P04-2`/`P04-3` و مجوز منابع (`P00-3`) باز است و تیک `P04-1` در `README.md` باز نگه داشته شده است.
- **P04-2 (هستهٔ آفلاین تأیید شد)** — مهاجرت سازگار `v3 → v4`، ماژول `src/sarchu/queue.py`، آزمون `test_migration_v3_to_v4` و ۳ آزمون جامع `tests/test_queue.py` (بدون تماس شبکه‌ای) اضافه شدند. `bash tools/check.sh` روی Python `3.12.15` و SQLite `3.53.1` با `ruff format` (۱۷ فایل)، `ruff check`، `mypy` (۸ فایل)، `pytest` (۲۵/۲۵ قبول) و `tools/evaluate.py` (dev ۲۱/۲۱، test ۹/۹) سبز شد.
- **P04-3 (آزمون‌شده با سرور آزمایشی محلی)** — ماژول `src/sarchu/fetch.py` و ۲ آزمون جامع `tests/test_fetch.py` (شامل سرور `ThreadingHTTPServer` محلی روی `127.0.0.1` بدون تماس خارجی) اضافه شدند. `bash tools/check.sh` روی Python `3.12.15` و SQLite `3.53.1` با `ruff format` (۱۹ فایل)، `ruff check`، `mypy` (۹ فایل)، `pytest` (۲۷/۲۷ قبول) و `tools/evaluate.py` (dev ۲۱/۲۱، test ۹/۹) سبز شد.
- **P04-4 (آزمون‌شده با ورودی محلی)** — ماژول `src/sarchu/extract.py` و ۲ آزمون جامع `tests/test_extract.py` اضافه شدند. `bash tools/check.sh` روی Python `3.12.15` و SQLite `3.53.1` با `ruff format` (۲۱ فایل)، `ruff check`، `mypy` (۱۰ فایل)، `pytest` (۲۹/۲۹ قبول) و `tools/evaluate.py` (dev ۲۱/۲۱، test ۹/۹) سبز شد.
- **P05-1 و P05-2 (هستهٔ آفلاین تأیید شد)** — مهاجرت سازگار `v4 → v5`، ماژول `src/sarchu/refresh.py`، آزمون `test_migration_v4_to_v5_and_prune` و ۲ آزمون جامع `tests/test_refresh.py` اضافه شدند. `bash tools/check.sh` روی Python `3.12.15` و SQLite `3.53.1` با `ruff format` (۲۳ فایل)، `ruff check`، `mypy` (۱۱ فایل)، `pytest` (۳۲/۳۲ قبول) و `tools/evaluate.py` (dev ۲۱/۲۱، test ۹/۹) سبز شد.
- **P07-1 تا P07-4 (هستهٔ آفلاین تأیید شد)** — ماژول `src/sarchu/bundle.py` و ۲ آزمون جامع `tests/test_bundle.py` (بدون تماس شبکه‌ای) اضافه شدند. `bash tools/check.sh` روی لینوکس (`Python 3.12.16`، `SQLite 3.55.0`) با `ruff format` (۲۷ فایل)، `ruff check`، `mypy` (۱۳ فایل)، `pytest` (۳۶/۳۶) و `tools/evaluate.py` (۳۰/۳۰) بدون نیاز به تبدیل `\r` سبز شد. همچنین ساخت و نصب آفلاین چرخ‌ها (`prepare_offline.sh` → `install_offline.sh`) با `--no-index` و `sha256sum --check` و چرخهٔ کامل بستهٔ امضاشده + بستهٔ افزایشی + بازگشت نسخه روی سرور لینوکس آزمایش شد. پوشهٔ `releases/<id>/` را تغییرناپذیر نگه دارید و `apply_delta_bundle()` را روی کپی کاری اعمال کنید تا بازگشت نسخه همیشه معتبر بماند. برای همگام‌سازی میان میزبان‌های مستقل با کلید عمومی می‌توان در آینده امضای Ed25519 را به لایهٔ HMAC فعلی افزود.
- **P06-1 و P06-2 (هستهٔ آفلاین تأیید شد)** — مهاجرت سازگار `v5 → v6`، ماژول `src/sarchu/entities.py`، آزمون `test_migration_v5_to_v6` و آزمون `tests/test_entities.py` اضافه شدند. `bash tools/check.sh` با `ruff format` (۲۷ فایل)، `ruff check`، `mypy` (۱۳ فایل)، `pytest` (۳۶/۳۶ قبول) و `tools/evaluate.py` (۳۰/۳۰) سبز شد.
- **آزمایش‌های واقعی اجراشده روی VPS (جزئیات کامل در `docs/BASELINE.md`، `docs/SOURCES.md` و خروجی‌های نام‌گذاری‌شده در `docs/results/`)** — `P00-3` (ثبت ۴ حوزه × ۲ خانوادهٔ منبع آزاد با بررسی زندهٔ `robots.txt` از جمله `Crawl-delay: 15s` روی arXiv)، `P04-5` (خزش واقعی ۳۰ صفحه از ۳ میزبان با `29/30` استخراج موفق؛ صفحهٔ دوازدهم HTTP `404` بود و باگ حذف کل صفحه روی تگ `<html>` ویکی‌پدیا در `extract.py` کشف و رفع شد)، `P05-3..P05-5` (۷۸٬۵۵۲ کتاب گوتنبرگ + ۱٬۰۰۰ مقالهٔ علمی OpenAlex + مقالات خزش‌شده تا **۸۰٬۰۸۲ سند** با حجم `113.4 MB`، بازسازی `2.88s`، `p95=1.293 ms` و حین نوشتن هم‌زمان `p95=2.168 ms`)، `P06-5` (۲۰۰ پرسش دوزبانه: `dev Hit@10=0.850 / nDCG@10=0.827`، `test Hit@10=0.839 / nDCG@10=0.774`، `cross_lingual=14/30`) و `P08-3/P08-4` (آزمون بار HTTP ۶۰ ثانیه‌ای ۵ req/s با `0%` خطا، `server p95=98.73 ms` و کشف گلوگاه توکن‌سازی `/v1/suggest`).
- **بهینه‌سازی اندازه‌گیری‌شده روی همان ۸۰٬۰۸۲ سند (`docs/results/`)** — `SuggestCache` متصل به `state.generation` + جست‌وجوی پیشوندی FTS5 (`src/sarchu/discovery.py`، `api.py`) تأخیر `client p95` بار ۶۰ ثانیه‌ای را از `104.30 ms` به **`10.09 ms`** (**۱۰٫۳ برابر سریع‌تر**) و `server p95` را از `98.73 ms` به **`26.04 ms`** رساند؛ همچنین `tools/attach_langlinks.py` (۲ فراخوانی `langlinks` ویکی‌پدیا) دستهٔ `cross_lingual` را از `14/30` به **`25/30`** و `dev nDCG@10` را از `0.8265` به **`0.9098`** رساند.
- **رفع دو شکست بازبینی دور پنجم (`1fbd071`) روی `fix/review-round-5` (کامل)** —
  1. **کنترل وضعیت آینه درون تراکنش `apply_delta_bundle()` (`bundle.py`، `test_bundle.py`)**: پیش از هرگونه نوشتن روی کپی کاری مدیریت‌شده و درون همان تراکنش `BEGIN IMMEDIATE`، تابع `_validate_mirror_target_pointers()` فعال بودن مسیر و سازگاری `active_bundle.txt` / `active_work.txt` را می‌سنجد (رد مسیر غیرفعال با `inactive-work-db`) و سپس `stream_id` و `applied_seq` پایگاه با `active_state.json` مقایسه می‌شوند (رد `active-stream-mismatch` و `active-db-stale`). در صورت رد عملیات، پایگاه، `tombstones.jsonl`، `active_state.json` و `applied_seq.txt` دست‌نخورده می‌مانند؛ کاربرد پایگاه مستقل حفظ شده و حالت گذرای `db_seq > state.applied_seq` روی همان جریان پس از وقفهٔ نوشتن JSON همچنان قابل ادامه و تعمیر است.
  2. **اصلاح راهنمای بازیابی آزمایش‌شده**: تا زمانی که کپی کاری فعال دچار `active-db-stale` یا `active-stream-mismatch` است، فراخوانی مستقیم `rollback_bundle()` یا `install_bundle()` عمداً با `cannot-read-active-tombstones` رد می‌شود تا کنترل حذف‌ها دور زده نشود. مسیر بازیابی تأییدشده: (الف) بستن همهٔ اتصال‌های SQLite به کپی کاری آسیب‌دیده، (ب) بازیابی `sarchu.sqlite3` از پشتیبان یا تصویر کامل معتبر **همان `stream_id`** با `applied_seq >= active_state.json.applied_seq` روی `work/<slot>/sarchu.sqlite3` (بدون کاهش دستی `active_state.json`)، (پ) اجرای `sync_mirror_pointers(install_root)` و (ت) ادامهٔ اعمال دلتاها یا نصب بستهٔ کامل بعدی.
  3. **تست جدید**: `test_inactive_work_db_delta_rejected_and_interrupted_json_allows_next_delta` در `test_bundle.py` (همراه با ۳/۳ `tests/test_sarchu_delta_1fbd071.py`).
- **رفع سه ایراد بازبینی دور چهارم (`46028b7`) روی `fix/review-round-4` (کامل)** —
  1. **کنترل `stream_id` و `applied_seq` در `active_bundle_db()` و `sync_mirror_pointers()` (`bundle.py`، `test_bundle.py`)**: تابع مشترک `_check_active_db_matches_state()` یک سطر `sync_state` پایگاه فعال را با `active_state.json` مقایسه می‌کند. بازگرداندن کپی قدیمی‌تر (`db_seq < state.applied_seq`) با `active-db-stale` و جایگزینی با پایگاه مبدأ نامرتبط (`db_stream != state.stream_id`) حتی با شمارهٔ توالی برابر با `active-stream-mismatch` رد می‌شوند. `sync_mirror_pointers()` هرگز `active_state.json` را به عقب برنمی‌گرداند.
  2. **هم‌تراز کردن رو‌به‌جلو پس از وقفهٔ ثبت دلتا (`bundle.py`)**: در حالتی که تراکنش SQLite همان جریان ثبت شده (`db_stream == state.stream_id` و `db_seq > state.applied_seq`) اما نوشتن `active_state.json` قطع شده است، `sync_mirror_pointers()` به‌صورت اتمی `active_state.json`، `active_work.txt`، `active_bundle.txt` و `applied_seq.txt` را با توالی پایگاه هم‌تراز می‌کند و فراخوانی تکراری آن idempotent است. همچنین `apply_delta_bundle()` هنگام به‌روزرسانی متادیتای آینه از تطابق `work_slot` و `stream_id` استفاده می‌کند.
  3. **مسیر بازیابی مورد انتظار از خطای `active-db-stale` / `active-stream-mismatch` (اصلاح‌شده در دور پنجم)**: فایل `active_state.json` را دستی به عقب برنگردانید؛ فراخوانی مستقیم `rollback_bundle()` / `install_bundle()` پیش از بازیابی فایل کاری با `cannot-read-active-tombstones` متوقف می‌شود. ابتدا اتصال‌ها را ببندید، پشتیبان یا تصویر کامل معتبر همان `stream_id` با `applied_seq >= state.applied_seq` را روی `work/<slot>/sarchu.sqlite3` بازیابی و `sync_mirror_pointers()` را اجرا کنید و سپس دلتا یا بستهٔ بعدی را اعمال کنید.
  4. **تست جدید**: `test_repair_rejects_stale_or_unrelated_db_is_idempotent_and_allows_next_delta` در `test_bundle.py` (همراه با ۳/۳ `tests/test_sarchu_mirror_46028b7.py`).
- **رفع چهار ایراد بازبینی دور سوم (`6967417`) روی `fix/review-round-3` (کامل)** —
  1. **فعال‌سازی اتمی واحد و بازیابی ناقص (`bundle.py`، `test_bundle.py`)**: فایل وضعیت واحد `active_state.json` نقطهٔ commit اتمی تعویض نسخه شد (`bundle_id`، `work_slot`، `schema_version`، `stream_id`، `applied_seq`). در `active_bundle_db()` هر اختلافی میان `active_state.json` و اشاره‌گرهای سازگاری (`active_bundle.txt` و `active_work.txt`) با `incomplete-activation` رد می‌شود؛ گم شدن `active_work.txt` به‌تنهایی از روی `active_state.json` روی کپی کاری صحیح بازیابی می‌شود؛ در نبود `active_state.json` و `active_work.txt` هرگز به `releases/<id>/` در حضور پوشهٔ `work/` یا حذف‌های غایب در دفتر `tombstones.jsonl` بازگشت داده نمی‌شود (`missing-active-work`). تابع `sync_mirror_pointers()` اشاره‌گرهای سازگاری و `applied_seq.txt` را پس از وقفه از روی `active_state.json` و `sync_state` پایگاه فعال بازسازی می‌کند. مسیر سازگاری برای آینه‌های واقعاً قدیمی (بدون `active_state.json`، `active_work.txt`، `work/` و حذف تطبیق‌نشده) با تست مستقل حفظ شد.
  2. **اولین دلتا در مبدأ ارتقایافته (`bundle.py`)**: هنگام `create_full_bundle(..., sanitize=True, rotate_stream=True)` شمارندهٔ `sqlite_sequence` برای `outbox` پس از پاک‌سازی صفر می‌شود تا اولین رویداد جدید شمارهٔ `1` بگیرد و ساخت دلتا از `base_seq=0` موفق شود، در حالی که تشخیص شکاف واقعی (`delta-gap`)، رد دلتای جریان قبلی (`delta-stream-mismatch`) و حفظ توالی در بازصادرسازی هم‌جریان دست‌نخورده می‌مانند.
  3. **تشخیص بازسازی هم‌اندازهٔ `VectorIndex` (`hybrid.py`، `test_extensions.py`)**: شناسهٔ یکتای نمونهٔ `_instance_id` (UUID4) با هزینهٔ O(1) در `_hybrid_signature()` افزوده شد تا دو ساخت مستقل هم‌اندازه با تعداد تغییر یکسان با `StaleCursor` از هم تفکیک شوند، بدون پردازش مجدد نمایه در هر پرسش.
  4. **تست‌های جدید**: `test_atomic_activation_recovery_missing_state_and_legacy_mirror` در `test_bundle.py` و بررسی `remove_doc` بی‌اثر در `test_extensions.py` (همراه با ۴/۴ `tests/test_sarchu_recovery_6967417.py`).
- **رفع شش شکست بازبینی دور دوم (`307493f`) روی `fix/review-round-2` (کامل)** —
  1. **حفظ `applied_seq` در بازصادرسازی و تفکیک نقش مبدأ (`bundle.py`، `test_bundle.py`)**: `create_full_bundle` مقدار `outbox_seq = max(MAX(outbox.seq), sync_state.applied_seq)` را حفظ می‌کند تا بازصادرسازی از آینهٔ پاک‌سازی‌شده (با `outbox` خالی) موقعیت جریان را صفر نکند. برای تبدیل عمدی یک کپی به مبدأ جدید، گزینهٔ صریح `rotate_stream=True` یک `stream_id` تازه تولید می‌کند. `create_delta_bundle` نیز با دیدن `MAX(outbox.seq) < sync_state.applied_seq` خطای `delta-source-incomplete` می‌دهد.
  2. **تطبیق صادقانهٔ `applied_seq` پس از `rollback` و `install-older` (`bundle.py`، `test_bundle.py`)**: هنگام تطبیق حذف‌های غایب روی نسخهٔ قدیمی‌تر، `applied_seq` فقط زمانی به شمارهٔ نسخهٔ فعال ارتقا می‌یابد که هم‌ارزی کامل اسناد، موجودیت‌ها، نام‌های جایگزین، یال‌ها و پوشش `tombstones` اثبات شود (مثل حذف خالص در تست قبلی)؛ در غیر این صورت `applied_seq` روی موقعیت واقعی نسخهٔ قدیمی‌تر می‌ماند تا همگام‌سازی بعدی تمام ویرایش‌های جاافتاده را دریافت کند.
  3. **جداسازی نسخهٔ تغییرناپذیر `releases/<id>/` از کپی کاری مدیریت‌شده `work/<slot>/sarchu.sqlite3` (`bundle.py`، `test_bundle.py`)**: `install_bundle` و `rollback_bundle` نسخهٔ ثابت را در `releases/<id>/` دست‌نخورده نگه می‌دارند و مسیر کپی کاری مدیریت‌شده تحت `work/` (ردیابی‌شده با `active_work.txt`) را برمی‌گردانند. اگر `work/<id>/` با دلتا تغییر کرده باشد، `rollback_bundle` هنگام بازگشت یک کپی تازه از `releases/<id>/` می‌سازد؛ `active_bundle_db` برای آینه‌های قدیمی بدون `active_work.txt` همچنان سازگار است.
  4. **نشانگر مستقل صفحه‌بندی و مرز دقیق `WINDOW` در جست‌وجوی ترکیبی (`hybrid.py`، `test_extensions.py`)**: نشانگر ترکیبی با قالب `<version>.<signature>.h.<hybrid_sig>.<offset>` به نسخهٔ نمایه، امضای پرسش، نسخهٔ مدل/توکنایزر/بردار، تغییرات `VectorIndex` و `rrf_k` متصل است. هرگونه قطع مدل، تغییر پیکربندی یا جابه‌جایی بین مسیر متنی و ترکیبی در صفحهٔ دوم با `StaleCursor` رد می‌شود (در حالی که بازگشت صفحهٔ اول به BM25 دست‌نخورده می‌ماند). همچنین هر دو مسیر متنی و برداری `WINDOW + 1` نامزد واکشی می‌کنند تا برای دقیقاً ۱۰۰ نتیجه `truncated=False` و برای ۱۰۱ نتیجه `truncated=True` باشد.
  5. **رفتار رد ایمن و بازیابی مورد انتظار (مستند و تست‌شده)**:
     - `immutable-release-db`: نوشتن مستقیم دلتا روی `releases/<id>/sarchu.sqlite3` عمداً رد می‌شود تا نسخهٔ بازگشت معتبر بماند؛ بازیابی مورد انتظار: استفاده از مسیر کپی کاری برگردانده‌شده از `install_bundle()`/`active_bundle_db()` یا یک کپی مستقل.
     - `delta-source-incomplete`: صادرات دلتا از آینهٔ پاک‌سازی‌شده/ناقص رد می‌شود؛ بازیابی مورد انتظار: صادرات از پایگاه مبدأ اصلی یا ارتقا با `create_full_bundle(..., rotate_stream=True)`.
     - `delta-gap` / `delta-sequence-mismatch` / `delta-stream-mismatch` / `delta-sequence-regression`: در صورت نبود تاریخچهٔ پیوسته یا عدم تطابق توالی/جریان رد می‌شوند و پایگاه فعال بدون پیشروی دروغین سالم می‌ماند؛ بازیابی مورد انتظار: دریافت دلتا از `applied_seq` واقعی مقصد یا نصب تصویر کامل تازه.
     - `hybrid-cursor-stale` / `stale-cursor` (`StaleCursor`): هنگام تغییر مسیر رتبه‌بندی، `rrf_k` یا محتوای `VectorIndex` در میانهٔ صفحه‌بندی رد می‌شود؛ بازیابی مورد انتظار: شروع دوبارهٔ صفحه‌بندی با `cursor=None`.
  6. **تست‌های جدید**: `test_reexport_multi_edit_delta_and_stream_rotation`، `test_intentional_rejections_keep_active_release_healthy_and_seq_truthful` و `test_hybrid_window_exact_100_vs_101_and_cursor_error_paths` (همراه با ۶/۶ `tests/test_sarchu_recheck_307493f.py`).
- **رفع شش ایراد بازبینی `ea8dbab` روی `fix/review-regressions` (کامل)** —
  1. **بسته‌های آفلاین (`249ed69` · `store.py`، `bundle.py`، `test_store.py`، `test_bundle.py`)**: مهاجرت اتمی `v6 → v7` جدول `sync_state` (`stream_id` و `applied_seq`) را بدون تغییر `state.generation` اضافه کرد (به‌روزرسانی `applied_seq` روی مهاجرت از `MAX(outbox.seq)`). `create_full_bundle` مقدار `stream_id` و `outbox_seq` را پیش از پاک‌سازی ثبت و در `sync_state` ذخیره می‌کند. `install_bundle` دفتر حذف پایدار `tombstones.jsonl` را پیش از جابه‌جایی اشاره‌گر به‌صورت اتمی به‌روز می‌کند. `rollback_bundle` (و نصب بستهٔ قدیمی‌تر) در صورت نبودن حذف‌های جدیدتر در نسخهٔ هدف، یک نسخهٔ جدید تغییرناپذیر `<id>-rc-<hash>` را در فضای موقت می‌سازد، `releases/<id>/` اصلی را دست‌نخورده نگه می‌دارد، `applied_seq` را عقب نمی‌برد و در صورت خرابی دفتر حذف یا نبود کلید برای بستهٔ امضاشده fail-closed خطا می‌دهد. `apply_delta_bundle` تطابق `stream_id`، `base_seq` و `sync_state.applied_seq` را درون همان تراکنش `BEGIN IMMEDIATE` کنترل و به‌روز می‌کند، پس از commit فایل‌های `tombstones.jsonl` و `applied_seq.txt` آینه را نیز هماهنگ می‌کند و پخش مجدد بستهٔ قدیمی را حتی با `applied_seq.txt` کهنه رد می‌کند.
  2. **تازگی و سیاست ناشر (`58ebd37` · `refresh.py`، `test_refresh.py`)**: پارامتر `revisit_seconds: float | None = None` حالت یک‌باره (`None` → `done` برای حفظ `tests/test_refresh.py`) را از حالت دوره‌ای (زمان‌بندی مجدد `pending` در `now + revisit_seconds + jitter_seconds` با `attempts=0` و حفظ محدودیت‌های robots/سهمیه/cooldown) جدا کرد؛ همچنین در پاسخ `304` پیش از زمان‌بندی مجدد، دستور `noindex` (هدر یا متا) اعمال و سند و اعتبارسنج‌ها حذف می‌شوند، در حالی که پاسخ عادی `304` سند و `state.generation` را حفظ می‌کند.
  3. **جست‌وجوی ترکیبی (`683bb7b` · `hybrid.py`، `test_extensions.py`)**: همهٔ نامزدهای متنی (استخر `WINDOW = 100`) و برداری (از طریق `predicate` درون `VectorIndex.search` پیش از برش `limit`) پیش از `rrf_fuse` و محدودسازی روی زبان، نوع، دسترسی آفلاین، موضوع و نسخهٔ سند فیلتر می‌شوند؛ همچنین `document()` از واژه‌های `parse()` استفاده می‌کند و `next_cursor`، `truncated` و `related` از فهرست نهایی محاسبه می‌شوند.
  4. **فرمان‌های اجراشده**: `uv run --frozen ruff format`، `uv run --frozen ruff check`، `uv run --frozen mypy src` و `bash tools/check.sh` (شامل `pytest` ۵۳/۵۳ و `tools/evaluate.py` dev ۲۱/۲۱، test ۹/۹). در `tests/test_sarchu_review.py` هیچ تغییری داده نشد.
- **یافته‌های تکمیلی باز از `docs/REVIEW-ea8dbab.md` (در این مأموریت تغییر نکرده‌اند)** —
  - `tools/real_crawl_pilot.py` کار را پیش از ثبت سند تمام‌شده علامت می‌زند و از ماشین وضعیت `apply_fetch_outcome` استفاده نمی‌کند.
  - `tools/eval_200.py` حداکثر ۲۰ نتیجه با تطبیق زیررشته را می‌شمارد (`Hit@20`)؛ برای `Recall@50` و `nDCG@10` معتبر، فهرست اسناد مرتبط و داوری انسانی لازم است.
  - گزارش `p05-scale-and-p08-http-load-80k.json` عمدتاً شامل ۷۸٬۵۵۲ رکورد فرادادهٔ گوتنبرگ و ۱٬۰۰۰ رکورد OpenAlex است و نباید به ۸۰ هزار صفحهٔ کامل وب تعمیم داده شود.
  - مسیر `POST /v1/suggest` در رابط وب هنگام تایپ متصل نیست و `hybrid_retrieve`، جست‌وجوی زنده و `research.py` هنوز در مسیر اصلی جست‌وجوی API/رابط فعال نشده‌اند.
- **مواردی که همچنان واقعاً بازند** — خزش کامل ۵۰۰ صفحه، آزمون پایداری ۱ ساعته، دامنه/TLS و پایلوت با کاربران واقعی انسانی، دانلود/مقایسهٔ مدل واقعی ONNX (`P09`)، کلید ارائه‌دهندهٔ زندهٔ مجاز (`P10`)، مدل مولد اختیاری (`P11-3`)، سهمیهٔ ترافیک ماهانه و تصمیم ارتقای `P12`.

### کارهای نیازمند VPS یا مجوز منبع (جدا از توسعهٔ آفلاین)

- بررسی مشخصات واقعی سرور مقصد، سهمیهٔ ترافیک، موقعیت شبکه و آزمون ظرفیت (`P00-1`، `P00-2`).
- تصمیم مجوز برای دو خانوادهٔ منبع مستقل در هر حوزه (`P00-3`) و تکمیل اطلاعات تماس واقعی `User-Agent` پیش از هر خزش.
- خزش واقعی آزمایشی روی سه منبع مجاز (`P04-5`) و پذیرش نهایی ۱۰ هزار متن واقعی روی VPS.

### نکات مهم برای حفظ کار فعلی

1. نام پیش‌فرض پایگاه `data/sarchu.sqlite3` است. گزینهٔ `--db` پیش از نام فرمان می‌آید. فقط یک نویسنده داشته باشید. نسخهٔ طرح اکنون **۷** است؛ پیش از ارتقای پایگاه نسخهٔ ۱ تا ۶، سرویس را متوقف و پشتیبان سازگار تهیه کنید. اجرای `sarchu verify` مهاجرت اتمی تا نسخهٔ ۷ را بدون تغییر `state.generation` در مهاجرت‌های `v2 → v7` انجام می‌دهد (در مهاجرت `v6 → v7` مقدار `sync_state.applied_seq` از `MAX(outbox.seq)` مقداردهی و یک `stream_id` یکتا تولید می‌شود). توجه: بسته‌های قدیمی نسخهٔ ۶ با نسخهٔ ۷ رد می‌شوند (`incompatible-schema-version`)؛ برای بازگشت به نسخهٔ قبلی برنامه، پشتیبان قبل از مهاجرت را بازیابی کنید.
2. مقدار `allow_crawl`، `daily_request_limit` و سقف بایت منبع تازه صفرند، `license_decision` برابر `'undecided'` است، `crawl_state.paused` به‌صورت پیش‌فرض `1` (متوقف) و `user_agent` فاقد تماس پیکربندی‌شده است. ورود دستی هرگز به معنی صدور مجوز خزش نیست. ورودی را از فایل‌های مجاز بگیرید. برای همگام‌سازی بسته‌ها، `releases/<id>/` نسخهٔ تغییرناپذیر است، `apply_delta_bundle` روی کپی کاری `work/<slot>/sarchu.sqlite3` (یا کپی مستقل) اجرا می‌شود و `active_state.json` نقطهٔ commit واحد است؛ پس از وقفه در نوشتن اشاره‌گرهای سازگاری (`incomplete-activation`) از `sync_mirror_pointers()` استفاده کنید و فایل‌های `active_state.json`، `active_work.txt`، `active_bundle.txt`، `applied_seq.txt` و `tombstones.jsonl` را کنار هم حفظ کنید.
3. رابط فقط به `127.0.0.1` گوش می‌دهد. آن را بدون احراز هویت، محدودیت نرخ و کنترل استقرار به اینترنت عمومی باز نکنید. پیوند منبع خارجی فقط با انتخاب کاربر باز می‌شود. در حالت محلی سلامت آن پیوند به‌صورت آنلاین بررسی نمی‌شود.
4. هنگام تست، Starlette برای استفاده از httpx در TestClient هشدار تغییر آینده می‌دهد. به‌روزرسانی وابستگی آزمون را جداگانه بررسی کنید. تست‌ها با فایل قفل فعلی گذشتند.
5. برای تغییرات نسخهٔ بعد، پوشه‌های داده، گزارش‌های خصوصی، محیط مجازی و بسته‌های دانلودشده را وارد Git نکنید. پیش از تحویل، `git status -sb` و آخرین شناسهٔ راه‌دور را با نسخهٔ محلی مقایسه کنید.

</div>

<div dir="rtl">

# بستهٔ اجرای آفلاین

روی یک دستگاه **متصل و سازگار با مقصد** با همان سیستم‌عامل، پردازنده، معماری کتابخانهٔ سیستم و نسخهٔ جزئی پایتون، از ریشهٔ مخزن اجرا کنید. به Bash، ابزار sha256sum، پایتون دارای pip و venv و uv نیاز است.

<div dir="ltr">

```bash
bash tools/prepare_offline.sh dist/offline
```

</div>

پوشهٔ ساخته‌شده شامل wheel برنامه، فایل‌های وابستگی با نسخه و هش ثابت، اسکریپت نصب، دادهٔ نمونه و اعلان مجوز است. آن را از مسیر مطمئن به دستگاه بدون اینترنت منتقل کنید. checksum برای تشخیص خرابی انتقال است و اصالت فرستنده را تأیید نمی‌کند. روی مقصد به همان نسخهٔ پایتون، SQLite با FTS5، venv، pip، Bash و sha256sum نیاز دارید. در یک پوشهٔ تازه اجرا کنید.

<div dir="ltr">

```bash
cd offline
bash install_offline.sh
.venv/bin/sarchu --db data/demo.db serve
```

</div>

[مرورگر همان دستگاه](http://127.0.0.1:8790/) را باز کنید. برنامه فقط به آدرس محلی گوش می‌دهد. برای دسترسی شخصی به VPS می‌توانید روی کامپیوتر خود با `ssh -N -L 8790:127.0.0.1:8790 USER@HOST` تونل بزنید و لینک بالا را باز کنید. این راه‌حل نیازمند دسترسی شبکه به VPS است. اگر آن مسیر هم قطع شود، نسخه‌ای از بسته و داده را روی دستگاه قابل دسترس نگه دارید.

## استفاده از رکوردهای خودتان

ورودی UTF-8 و هر خط یک شیء JSON است. نمونه‌ها در `examples/demo.jsonl` و قرارداد دقیق در `src/sarchu/store.py` قرار دارند. از داخل مخزن پس از نصب با uv اجرا کنید.

<div dir="ltr">

```bash
uv run --frozen sarchu --db data/my.db import records.jsonl
uv run --frozen sarchu --db data/my.db stats
uv run --frozen sarchu --db data/my.db verify
uv run --frozen sarchu --db data/my.db search 'مریم میرزاخانی' --lang fa
uv run --frozen sarchu --db data/my.db serve
```

</div>

در نصب آفلاین، به جای `uv run --frozen sarchu` از `.venv/bin/sarchu` استفاده کنید. برای هر پایگاه فقط یک واردکننده اجرا شود. پس از قطع فرایند همان فایل را دوباره وارد کنید. سطرهای ثبت‌شدهٔ بدون تغییر دوباره افزوده نمی‌شوند. سطرهای نامعتبر رد می‌شوند. کد خروجی ۲ نشانهٔ رد شدن دست‌کم یک سطر است. در این حالت ۲۰ خطای اول را در گزارش ببینید.

- فیلدهای الزامی شامل `title`، `url` عمومی HTTP یا HTTPS، `lang`، `license` و `content_level` هستند. برای `metadata` متن خالی و برای `abstract` یا `full_text` متن مجاز در `text` لازم است. مسئولیت بررسی اجازهٔ ذخیره و نمایش با آماده‌کنندهٔ فایل است.
- `aliases` و `topics` فهرست رشته هستند. تاریخ‌های دریافت و انتشار در صورت موجود بودن با UTC ثبت می‌شوند. هر سطر حداکثر یک MiB و متن اصلی حداکثر ۳۰۰ هزار نویسه است.
- دستور `delete URL` رکورد را حذف و نشانی را در همان پایگاه مسدود می‌کند. مسیر بازگردانی عمدی هنوز ساخته نشده است. `rebuild` نمایهٔ FTS را از سطرهای موجود بازسازی می‌کند و جایگزین بازیابی پشتیبان یا نرمال‌سازی مجدد نیست.
- برای نسخهٔ دوم، ساده‌ترین مسیر فعلی انتقال فایل‌های JSONL مجاز و وارد کردن دوباره در پایگاه خالی است. پیش از خروجی گرفتن، حذف‌ها را اعمال کنید. برنامه هنوز همگام‌سازی حذف‌ها، امضای تصویر یا مدیریت خودکار نسخه ندارد.

## آزمایش با فهرست کتاب

[راهنمای منبع](https://www.gutenberg.org/ebooks/offline_catalogs.html) و [فایل فشردهٔ فراداده](https://www.gutenberg.org/cache/epub/feeds/pg_catalog.csv.gz) را بررسی و فایل را یک بار در ریشهٔ پروژه در پوشهٔ `data` با نام `pg_catalog.csv.gz` ذخیره کنید. این مبدل فقط فایل محلی را می‌خواند.

<div dir="ltr">

```bash
uv run --frozen python tools/catalog.py data/pg_catalog.csv.gz --output data/books.jsonl --limit 10000
uv run --frozen sarchu --db data/books.db import data/books.jsonl
uv run --frozen sarchu --db data/books.db verify
uv run --frozen python tools/bench_catalog.py data/books.db
uv run --frozen sarchu --db data/books.db serve
```

</div>

این نمونه فقط عنوان، نام‌های نویسندگان در فیلد جست‌وجوی جایگزین و موضوع‌های ثبت‌شده را وارد می‌کند. زبان اول هر رکورد استفاده می‌شود. هیچ متن کتابی دانلود یا ذخیره نمی‌شود. در جست‌وجوی این مجموعه فیلتر «متن ذخیره‌شده» را خاموش بگذارید. فایل CSV منبع به‌روز می‌شود و ممکن است خروجی بعدی فرق کند.

</div>

from sarchu.extract import (
    ExistingSignature,
    build_shingles,
    classify_duplicate,
    content_digest,
    detect_language,
    extract_html,
    parse_robots_directives,
)


def test_html_extraction_persian_boilerplate_and_directives():
    html = """<!doctype html>
    <html lang="fa-IR">
      <head>
        <meta charset="utf-8">
        <title>هندسهٔ مریم میرزاخانی</title>
        <meta name="author" content="تحریریه">
        <meta property="article:published_time" content="2026-01-01T10:00:00Z">
        <meta name="robots" content="index, follow">
        <link rel="canonical" href="https://example.org/articles/mirzakhani?utm_source=x">
      </head>
      <body>
        <nav><a href="/menu">منو تبلیغات</a></nav>
        <div class="sidebar promo">تبلیغ نباید بماند</div>
        <script>alert('bad')</script>
        <main>
          <article>
            <h1>هندسهٔ مریم میرزاخانی</h1>
            <p>مریم میرزاخانی پژوهش‌های مهمی دربارهٔ سطوح ریمانی و هندسهٔ هذلولوی انجام داد.</p>
            <p>مطالعهٔ <a href="/riemann">سطوح ریمانی</a> و <a rel="nofollow" href="/ad">تبلیغ</a>.</p>
          </article>
        </main>
        <footer>کپی‌رایت</footer>
      </body>
    </html>""".encode()

    page = extract_html(
        html,
        page_url="https://example.org/articles/mirzakhani?ref=home",
        content_type="text/html; charset=utf-8",
        x_robots_tags=("googlebot: noindex", "sarchubot: noarchive"),
    )
    assert page.title == "هندسهٔ مریم میرزاخانی"
    assert page.lang == "fa"
    assert page.author == "تحریریه"
    assert page.published_at == "2026-01-01T10:00:00Z"
    assert page.canonical_url == "https://example.org/articles/mirzakhani"
    assert page.source_url == "https://example.org/articles/mirzakhani?ref=home"
    assert "سطوح ریمانی" in page.text
    assert "تبلیغ نباید بماند" not in page.text
    assert "alert" not in page.text
    assert "کپی‌رایت" not in page.text
    assert page.directives.noindex is False
    assert page.directives.noarchive is True
    assert page.links == ("https://example.org/riemann",)

    # Root/content tags carrying CSS feature flags (e.g. Wikipedia Vector 2022) must never be skipped.
    flagged = extract_html(
        '<html lang="en" class="vector-feature-language-in-header-enabled">'
        '<body class="with-sticky-menu"><main id="content">'
        "<p>Real encyclopedia content must survive extraction.</p>"
        "</main></body></html>",
        page_url="https://en.wikipedia.org/wiki/Sample",
    )
    assert "Real encyclopedia content" in flagged.text

    # Stricter directive wins over permissive meta tag.
    strict = parse_robots_directives(["index, follow", "noindex", "nofollow"])
    assert strict.noindex and strict.nofollow
    nofollow_page = extract_html(
        html,
        page_url="https://example.org/articles/mirzakhani",
        x_robots_tags=("nofollow",),
    )
    assert nofollow_page.links == ()


def test_language_detection_and_duplicate_rules():
    assert detect_language("این یک متن فارسی است دربارهٔ هندسه") == "fa"
    assert detect_language("هذه مقالة عن الهندسة في الرياضيات", html_lang="ar") == "ar"
    assert detect_language("A short note about hyperbolic geometry") == "en"

    base_text = " ".join(f"word{i}" for i in range(40))
    page = extract_html(
        f"<html lang='en'><body><article><p>{base_text}</p></article></body></html>",
        page_url="https://news.example/story-a",
    )
    exact_repost = ExistingSignature(
        url="https://mirror.example/story-a",
        canonical_url="https://mirror.example/story-a",
        lang="en",
        digest=content_digest(base_text.upper()),
        shingles=build_shingles(base_text),
    )
    assert classify_duplicate(page, [exact_repost]).kind == "exact"

    near_text = " ".join([f"word{i}" for i in range(38)] + ["extra1", "extra2"])
    near_repost = ExistingSignature(
        url="https://mirror.example/story-b",
        canonical_url="https://mirror.example/story-b",
        lang="en",
        digest=content_digest(near_text),
        shingles=build_shingles(near_text),
    )
    match = classify_duplicate(page, [near_repost])
    assert match.kind == "near" and match.similarity >= 0.80

    # Translations in a different language must not be collapsed as duplicates.
    translation = ExistingSignature(
        url="https://fa.example/story-a",
        canonical_url="https://fa.example/story-a",
        lang="fa",
        digest=page.digest,
        shingles=page.shingles,
    )
    assert classify_duplicate(page, [translation]).kind == "unique"

    # Short critiques/quotes are not merged as near duplicates.
    short_page = extract_html(
        "<html lang='en'><body><p>A brief critical quote of twelve words here only for testing.</p></body></html>",
        page_url="https://blog.example/critique",
    )
    short_other = ExistingSignature(
        url="https://origin.example/quote",
        canonical_url="https://origin.example/quote",
        lang="en",
        digest=content_digest("different"),
        shingles=build_shingles("A brief critical quote of twelve words here only for review."),
    )
    assert classify_duplicate(short_page, [short_other]).kind == "unique"

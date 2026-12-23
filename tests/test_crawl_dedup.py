"""Parity, invalidation and memory-bound tests for SignatureCache (perf/crawl-dedup)."""

from sarchu.crawler import (
    CrawlConfig,
    CrawlLicenseRule,
    SignatureCache,
    crawl_batch,
    reset_signature_cache,
)
from sarchu.extract import (
    ExistingSignature,
    build_shingles,
    classify_duplicate,
    content_digest,
    extract_html,
)
from sarchu.fetch import FetchResponse
from sarchu.policy import (
    SourcePolicy,
    configure_crawler,
    record_robots,
    set_global_pause,
    set_source_policy,
)
from sarchu.queue import enqueue
from sarchu.store import Document, database, delete, upsert

T0 = 1_767_225_600.0
UA = "SarchuBot/0.3 (+mailto:ops@example.org)"


def _reference_existing(db, limit: int = 500) -> list[ExistingSignature]:
    rows = db.execute(
        "SELECT url, lang, body FROM documents ORDER BY id DESC LIMIT ?", (limit,)
    ).fetchall()
    return [
        ExistingSignature(
            url=str(r["url"]),
            canonical_url=str(r["url"]),
            lang=str(r["lang"]),
            digest=content_digest(str(r["body"])),
            shingles=build_shingles(str(r["body"])),
        )
        for r in rows
        if r["body"]
    ]


def _page(url: str, body: str, lang: str = "en"):
    html = f'<html lang="{lang}"><head><title>Title</title></head><body><main><p>{body}</p></main></body></html>'.encode()
    return extract_html(html, page_url=url)


def test_signature_cache_parity_exact_near_translation_update_delete_and_restart(tmp_path):
    db_path = tmp_path / "parity.db"
    cache = SignatureCache(max_entries=500)
    en_base = " ".join(f"geometry_term_{i}" for i in range(60))
    en_near = " ".join(f"geometry_term_{i}" if i != 5 else "altered_word" for i in range(60))
    fa_base = " ".join(f"هندسه_واژه_{i}" for i in range(60))
    fa_near = " ".join(f"هندسه_واژه_{i}" if i != 10 else "واژه_متفاوت" for i in range(60))

    with database(db_path, write=True) as db:
        with db:
            upsert(
                db,
                Document(
                    url="https://a.example/en1",
                    title="EN Base",
                    lang="en",
                    content_level="full_text",
                    license="CC0-1.0",
                    text=en_base,
                ),
            )
            upsert(
                db,
                Document(
                    url="https://a.example/fa1",
                    title="FA Base",
                    lang="fa",
                    content_level="full_text",
                    license="CC0-1.0",
                    text=fa_base,
                ),
            )

        # Warm cache once and assert exact parity across all match categories.
        ref = _reference_existing(db)
        for candidate in (
            _page("https://b.example/en-exact", en_base, "en"),
            _page("https://b.example/en-near", en_near, "en"),
            _page("https://b.example/en-diff-lang", en_base, "fr"),
            _page("https://b.example/fa-exact", fa_base, "fa"),
            _page("https://b.example/fa-near", fa_near, "fa"),
            _page("https://a.example/en1", "brand new body for same canonical", "en"),
            _page("https://b.example/unique", " ".join(f"fresh_{i}" for i in range(40)), "en"),
        ):
            got = cache.classify(db, candidate)
            expected = classify_duplicate(candidate, ref)
            assert got.kind == expected.kind
            assert got.matched_url == expected.matched_url
            if expected.kind == "near":
                assert got.similarity == expected.similarity

        # Second pass hits cache without recomputing existing documents.
        misses_after_warm = cache.stats()["misses"]
        hits_before = cache.stats()["hits"]
        cache.classify(db, _page("https://b.example/en-exact", en_base, "en"))
        assert cache.stats()["misses"] == misses_after_warm
        assert cache.stats()["hits"] > hits_before

        # Updating a URL replaces its signature immediately (old body no longer matches).
        new_en = " ".join(f"replacement_token_{i}" for i in range(60))
        with db:
            upsert(
                db,
                Document(
                    url="https://a.example/en1",
                    title="EN Updated",
                    lang="en",
                    content_level="full_text",
                    license="CC0-1.0",
                    text=new_en,
                ),
            )
        assert cache.classify(db, _page("https://c.example/old", en_base, "en")).kind == "unique"
        assert cache.classify(db, _page("https://c.example/new", new_en, "en")).kind == "exact"

        # Deleting a document evicts its signature immediately.
        delete(db, "https://a.example/fa1", reason="publisher-noindex")
        assert cache.classify(db, _page("https://c.example/fa", fa_base, "fa")).kind == "unique"
        # Tombstoned URL remains blocked from re-insertion.
        with db:
            assert (
                upsert(
                    db,
                    Document(
                        url="https://a.example/fa1",
                        title="FA Blocked",
                        lang="fa",
                        content_level="full_text",
                        license="CC0-1.0",
                        text=fa_base,
                    ),
                )
                == "blocked"
            )

        # Restart (fresh cache) reproduces identical detection from SQLite.
        fresh_cache = SignatureCache(max_entries=500)
        assert (
            fresh_cache.classify(db, _page("https://c.example/new", new_en, "en")).kind == "exact"
        )


def test_signature_cache_memory_bounds_oversized_fallback_and_db_swap(tmp_path):
    db_path = tmp_path / "swap.db"
    # Tiny caps force both deindexing/fallback and entry eviction paths.
    cache = SignatureCache(max_entries=3, max_total_shingles=80, max_indexed_shingles_per_doc=10)
    big_a = " ".join(f"big_alpha_{i}" for i in range(40))
    big_a_near = " ".join(f"big_alpha_{i}" if i != 20 else "big_changed" for i in range(40))
    with database(db_path, write=True) as db, db:
        upsert(
            db,
            Document(
                url="https://s.example/big",
                title="Big",
                lang="en",
                content_level="full_text",
                license="CC0-1.0",
                text=big_a,
            ),
        )
    with database(db_path) as db:
        # Even though big_a exceeds max_indexed_shingles_per_doc, staged SQLite fallback catches near dup.
        res = cache.classify(db, _page("https://s.example/other", big_a_near, "en"))
        assert res.kind == "near" and res.matched_url == "https://s.example/big"
        st = cache.stats()
        assert st["entries"] <= 3
        assert st["stored_signature_shingles"] <= 80
        assert st["inverted_index_shingles"] <= 80
        assert st["disk_fallback_docs"] == 1
        assert st["disk_fallback_reads"] >= 1

    # Replace DB file at the exact same path with different content (row_digest changes).
    db_path.unlink()
    other_body = " ".join(f"different_db_{i}" for i in range(40))
    with database(db_path, write=True) as db, db:
        upsert(
            db,
            Document(
                url="https://s.example/big",
                title="Other",
                lang="en",
                content_level="full_text",
                license="CC0-1.0",
                text=other_body,
            ),
        )
    with database(db_path) as db:
        assert cache.classify(db, _page("https://s.example/check", big_a, "en")).kind == "unique"
        assert (
            cache.classify(db, _page("https://s.example/check2", other_body, "en")).kind == "exact"
        )


def test_signature_cache_multi_copy_edits_and_strict_memory_accounting(tmp_path):
    db_path = tmp_path / "multicopy.db"
    shared = " ".join(f"persian_english_token_{i}" for i in range(45))
    edited = " ".join(f"revised_unique_token_{i}" for i in range(45))
    cache = SignatureCache(max_entries=500, max_total_shingles=60, max_indexed_shingles_per_doc=60)
    with database(db_path, write=True) as db:
        with db:
            for idx in (1, 2, 3):
                upsert(
                    db,
                    Document(
                        url=f"https://m.example/{idx}",
                        title=f"Copy {idx}",
                        lang="en",
                        content_level="full_text",
                        license="CC0-1.0",
                        text=shared,
                    ),
                )
        # Warm cache: doc 3 matches first (newest), only <=60 shingles retained in RAM.
        probe = _page("https://m.example/probe", shared, "en")
        assert cache.classify(db, probe).matched_url == "https://m.example/3"
        st = cache.stats()
        assert st["stored_signature_shingles"] <= 60
        assert st["inverted_index_shingles"] <= 60
        assert st["disk_fallback_docs"] >= 1

        # Editing doc 3 moves match to doc 2; deleting doc 2 moves match to doc 1.
        with db:
            upsert(
                db,
                Document(
                    url="https://m.example/3",
                    title="Copy 3 Edited",
                    lang="en",
                    content_level="full_text",
                    license="CC0-1.0",
                    text=edited,
                ),
            )
        assert cache.classify(db, probe).matched_url == "https://m.example/2"
        delete(db, "https://m.example/2", reason="noindex")
        assert cache.classify(db, probe).matched_url == "https://m.example/1"
        delete(db, "https://m.example/1", reason="deleted")
        assert cache.classify(db, probe).kind == "unique"


def test_crawler_uses_cache_and_blocks_noindex_and_repost(tmp_path):
    reset_signature_cache()
    db_path = tmp_path / "crawl_opt.db"
    origin = "https://pub.example"
    shared = " ".join(f"shared_article_word_{i}" for i in range(40))
    html = (
        f'<html lang="en"><head><title>First</title></head>'
        f"<body><main><p>{shared}</p></main></body></html>"
    ).encode()
    with database(db_path, write=True) as db:
        configure_crawler(db, user_agent=UA, max_global_in_flight=2, now=T0)
        set_global_pause(db, False, reason="test", now=T0)
        set_source_policy(
            db,
            SourcePolicy(
                origin=origin,
                allow_crawl=True,
                license_decision="approved",
                daily_request_limit=50,
                daily_byte_limit=1_000_000,
                min_interval_seconds=1.0,
            ),
        )
        record_robots(db, origin, status=200, body="User-agent: *\nAllow: /\n", fetched_at=T0)
        enqueue(db, f"{origin}/p1", now=T0)
        enqueue(db, f"{origin}/p2", now=T0)
        enqueue(db, f"{origin}/p3-noindex", now=T0)

        def fetch(url, **kw):
            tags = ("noindex",) if "noindex" in url else ()
            return FetchResponse(url, 200, "text/html", html, len(html), None, None, None, tags, ())

        for step in (T0, T0 + 6.0, T0 + 12.0):
            crawl_batch(
                db,
                db_path=db_path,
                config=CrawlConfig(max_pages=5, max_concurrency=1, revisit_seconds=None),
                license_rules={origin: CrawlLicenseRule("CC0-1.0", allow_full_text=True)},
                fetcher=fetch,
                now=step,
            )
        assert db.execute("SELECT count(*) FROM documents").fetchone()[0] == 1
        assert db.execute(
            "SELECT 1 FROM tombstones WHERE url=?", (f"{origin}/p3-noindex",)
        ).fetchone()

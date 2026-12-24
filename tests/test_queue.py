import io
import json
import socket

import pytest

from sarchu.policy import (
    SourcePolicy,
    configure_crawler,
    record_robots,
    set_global_pause,
    set_source_policy,
)
from sarchu.queue import (
    MAX_FEED_BYTES,
    TrapPolicy,
    check_trap,
    complete,
    enqueue,
    enqueue_discovered,
    fail,
    lease_next,
    normalize_crawl_url,
    parse_rss_or_atom,
    parse_sitemap,
    queue_stats,
    reset_stale_leases,
    skip,
)
from sarchu.store import database, delete, ingest

UA = "SarchuBot/0.2 (+mailto:ops@example.org)"
T0 = 1_767_225_600.0  # 2026-01-01T00:00:00Z


@pytest.fixture
def no_network(monkeypatch):
    def fail_net(*args, **kwargs):
        raise AssertionError("unexpected network call")

    monkeypatch.setattr(socket.socket, "connect", fail_net)
    monkeypatch.setattr(socket, "getaddrinfo", fail_net)


def approve(
    db,
    origin: str,
    *,
    now: float = T0,
    robots: str = "User-agent: *\nAllow: /\n",
    requests: int = 20,
    byte_limit: int = 100_000,
) -> None:
    set_source_policy(
        db,
        SourcePolicy(
            origin=origin,
            allow_crawl=True,
            license_decision="approved",
            daily_request_limit=requests,
            daily_byte_limit=byte_limit,
            min_interval_seconds=5.0,
        ),
    )
    record_robots(db, origin, status=200, body=robots, fetched_at=now)


def open_ready(db, *, now: float = T0) -> None:
    configure_crawler(db, user_agent=UA, max_global_in_flight=2, now=now)
    set_global_pause(db, False, reason="test", now=now)


def test_normalize_and_trap_detection():
    a = normalize_crawl_url("https://EXAMPLE.org:443/a/./b/../c?b=2&utm_source=x&a=1&mc_cid=9#top")
    b = normalize_crawl_url("https://example.org/a/c?a=1&b=2&ref=home")
    assert a == b == "https://example.org/a/c?a=1&b=2"

    assert check_trap("https://example.org/2025/12/22/article-title", depth=1) is None
    assert check_trap("https://example.org/a", depth=5) == "max-depth"
    assert check_trap("https://example.org/" + "x" * 1024, depth=0) == "url-too-long"
    assert check_trap("https://example.org/" + "/".join("p" for _ in range(13)), depth=0) == (
        "path-too-deep"
    )
    assert check_trap("https://example.org/tag/a/tag/b/tag/c", depth=0) == "repeated-segment"
    assert check_trap("https://example.org/calendar/2026", depth=0) == "calendar-path"
    assert check_trap("https://example.org/2026/01/05/", depth=0) == "calendar-path"
    assert check_trap("https://example.org/s?a=1&b=2&c=3&d=4&e=5", depth=0) == "too-many-params"
    assert check_trap("https://example.org/s?a=1&a=2", depth=0) == "duplicate-param"
    assert check_trap("https://example.org/s?sort=price", depth=0) == "trap-param"


def test_safe_rss_atom_and_sitemap_parsing(no_network):
    with pytest.raises(ValueError):
        parse_rss_or_atom("<!DOCTYPE x><rss/>", base_url="https://a.example/")
    with pytest.raises(ValueError):
        parse_sitemap(
            "<!ENTITY a 'b'><urlset/>",
            base_url="https://a.example/",
        )
    with pytest.raises(ValueError):
        parse_sitemap(b"x" * (MAX_FEED_BYTES + 1), base_url="https://a.example/")
    with pytest.raises(ValueError):
        parse_rss_or_atom("<html/>", base_url="https://a.example/")
    with pytest.raises(ValueError):
        parse_sitemap("<rss/>", base_url="https://a.example/")

    rss = """<?xml version="1.0" encoding="utf-8"?>
    <rss version="2.0"><channel>
      <item><title>First</title><link>/post/1?b=2&amp;a=1&amp;utm_medium=rss</link>
        <pubDate>Thu, 01 Jan 2026 00:00:00 GMT</pubDate></item>
      <item><title>Dup</title><link>https://a.example/post/1?a=1&amp;b=2</link></item>
      <item><title>Bad</title><link>javascript:alert(1)</link></item>
    </channel></rss>"""
    res = parse_rss_or_atom(rss, base_url="https://a.example/feed.xml")
    assert res.kind == "rss" and res.skipped == 1
    assert [i.url for i in res.items] == ["https://a.example/post/1?a=1&b=2"]

    atom = """<feed xmlns="http://www.w3.org/2005/Atom">
      <entry>
        <title>Entry</title>
        <link rel="self" href="/self"/>
        <link rel="enclosure" href="/file.mp3"/>
        <link rel="alternate" href="/article/2"/>
        <updated>2026-01-01T00:00:00Z</updated>
      </entry>
    </feed>"""
    ares = parse_rss_or_atom(atom, base_url="https://a.example/atom.xml")
    assert ares.kind == "atom"
    assert [i.url for i in ares.items] == ["https://a.example/article/2"]

    sitemap = """<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
      <url><loc>/docs/1</loc><lastmod>2026-01-01</lastmod></url>
      <url><loc>https://evil.example/steal</loc></url>
    </urlset>"""
    sres = parse_sitemap(sitemap, base_url="https://a.example/sitemap.xml")
    assert sres.kind == "urlset" and len(sres.items) == 2

    index = """<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
      <sitemap><loc>/sitemap-fa.xml</loc></sitemap>
    </sitemapindex>"""
    ires = parse_sitemap(index, base_url="https://a.example/sitemap.xml")
    assert ires.kind == "sitemapindex"
    assert ires.items[0].kind == "sitemap"
    assert ires.items[0].url == "https://a.example/sitemap-fa.xml"


def test_queue_dedup_tombstone_origin_cap_and_scheduling(tmp_path, no_network):
    doc = {
        "url": "https://a.example/deleted",
        "title": "Deleted",
        "lang": "en",
        "text": "gone",
        "license": "test-only",
        "content_level": "abstract",
    }
    with database(tmp_path / "db", write=True) as db:
        ingest(db, io.BytesIO((json.dumps(doc) + "\n").encode()))
        delete(db, "https://a.example/deleted")
        gen_before = db.execute("SELECT generation FROM state").fetchone()[0]

        approve(db, "https://a.example", robots="User-agent: *\nDisallow: /private\n")
        approve(db, "https://b.example")

        assert enqueue(db, "https://unknown.example/p", now=T0).reason == "unknown-source"
        assert enqueue(db, "https://a.example/deleted", now=T0).reason == "tombstoned"
        assert enqueue(db, "https://a.example/page?b=2&a=1", now=T0).accepted is True
        assert enqueue(db, "https://a.example/page?a=1&b=2#x", now=T0).reason == "duplicate"
        assert enqueue(db, "https://a.example/private/secret", now=T0, priority=10).accepted is True

        summary = enqueue_discovered(
            db,
            parse_sitemap(
                "<urlset><url><loc>/p2</loc></url><url><loc>https://b.example/x</loc></url>"
                "<url><loc>/p?sort=asc</loc></url></urlset>",
                base_url="https://a.example/sitemap.xml",
            ).items,
            discovered_from="https://a.example/sitemap.xml",
            depth=1,
            now=T0,
            same_origin_only=True,
            trap_policy=TrapPolicy(max_urls_per_origin=3),
        )
        assert summary["queued"] == 1
        assert summary["reasons"] == {"cross-origin": 1, "trap:trap-param": 1}
        assert (
            enqueue(
                db,
                "https://a.example/overflow",
                now=T0,
                trap_policy=TrapPolicy(max_urls_per_origin=3),
            ).reason
            == "origin-queue-full"
        )
        assert enqueue(db, "https://b.example/first", now=T0).accepted is True

        # Global pause blocks leasing immediately.
        assert lease_next(db, now=T0)[0].reason == "global-paused"
        open_ready(db)

        # First candidate on a.example is disallowed by robots -> skipped without blocking b.example.
        decision, item, lease = lease_next(db, now=T0)
        assert decision.allowed and item is not None and lease is not None
        assert item.origin == "https://b.example"
        assert queue_stats(db, origin="https://a.example")["skipped"] == 1

        # Next call leases the healthy URL from a.example while b.example is in flight.
        d2, item2, lease2 = lease_next(db, now=T0)
        assert d2.allowed and item2 is not None and lease2 is not None
        assert item2.url == "https://a.example/p2"

        complete(db, item2, lease2, bytes_received=120, now=T0 + 1)
        assert queue_stats(db, origin="https://a.example")["done"] == 1

        skip(db, "https://a.example/page?b=2&a=1", reason="manual-skip", now=T0 + 1)

        # Retryable failure applies deterministic backoff + jitter, then permanent failure on cap.
        assert fail(db, item, lease, error="503", now=T0 + 1, jitter_seconds=2.0) == "pending"
        assert lease_next(db, now=T0 + 30)[0].reason == "no-eligible-item"

        d3, item3, lease3 = lease_next(db, now=T0 + 33)
        assert d3.allowed and item3 is not None and lease3 is not None
        assert item3.attempts == 2
        # Simulated crash recovery returns leased item to pending without clearing attempts.
        assert reset_stale_leases(db, now=T0 + 34) == 1
        d4, item4, lease4 = lease_next(db, now=T0 + 40)
        assert d4.allowed and item4 is not None and lease4 is not None
        assert item4.attempts == 3
        assert fail(db, item4, lease4, error="timeout", now=T0 + 40) == "failed"

        assert queue_stats(db)["skipped"] == 2
        assert queue_stats(db)["failed"] == 1
        assert queue_stats(db)["done"] == 1
        # Queue work never mutates search pagination generation.
        assert db.execute("SELECT generation FROM state").fetchone()[0] == gen_before

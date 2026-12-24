import io
import json
import socket

import pytest

from sarchu.policy import (
    MAX_ROBOTS_BYTES,
    SourcePolicy,
    acquire,
    configure_crawler,
    evaluate,
    get_crawler_state,
    get_source_usage,
    is_valid_user_agent,
    parse_robots,
    record_robots,
    release,
    reset_stale_in_flight,
    set_global_pause,
    set_source_pause,
    set_source_policy,
)
from sarchu.store import database, ingest

UA = "SarchuBot/0.2 (+mailto:ops@example.org)"
T0 = 1_767_225_598.0  # 2025-12-31T23:59:58Z


@pytest.fixture
def no_network(monkeypatch):
    def fail(*args, **kwargs):
        raise AssertionError("unexpected network call")

    monkeypatch.setattr(socket.socket, "connect", fail)
    monkeypatch.setattr(socket, "getaddrinfo", fail)


def approve(
    db,
    origin: str,
    *,
    now: float = T0,
    requests: int = 5,
    byte_limit: int = 10_000,
    interval: float = 5.0,
    robots: str = "User-agent: *\nAllow: /\n",
    robots_status: int = 200,
) -> None:
    set_source_policy(
        db,
        SourcePolicy(
            origin=origin,
            allow_crawl=True,
            license_decision="approved",
            daily_request_limit=requests,
            daily_byte_limit=byte_limit,
            min_interval_seconds=interval,
        ),
    )
    record_robots(db, origin, status=robots_status, body=robots, fetched_at=now)


def open_ready(db, *, now: float = T0, max_global: int = 2, min_interval: float = 5.0) -> None:
    configure_crawler(
        db,
        user_agent=UA,
        max_global_in_flight=max_global,
        min_host_interval_seconds=min_interval,
        now=now,
    )
    set_global_pause(db, False, reason="test", now=now)


def test_defaults_fail_closed_and_keep_search_independent(tmp_path, no_network):
    doc = {
        "url": "https://example.org/doc",
        "title": "Sample",
        "lang": "en",
        "text": "offline text",
        "license": "test-only",
        "content_level": "abstract",
    }
    with database(tmp_path / "db", write=True) as db:
        ingest(db, io.BytesIO((json.dumps(doc) + "\n").encode()))
        gen = db.execute("SELECT generation FROM state").fetchone()[0]
        state = get_crawler_state(db)
        assert state["paused"] is True
        assert not is_valid_user_agent(state["user_agent"])
        assert evaluate(db, "https://example.org/doc", now=T0).reason == "global-paused"

        set_global_pause(db, False, reason="enable", now=T0)
        assert evaluate(db, "https://example.org/doc", now=T0).reason == "user-agent-unconfigured"
        with pytest.raises(ValueError):
            configure_crawler(db, user_agent="SarchuBot/0.2\r\nX-Injected: 1", now=T0)
        with pytest.raises(ValueError):
            configure_crawler(db, user_agent="SarchuBot/0.2", now=T0)

        configure_crawler(db, user_agent=UA, now=T0)
        assert evaluate(db, "https://example.org/doc", now=T0).reason == "source-disabled"
        # Crawl policy updates must never invalidate search pagination generation.
        assert db.execute("SELECT generation FROM state").fetchone()[0] == gen


def test_reject_unknown_and_gate_checks(tmp_path, no_network):
    with database(tmp_path / "db", write=True) as db:
        open_ready(db)
        decision, lease = acquire(db, "https://unknown.example/page", now=T0)
        assert not decision.allowed and decision.reason == "unknown-source" and lease is None
        assert db.execute("SELECT count(*) FROM sources").fetchone()[0] == 0

        with pytest.raises(ValueError):
            SourcePolicy(origin="https://example.org/with-path")
        with pytest.raises(ValueError):
            record_robots(db, "https://unknown.example", status=200, body="", fetched_at=T0)
        with pytest.raises(ValueError):
            set_source_pause(db, "https://unknown.example", True)

        origin = "https://example.org"
        set_source_policy(db, SourcePolicy(origin=origin, allow_crawl=True))
        assert evaluate(db, f"{origin}/a", now=T0).reason == "license-not-approved"

        set_source_policy(
            db, SourcePolicy(origin=origin, allow_crawl=True, license_decision="denied")
        )
        assert evaluate(db, f"{origin}/a", now=T0).reason == "license-not-approved"

        set_source_policy(
            db, SourcePolicy(origin=origin, allow_crawl=True, license_decision="approved")
        )
        assert evaluate(db, f"{origin}/a", now=T0).reason == "budget-unconfigured"

        set_source_policy(
            db,
            SourcePolicy(
                origin=origin,
                allow_crawl=True,
                license_decision="approved",
                daily_request_limit=5,
                daily_byte_limit=1000,
            ),
        )
        assert evaluate(db, f"{origin}/a", now=T0).reason == "robots-missing"

        record_robots(db, origin, status=503, body=None, fetched_at=T0)
        assert evaluate(db, f"{origin}/a", now=T0).reason == "robots-unavailable"

        record_robots(db, origin, status=403, body=None, fetched_at=T0)
        assert evaluate(db, f"{origin}/a", now=T0).reason == "robots-disallowed"

        record_robots(db, origin, status=200, body=None, fetched_at=T0)
        assert evaluate(db, f"{origin}/a", now=T0).reason == "robots-missing"

        record_robots(db, origin, status=404, body=None, fetched_at=T0)
        assert evaluate(db, f"{origin}/a", now=T0).allowed is True
        assert evaluate(db, f"{origin}/a", now=T0 + 86400).reason == "robots-stale"
        assert evaluate(db, f"{origin}/a", now=T0 - 1).reason == "robots-stale"
        assert evaluate(db, "ftp://example.org/a", now=T0).reason == "invalid-url"


def test_robots_rules_and_stricter_precedence(tmp_path, no_network):
    robots = "\n".join(
        [
            "User-agent: *",
            "Crawl-delay: 12",
            "Disallow: /private",
            "User-agent: SarchuBot",
            "Sitemap: https://example.org/sitemap.xml",
            "Disallow: /",
            "Allow: /open/",
            "Disallow: /open/*.pdf$",
            "Allow: /open/tie",
            "Disallow: /open/tie",
            "User-agent: OtherBot",
            "Disallow: /open/",
        ]
    )
    rules = parse_robots(robots, UA)
    assert rules.allows("/open/article") is True
    assert rules.allows("/open/doc.pdf") is False
    assert rules.allows("/open/doc.pdf?download=1") is True
    assert rules.allows("/open/tie") is False
    assert rules.allows("/secret") is False
    assert rules.crawl_delay == 12.0

    with pytest.raises(ValueError):
        parse_robots("x" * (MAX_ROBOTS_BYTES + 1), UA)

    with database(tmp_path / "db", write=True) as db:
        open_ready(db, min_interval=5.0)
        approve(db, "https://a.example", interval=2.0, robots=robots)
        approve(db, "https://b.example", interval=9.0, robots="User-agent: *\nCrawl-delay: 3\n")
        approve(db, "https://c.example", interval=1.0, robots="User-agent: *\nCrawl-delay: 1\n")

        assert evaluate(db, "https://a.example/secret", now=T0).reason == "robots-disallowed"
        assert evaluate(db, "https://a.example/open/page", now=T0).effective_interval == 12.0
        assert evaluate(db, "https://b.example/page", now=T0).effective_interval == 9.0
        assert evaluate(db, "https://c.example/page", now=T0).effective_interval == 5.0


def test_budgets_and_midnight_rollover(tmp_path, no_network):
    with database(tmp_path / "db", write=True) as db:
        open_ready(db)
        # Cross UTC midnight while an acquisition is active.
        t_start = T0 - 5.0  # 2025-12-31T23:59:53Z
        approve(db, "https://req.example", now=t_start, requests=2, byte_limit=10_000, interval=5.0)
        approve(db, "https://byte.example", now=t_start, requests=10, byte_limit=500, interval=5.0)

        d1, l1 = acquire(db, "https://req.example/1", now=t_start)
        assert d1.allowed and l1 is not None and d1.remaining_requests == 1
        assert l1.day == "2025-12-31"
        release(db, l1, bytes_received=100, now=t_start + 1)
        assert evaluate(db, "https://req.example/2", now=t_start + 5).reason == "host-cooldown"
        assert evaluate(db, "https://req.example/2", now=t_start + 5).retry_at == t_start + 6

        d2, l2 = acquire(db, "https://req.example/2", now=t_start + 6)
        assert d2.allowed and l2 is not None and d2.remaining_requests == 0
        assert l2.day == "2025-12-31"
        # Released in the new UTC day, bytes still accrue to acquisition day.
        release(db, l2, bytes_received=200, now=t_start + 10)
        assert get_source_usage(db, "https://req.example", now=t_start)["bytes"] == 300
        assert get_source_usage(db, "https://req.example", now=t_start + 10)["requests"] == 0
        assert evaluate(db, "https://req.example/3", now=t_start + 14).reason == "host-cooldown"
        assert evaluate(db, "https://req.example/3", now=t_start + 15).allowed is True

        # Exhaust request budget within a single UTC day.
        approve(db, "https://cap.example", requests=1, byte_limit=10_000, interval=5.0, now=t_start)
        dc, lc = acquire(db, "https://cap.example/1", now=t_start)
        assert dc.allowed and lc is not None
        release(db, lc, bytes_received=50, now=t_start)
        assert evaluate(db, "https://cap.example/2", now=t_start + 5).reason == (
            "request-budget-exhausted"
        )

        # Exceeding byte limit is recorded honestly and blocks further fetches.
        db1, lb1 = acquire(db, "https://byte.example/1", now=t_start)
        assert db1.allowed and lb1 is not None and lb1.remaining_bytes == 500
        release(db, lb1, bytes_received=600, now=t_start)
        assert get_source_usage(db, "https://byte.example", now=t_start)["bytes"] == 600
        assert evaluate(db, "https://byte.example/2", now=t_start + 5).reason == (
            "byte-budget-exhausted"
        )
        assert evaluate(db, "https://byte.example/2", now=t_start + 5).remaining_bytes == 0


def test_concurrency_pause_resume_and_recovery(tmp_path, no_network):
    with database(tmp_path / "db", write=True) as db:
        open_ready(db, max_global=2, min_interval=5.0)
        for host in ("one", "two", "three"):
            approve(db, f"https://{host}.example")

        d1, l1 = acquire(db, "https://one.example/1", now=T0)
        assert d1.allowed and l1 is not None
        assert evaluate(db, "https://one.example/2", now=T0).reason == "host-busy"

        d2, l2 = acquire(db, "https://two.example/1", now=T0)
        assert d2.allowed and l2 is not None
        assert evaluate(db, "https://three.example/1", now=T0).reason == "global-concurrency-limit"

        # Global pause stops new work while allowing active leases to release.
        set_global_pause(db, True, reason="operator-stop", now=T0 + 1)
        assert evaluate(db, "https://three.example/1", now=T0 + 1).reason == "global-paused"
        release(db, l1, bytes_received=120, now=T0 + 1, retry_after=15.0)
        with pytest.raises(ValueError):
            release(db, l1, bytes_received=0, now=T0 + 1)

        # Simulated worker crash recovery clears stale in_flight without losing usage/cooldown.
        assert reset_stale_in_flight(db) == 1
        assert get_source_usage(db, "https://two.example", now=T0)["requests"] == 1
        assert evaluate(db, "https://one.example/2", now=T0 + 10).reason == "global-paused"

        set_global_pause(db, False, reason="resume", now=T0 + 2)
        assert evaluate(db, "https://one.example/2", now=T0 + 10).reason == "host-cooldown"
        assert evaluate(db, "https://one.example/2", now=T0 + 16).allowed is True

        set_source_pause(db, "https://one.example", True)
        assert evaluate(db, "https://one.example/2", now=T0 + 20).reason == "source-paused"
        assert evaluate(db, "https://two.example/2", now=T0 + 20).allowed is True
        set_source_pause(db, "https://one.example", False)
        assert evaluate(db, "https://one.example/2", now=T0 + 20).allowed is True

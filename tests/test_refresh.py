import io
import json

from sarchu.policy import (
    SourcePolicy,
    configure_crawler,
    get_source_usage,
    record_robots,
    set_global_pause,
    set_source_policy,
)
from sarchu.queue import enqueue, lease_next, queue_stats
from sarchu.refresh import (
    FetchOutcome,
    apply_fetch_outcome,
    get_validators,
    process_outbox,
    reset_stale_outbox,
)
from sarchu.search import Search, retrieve
from sarchu.store import database, delete, ingest, tombstones_since

UA = "SarchuBot/0.2 (+mailto:ops@example.org)"
T0 = 1_767_225_600.0


def _setup_source(db, origin: str) -> None:
    configure_crawler(db, user_agent=UA, max_global_in_flight=2, now=T0)
    set_global_pause(db, False, reason="test", now=T0)
    set_source_policy(
        db,
        SourcePolicy(
            origin=origin,
            allow_crawl=True,
            license_decision="approved",
            daily_request_limit=50,
            daily_byte_limit=100_000,
            min_interval_seconds=5.0,
            robots_ttl_seconds=86400 * 7,
        ),
    )
    record_robots(db, origin, status=200, body="User-agent: *\nAllow: /\n", fetched_at=T0)


def _doc(url: str, text: str = "sample body") -> io.BytesIO:
    return io.BytesIO(
        (
            json.dumps(
                {
                    "url": url,
                    "title": "Sample",
                    "lang": "en",
                    "text": text,
                    "license": "test-only",
                    "content_level": "abstract",
                }
            )
            + "\n"
        ).encode()
    )


def test_http_304_404_410_429_5xx_and_noindex_transitions(tmp_path):
    with database(tmp_path / "db", write=True) as db:
        origin = "https://news.example"
        _setup_source(db, origin)

        # 200 -> 304 preserves doc revision and only updates check timestamp / validators.
        url304 = f"{origin}/stable"
        ingest(db, _doc(url304))
        gen0 = db.execute("SELECT generation FROM state").fetchone()[0]
        assert enqueue(db, url304, now=T0).accepted
        _, item, lease = lease_next(db, now=T0)
        assert item and lease
        assert (
            apply_fetch_outcome(
                db,
                item,
                lease,
                FetchOutcome(status=200, bytes_received=100, etag='"v1"'),
                now=T0,
            )
            == "ok"
        )
        assert get_validators(db, url304)["etag"] == '"v1"'

        assert enqueue(db, f"{origin}/revalidate", now=T0).accepted
        _, r_item, r_lease = lease_next(db, now=T0 + 10)
        assert r_item and r_lease
        assert (
            apply_fetch_outcome(
                db,
                r_item,
                r_lease,
                FetchOutcome(status=304, bytes_received=0, etag='"v2"'),
                now=T0 + 10,
                revisit_seconds=3600,
            )
            == "not-modified"
        )
        assert db.execute("SELECT generation FROM state").fetchone()[0] == gen0
        assert get_validators(db, f"{origin}/revalidate")["etag"] == '"v2"'

        # 410 removes document immediately and records tombstone sequence.
        url410 = f"{origin}/gone"
        ingest(db, _doc(url410))
        assert enqueue(db, url410, now=T0).accepted
        _, g_item, g_lease = lease_next(db, now=T0 + 20)
        assert g_item and g_lease
        assert apply_fetch_outcome(db, g_item, g_lease, FetchOutcome(status=410), now=T0 + 20) == (
            "removed-410"
        )
        assert not db.execute("SELECT 1 FROM documents WHERE url=?", (url410,)).fetchone()
        assert tombstones_since(db, 0)[0]["reason"] == "http-410"

        # Publisher policy change (X-Robots-Tag: noindex) removes existing doc.
        url_ni = f"{origin}/policy-removed"
        ingest(db, _doc(url_ni))
        assert enqueue(db, url_ni, now=T0).accepted
        _, ni_item, ni_lease = lease_next(db, now=T0 + 30)
        assert ni_item and ni_lease
        assert (
            apply_fetch_outcome(
                db,
                ni_item,
                ni_lease,
                FetchOutcome(status=200, bytes_received=50, x_robots_tags=("noindex",)),
                now=T0 + 30,
            )
            == "removed-noindex"
        )
        assert not db.execute("SELECT 1 FROM documents WHERE url=?", (url_ni,)).fetchone()

        # Persistent 404 removes document after max_attempts misses.
        url404 = f"{origin}/missing"
        ingest(db, _doc(url404))
        assert enqueue(db, url404, now=T0, max_attempts=2).accepted
        _, m1, l1 = lease_next(db, now=T0 + 40)
        assert m1 and l1
        assert apply_fetch_outcome(db, m1, l1, FetchOutcome(status=404), now=T0 + 40) == "retry-404"
        assert db.execute("SELECT 1 FROM documents WHERE url=?", (url404,)).fetchone()
        _, m2, l2 = lease_next(db, now=T0 + 86450)
        assert m2 and l2
        assert apply_fetch_outcome(db, m2, l2, FetchOutcome(status=404), now=T0 + 86450) == (
            "removed-404"
        )
        assert not db.execute("SELECT 1 FROM documents WHERE url=?", (url404,)).fetchone()

        # 429 honors Retry-After and repeated errors auto-pause the source.
        url429 = f"{origin}/busy"
        assert enqueue(db, url429, now=T0).accepted
        _, b1, bl1 = lease_next(db, now=T0 + 86500)
        assert b1 and bl1
        assert (
            apply_fetch_outcome(
                db,
                b1,
                bl1,
                FetchOutcome(status=429, retry_after=120.0),
                now=T0 + 86500,
                error_threshold=2,
            )
            == "rate-limited"
        )
        _, b2, bl2 = lease_next(db, now=T0 + 86630)
        assert b2 and bl2
        assert (
            apply_fetch_outcome(
                db,
                b2,
                bl2,
                FetchOutcome(status=503),
                now=T0 + 86630,
                error_threshold=2,
            )
            == "source-paused"
        )
        assert get_source_usage(db, origin, now=T0 + 86630)["paused"] is True
        assert queue_stats(db, origin=origin)["done"] == 1


def test_outbox_idempotency_superseded_and_delete_propagation(tmp_path):
    with database(tmp_path / "db", write=True) as db:
        url = "https://example.org/doc"
        ingest(db, _doc(url, "first"))
        ingest(db, _doc(url, "second"))
        delete(db, url, reason="operator-request")
        assert len(tombstones_since(db, 0)) == 1
        assert tombstones_since(db, 1) == []

        seen: list[tuple[str, int | None]] = []

        def handle(event):
            seen.append((event.kind, event.version))

        # Both upsert v1 and v2 are superseded by the delete; only delete event executes.
        res = process_outbox(db, handle, now=T0)
        assert res == {"done": 1, "superseded": 2, "retried": 0, "failed": 0}
        assert seen == [("delete", 2)]

        # Transient handler failure retries cleanly and stale leases recover.
        url2 = "https://example.org/doc2"
        ingest(db, _doc(url2, "live"))
        calls = 0

        def flaky(event):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise RuntimeError("worker hiccup")

        assert process_outbox(db, flaky, now=T0)["retried"] == 1
        assert process_outbox(db, flaky, now=T0 + 5)["done"] == 0  # still in backoff
        with db:
            db.execute("UPDATE outbox SET status='leased' WHERE status='pending'")
        assert reset_stale_outbox(db) == 1
        assert process_outbox(db, flaky, now=T0 + 35)["done"] == 1


def test_periodic_200_revisit_and_304_noindex_vs_normal(tmp_path):
    with database(tmp_path / "db", write=True) as db:
        origin = "https://periodic.example"
        _setup_source(db, origin)

        # Periodic 200 reschedules once after revisit_seconds and resets attempts.
        url = f"{origin}/article"
        ingest(db, _doc(url, "alpha content"))
        assert enqueue(db, url, now=T0).accepted
        _, item, lease = lease_next(db, now=T0)
        assert item and lease
        assert (
            apply_fetch_outcome(
                db,
                item,
                lease,
                FetchOutcome(status=200, bytes_received=100, etag='"v1"'),
                now=T0,
                revisit_seconds=120,
            )
            == "ok"
        )
        assert db.execute("SELECT attempts FROM crawl_queue WHERE url=?", (url,)).fetchone()[0] == 0
        assert lease_next(db, now=T0 + 119)[1] is None
        _, due_item, due_lease = lease_next(db, now=T0 + 120)
        assert due_item and due_lease and due_item.attempts == 1
        # Leased once: immediate second lease returns nothing.
        assert lease_next(db, now=T0 + 120)[1] is None

        # Invalid negative revisit interval fails fast.
        import pytest

        with pytest.raises(ValueError):
            apply_fetch_outcome(
                db,
                due_item,
                due_lease,
                FetchOutcome(status=200, bytes_received=0),
                now=T0 + 120,
                revisit_seconds=-1,
            )

        gen_before = db.execute("SELECT generation FROM state").fetchone()[0]
        # Normal 304 keeps the document indexed and schedules the next check.
        assert (
            apply_fetch_outcome(
                db,
                due_item,
                due_lease,
                FetchOutcome(status=304, bytes_received=0),
                now=T0 + 120,
                revisit_seconds=300,
            )
            == "not-modified"
        )
        assert db.execute("SELECT generation FROM state").fetchone()[0] == gen_before
        assert retrieve(db, Search(query="alpha"))["items"]
        assert lease_next(db, now=T0 + 419)[1] is None
        _, ni_item, ni_lease = lease_next(db, now=T0 + 420)
        assert ni_item and ni_lease

        # 304 with X-Robots-Tag: noindex removes document and validators immediately.
        assert (
            apply_fetch_outcome(
                db,
                ni_item,
                ni_lease,
                FetchOutcome(status=304, bytes_received=0, x_robots_tags=("noindex",)),
                now=T0 + 420,
                revisit_seconds=300,
            )
            == "removed-noindex"
        )
        assert not retrieve(db, Search(query="alpha"))["items"]
        assert get_validators(db, url) is None
        assert queue_stats(db, origin=origin)["skipped"] == 1
        assert tombstones_since(db, 0)[0]["reason"] == "publisher-noindex"

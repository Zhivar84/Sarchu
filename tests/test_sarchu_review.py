"""Regression cases for Sarchu ea8dbab. Only temporary local databases. No network.

Run from a synced repository using:
uv run --frozen pytest -q tests/test_sarchu_review.py
"""

from sarchu.bundle import (
    APPLIED_SEQ_NAME,
    active_bundle_db,
    apply_delta_bundle,
    create_delta_bundle,
    create_full_bundle,
    install_bundle,
    rollback_bundle,
)
from sarchu.hybrid import ChunkVector, VectorConfig, VectorIndex, hybrid_retrieve
from sarchu.policy import (
    SourcePolicy,
    configure_crawler,
    record_robots,
    set_global_pause,
    set_source_policy,
)
from sarchu.queue import enqueue, lease_next
from sarchu.refresh import FetchOutcome, apply_fetch_outcome
from sarchu.search import Filters, Search, retrieve
from sarchu.store import Document, database, delete, upsert

HOST = "https://example.org"
URL = HOST + "/alpha"
T0 = 1_767_225_600.0


def record(title="Alpha", url=URL, topic="math", lang="en"):
    return Document(
        url=url,
        title=title,
        text="local sample",
        license="test-only",
        content_level="abstract",
        lang=lang,
        topics=[topic],
    )


def test_rollback_must_preserve_latest_deletions(tmp_path):
    src, mirror = tmp_path / "src", tmp_path / "mirror"
    with database(src, write=True) as db, db:
        upsert(db, record())
    create_full_bundle(src, tmp_path / "old", bundle_id="old")
    install_bundle(tmp_path / "old", mirror)
    with database(src, write=True) as db:
        delete(db, URL, reason="publisher-noindex")
    create_full_bundle(src, tmp_path / "new", bundle_id="new")
    install_bundle(tmp_path / "new", mirror)
    with database(active_bundle_db(mirror)) as db:
        assert not retrieve(db, Search(query="Alpha"))["items"]
    try:
        rollback_bundle(mirror, "old")
    except ValueError:
        pass  # Refusing an unsafe rollback is acceptable.
    with database(active_bundle_db(mirror)) as db:
        assert not retrieve(db, Search(query="Alpha"))["items"], "Removed document resurrected"


def test_replaying_old_delta_cannot_overwrite_newer_title(tmp_path):
    src, mirror = tmp_path / "src", tmp_path / "mirror"
    with database(src, write=True) as db, db:
        upsert(db, record("First"))
    create_full_bundle(src, tmp_path / "base", bundle_id="base")
    dest = install_bundle(tmp_path / "base", mirror)
    for i, title in enumerate(("Second", "Third"), 1):
        with database(src, write=True) as db, db:
            upsert(db, record(title))
        patch = tmp_path / f"patch{i}"
        create_delta_bundle(src, patch, bundle_id=f"p{i}", base_seq=i)
        apply_delta_bundle(dest, patch, expected_base_seq=i)
    with database(dest) as db:
        assert db.execute("SELECT title FROM documents").fetchone()[0] == "Third"
    # Simulate restart using the persisted sequence next to the active release.
    persisted = int((mirror / APPLIED_SEQ_NAME).read_text().strip())
    try:
        apply_delta_bundle(dest, tmp_path / "patch1", expected_base_seq=persisted)
    except ValueError:
        pass
    with database(dest) as db:
        assert db.execute("SELECT title FROM documents").fetchone()[0] == "Third"


def scheduled(db):
    configure_crawler(db, user_agent="SarchuBot/0.2 (+mailto:ops@example.org)", now=T0)
    set_global_pause(db, False, reason="test", now=T0)
    set_source_policy(
        db,
        SourcePolicy(
            origin=HOST,
            allow_crawl=True,
            license_decision="approved",
            daily_request_limit=50,
            daily_byte_limit=100000,
            min_interval_seconds=5.0,
            robots_ttl_seconds=86400,
        ),
    )
    record_robots(db, HOST, status=200, body="User-agent: *\nAllow: /\n", fetched_at=T0)
    with db:
        upsert(db, record())
    assert enqueue(db, URL, now=T0).accepted
    _, item, lease = lease_next(db, now=T0)
    assert item and lease
    return item, lease


def test_successful_page_is_revisited(tmp_path):
    with database(tmp_path / "db", write=True) as db:
        item, lease = scheduled(db)
        apply_fetch_outcome(
            db,
            item,
            lease,
            FetchOutcome(status=200, bytes_received=100),
            now=T0,
            revisit_seconds=120,
        )
        assert not lease_next(db, now=T0 + 60)[1]
        assert lease_next(db, now=T0 + 121)[1], "HTTP 200 was never scheduled again"


def test_noindex_header_removes_existing_after_304(tmp_path):
    with database(tmp_path / "db", write=True) as db:
        item, lease = scheduled(db)
        apply_fetch_outcome(
            db,
            item,
            lease,
            FetchOutcome(status=304, bytes_received=0, x_robots_tags=("noindex",)),
            now=T0,
        )
        assert not retrieve(db, Search(query="Alpha"))["items"], "noindex on 304 ignored"


class FakeEmbedder:
    config = VectorConfig(model_id="demo", tokenizer_id="toy", pooling="mean", dimension=2)

    def embed(self, _text):
        return (1.0, 0.0)


def test_hybrid_respects_topic(tmp_path):
    with database(tmp_path / "db", write=True) as db:
        with db:
            upsert(db, record("Alpha", topic="math"))
            upsert(db, record("Beta", HOST + "/other", "music"))
        index = VectorIndex(FakeEmbedder.config)
        index.add(ChunkVector(2, 1, 0, "1", (1.0, 0.0)))
        result = hybrid_retrieve(
            db,
            Search(query="Alpha", filters=Filters(topic="math")),
            embedder=FakeEmbedder(),
            vector_index=index,
        )
        assert [d["title"] for d in result["items"]] == ["Alpha"]


def test_hybrid_filters_before_limiting(tmp_path):
    with database(tmp_path / "db", write=True) as db:
        with db:
            upsert(db, record("Beta", lang="en"))
            upsert(db, record("آلفا", HOST + "/fa", lang="fa"))
        index = VectorIndex(FakeEmbedder.config)
        index.add(ChunkVector(1, 1, 0, "1", (1.0, 0.0)))
        request = Search(query="آلفا", languages=["fa"], limit=1)
        assert len(retrieve(db, request)["items"]) == 1
        result = hybrid_retrieve(db, request, embedder=FakeEmbedder(), vector_index=index)
        assert [d["title"] for d in result["items"]] == ["آلفا"]

"""Offline regression checks for Zhivar84/Sarchu at 307493f.

From a synced checkout, run
uv run --frozen pytest -q --tb=short /path/to/test_sarchu_recheck_307493f.py
All data lives in pytest tmp_path. No network, server or external model needed.
"""

import shutil

import pytest

from sarchu.bundle import (
    APPLIED_SEQ_NAME,
    active_bundle_db,
    apply_delta_bundle,
    create_delta_bundle,
    create_full_bundle,
    install_bundle,
    rollback_bundle,
    verify_bundle,
)
from sarchu.hybrid import ChunkVector, VectorConfig, VectorIndex, hybrid_retrieve
from sarchu.search import WINDOW, Search, StaleCursor, retrieve
from sarchu.store import Document, database, delete, upsert

A = "https://example.org/a"
B = "https://example.org/b"
C = "https://example.org/c"


def put(path, url, title):
    with database(path, write=True) as db, db:
        doc = Document(
            url=url,
            title=title,
            text="offline sample",
            lang="en",
            license="test-only",
            content_level="abstract",
        )
        assert upsert(db, doc) in ("inserted", "updated")


def contents(path):
    with database(path) as db:
        return dict(db.execute("SELECT url, title FROM documents ORDER BY url"))


def position(path):
    with database(path) as db:
        return db.execute("SELECT applied_seq FROM sync_state WHERE singleton=1").fetchone()[0]


def test_reexport_cannot_make_old_delta_current(tmp_path):
    src = tmp_path / "source"
    put(src, A, "First")
    old = tmp_path / "old-delta"
    create_delta_bundle(src, old, bundle_id="old", base_seq=0)
    put(src, A, "Second")
    put(src, A, "Third")
    create_full_bundle(src, tmp_path / "current", bundle_id="current")
    first = install_bundle(tmp_path / "current", tmp_path / "mirror1")
    assert position(first) == 3
    # Export an installed, sanitized snapshot using the public API.
    create_full_bundle(first, tmp_path / "relayed", bundle_id="relayed")
    second = install_bundle(tmp_path / "relayed", tmp_path / "mirror2")
    work = shutil.copyfile(second, tmp_path / "work")
    assert contents(work) == {A: "Third"}
    base = position(work)
    try:
        apply_delta_bundle(work, old, expected_base_seq=base)
    except ValueError as exc:
        assert str(exc) in {
            "delta-stream-mismatch",
            "delta-sequence-mismatch",
            "delta-sequence-regression",
        }
    assert contents(work) == {A: "Third"}, (
        f"re-export moved the base from 3 to {base}, replay overwrote Third"
    )
    assert position(work) == base


@pytest.mark.parametrize("operation", ["rollback", "install-older"])
def test_resume_after_reconciling_an_older_release(tmp_path, operation):
    src, mirror = tmp_path / "source", tmp_path / "mirror"
    put(src, A, "First")
    put(src, B, "Withdrawn")
    create_full_bundle(src, tmp_path / "first", bundle_id="first")
    if operation == "rollback":
        install_bundle(tmp_path / "first", mirror)
    put(src, A, "Second")
    with database(src, write=True) as db:
        delete(db, B, reason="publisher-noindex")
    create_full_bundle(src, tmp_path / "second", bundle_id="second")
    install_bundle(tmp_path / "second", mirror)
    if operation == "rollback":
        rollback_bundle(mirror, "first")
    else:
        install_bundle(tmp_path / "first", mirror)
    current = active_bundle_db(mirror)
    assert B not in contents(current)
    # Older A is fine at rollback time. After catching up, A must match the source.
    base = int((mirror / APPLIED_SEQ_NAME).read_text())
    assert position(current) == base
    work = shutil.copyfile(current, tmp_path / "work")
    put(src, C, "Later")
    delta = create_delta_bundle(src, tmp_path / "sync", bundle_id="sync", base_seq=base)
    apply_delta_bundle(work, tmp_path / "sync", expected_base_seq=base)
    assert position(work) == delta["target_seq"]
    assert contents(work) == contents(src), (
        f"{operation}: accepted {base} -> {position(work)} but missed edit to A"
    )


def test_delta_to_installed_database_preserves_rollback_target(tmp_path):
    """The direct installed-path workflow used by tests/test_sarchu_review.py."""
    src, mirror = tmp_path / "source", tmp_path / "mirror"
    put(src, A, "Alpha")
    create_full_bundle(src, tmp_path / "first", bundle_id="first")
    installed = install_bundle(tmp_path / "first", mirror)
    put(src, C, "Later")
    create_delta_bundle(src, tmp_path / "delta", bundle_id="delta", base_seq=1)
    apply_delta_bundle(installed, tmp_path / "delta", expected_base_seq=1)
    create_full_bundle(src, tmp_path / "second", bundle_id="second")
    install_bundle(tmp_path / "second", mirror)
    rollback_bundle(mirror, "first")
    verify_bundle(mirror / "releases" / "first")
    assert contents(active_bundle_db(mirror)) == {A: "Alpha"}


class LocalEmbedder:
    config = VectorConfig(model_id="demo", tokenizer_id="toy", pooling="mean", dimension=2)

    def embed(self, text):
        return (1.0, 0.0)


class Unavailable(LocalEmbedder):
    def embed(self, text):
        raise TimeoutError("simulated offline model failure")


def test_hybrid_cursor_never_silently_repeats_a_hit_on_fallback(tmp_path):
    src = tmp_path / "source"
    put(src, A, "Atlas Red")
    put(src, B, "Atlas Blue")
    idx = VectorIndex(LocalEmbedder.config)
    idx.add(ChunkVector(2, 1, 0, "1", (1.0, 0.0)))
    with database(src) as db:
        req = Search(query="Atlas", limit=1)
        assert retrieve(db, req)["items"][0]["id"] == 1
        first = hybrid_retrieve(db, req, embedder=LocalEmbedder(), vector_index=idx)
        assert first["items"][0]["id"] == 2 and first["next_cursor"]
        follow = req.model_copy(update={"cursor": first["next_cursor"]})
        try:
            second = hybrid_retrieve(db, follow, embedder=Unavailable(), vector_index=idx)
        except StaleCursor:
            return  # An explicit restart is safer than silently reusing another ranking's offset.
        seen = [item["id"] for page in [first, second] for item in page["items"]]
        assert seen == [2, 1], f"expected two distinct hits, received {seen}"


def test_hybrid_reports_more_matches_beyond_window(tmp_path):
    src = tmp_path / "source"
    idx = VectorIndex(LocalEmbedder.config)
    with database(src, write=True) as db, db:
        for i in range(1, WINDOW + 2):
            doc = Document(
                url=f"https://example.org/doc/{i}",
                title=f"Atlas {i:03d}",
                text="local sample",
                lang="en",
                license="test-only",
                content_level="abstract",
            )
            assert upsert(db, doc) == "inserted"
            idx.add(ChunkVector(i, 1, 0, "1", (1.0, 0.0)))
    with database(src) as db:
        req = Search(query="Atlas", limit=20)
        seen = []
        for _ in range((WINDOW + req.limit - 1) // req.limit):
            page = hybrid_retrieve(
                db, req, embedder=LocalEmbedder(), vector_index=idx, deadline_ms=10000
            )
            assert "semantic" in page["retrievers"]
            seen.extend(item["id"] for item in page["items"])
            if page["next_cursor"] is None:
                break
            req = req.model_copy(update={"cursor": page["next_cursor"]})
        assert len(set(seen)) == WINDOW and page["next_cursor"] is None
        assert page["truncated"], (
            f"{WINDOW + 1} matches, returned {WINDOW} and reported no truncation"
        )

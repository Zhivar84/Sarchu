"""Offline recovery and pagination checks for Zhivar84/Sarchu at 6967417.

Use uv run --frozen pytest -q --tb=short /path/to/test_sarchu_recovery_6967417.py
Fixtures, failure simulation and writes are confined to pytest temporary directories.
"""

from sarchu import bundle
from sarchu.hybrid import ChunkVector, VectorConfig, VectorIndex, hybrid_retrieve
from sarchu.search import Search, StaleCursor, retrieve
from sarchu.store import Document, database, delete, upsert

A = "https://example.org/a"
B = "https://example.org/b"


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


def test_missing_work_pointer_cannot_resurrect_withdrawn_result(tmp_path):
    src, root = tmp_path / "source", tmp_path / "mirror"
    put(src, A, "Withdrawn")
    bundle.create_full_bundle(src, tmp_path / "base", bundle_id="base")
    work = bundle.install_bundle(tmp_path / "base", root)
    with database(src, write=True) as db:
        delete(db, A, reason="publisher-noindex")
    bundle.create_delta_bundle(src, tmp_path / "delta", bundle_id="delta", base_seq=1)
    bundle.apply_delta_bundle(work, tmp_path / "delta", expected_base_seq=1)
    assert contents(work) == {} and position(work) == 2
    assert A in (root / bundle.TOMBSTONE_LEDGER_NAME).read_text(encoding="utf-8")
    # Model an incomplete mirror restore. Move only the pointer, keeping both DBs intact.
    (root / bundle.ACTIVE_WORK_NAME).rename(tmp_path / "missing-pointer")
    try:
        selected = bundle.active_bundle_db(root)
    except ValueError:
        return  # Rejecting an incomplete mirror is safe.
    with database(selected) as db:
        assert not retrieve(db, Search(query="Withdrawn"))["items"], (
            f"restored removed document from {selected.relative_to(root)}"
        )
    assert position(selected) == 2


def test_interrupted_activation_never_serves_a_mixed_release(tmp_path, monkeypatch):
    src, root = tmp_path / "source", tmp_path / "mirror"
    put(src, A, "Original")
    bundle.create_full_bundle(src, tmp_path / "old", bundle_id="old")
    bundle.install_bundle(tmp_path / "old", root)
    put(src, A, "Revised")
    bundle.create_full_bundle(src, tmp_path / "new", bundle_id="new")
    real_write = bundle._atomic_write_text

    def interrupt(path, content):
        if path == root / bundle.POINTER_NAME:
            raise OSError("simulated failure when publishing the release pointer")
        return real_write(path, content)

    with monkeypatch.context() as patch:
        patch.setattr(bundle, "_atomic_write_text", interrupt)
        try:
            bundle.install_bundle(tmp_path / "new", root)
        except OSError as exc:
            assert "simulated failure" in str(exc)
    try:
        selected = bundle.active_bundle_db(root)
    except ValueError:
        return  # Reporting an incomplete activation rather than serving mixed data is safe.
    reported = (root / bundle.POINTER_NAME).read_text(encoding="utf-8").strip()
    progress = int((root / bundle.APPLIED_SEQ_NAME).read_text(encoding="utf-8"))
    observed = (reported, progress, position(selected), contents(selected)[A])
    assert observed in {("old", 1, 1, "Original"), ("new", 2, 2, "Revised")}, observed


def test_promoted_source_can_send_its_first_delta(tmp_path):
    src = tmp_path / "source"
    put(src, A, "First")
    put(src, A, "Second")
    bundle.create_full_bundle(src, tmp_path / "base", bundle_id="base")
    replica = bundle.install_bundle(tmp_path / "base", tmp_path / "mirror")
    fresh = tmp_path / "promoted"
    manifest = bundle.create_full_bundle(replica, fresh, bundle_id="new", rotate_stream=True)
    origin = bundle.install_bundle(fresh, tmp_path / "new-origin")
    peer = bundle.install_bundle(fresh, tmp_path / "peer")
    base = manifest["outbox_seq"]
    assert position(origin) == position(peer) == base == 0
    put(origin, B, "First new document")
    bundle.create_delta_bundle(origin, tmp_path / "d1", bundle_id="d1", base_seq=base)
    bundle.apply_delta_bundle(peer, tmp_path / "d1", expected_base_seq=base)
    assert contents(peer) == contents(origin)


class LocalEmbedder:
    config = VectorConfig(model_id="demo", tokenizer_id="toy", pooling="mean", dimension=2)

    def embed(self, text):
        return (1.0, 0.0)


def make_index(doc_id):
    idx = VectorIndex(LocalEmbedder.config)
    idx.add(ChunkVector(doc_id, 1, 0, "1", (1.0, 0.0)))
    return idx


def test_same_size_rebuilt_index_cannot_repeat_first_hit(tmp_path):
    src = tmp_path / "source"
    put(src, A, "Atlas Red")
    put(src, B, "Atlas Blue")
    with database(src) as db:
        req = Search(query="Atlas", limit=1)
        first = hybrid_retrieve(db, req, embedder=LocalEmbedder(), vector_index=make_index(2))
        assert first["items"][0]["id"] == 2 and first["next_cursor"]
        follow = req.model_copy(update={"cursor": first["next_cursor"]})
        try:
            second = hybrid_retrieve(
                db, follow, embedder=LocalEmbedder(), vector_index=make_index(1)
            )
        except StaleCursor:
            return  # The client can restart pagination after the index changes.
        seen = [item["id"] for page in [first, second] for item in page["items"]]
        assert seen == [2, 1], f"expected two distinct hits, received {seen}"

import io
import json
import socket

import pytest

from sarchu.bundle import (
    ACTIVE_STATE_NAME,
    ACTIVE_WORK_NAME,
    APPLIED_SEQ_NAME,
    BUNDLE_DB_NAME,
    DELTA_FILE_NAME,
    MANIFEST_NAME,
    POINTER_NAME,
    TOMBSTONE_LEDGER_NAME,
    active_bundle_db,
    apply_delta_bundle,
    create_delta_bundle,
    create_full_bundle,
    install_bundle,
    rollback_bundle,
    sync_mirror_pointers,
    verify_bundle,
)
from sarchu.discovery import suggest_terms
from sarchu.policy import SourcePolicy, set_source_policy
from sarchu.queue import enqueue
from sarchu.search import Search, document, retrieve
from sarchu.store import SCHEMA, database, delete, ingest

KEY = b"test-signing-key-32-bytes-sample"


def _doc(url: str, title: str, text: str = "offline sample") -> io.BytesIO:
    return io.BytesIO(
        (
            json.dumps(
                {
                    "url": url,
                    "title": title,
                    "lang": "en",
                    "text": text,
                    "license": "cc-by-4.0",
                    "content_level": "abstract",
                }
            )
            + "\n"
        ).encode()
    )


def test_full_bundle_sanitize_verify_install_and_rollback(tmp_path, monkeypatch):
    def no_network(*args, **kwargs):
        raise AssertionError("unexpected network access")

    monkeypatch.setattr(socket.socket, "connect", no_network)
    monkeypatch.setattr(socket, "getaddrinfo", no_network)

    src_db = tmp_path / "src.sqlite3"
    with database(src_db, write=True) as db:
        ingest(db, _doc("https://example.org/a", "Alpha", "geometry sample"))
        ingest(db, _doc("https://example.org/gone", "Gone", "deleted item"))
        delete(db, "https://example.org/gone", reason="policy")
        set_source_policy(
            db,
            SourcePolicy(
                origin="https://example.org",
                allow_crawl=True,
                license_decision="approved",
                daily_request_limit=10,
                daily_byte_limit=10_000,
            ),
        )
        assert enqueue(db, "https://example.org/queued", now=100.0).accepted
        with db:
            db.execute("UPDATE crawl_state SET paused=0 WHERE singleton=1")

    full_dir = tmp_path / "full-1"
    manifest = create_full_bundle(src_db, full_dir, bundle_id="rel-1", signing_key=KEY)
    assert manifest["sanitized"] is True and manifest["documents"] == 1
    assert manifest["licenses"] == ["cc-by-4.0"]

    # Distribution bundle strips private crawl queue/state and retains tombstones.
    with database(full_dir / BUNDLE_DB_NAME) as snap:
        assert snap.execute("SELECT count(*) FROM crawl_queue").fetchone()[0] == 0
        assert snap.execute("SELECT count(*) FROM outbox").fetchone()[0] == 0
        assert snap.execute("SELECT paused FROM crawl_state WHERE singleton=1").fetchone()[0] == 1
        assert snap.execute("SELECT count(*) FROM tombstones").fetchone()[0] == 1

    # Tampered signature or checksum must fail closed.
    with pytest.raises(ValueError):
        verify_bundle(full_dir, signing_key=b"wrong-key", require_signature=True)

    install_root = tmp_path / "mirror"
    db_v1 = install_bundle(
        full_dir,
        install_root,
        signing_key=KEY,
        require_signature=True,
        smoke_query="geometry",
    )
    assert active_bundle_db(install_root) == db_v1
    with database(db_v1) as mirror:
        assert retrieve(mirror, Search(query="geometry"))["items"][0]["title"] == "Alpha"

    # Second healthy release and rollback back to rel-1.
    with database(src_db, write=True) as db:
        ingest(db, _doc("https://example.org/b", "Beta", "topology sample"))
    full_dir_2 = tmp_path / "full-2"
    create_full_bundle(src_db, full_dir_2, bundle_id="rel-2", signing_key=KEY)
    db_v2 = install_bundle(full_dir_2, install_root, signing_key=KEY, require_signature=True)
    assert active_bundle_db(install_root) == db_v2

    # Corrupt bundle must never replace active release.
    corrupt_dir = tmp_path / "corrupt"
    create_full_bundle(src_db, corrupt_dir, bundle_id="rel-bad", signing_key=KEY)
    (corrupt_dir / BUNDLE_DB_NAME).write_bytes(b"corrupted")
    with pytest.raises(ValueError):
        install_bundle(corrupt_dir, install_root, signing_key=KEY, require_signature=True)
    assert active_bundle_db(install_root) == db_v2

    # Path traversal in manifest is rejected.
    bad_manifest = json.loads((corrupt_dir / MANIFEST_NAME).read_text(encoding="utf-8"))
    bad_manifest["files"] = {"../escape": {"bytes": 1, "sha256": "0" * 64}}
    (corrupt_dir / MANIFEST_NAME).write_text(json.dumps(bad_manifest), encoding="utf-8")
    with pytest.raises(ValueError):
        verify_bundle(corrupt_dir)

    rolled = rollback_bundle(install_root, "rel-1", signing_key=KEY, require_signature=True)
    assert rolled == db_v1 and active_bundle_db(install_root) == db_v1


def test_delta_sync_delete_propagation_and_gap_rejection(tmp_path):
    src_db = tmp_path / "src.sqlite3"
    mirror_db = tmp_path / "mirror.sqlite3"
    with database(src_db, write=True) as db:
        ingest(db, _doc("https://example.org/1", "Doc One", "initial text"))
        ingest(db, _doc("https://example.org/2", "Doc Two", "to be deleted"))

    base_bundle = tmp_path / "base"
    base_manifest = create_full_bundle(
        src_db, base_bundle, bundle_id="base-1", sanitize=True, signing_key=KEY
    )
    base_seq = base_manifest["outbox_seq"]
    (mirror_db).write_bytes((base_bundle / BUNDLE_DB_NAME).read_bytes())

    # Apply create + edit + delete on source.
    with database(src_db, write=True) as db:
        ingest(db, _doc("https://example.org/1", "Doc One Updated", "revised text"))
        ingest(db, _doc("https://example.org/3", "Doc Three", "brand new"))
        delete(db, "https://example.org/2", reason="takedown")

    delta_dir = tmp_path / "delta-1"
    delta_manifest = create_delta_bundle(
        src_db, delta_dir, bundle_id="d-1", base_seq=base_seq, signing_key=KEY
    )
    assert delta_manifest["records"] == 3

    # Sequence gap / mismatch must be rejected without changing mirror.
    with pytest.raises(ValueError):
        apply_delta_bundle(
            mirror_db,
            delta_dir,
            expected_base_seq=base_seq + 1,
            signing_key=KEY,
            require_signature=True,
        )

    result = apply_delta_bundle(
        mirror_db,
        delta_dir,
        expected_base_seq=base_seq,
        signing_key=KEY,
        require_signature=True,
    )
    assert result["deleted"] == 1 and result["upserted"] == 2
    with database(mirror_db) as mirror:
        titles = sorted(r[0] for r in mirror.execute("SELECT title FROM documents"))
        assert titles == ["Doc One Updated", "Doc Three"]
        assert mirror.execute("SELECT count(*) FROM tombstones").fetchone()[0] == 1

    # Re-ingesting the deleted doc must remain blocked by tombstone.
    with database(mirror_db, write=True) as mirror:
        assert ingest(mirror, _doc("https://example.org/2", "Zombie"))["blocked"] == 1


def test_rollback_reconciles_deletions_across_search_doc_suggest_and_keeps_source_immutable(
    tmp_path,
):
    src = tmp_path / "src.sqlite3"
    mirror = tmp_path / "mirror"
    with database(src, write=True) as db:
        ingest(db, _doc("https://example.org/gone", "Zephyr Removal", "unique zephyr text"))
        ingest(db, _doc("https://example.org/keep", "Atlas Keep", "stable atlas text"))
    create_full_bundle(src, tmp_path / "rel-1", bundle_id="rel-1", signing_key=KEY)
    old_db = install_bundle(tmp_path / "rel-1", mirror, signing_key=KEY, require_signature=True)
    old_manifest_before = (mirror / "releases" / "rel-1" / MANIFEST_NAME).read_text("utf-8")

    with database(src, write=True) as db:
        delete(db, "https://example.org/gone", reason="publisher-noindex")
    create_full_bundle(src, tmp_path / "rel-2", bundle_id="rel-2", signing_key=KEY)
    install_bundle(tmp_path / "rel-2", mirror, signing_key=KEY, require_signature=True)

    # Signed rollback without key must fail closed and keep rel-2 active.
    with pytest.raises(ValueError):
        rollback_bundle(mirror, "rel-1")
    assert (mirror / POINTER_NAME).read_text("utf-8").strip() == "rel-2"

    rolled = rollback_bundle(mirror, "rel-1", signing_key=KEY, require_signature=True)
    assert rolled != old_db
    assert active_bundle_db(mirror) == rolled
    # Original immutable release stays intact and passes verification.
    verify_bundle(mirror / "releases" / "rel-1", signing_key=KEY, require_signature=True)
    assert (mirror / "releases" / "rel-1" / MANIFEST_NAME).read_text("utf-8") == old_manifest_before
    with database(rolled) as db:
        assert not retrieve(db, Search(query="Zephyr"))["items"]
        assert document(db, 1) is None
        assert not suggest_terms(db, "zeph")
        assert [x["title"] for x in retrieve(db, Search(query="Atlas"))["items"]] == ["Atlas Keep"]
        # Reconciled rollback must not regress applied_seq below rel-2.
        assert db.execute("SELECT applied_seq FROM sync_state").fetchone()[0] == 3

    # Rolling back a second time reuses the verified reconciled release cleanly.
    rolled_again = rollback_bundle(mirror, "rel-1", signing_key=KEY, require_signature=True)
    assert rolled_again == rolled

    # Corrupt deletion ledger must fail closed instead of dropping tombstones.
    (mirror / TOMBSTONE_LEDGER_NAME).write_text("{corrupt-json\n", encoding="utf-8")
    with pytest.raises(ValueError):
        rollback_bundle(mirror, "rel-1", signing_key=KEY, require_signature=True)


def test_delta_replay_stale_pointer_atomicity_and_cross_stream_rejection(tmp_path):
    src = tmp_path / "src.sqlite3"
    other_src = tmp_path / "other.sqlite3"
    mirror = tmp_path / "mirror"

    with database(src, write=True) as db:
        ingest(db, _doc("https://example.org/a", "First"))
    create_full_bundle(src, tmp_path / "base", bundle_id="base")
    dest = install_bundle(tmp_path / "base", mirror)

    with database(src, write=True) as db:
        ingest(db, _doc("https://example.org/a", "Second"))
    create_delta_bundle(src, tmp_path / "p1", bundle_id="p1", base_seq=1)
    apply_delta_bundle(dest, tmp_path / "p1", expected_base_seq=1)

    with database(src, write=True) as db:
        ingest(db, _doc("https://example.org/a", "Third"))
    create_delta_bundle(src, tmp_path / "p2", bundle_id="p2", base_seq=2)
    apply_delta_bundle(dest, tmp_path / "p2", expected_base_seq=2)

    assert int((mirror / APPLIED_SEQ_NAME).read_text("utf-8").strip()) == 3

    # Even if applied_seq.txt is stale/reset to 1 after restart, DB sync_state rejects replay.
    (mirror / APPLIED_SEQ_NAME).write_text("1\n", encoding="utf-8")
    with pytest.raises(ValueError):
        apply_delta_bundle(dest, tmp_path / "p1", expected_base_seq=1)
    with database(dest) as db:
        assert db.execute("SELECT title FROM documents").fetchone()[0] == "Third"
        assert db.execute("SELECT applied_seq FROM sync_state").fetchone()[0] == 3

    # Failing delta midway must roll back both document writes and applied_seq.
    bad_delta = tmp_path / "bad-delta"
    bad_delta.mkdir()
    lines = (
        json.dumps(
            {
                "op": "upsert",
                "seq": 4,
                "doc": {
                    "url": "https://example.org/new",
                    "title": "Should Roll Back",
                    "lang": "en",
                    "kind": "article",
                    "content_level": "abstract",
                    "license": "cc-by-4.0",
                    "text": "temporary",
                    "aliases": [],
                    "topics": [],
                    "fetched_at": None,
                    "published_at": None,
                    "doi": None,
                },
            }
        )
        + "\n"
        + json.dumps({"op": "unknown-op", "seq": 5})
        + "\n"
    )
    delta_file = bad_delta / DELTA_FILE_NAME
    delta_file.write_text(lines, encoding="utf-8")
    import hashlib

    raw_bytes = delta_file.read_bytes()
    with database(dest) as db:
        stream_id = db.execute("SELECT stream_id FROM sync_state").fetchone()[0]
    (bad_delta / MANIFEST_NAME).write_text(
        json.dumps(
            {
                "bundle_id": "bad",
                "kind": "delta",
                "schema_version": SCHEMA,
                "normalizer_version": 2,
                "stream_id": stream_id,
                "base_seq": 3,
                "target_seq": 5,
                "records": 2,
                "created_at": "2026-01-01T00:00:00Z",
                "files": {
                    DELTA_FILE_NAME: {
                        "bytes": len(raw_bytes),
                        "sha256": hashlib.sha256(raw_bytes).hexdigest(),
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError):
        apply_delta_bundle(dest, bad_delta, expected_base_seq=3)
    with database(dest) as db:
        assert db.execute("SELECT count(*) FROM documents").fetchone()[0] == 1
        assert db.execute("SELECT title FROM documents").fetchone()[0] == "Third"
        assert db.execute("SELECT applied_seq FROM sync_state").fetchone()[0] == 3

    # Delta from a different source stream_id must be rejected even with matching sequence.
    with database(other_src, write=True) as db:
        ingest(db, _doc("https://other.example/1", "Other1"))
        ingest(db, _doc("https://other.example/2", "Other2"))
        ingest(db, _doc("https://other.example/3", "Other3"))
        ingest(db, _doc("https://other.example/4", "Other4"))
    create_delta_bundle(other_src, tmp_path / "other-delta", bundle_id="od", base_seq=3)
    with pytest.raises(ValueError):
        apply_delta_bundle(dest, tmp_path / "other-delta", expected_base_seq=3)

    # Delete propagated via delta must also survive subsequent rollback via ledger.
    with database(src, write=True) as db:
        delete(db, "https://example.org/a", reason="takedown")
    create_delta_bundle(src, tmp_path / "p3", bundle_id="p3", base_seq=3)
    apply_delta_bundle(dest, tmp_path / "p3", expected_base_seq=3)
    assert int((mirror / APPLIED_SEQ_NAME).read_text("utf-8").strip()) == 4
    # Simulate an older full bundle without the tombstone being installed later.
    with database(tmp_path / "pre-del.sqlite3", write=True) as db:
        ingest(db, _doc("https://example.org/a", "Resurrect Attempt"))
    create_full_bundle(tmp_path / "pre-del.sqlite3", tmp_path / "pre-del", bundle_id="pre-del")
    installed = install_bundle(tmp_path / "pre-del", mirror)
    with database(installed) as db:
        assert not retrieve(db, Search(query="Resurrect"))["items"]


def test_reexport_multi_edit_delta_and_stream_rotation(tmp_path):
    src = tmp_path / "src.sqlite3"
    with database(src, write=True) as db:
        ingest(db, _doc("https://example.org/a", "First"))
    create_delta_bundle(src, tmp_path / "d01", bundle_id="d01", base_seq=0)
    with database(src, write=True) as db:
        ingest(db, _doc("https://example.org/a", "Second"))
        ingest(db, _doc("https://example.org/a", "Third"))
    d03 = create_delta_bundle(src, tmp_path / "d03", bundle_id="d03", base_seq=0)
    assert d03["records"] == 1 and d03["target_seq"] == 3

    create_full_bundle(src, tmp_path / "cur", bundle_id="cur")
    m1_db = install_bundle(tmp_path / "cur", tmp_path / "mirror1")
    with database(m1_db) as db:
        orig_stream, orig_seq = db.execute(
            "SELECT stream_id, applied_seq FROM sync_state WHERE singleton=1"
        ).fetchone()
    assert orig_seq == 3

    # A sanitized replica cannot masquerade as an origin exporting deltas for the old stream.
    with pytest.raises(ValueError, match="delta-source-incomplete"):
        create_delta_bundle(m1_db, tmp_path / "bad-export", bundle_id="bx", base_seq=0)

    # Re-exporting keeps stream identity and position, rejecting both 0->1 and 0->3 replays.
    relayed = create_full_bundle(m1_db, tmp_path / "relayed", bundle_id="relayed")
    assert relayed["stream_id"] == orig_stream and relayed["outbox_seq"] == 3
    m2_db = install_bundle(tmp_path / "relayed", tmp_path / "mirror2")
    for old_dir, expected_err in (
        (tmp_path / "d01", "delta-sequence-regression"),
        (tmp_path / "d03", "delta-sequence-mismatch"),
    ):
        with pytest.raises(ValueError, match=expected_err):
            apply_delta_bundle(m2_db, old_dir, expected_base_seq=0)
    with database(m2_db) as db:
        assert db.execute("SELECT title FROM documents").fetchone()[0] == "Third"
        assert db.execute("SELECT applied_seq FROM sync_state").fetchone()[0] == 3

    # Applying a multi-edit delta onto a base DB advances applied_seq to target_seq (3).
    with database(tmp_path / "empty.sqlite3", write=True) as db:
        with db:
            db.execute(
                "UPDATE sync_state SET stream_id=?, applied_seq=0 WHERE singleton=1",
                (orig_stream,),
            )
    create_full_bundle(tmp_path / "empty.sqlite3", tmp_path / "base0", bundle_id="base0")
    m3_db = install_bundle(tmp_path / "base0", tmp_path / "mirror3")
    apply_delta_bundle(m3_db, tmp_path / "d03", expected_base_seq=0)
    relayed3 = create_full_bundle(m3_db, tmp_path / "relayed3", bundle_id="relayed3")
    assert relayed3["outbox_seq"] == 3
    with pytest.raises(ValueError, match="delta-sequence-regression"):
        apply_delta_bundle(m3_db, tmp_path / "d01", expected_base_seq=0)

    # Promoting a replica with rotate_stream=True isolates it on a new stream_id.
    promoted = create_full_bundle(
        m1_db, tmp_path / "promoted", bundle_id="promoted", rotate_stream=True
    )
    assert promoted["stream_id"] != orig_stream and promoted["outbox_seq"] == 0
    m4_db = install_bundle(tmp_path / "promoted", tmp_path / "mirror4")
    with pytest.raises(ValueError, match="delta-stream-mismatch"):
        apply_delta_bundle(m4_db, tmp_path / "d01", expected_base_seq=0)
    with database(m4_db) as db:
        assert db.execute("SELECT title FROM documents").fetchone()[0] == "Third"


def test_intentional_rejections_keep_active_release_healthy_and_seq_truthful(tmp_path):
    src, mirror = tmp_path / "src.sqlite3", tmp_path / "mirror"
    with database(src, write=True) as db:
        ingest(db, _doc("https://example.org/a", "First"))
        ingest(db, _doc("https://example.org/b", "Withdrawn"))
    create_full_bundle(src, tmp_path / "r1", bundle_id="r1")
    work_r1 = install_bundle(tmp_path / "r1", mirror)
    immutable_r1 = mirror / "releases" / "r1" / BUNDLE_DB_NAME

    with database(src, write=True) as db:
        ingest(db, _doc("https://example.org/a", "Second"))
        delete(db, "https://example.org/b", reason="publisher-noindex")
    create_delta_bundle(src, tmp_path / "d24", bundle_id="d24", base_seq=2)

    # Writing a delta directly to releases/<id>/sarchu.sqlite3 is intentionally refused.
    with pytest.raises(ValueError, match="immutable-release-db"):
        apply_delta_bundle(immutable_r1, tmp_path / "d24", expected_base_seq=2)
    verify_bundle(mirror / "releases" / "r1")
    assert int((mirror / APPLIED_SEQ_NAME).read_text("utf-8").strip()) == 2
    with database(active_bundle_db(mirror)) as db:
        assert dict(db.execute("SELECT url, title FROM documents ORDER BY url")) == {
            "https://example.org/a": "First",
            "https://example.org/b": "Withdrawn",
        }

    # Deleting via delta on the managed working copy survives rollback to r1 without mutating r1.
    apply_delta_bundle(work_r1, tmp_path / "d24", expected_base_seq=2)
    create_full_bundle(src, tmp_path / "r2", bundle_id="r2")
    install_bundle(tmp_path / "r2", mirror)
    rolled = rollback_bundle(mirror, "r1")
    verify_bundle(mirror / "releases" / "r1")
    assert int((mirror / APPLIED_SEQ_NAME).read_text("utf-8").strip()) == 2
    with database(rolled) as db:
        assert dict(db.execute("SELECT url, title FROM documents ORDER BY url")) == {
            "https://example.org/a": "First",
        }

    # Applying a delta built against r2 (seq 4) onto reconciled r1 (seq 2) fails closed.
    with database(src, write=True) as db:
        ingest(db, _doc("https://example.org/c", "Later"))
    create_delta_bundle(src, tmp_path / "d45", bundle_id="d45", base_seq=4)
    with pytest.raises(ValueError, match="delta-sequence-mismatch"):
        apply_delta_bundle(rolled, tmp_path / "d45", expected_base_seq=4)
    assert int((mirror / APPLIED_SEQ_NAME).read_text("utf-8").strip()) == 2
    with database(active_bundle_db(mirror)) as db:
        assert dict(db.execute("SELECT url, title FROM documents ORDER BY url")) == {
            "https://example.org/a": "First",
        }

    # Pruned outbox gap forces a full bundle instead of emitting an incomplete delta.
    with database(src, write=True) as db, db:
        db.execute("DELETE FROM outbox WHERE seq <= 3")
    with pytest.raises(ValueError, match="delta-gap"):
        create_delta_bundle(src, tmp_path / "gap", bundle_id="gap", base_seq=2)


def test_atomic_activation_recovery_missing_state_and_legacy_mirror(tmp_path, monkeypatch):
    import sarchu.bundle as bundle_mod

    src, root = tmp_path / "src.sqlite3", tmp_path / "mirror"
    with database(src, write=True) as db:
        ingest(db, _doc("https://example.org/a", "Original"))
    create_full_bundle(src, tmp_path / "old", bundle_id="old")
    install_bundle(tmp_path / "old", root)

    with database(src, write=True) as db:
        ingest(db, _doc("https://example.org/a", "Revised"))
    create_full_bundle(src, tmp_path / "new", bundle_id="new")

    real_write = bundle_mod._atomic_write_text

    # Interrupting active_state.json leaves "old" completely intact and readable.
    def fail_state(path, content):
        if path == root / ACTIVE_STATE_NAME:
            raise OSError("disk full before commit")
        return real_write(path, content)

    with monkeypatch.context() as patch:
        patch.setattr(bundle_mod, "_atomic_write_text", fail_state)
        with pytest.raises(OSError, match="disk full"):
            install_bundle(tmp_path / "new", root)
    selected = active_bundle_db(root)
    assert (root / POINTER_NAME).read_text("utf-8").strip() == "old"
    assert int((root / APPLIED_SEQ_NAME).read_text("utf-8")) == 1
    with database(selected) as db:
        assert db.execute("SELECT title FROM documents").fetchone()[0] == "Original"

    # Interrupting active_work.txt after active_state.json commits fails closed until repaired.
    create_full_bundle(src, tmp_path / "new2", bundle_id="new2")

    def fail_work(path, content):
        if path == root / ACTIVE_WORK_NAME:
            raise OSError("interrupted work pointer")
        return real_write(path, content)

    with monkeypatch.context() as patch:
        patch.setattr(bundle_mod, "_atomic_write_text", fail_work)
        with pytest.raises(OSError, match="interrupted work pointer"):
            install_bundle(tmp_path / "new2", root)
    with pytest.raises(ValueError, match="incomplete-activation"):
        active_bundle_db(root)
    repaired = sync_mirror_pointers(root)
    assert active_bundle_db(root) == repaired
    assert (root / POINTER_NAME).read_text("utf-8").strip() == "new2"
    assert (root / ACTIVE_WORK_NAME).read_text("utf-8").strip() == "new2"
    assert int((root / APPLIED_SEQ_NAME).read_text("utf-8")) == 2
    with database(repaired) as db:
        assert db.execute("SELECT title FROM documents").fetchone()[0] == "Revised"

    # Corrupt active_state.json fails closed; missing both state and work pointers with work/ fails closed.
    state_backup = (root / ACTIVE_STATE_NAME).read_text("utf-8")
    (root / ACTIVE_STATE_NAME).write_text("{broken", encoding="utf-8")
    with pytest.raises(ValueError, match="invalid-active-state"):
        active_bundle_db(root)
    (root / ACTIVE_STATE_NAME).unlink()
    (root / ACTIVE_WORK_NAME).unlink()
    with pytest.raises(ValueError, match="missing-active-work"):
        active_bundle_db(root)
    (root / ACTIVE_STATE_NAME).write_text(state_backup, encoding="utf-8")
    assert sync_mirror_pointers(root) == repaired

    # A genuinely legacy mirror (no active_state.json, no active_work.txt, no work/, no ledger) stays readable.
    legacy = tmp_path / "legacy-mirror"
    rel_dir = legacy / "releases" / "v0"
    rel_dir.mkdir(parents=True)
    create_full_bundle(src, tmp_path / "v0-src", bundle_id="v0")
    for name in (BUNDLE_DB_NAME, MANIFEST_NAME):
        (rel_dir / name).write_bytes((tmp_path / "v0-src" / name).read_bytes())
    (legacy / POINTER_NAME).write_text("v0\n", encoding="utf-8")
    assert active_bundle_db(legacy) == rel_dir / BUNDLE_DB_NAME


def test_repair_rejects_stale_or_unrelated_db_is_idempotent_and_allows_next_delta(
    tmp_path, monkeypatch
):
    import sarchu.bundle as bundle_mod

    src, root = tmp_path / "src.sqlite3", tmp_path / "mirror"
    with database(src, write=True) as db:
        ingest(db, _doc("https://example.org/a", "First"))
    create_full_bundle(src, tmp_path / "base", bundle_id="base")
    work = install_bundle(tmp_path / "base", root)

    with database(src, write=True) as db:
        ingest(db, _doc("https://example.org/a", "Second"))
    create_delta_bundle(src, tmp_path / "d12", bundle_id="d12", base_seq=1)

    # Simulate interruption right before writing active_state.json after SQLite commit.
    real_write = bundle_mod._atomic_write_text

    def stop_json(path, content):
        if path == root / ACTIVE_STATE_NAME:
            raise OSError("simulated json interruption")
        return real_write(path, content)

    with monkeypatch.context() as patch:
        patch.setattr(bundle_mod, "_atomic_write_text", stop_json)
        with pytest.raises(OSError, match="simulated json interruption"):
            apply_delta_bundle(work, tmp_path / "d12", expected_base_seq=1)

    # Repeated repair calls converge to seq 2 and stay idempotent.
    for _ in range(2):
        repaired = sync_mirror_pointers(root)
        assert repaired == active_bundle_db(root) == work
        st = json.loads((root / ACTIVE_STATE_NAME).read_text("utf-8"))
        assert st["applied_seq"] == 2
        assert int((root / APPLIED_SEQ_NAME).read_text("utf-8")) == 2

    # Next delta applies cleanly after repair.
    with database(src, write=True) as db:
        ingest(db, _doc("https://example.org/b", "Next"))
    create_delta_bundle(src, tmp_path / "d23", bundle_id="d23", base_seq=2)
    apply_delta_bundle(work, tmp_path / "d23", expected_base_seq=2)
    st = json.loads((root / ACTIVE_STATE_NAME).read_text("utf-8"))
    assert st["applied_seq"] == 3
    assert int((root / APPLIED_SEQ_NAME).read_text("utf-8")) == 3

    # Older backup restored over work DB is refused by both active_bundle_db and sync_mirror_pointers.
    saved = tmp_path / "work-backup.sqlite3"
    saved.write_bytes(work.read_bytes())
    work.write_bytes((tmp_path / "base" / BUNDLE_DB_NAME).read_bytes())
    with pytest.raises(ValueError, match="active-db-stale"):
        active_bundle_db(root)
    with pytest.raises(ValueError, match="active-db-stale"):
        sync_mirror_pointers(root)
    # active_state.json must NEVER be lowered to bless the older DB.
    assert json.loads((root / ACTIVE_STATE_NAME).read_text("utf-8"))["applied_seq"] == 3

    # Unrelated DB from another stream (even with matching seq=3) is refused on repair too.
    other = tmp_path / "other.sqlite3"
    with database(other, write=True) as db:
        ingest(db, _doc("https://other.example/1", "O1"))
        ingest(db, _doc("https://other.example/2", "O2"))
        ingest(db, _doc("https://other.example/3", "O3"))
    create_full_bundle(other, tmp_path / "other-full", bundle_id="other-full")
    work.write_bytes((tmp_path / "other-full" / BUNDLE_DB_NAME).read_bytes())
    with pytest.raises(ValueError, match="active-stream-mismatch"):
        active_bundle_db(root)
    with pytest.raises(ValueError, match="active-stream-mismatch"):
        sync_mirror_pointers(root)

    # Restoring the genuine matching backup recovers cleanly.
    work.write_bytes(saved.read_bytes())
    assert sync_mirror_pointers(root) == work
    assert active_bundle_db(root) == work


def test_inactive_work_db_delta_rejected_and_interrupted_json_allows_next_delta(
    tmp_path, monkeypatch
):
    import sarchu.bundle as bundle_mod

    src, root = tmp_path / "src.sqlite3", tmp_path / "mirror"
    with database(src, write=True) as db:
        ingest(db, _doc("https://example.org/a", "First"))
    create_full_bundle(src, tmp_path / "r1", bundle_id="r1")
    work_r1 = install_bundle(tmp_path / "r1", root)

    with database(src, write=True) as db:
        ingest(db, _doc("https://example.org/b", "Second"))
    create_full_bundle(src, tmp_path / "r2", bundle_id="r2")
    work_r2 = install_bundle(tmp_path / "r2", root)

    with database(src, write=True) as db:
        delete(db, "https://example.org/a", reason="publisher-noindex")
    create_delta_bundle(src, tmp_path / "d13", bundle_id="d13", base_seq=1)
    state_before = (root / ACTIVE_STATE_NAME).read_bytes()
    seq_before = (root / APPLIED_SEQ_NAME).read_bytes()
    ledger_before = (root / TOMBSTONE_LEDGER_NAME).read_bytes()

    # Applying a delta to an inactive work/<old> path must not touch mirror state or ledger.
    with pytest.raises(ValueError, match="inactive-work-db"):
        apply_delta_bundle(work_r1, tmp_path / "d13", expected_base_seq=1)
    assert (root / ACTIVE_STATE_NAME).read_bytes() == state_before
    assert (root / APPLIED_SEQ_NAME).read_bytes() == seq_before
    assert (root / TOMBSTONE_LEDGER_NAME).read_bytes() == ledger_before
    with database(work_r1) as db:
        assert db.execute("SELECT applied_seq FROM sync_state").fetchone()[0] == 1

    # Commit delta 2->3 on active work_r2 with interrupted active_state.json write,
    # then verify the next delta 3->4 catches up JSON and applied_seq.txt cleanly.
    create_delta_bundle(src, tmp_path / "d23", bundle_id="d23", base_seq=2)
    real_write = bundle_mod._atomic_write_text

    def stop_json(path, content):
        if path == root / ACTIVE_STATE_NAME:
            raise OSError("interrupted json")
        return real_write(path, content)

    with monkeypatch.context() as patch:
        patch.setattr(bundle_mod, "_atomic_write_text", stop_json)
        with pytest.raises(OSError, match="interrupted json"):
            apply_delta_bundle(work_r2, tmp_path / "d23", expected_base_seq=2)
    assert json.loads((root / ACTIVE_STATE_NAME).read_text("utf-8"))["applied_seq"] == 2
    with database(src, write=True) as db:
        ingest(db, _doc("https://example.org/c", "Third"))
    create_delta_bundle(src, tmp_path / "d34", bundle_id="d34", base_seq=3)
    apply_delta_bundle(work_r2, tmp_path / "d34", expected_base_seq=3)
    assert json.loads((root / ACTIVE_STATE_NAME).read_text("utf-8"))["applied_seq"] == 4
    assert int((root / APPLIED_SEQ_NAME).read_text("utf-8")) == 4

    # While active DB is stale, install_bundle/rollback_bundle intentionally fail closed.
    healthy_copy = tmp_path / "healthy-r2.sqlite3"
    healthy_copy.write_bytes(work_r2.read_bytes())
    work_r2.write_bytes((tmp_path / "r2" / BUNDLE_DB_NAME).read_bytes())
    with pytest.raises(ValueError, match="cannot-read-active-tombstones"):
        rollback_bundle(root, "r1")
    with database(src, write=True) as db:
        ingest(db, _doc("https://example.org/d", "Fourth"))
    create_full_bundle(src, tmp_path / "r3", bundle_id="r3")
    with pytest.raises(ValueError, match="cannot-read-active-tombstones"):
        install_bundle(tmp_path / "r3", root)
    # Restoring the healthy same-stream backup recovers cleanly and enables subsequent installs.
    work_r2.write_bytes(healthy_copy.read_bytes())
    assert sync_mirror_pointers(root) == work_r2
    install_bundle(tmp_path / "r3", root)
    with database(active_bundle_db(root)) as db:
        assert not retrieve(db, Search(query="First"))["items"]
        assert retrieve(db, Search(query="Fourth"))["items"]

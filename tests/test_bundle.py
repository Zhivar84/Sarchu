import io
import json
import socket

import pytest

from sarchu.bundle import (
    BUNDLE_DB_NAME,
    MANIFEST_NAME,
    active_bundle_db,
    apply_delta_bundle,
    create_delta_bundle,
    create_full_bundle,
    install_bundle,
    rollback_bundle,
    verify_bundle,
)
from sarchu.policy import SourcePolicy, set_source_policy
from sarchu.queue import enqueue
from sarchu.search import Search, retrieve
from sarchu.store import database, delete, ingest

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

"""Offline recovery after restoring a stale work database. All writes use tmp_path."""

import json
import shutil

import pytest

from sarchu import bundle
from sarchu.search import Search, retrieve
from sarchu.store import Document, database, delete, upsert

URL = "https://example.org/a"


def add(src, url, title):
    with database(src, write=True) as db, db:
        doc = Document(
            url=url,
            title=title,
            text="offline sample",
            lang="en",
            license="test-only",
            content_level="abstract",
        )
        assert upsert(db, doc) == "inserted"


def sequence(work):
    with database(work) as db:
        return db.execute("SELECT applied_seq FROM sync_state").fetchone()[0]


def mirror_files(root):
    return {
        name: (root / name).read_bytes()
        for name in (
            bundle.ACTIVE_STATE_NAME,
            bundle.APPLIED_SEQ_NAME,
            bundle.TOMBSTONE_LEDGER_NAME,
        )
    }


@pytest.fixture
def stale(tmp_path):
    src, root = tmp_path / "source", tmp_path / "mirror"
    add(src, URL, "Withdrawn")
    bundle.create_full_bundle(src, tmp_path / "base", bundle_id="base")
    work = bundle.install_bundle(tmp_path / "base", root)
    add(src, "https://example.org/b", "Remaining")
    bundle.create_delta_bundle(src, tmp_path / "first", bundle_id="first", base_seq=1)
    bundle.apply_delta_bundle(work, tmp_path / "first", expected_base_seq=1)
    with database(src, write=True) as db:
        delete(db, URL, reason="publisher-noindex")
    bundle.create_delta_bundle(src, tmp_path / "second", bundle_id="second", base_seq=2)
    bundle.apply_delta_bundle(work, tmp_path / "second", expected_base_seq=2)
    assert sequence(work) == 3
    with database(bundle.active_bundle_db(root)) as db:
        assert not retrieve(db, Search(query="Withdrawn"))["items"]
    assert URL in (root / bundle.TOMBSTONE_LEDGER_NAME).read_text(encoding="utf-8")
    bundle.create_full_bundle(src, tmp_path / "healthy", bundle_id="healthy")
    # Simulate a partial restore with every SQLite connection closed.
    shutil.copyfile(tmp_path / "base" / bundle.BUNDLE_DB_NAME, work)
    assert sequence(work) == 1
    with pytest.raises(ValueError, match="active-db-stale"):
        bundle.active_bundle_db(root)
    return root, work


def test_stale_work_cannot_publish_an_old_delta(stale, tmp_path):
    root, work = stale
    before = mirror_files(root)
    assert json.loads(before[bundle.ACTIVE_STATE_NAME])["applied_seq"] == 3
    # Use the saved working path originally returned by install_bundle.
    with pytest.raises(ValueError):
        bundle.apply_delta_bundle(work, tmp_path / "first", expected_base_seq=1)
    assert sequence(work) == 1
    assert mirror_files(root) == before
    with pytest.raises(ValueError, match="active-db-stale"):
        bundle.active_bundle_db(root)


def test_matching_backup_allows_repair_and_next_update(stale, tmp_path):
    root, work = stale
    shutil.copyfile(tmp_path / "healthy" / bundle.BUNDLE_DB_NAME, work)
    assert bundle.sync_mirror_pointers(root) == work
    add(tmp_path / "source", "https://example.org/c", "Newest")
    bundle.create_delta_bundle(tmp_path / "source", tmp_path / "next", bundle_id="next", base_seq=3)
    bundle.apply_delta_bundle(work, tmp_path / "next", expected_base_seq=3)
    assert sequence(work) == 4
    with database(bundle.active_bundle_db(root)) as db:
        assert not retrieve(db, Search(query="Withdrawn"))["items"]
        assert retrieve(db, Search(query="Newest"))["items"]


def test_wrong_work_stream_cannot_change_mirror_ledger(tmp_path):
    root, src, other = tmp_path / "mirror", tmp_path / "src", tmp_path / "other"
    for path, name in [(src, "base"), (other, "foreign")]:
        add(path, URL, "Independent")
        bundle.create_full_bundle(path, tmp_path / name, bundle_id=name)
    work = bundle.install_bundle(tmp_path / "base", root)
    with database(other, write=True) as db:
        delete(db, URL, reason="publisher-noindex")
    bundle.create_delta_bundle(other, tmp_path / "delta", bundle_id="d", base_seq=1)
    shutil.copyfile(tmp_path / "foreign" / bundle.BUNDLE_DB_NAME, work)
    with pytest.raises(ValueError, match="active-stream-mismatch"):
        bundle.active_bundle_db(root)
    before = mirror_files(root)
    with pytest.raises(ValueError):
        bundle.apply_delta_bundle(work, tmp_path / "delta", expected_base_seq=1)
    assert sequence(work) == 1
    assert mirror_files(root) == before

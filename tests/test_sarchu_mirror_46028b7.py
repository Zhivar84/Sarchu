"""Recovery checks for Sarchu 46028b7. All files are disposable pytest fixtures."""

import json
import shutil

from sarchu import bundle
from sarchu.search import Search, retrieve
from sarchu.store import Document, database, delete, upsert

URL = "https://example.org/a"


def seed(path, title):
    with database(path, write=True) as db, db:
        doc = Document(
            url=URL,
            title=title,
            text="offline sample",
            lang="en",
            license="test-only",
            content_level="abstract",
        )
        assert upsert(db, doc) == "inserted"


def setup_mirror(tmp_path):
    src, root = tmp_path / "source", tmp_path / "mirror"
    seed(src, "Withdrawn")
    bundle.create_full_bundle(src, tmp_path / "base", bundle_id="base")
    work = bundle.install_bundle(tmp_path / "base", root)
    with database(src, write=True) as db:
        delete(db, URL, reason="publisher-noindex")
    delta = tmp_path / "delta"
    bundle.create_delta_bundle(src, delta, bundle_id="delta", base_seq=1)
    return root, work, delta


def state(root):
    return json.loads((root / bundle.ACTIVE_STATE_NAME).read_text(encoding="utf-8"))


def position(path):
    with database(path) as db:
        return tuple(db.execute("SELECT stream_id, applied_seq FROM sync_state").fetchone())


def test_older_work_backup_cannot_restore_withdrawn_hit(tmp_path):
    root, work, delta = setup_mirror(tmp_path)
    bundle.apply_delta_bundle(work, delta, expected_base_seq=1)
    assert state(root)["applied_seq"] == position(work)[1] == 2
    assert URL in (root / bundle.TOMBSTONE_LEDGER_NAME).read_text(encoding="utf-8")
    with database(work) as db:
        assert not retrieve(db, Search(query="Withdrawn"))["items"]
    # Model a partial restore of the DB alone from the original full backup.
    assert (
        not work.with_name(work.name + "-wal").exists()
        or work.with_name(work.name + "-wal").stat().st_size == 0
    )
    shutil.copyfile(tmp_path / "base" / bundle.BUNDLE_DB_NAME, work)
    assert position(work)[1] == 1
    try:
        selected = bundle.active_bundle_db(root)
    except ValueError:
        return  # Explicitly refusing a stale restore is safe.
    with database(selected) as db:
        assert not retrieve(db, Search(query="Withdrawn"))["items"], "withdrawn result returned"
    assert position(selected)[1] == 2


def test_unrelated_work_backup_with_equal_seq_is_not_accepted(tmp_path):
    root, work, _ = setup_mirror(tmp_path)
    expected = position(work)
    src2, full2 = tmp_path / "other", tmp_path / "other-full"
    seed(src2, "Unrelated")
    bundle.create_full_bundle(src2, full2, bundle_id="other")
    shutil.copyfile(full2 / bundle.BUNDLE_DB_NAME, work)
    actual = position(work)
    assert actual[1] == expected[1] == 1 and actual[0] != expected[0]
    try:
        selected = bundle.active_bundle_db(root)
    except ValueError:
        return
    assert position(selected) == expected, "mirror accepted a different stream"


def test_repair_after_delta_commit_aligns_json_with_database(tmp_path, monkeypatch):
    root, work, delta = setup_mirror(tmp_path)
    write = bundle._atomic_write_text

    def stop_before_json(path, content):
        if path == root / bundle.ACTIVE_STATE_NAME:
            raise OSError("simulated interruption while saving active state")
        return write(path, content)

    with monkeypatch.context() as patch:
        patch.setattr(bundle, "_atomic_write_text", stop_before_json)
        try:
            bundle.apply_delta_bundle(work, delta, expected_base_seq=1)
        except OSError as exc:
            assert "simulated interruption" in str(exc)
    assert position(work)[1] == 2
    repaired = bundle.sync_mirror_pointers(root)
    assert repaired == bundle.active_bundle_db(root)
    assert int((root / bundle.APPLIED_SEQ_NAME).read_text()) == position(repaired)[1] == 2
    assert state(root)["applied_seq"] == 2, "repair left active_state.json at 1"
    with database(repaired) as db:
        assert not retrieve(db, Search(query="Withdrawn"))["items"]

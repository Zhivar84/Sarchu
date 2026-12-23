import io
import json
import sqlite3
from pathlib import Path

import pytest

from sarchu.store import MAX_LINE, database, delete, ingest, verify

DOC = dict(
    url="https://EXAMPLE.org/1?utm_source=x#s",
    title="نمونه",
    lang="fa",
    text="سلام",
    license="test-only",
    content_level="abstract",
    topics=["الف"],
)


def data(*docs):
    return io.BytesIO(b"".join(json.dumps(doc).encode() + b"\n" for doc in docs))


def test_replay_edit_delete(tmp_path):
    with database(tmp_path / "db", write=True) as db:
        assert ingest(db, data(DOC))["inserted"] == 1
        assert ingest(db, data(dict(DOC, url="https://example.org/1")))["unchanged"] == 1
        update = dict(DOC, text="دفتر", topics=["ب"])
        assert ingest(db, data(update))["updated"] == 1
        assert tuple(db.execute("SELECT id,revision FROM documents").fetchone()) == (1, 2)
        assert not db.execute("SELECT rowid FROM fts WHERE fts MATCH 'سلام'").fetchall()
        assert db.execute("SELECT topic FROM topics").fetchone()[0] == "ب"
        verify(db, rebuild=True)
        assert db.execute("SELECT rowid FROM fts WHERE fts MATCH 'دفتر'").fetchone()[0] == 1
        delete(db, DOC["url"])
        assert ingest(db, data(DOC))["blocked"] == 1
        assert not db.execute("SELECT rowid FROM fts WHERE fts MATCH 'دفتر'").fetchall()
        assert not db.execute("SELECT * FROM topics").fetchall()
        verify(db)


def test_quarantine(tmp_path):
    with database(tmp_path / "db", write=True) as db:
        src = io.BytesIO(
            b"{"
            + b"x" * MAX_LINE
            + b"\n"
            + b"bad json\n"
            + data(
                dict(DOC, content_level="metadata"), dict(DOC, url="javascript:alert(1)"), DOC
            ).read()
        )
        report = ingest(db, src)
        assert [x["line"] for x in report["errors"]] == [1, 2, 3, 4]
        assert report["documents"] == 1


def test_crash_replay(tmp_path):
    class Broken(io.BytesIO):
        def readline(self, *args):
            if self.tell() == len(self.getvalue()):
                raise OSError("disconnected")
            return super().readline(*args)

    raw = data(*(dict(DOC, url=f"https://example.org/{i}") for i in range(3))).read()
    with database(tmp_path / "db", write=True) as db:
        with pytest.raises(OSError):
            ingest(db, Broken(raw), batch=2)
        result = ingest(db, io.BytesIO(raw))
        assert (result["unchanged"], result["inserted"]) == (2, 1)
        verify(db)


def test_unknown_schema(tmp_path):
    with sqlite3.connect(tmp_path / "foreign") as db:
        db.execute("CREATE TABLE x(x)")
    with pytest.raises(ValueError), database(tmp_path / "foreign", write=True):
        pass


def test_sample(tmp_path):
    with database(tmp_path / "db", write=True) as db, Path("examples/demo.jsonl").open("rb") as src:
        assert ingest(db, src)["inserted"] == 21
        verify(db)
    with database(tmp_path / "db") as db, pytest.raises(sqlite3.OperationalError):
        db.execute("DELETE FROM documents")


def _drop_later_tables(db, *, include_queue: bool = True):
    names = [
        "document_links",
        "document_meta",
        "provider_health",
        "provider_cache",
        "expansion_jobs",
        "discovered_sources",
        "sync_state",
        "edges",
        "entity_aliases",
        "entities",
        "outbox",
        "crawl_validators",
    ]
    if include_queue:
        names.append("crawl_queue")
    for name in names:
        db.execute(f"DROP TABLE {name}")


def _reset_tombstones(db):
    db.execute("DROP TABLE tombstones")
    db.execute("CREATE TABLE tombstones(url TEXT PRIMARY KEY, deleted_at TEXT NOT NULL)")


def _reset_sources_v4(db):
    cols = (
        "origin, allow_crawl, daily_byte_limit, license_decision, daily_request_limit, "
        "min_interval_seconds, paused, robots_body, robots_fetched_at, robots_ttl_seconds, "
        "robots_status, next_allowed_at, in_flight, policy_note"
    )
    db.execute(
        "CREATE TABLE sources_clean("
        "origin TEXT PRIMARY KEY, allow_crawl INTEGER NOT NULL DEFAULT 0, "
        "daily_byte_limit INTEGER NOT NULL DEFAULT 0, "
        "license_decision TEXT NOT NULL DEFAULT 'undecided', "
        "daily_request_limit INTEGER NOT NULL DEFAULT 0, "
        "min_interval_seconds REAL NOT NULL DEFAULT 5.0, "
        "paused INTEGER NOT NULL DEFAULT 0, robots_body TEXT, "
        "robots_fetched_at REAL, robots_ttl_seconds INTEGER NOT NULL DEFAULT 86400, "
        "robots_status INTEGER, next_allowed_at REAL NOT NULL DEFAULT 0.0, "
        "in_flight INTEGER NOT NULL DEFAULT 0, policy_note TEXT NOT NULL DEFAULT '')"
    )
    db.execute(f"INSERT INTO sources_clean SELECT {cols} FROM sources")
    db.execute("DROP TABLE sources")
    db.execute("ALTER TABLE sources_clean RENAME TO sources")


def test_migration_and_history(tmp_path):
    path = tmp_path / "v1.db"
    with database(path, write=True) as db:
        ingest(db, data(DOC))
        # Simulate the original layout without revision metadata.
        with db:
            _drop_later_tables(db)
            db.execute("DROP TABLE crawl_usage")
            db.execute("DROP TABLE crawl_state")
            db.execute("DROP TABLE revisions")
            db.execute("DROP TABLE sources")
            _reset_tombstones(db)
            db.execute("PRAGMA user_version=1")
    with pytest.raises(ValueError), database(path):
        pass
    with database(path, write=True) as db:
        verify(db)
        assert tuple(
            db.execute(
                """SELECT origin, allow_crawl, daily_byte_limit, license_decision,
                   daily_request_limit, min_interval_seconds, paused, in_flight FROM sources"""
            ).fetchone()
        ) == ("https://example.org", 0, 0, "undecided", 0, 5.0, 0, 0)
        assert db.execute("SELECT paused FROM crawl_state WHERE singleton=1").fetchone()[0] == 1
        ingest(db, data(dict(DOC, text="نسخه دوم")))
        assert [x[0] for x in db.execute("SELECT version FROM revisions ORDER BY version")] == [
            1,
            2,
        ]
        delete(db, DOC["url"])
        assert db.execute("SELECT count(*) FROM revisions").fetchone()[0] == 0


def test_migration_v2_to_v3(tmp_path):
    path = tmp_path / "v2.db"
    with database(path, write=True) as db:
        ingest(db, data(DOC))
        gen_before = db.execute("SELECT generation FROM state").fetchone()[0]
        db.execute("PRAGMA foreign_keys=OFF")
        with db:
            _drop_later_tables(db)
            db.execute("DROP TABLE crawl_usage")
            db.execute("DROP TABLE crawl_state")
            _reset_tombstones(db)
            db.execute(
                """CREATE TABLE sources_v2(
                   origin TEXT PRIMARY KEY,
                   allow_crawl INTEGER NOT NULL DEFAULT 0,
                   daily_byte_limit INTEGER NOT NULL DEFAULT 0)"""
            )
            db.execute("INSERT INTO sources_v2 VALUES('https://example.org', 0, 1024)")
            db.execute("DROP TABLE sources")
            db.execute("ALTER TABLE sources_v2 RENAME TO sources")
            db.execute("PRAGMA user_version=2")
        db.execute("PRAGMA foreign_keys=ON")
    with pytest.raises(ValueError), database(path):
        pass
    with database(path, write=True) as db:
        verify(db)
        assert db.execute("SELECT generation FROM state").fetchone()[0] == gen_before
        row = db.execute(
            """SELECT origin, allow_crawl, daily_byte_limit, license_decision,
               daily_request_limit, paused, robots_status, in_flight FROM sources"""
        ).fetchone()
        assert tuple(row) == ("https://example.org", 0, 1024, "undecided", 0, 0, None, 0)
        assert db.execute("SELECT paused FROM crawl_state WHERE singleton=1").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM revisions").fetchone()[0] == 1


def test_migration_v3_to_v4(tmp_path):
    path = tmp_path / "v3.db"
    with database(path, write=True) as db:
        ingest(db, data(DOC))
        gen_before = db.execute("SELECT generation FROM state").fetchone()[0]
        db.execute("PRAGMA foreign_keys=OFF")
        with db:
            _drop_later_tables(db)
            _reset_sources_v4(db)
            _reset_tombstones(db)
            db.execute(
                "INSERT INTO crawl_usage(origin, day, requests, bytes) "
                "VALUES('https://example.org', '2026-01-01', 2, 500)"
            )
            db.execute("PRAGMA user_version=3")
        db.execute("PRAGMA foreign_keys=ON")
    with pytest.raises(ValueError), database(path):
        pass
    with database(path, write=True) as db:
        verify(db)
        assert db.execute("SELECT generation FROM state").fetchone()[0] == gen_before
        assert tuple(
            db.execute(
                "SELECT requests, bytes FROM crawl_usage WHERE origin='https://example.org'"
            ).fetchone()
        ) == (2, 500)
        assert db.execute("SELECT count(*) FROM crawl_queue").fetchone()[0] == 0


def test_migration_v4_to_v5_and_prune(tmp_path):
    path = tmp_path / "v4.db"
    with database(path, write=True) as db:
        ingest(db, data(DOC))
        gen_before = db.execute("SELECT generation FROM state").fetchone()[0]
        db.execute("PRAGMA foreign_keys=OFF")
        with db:
            _drop_later_tables(db, include_queue=False)
            _reset_sources_v4(db)
            _reset_tombstones(db)
            db.execute("PRAGMA user_version=4")
        db.execute("PRAGMA foreign_keys=ON")
    with pytest.raises(ValueError), database(path):
        pass
    with database(path, write=True) as db:
        verify(db)
        assert db.execute("SELECT generation FROM state").fetchone()[0] == gen_before
        assert db.execute("SELECT consecutive_errors FROM sources").fetchone()[0] == 0
        for version_text in ("v2", "v3", "v4"):
            ingest(db, data(dict(DOC, text=version_text)))
        from sarchu.store import prune_revisions

        assert prune_revisions(db, keep_latest=2) == 2
        kept = [r[0] for r in db.execute("SELECT version FROM revisions ORDER BY version")]
        assert kept == [3, 4]
        verify(db)


def test_migration_v5_to_v6(tmp_path):
    path = tmp_path / "v5.db"
    with database(path, write=True) as db:
        ingest(db, data(DOC))
        gen_before = db.execute("SELECT generation FROM state").fetchone()[0]
        with db:
            for name in (
                "document_links",
                "document_meta",
                "provider_health",
                "provider_cache",
                "expansion_jobs",
                "discovered_sources",
                "sync_state",
                "edges",
                "entity_aliases",
                "entities",
            ):
                db.execute(f"DROP TABLE {name}")
            db.execute("PRAGMA user_version=5")
    with pytest.raises(ValueError), database(path):
        pass
    with database(path, write=True) as db:
        verify(db)
        assert db.execute("SELECT generation FROM state").fetchone()[0] == gen_before
        assert db.execute("SELECT count(*) FROM entities").fetchone()[0] == 0


def test_migration_v6_to_v7(tmp_path):
    path = tmp_path / "v6.db"
    with database(path, write=True) as db:
        ingest(db, data(DOC))
        gen_before = db.execute("SELECT generation FROM state").fetchone()[0]
        max_outbox = db.execute("SELECT COALESCE(MAX(seq), 0) FROM outbox").fetchone()[0]
        assert max_outbox >= 1
        with db:
            for name in (
                "document_links",
                "document_meta",
                "provider_health",
                "provider_cache",
                "expansion_jobs",
                "discovered_sources",
                "sync_state",
            ):
                db.execute(f"DROP TABLE {name}")
            db.execute("PRAGMA user_version=6")
    with pytest.raises(ValueError), database(path):
        pass
    with database(path, write=True) as db:
        verify(db)
        assert db.execute("SELECT generation FROM state").fetchone()[0] == gen_before
        row = db.execute(
            "SELECT stream_id, applied_seq FROM sync_state WHERE singleton=1"
        ).fetchone()
        assert row["stream_id"] and row["applied_seq"] == max_outbox


def test_migration_v7_to_v8(tmp_path):
    path = tmp_path / "v7.db"
    with database(path, write=True) as db:
        ingest(db, data(DOC))
        gen_before = db.execute("SELECT generation FROM state").fetchone()[0]
        with db:
            for name in (
                "document_links",
                "document_meta",
                "provider_health",
                "provider_cache",
                "expansion_jobs",
                "discovered_sources",
            ):
                db.execute(f"DROP TABLE {name}")
            db.execute("PRAGMA user_version=7")
    with pytest.raises(ValueError), database(path):
        pass
    with database(path, write=True) as db:
        verify(db)
        assert db.execute("SELECT generation FROM state").fetchone()[0] == gen_before
        for name in (
            "discovered_sources",
            "expansion_jobs",
            "provider_cache",
            "provider_health",
            "document_meta",
            "document_links",
        ):
            assert db.execute(f"SELECT count(*) FROM {name}").fetchone()[0] == 0
        cols = {r[1] for r in db.execute("PRAGMA table_info(expansion_jobs)")}
        assert "consented" in cols


def test_migration_v8_to_v9_defaults_existing_jobs_unconsented(tmp_path):
    path = tmp_path / "v8.db"
    with database(path, write=True) as db:
        ingest(db, data(DOC))
        gen_before = db.execute("SELECT generation FROM state").fetchone()[0]
        with db:
            db.execute("DROP TABLE expansion_jobs")
            db.execute(
                """CREATE TABLE expansion_jobs(
                     id INTEGER PRIMARY KEY AUTOINCREMENT,
                     topic_key TEXT NOT NULL UNIQUE,
                     lang TEXT NOT NULL DEFAULT 'und',
                     deficit_count INTEGER NOT NULL DEFAULT 1 CHECK(deficit_count >= 1),
                     status TEXT NOT NULL DEFAULT 'pending'
                       CHECK(status IN ('pending','running','done','paused','failed')),
                     last_reason TEXT NOT NULL DEFAULT '',
                     created_at TEXT NOT NULL,
                     updated_at TEXT NOT NULL
                   )"""
            )
            db.execute(
                "CREATE INDEX expansion_jobs_status ON expansion_jobs(status, deficit_count DESC)"
            )
            db.execute(
                "INSERT INTO expansion_jobs(topic_key, lang, status, created_at, updated_at) "
                "VALUES('legacy topic', 'en', 'pending', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')"
            )
            db.execute("PRAGMA user_version=8")
    with pytest.raises(ValueError), database(path):
        pass
    with database(path, write=True) as db:
        verify(db)
        assert db.execute("SELECT generation FROM state").fetchone()[0] == gen_before
        row = db.execute(
            "SELECT topic_key, consented FROM expansion_jobs WHERE topic_key='legacy topic'"
        ).fetchone()
        assert row is not None and row["consented"] == 0

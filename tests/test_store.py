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

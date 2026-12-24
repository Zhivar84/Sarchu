import json
import socket
import threading
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from sarchu.api import create_app
from sarchu.store import Document, database, ingest, upsert


@pytest.fixture
def local(tmp_path):
    path = tmp_path / "local.db"
    with database(path, write=True) as db, Path("examples/demo.jsonl").open("rb") as f:
        ingest(db, f)
    with TestClient(create_app(path)) as client:
        yield client, path


def query(client, q, **extra):
    result = client.post("/v1/search", json={"query": q, **extra})
    assert result.status_code == 200, result.text
    return result.json()


def test_offline_restart(local, monkeypatch):
    client, path = local
    real_connect = socket.socket.connect
    real_pair = socket.socketpair
    local_state = threading.local()

    def allow_self_pipe(*args, **kwargs):
        local_state.in_pair = True
        try:
            return real_pair(*args, **kwargs)
        finally:
            local_state.in_pair = False

    def no_network(sock, address, *args, **kwargs):
        # Windows asyncio builds its internal event-loop self-pipe over loopback TCP.
        if (
            getattr(local_state, "in_pair", False)
            and isinstance(address, tuple)
            and address
            and address[0] in ("127.0.0.1", "::1")
        ):
            return real_connect(sock, address, *args, **kwargs)
        raise AssertionError("unexpected external socket or DNS")

    def no_dns(*args, **kwargs):
        raise AssertionError("unexpected external socket or DNS")

    monkeypatch.setattr(socket, "socketpair", allow_self_pipe)
    monkeypatch.setattr(socket.socket, "connect", no_network)
    monkeypatch.setattr(socket, "getaddrinfo", no_dns)
    q = "مقاله در مورد مريم ميرزاخاني"
    result = query(client, q)
    assert [r["lang"] for r in result["items"]] == ["fa", "en"]
    assert result["related"][0]["evidence_ids"] == [1, 2]
    assert query(client, q, languages=["en"])["items"][0]["matched_by"] == ["alias"]
    with TestClient(create_app(path)) as restarted:
        assert query(restarted, "Maryam Mirzakhani", languages=["fa"])["items"][0]["id"] == 1
        assert "هندسه" in restarted.get("/v1/documents/1").json()["text"]
        similar = restarted.get("/v1/documents/1/related").json()["items"]
        assert similar and all(r["shared_topics"] and r["id"] != 1 for r in similar)
        assert restarted.get("/v1/documents/123").status_code == 404


def test_bad_inputs(local):
    client, _ = local
    for q in ["", "***", '"abc', "x" * 257, " ".join(str(i) for i in range(17))]:
        assert client.post("/v1/search", json={"query": q}).status_code == 422
    assert query(client, "OR")["items"]  # a literal English word, not a query operator
    for q in ["NEAR(x)", "foo' --", "fts NOT doc*", "xyzxyz:*"]:
        assert not query(client, q)["items"]
    assert client.post("/v1/search", json={"query": "q", "extra": True}).status_code == 422
    assert client.post("/v1/search", json={"query": "x" * 9000}).status_code == 413


def test_pagination(local):
    client, path = local
    q = "هندسه"
    first = query(client, q, limit=1)
    token = first["next_cursor"]
    assert token
    second = query(client, q, limit=1, cursor=token)
    assert first["items"][0]["id"] != second["items"][0]["id"]
    assert (
        client.post("/v1/search", json={"query": "x", "limit": 1, "cursor": token}).status_code
        == 409
    )
    with database(path, write=True) as db:
        doc = json.loads(Path("examples/demo.jsonl").read_text().splitlines()[0])
        doc["title"] = "changed"
        upsert(db, Document(**doc))
        db.commit()
    assert (
        client.post("/v1/search", json={"query": q, "limit": 1, "cursor": token}).status_code == 409
    )


def test_technical_and_quoted(local):
    client, path = local
    with database(path, write=True) as db, db:
        for i, title in enumerate(
            ["C++", "C#", ".NET", "برنامه می‌رود ۱۲۳", "ice cold tea", "ice tea"]
        ):
            upsert(
                db,
                Document(
                    title=title,
                    url=f"https://example.org/{i}",
                    lang="en",
                    license="test",
                    content_level="metadata",
                    doi=f"10.1234/TEST.{i}",
                    kind="paper",
                ),
            )
    for q in ("C++", "C#", ".NET"):
        assert [x["title"] for x in query(client, q)["items"]] == [q]
    for q in ("میرود 123", "می رود ۱۲۳", "مي‌رود ١٢٣"):
        assert query(client, q)["items"][0]["title"].startswith("برنامه")
    assert len(query(client, "ice tea")["items"]) == 2
    assert len(query(client, '"ice tea"')["items"]) == 1
    assert not query(client, "ice", filters={"available_offline": True})["items"]
    assert query(client, "https://doi.org/10.1234/test.1")["items"][0]["title"] == "C#"
    assert not query(client, "C++", filters={"type": "article"})["items"]
    assert query(client, "", filters={"topic": "مدال فیلدز"})["items"]


def test_missing_index(tmp_path):
    with TestClient(create_app(tmp_path / "missing.db")) as client:
        assert client.get("/health/live").status_code == 200
        assert client.get("/health/ready").status_code == 503
        assert client.post("/v1/search", json={"query": "q"}).status_code == 503
        assert not (tmp_path / "missing.db").exists()


def test_local_ui_and_topics(local):
    client, _ = local
    page = client.get("/")
    assert 'dir="rtl"' in page.text
    assert "default-src 'self'" in page.headers["content-security-policy"]
    assert client.get("/assets/Vazirmatn.ttf").status_code == 200
    assert client.get("/assets/app.js").status_code == 200
    assert client.get("/assets/../store.py").status_code == 404
    assert client.get("/health/ready").json()["documents"] == 21
    info = client.get("/v1/explore").json()
    assert info["kinds"] == ["article"] and info["count"] == 21
    assert info["examples"][0] == "مریم میرزاخانی"
    assert info["topics"]


def test_persian_compound(local):
    client, _ = local
    for term in ("جست‌وجو", "جست و جو", "جستجو", "جستجوی"):
        assert query(client, term, languages=["fa"])["items"][0]["title"] == "موتور جستجوی وب"


def test_window(local):
    client, path = local
    with database(path, write=True) as db, db:
        for i in range(110):
            upsert(
                db,
                Document(
                    title="common",
                    url=f"https://example.org/{i}",
                    lang="en",
                    license="test",
                    content_level="metadata",
                ),
            )
    token = None
    seen = set()
    for _ in range(5):
        page = query(client, "common", filters={"type": "article"}, limit=20, cursor=token)
        seen.update(r["id"] for r in page["items"])
        token = page["next_cursor"]
    assert token is None and page["truncated"] and len(seen) == 100


def test_query_plan():
    from sarchu.search import parse

    plan = parse('about "ice tea" OR milk')
    assert plan.children[0].tokens == ("ice", "tea")
    assert plan.render() == '"ice tea" AND "or" AND "milk"'

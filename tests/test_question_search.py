"""Partial matches must stay explicit, bounded and consistent across pages."""

import pytest
from fastapi.testclient import TestClient

from sarchu.api import create_app
from sarchu.research import synthesize_research
from sarchu.search import Filters, Search, StaleCursor, retrieve
from sarchu.store import Document, database, upsert


def add(db, index, text, *, lang="en", topic="science", kind="article", metadata=False):
    doc = Document(
        url=f"https://example.org/{index}",
        title=text if metadata else f"Record {index}",
        text="" if metadata else text,
        lang=lang,
        topics=[topic],
        kind=kind,
        content_level="metadata" if metadata else "abstract",
        license="test",
    )
    assert upsert(db, doc) == "inserted"


def test_api_farsi_question_and_strict_choice(tmp_path):
    path = tmp_path / "test.db"
    with database(path, write=True) as db, db:
        add(db, 1, "مریم میرزاخانی مدال فیلدز گرفت.", lang="fa")
    with TestClient(create_app(path)) as client:
        query = "چه کسی مدال فيلدز دریافت کرد؟"
        result = client.post("/v1/search", json={"query": query}).json()
        assert result["retrievers"] == ["fts5-partial"]
        assert [x["id"] for x in result["items"]] == [1]
        strict = client.post("/v1/search", json={"query": query, "allow_partial": False})
        assert strict.status_code == 200 and not strict.json()["items"]
    with database(path) as db:
        assert synthesize_research(db, query)["status"] == "insufficient-evidence"


def test_do_not_mix_strict_and_partial(tmp_path):
    with database(tmp_path / "test.db", write=True) as db, db:
        add(db, 1, "The Nobel prize was established in Sweden")
        add(db, 2, "Who won the Nobel prize")
        result = retrieve(db, Search(query="Who won the Nobel prize?", limit=1))
        assert result["retrievers"] == ["fts5"]
        assert [r["id"] for r in result["items"]] == [2]
        assert result["next_cursor"] is None


def test_partial_pagination_preserves_every_filter(tmp_path):
    with database(tmp_path / "test.db", write=True) as db, db:
        for i, extra in enumerate(
            [{"lang": "fr"}, {"topic": "art"}, {"kind": "book"}, {"metadata": True}, {}, {}], 1
        ):
            add(db, i, "Radio signals travel", **extra)
        request = Search(
            query="How do radio signals propagate?",
            limit=1,
            languages=["en"],
            filters=Filters(topic="science", type="article", available_offline=True),
        )
        first = retrieve(db, request)
        assert first["retrievers"] == ["fts5-partial"]
        assert first["next_cursor"]
        follow = request.model_copy(update={"cursor": first["next_cursor"]})
        second = retrieve(db, follow)
        assert sorted(r["id"] for p in (first, second) for r in p["items"]) == [5, 6]
        assert second["next_cursor"] is None
        with pytest.raises(StaleCursor):
            retrieve(db, follow.model_copy(update={"allow_partial": False}))
        add(db, 7, "More radio signals")
        with pytest.raises(StaleCursor):
            retrieve(db, follow)


@pytest.mark.parametrize(
    "query",
    [
        "radio signals propagate",
        'How do "radio signals" propagate?',
        "چرا «radio signals» propagate؟",
        "Who discovered radio?",
        "radio signals without cables?",
        "radio signals zzzxxx zzzqqq zzzbbb?",
        "10.1234/radio-signals?",
    ],
)
def test_keep_uncertain_queries_empty(tmp_path, query):
    with database(tmp_path / "test.db", write=True) as db, db:
        add(db, 1, "Radio signals")
        assert not retrieve(db, Search(query=query))["items"]


def test_common_terms_alone_do_not_expand(tmp_path):
    with database(tmp_path / "test.db", write=True) as db, db:
        for i in range(513):
            add(db, i, "Common words")
        assert not retrieve(db, Search(query="Who remembers common words?"))["items"]

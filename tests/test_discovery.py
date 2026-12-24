import io
import json
from pathlib import Path

from fastapi.testclient import TestClient

from sarchu.api import create_app
from sarchu.discovery import SuggestCache, discover_related, spell_suggest, suggest_terms
from sarchu.store import database, delete, ingest


def _doc(url: str, title: str, text: str, topics: list[str], lang: str = "en") -> io.BytesIO:
    return io.BytesIO(
        (
            json.dumps(
                {
                    "url": url,
                    "title": title,
                    "lang": lang,
                    "text": text,
                    "license": "test-only",
                    "content_level": "abstract",
                    "topics": topics,
                }
            )
            + "\n"
        ).encode()
    )


def test_suggest_spell_and_api_endpoint(tmp_path):
    path = tmp_path / "demo.db"
    with database(path, write=True) as db, Path("examples/demo.jsonl").open("rb") as fh:
        ingest(db, fh)
    with database(path) as db:
        hits = suggest_terms(db, "میرز", limit=5)
        assert hits and any("میرزاخانی" in h["term"] for h in hits)
        assert suggest_terms(db, "م", limit=5) == []

        # Quoted terms and DOIs must never be rewritten by spell suggest.
        assert spell_suggest(db, '"hyprebolic"')["suggestion"] is None
        assert spell_suggest(db, "10.1234/TEST.1")["suggestion"] is None
        # Add repeated occurrences of 'hyperbolic' so it meets min_doc_freq=2.
    with database(path, write=True) as db:
        for i in range(2):
            ingest(
                db,
                _doc(
                    f"https://example.org/h{i}",
                    f"Hyperbolic guide {i}",
                    "hyperbolic geometry",
                    ["hyperbolic"],
                ),
            )
    with database(path) as db:
        typo = spell_suggest(db, "hyprebolic")
        assert typo["original"] == "hyprebolic"
        assert typo["suggestion"] == "hyperbolic"

    with TestClient(create_app(path)) as client:
        res = client.post("/v1/suggest", json={"prefix": "مریم", "limit": 5})
        assert res.status_code == 200
        assert res.json()["items"]
        assert client.post("/v1/suggest", json={"prefix": "a"}).status_code == 422

    # Deleting a document must invalidate SuggestCache immediately via state.generation.
    cache = SuggestCache()
    with database(path, write=True) as db:
        ingest(
            db,
            _doc("https://example.org/z", "ZephyrUniqueTitle", "unique body", ["zephyrunique"]),
        )
        assert any(
            "ZephyrUniqueTitle" in x["term"] for x in suggest_terms(db, "zephyr", cache=cache)
        )
        delete(db, "https://example.org/z")
        assert not any(
            "ZephyrUniqueTitle" in x["term"] for x in suggest_terms(db, "zephyr", cache=cache)
        )


def test_discover_related_prefers_rare_topics_dedups_and_diversifies(tmp_path):
    path = tmp_path / "rel.db"
    with database(path, write=True) as db:
        ingest(db, _doc("https://a.example/base", "Base", "base", ["common", "rare"]))
        # Same-origin candidates sharing rare topic; 3rd should be deferred behind b.example.
        for i in range(3):
            ingest(
                db,
                _doc(f"https://a.example/r{i}", f"A Rare {i}", f"unique a {i}", ["common", "rare"]),
            )
        # Cross-origin candidate sharing rare topic.
        ingest(db, _doc("https://b.example/r0", "B Rare", "unique b", ["rare"]))
        # Duplicate body of A Rare 0 must be deduplicated.
        ingest(db, _doc("https://c.example/dup", "Dup Rare", "unique a 0", ["common", "rare"]))
        # Common-only candidates so "common" genuinely has much higher DF than "rare".
        for i in range(6):
            ingest(
                db, _doc(f"https://d.example/common-{i}", f"Only Common {i}", f"c {i}", ["common"])
            )

        items = discover_related(db, 1, limit=4, max_per_origin=2)
        assert len(items) == 4
        assert all(item["verified"] is False for item in items)
        assert all(item["id"] != 1 for item in items)
        assert sum(1 for item in items[:3] if item["origin"] == "https://a.example") <= 2
        assert any(item["origin"] == "https://b.example" for item in items[:3])
        assert not any(item["title"] == "Dup Rare" for item in items)
        assert items[-1]["title"].startswith("Only Common")

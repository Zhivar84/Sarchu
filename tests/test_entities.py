import io
import json

import pytest

from sarchu.entities import (
    Edge,
    Entity,
    record_edge,
    resolve_entities,
    upsert_entity,
    verified_edges,
)
from sarchu.store import database, delete, ingest


def _doc(url: str, title: str, text: str) -> io.BytesIO:
    return io.BytesIO(
        (
            json.dumps(
                {
                    "url": url,
                    "title": title,
                    "lang": "en",
                    "text": text,
                    "license": "test-only",
                    "content_level": "abstract",
                }
            )
            + "\n"
        ).encode()
    )


def test_disambiguation_multilingual_aliases_and_evidence_lifecycle(tmp_path):
    with database(tmp_path / "db", write=True) as db:
        ingest(db, _doc("https://example.org/p1", "ML Paper", "Michael I. Jordan research"))
        ingest(db, _doc("https://example.org/p2", "NBA Bio", "Michael Jordan won six titles"))
        ingest(db, _doc("https://example.org/p3", "Mirzakhani", "Maryam Mirzakhani geometry"))

        gen_before = db.execute("SELECT generation FROM state").fetchone()[0]
        upsert_entity(
            db,
            Entity(
                id="person:mj-ml",
                kind="person",
                canonical_name="Michael Jordan",
                lang="en",
                description="Machine learning researcher, UC Berkeley",
                external_id="Q3308285",
            ),
        )
        upsert_entity(
            db,
            Entity(
                id="person:mj-nba",
                kind="person",
                canonical_name="Michael Jordan",
                lang="en",
                description="Basketball player, Chicago Bulls",
                external_id="Q41421",
            ),
        )
        upsert_entity(
            db,
            Entity(
                id="person:mirzakhani",
                kind="person",
                canonical_name="Maryam Mirzakhani",
                lang="en",
                aliases=[("مريم ميرزاخاني", "fa"), ("مریم میرزاخانی", "fa")],
            ),
        )
        upsert_entity(
            db,
            Entity(id="work:ml-paper", kind="work", canonical_name="ML Paper", lang="en"),
        )
        upsert_entity(
            db,
            Entity(
                id="topic:geometry", kind="topic", canonical_name="Hyperbolic geometry", lang="en"
            ),
        )

        # Two people with the exact same name must never collapse into one entity.
        matches = resolve_entities(db, "Michael Jordan", kind="person")
        assert [m["id"] for m in matches] == ["person:mj-ml", "person:mj-nba"]
        assert matches[0]["description"] != matches[1]["description"]

        # Multilingual alias with Arabic/Persian letter folding resolves to the same entity.
        fa_match = resolve_entities(db, "مریم میرزاخانی", lang="fa")
        assert [m["id"] for m in fa_match] == ["person:mirzakhani"]

        # Stale evidence revision is rejected.
        with pytest.raises(ValueError):
            record_edge(
                db,
                Edge(
                    src="work:ml-paper",
                    relation="authored_by",
                    dst="person:mj-ml",
                    evidence_doc=1,
                    evidence_version=99,
                    evidence_span="Author list",
                ),
            )

        record_edge(
            db,
            Edge(
                src="work:ml-paper",
                relation="authored_by",
                dst="person:mj-ml",
                evidence_doc=1,
                evidence_version=1,
                evidence_span="Michael I. Jordan research",
            ),
        )
        record_edge(
            db,
            Edge(
                src="person:mj-ml",
                relation="similar_to",
                dst="person:mirzakhani",
                evidence_doc=1,
                evidence_version=1,
                evidence_span="Shared mathematical topic",
                confidence=0.6,
            ),
        )
        # Confirmed edge query excludes heuristic similar_to by default.
        confirmed = verified_edges(db, "person:mj-ml")
        assert len(confirmed) == 1 and confirmed[0]["relation"] == "authored_by"
        assert len(verified_edges(db, "person:mj-ml", include_heuristic=True)) == 2

        # Entity operations do not alter search pagination generation.
        assert db.execute("SELECT generation FROM state").fetchone()[0] == gen_before

        # Updating the evidence document hides unverified edges from the old revision.
        ingest(db, _doc("https://example.org/p1", "ML Paper", "Revised text without author"))
        assert verified_edges(db, "person:mj-ml") == []

        # Re-record on revision 2 then delete the document: cascade removes the edge.
        record_edge(
            db,
            Edge(
                src="work:ml-paper",
                relation="authored_by",
                dst="person:mj-ml",
                evidence_doc=1,
                evidence_version=2,
                evidence_span="Author restored",
            ),
        )
        assert len(verified_edges(db, "person:mj-ml")) == 1
        delete(db, "https://example.org/p1")
        assert db.execute("SELECT count(*) FROM edges").fetchone()[0] == 0

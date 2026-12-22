"""Multilingual entity identities, disambiguation and evidence-backed relations.

Two entities may share the exact same name and stay distinct by stable entity ID,
linked works and description. Every confirmed edge binds to a specific document
and revision; updating or deleting that document automatically hides or cascades
the edge so unsupported claims are never surfaced as facts.
"""

import sqlite3
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from .text import normalize

EntityKind = Literal["person", "work", "topic", "org"]
EdgeRelation = Literal["authored_by", "about", "cites", "similar_to"]


class Entity(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)
    id: str = Field(min_length=2, max_length=128, pattern=r"^[a-z0-9:._/-]+$")
    kind: EntityKind
    canonical_name: str = Field(min_length=1, max_length=256)
    lang: str = Field(pattern=r"^[a-z]{2,3}$")
    description: str = Field(default="", max_length=512)
    external_id: str | None = Field(default=None, max_length=128)
    aliases: list[tuple[str, str]] = Field(default_factory=list, max_length=64)

    @field_validator("aliases")
    @classmethod
    def check_aliases(cls, items: list[tuple[str, str]]) -> list[tuple[str, str]]:
        seen: set[tuple[str, str]] = set()
        out: list[tuple[str, str]] = []
        for alias, lang in items:
            a = alias.strip()
            lg = lang.strip().casefold()
            norm = normalize(a)
            if not a or len(a) > 256 or "\0" in a or not norm:
                raise ValueError("invalid-alias")
            if len(lg) < 2 or len(lg) > 3 or not lg.isascii() or not lg.isalpha():
                raise ValueError("invalid-alias-lang")
            key = (norm, lg)
            if key not in seen:
                seen.add(key)
                out.append((a, lg))
        return out

    @field_validator("canonical_name", "description")
    @classmethod
    def no_nul(cls, value: str) -> str:
        if "\0" in value:
            raise ValueError("NUL in entity field")
        return value


class Edge(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)
    src: str = Field(min_length=2, max_length=128)
    relation: EdgeRelation
    dst: str = Field(min_length=2, max_length=128)
    evidence_doc: int = Field(ge=1)
    evidence_version: int = Field(ge=1)
    evidence_span: str = Field(min_length=1, max_length=512)
    confidence: float = Field(default=1.0, gt=0.0, le=1.0)

    @field_validator("evidence_span")
    @classmethod
    def no_nul_span(cls, value: str) -> str:
        if "\0" in value:
            raise ValueError("NUL in evidence span")
        return value


def upsert_entity(db: sqlite3.Connection, entity: Entity) -> None:
    """Insert or update an entity and its normalized multilingual aliases."""
    norm_canon = normalize(entity.canonical_name)
    if not norm_canon:
        raise ValueError("empty-canonical-name")
    with db:
        db.execute(
            """INSERT INTO entities(id, kind, canonical_name, lang, description, external_id)
               VALUES(?,?,?,?,?,?)
               ON CONFLICT(id) DO UPDATE SET
                 kind=excluded.kind,
                 canonical_name=excluded.canonical_name,
                 lang=excluded.lang,
                 description=excluded.description,
                 external_id=excluded.external_id""",
            (
                entity.id,
                entity.kind,
                entity.canonical_name,
                entity.lang,
                entity.description,
                entity.external_id,
            ),
        )
        db.execute("DELETE FROM entity_aliases WHERE entity_id=?", (entity.id,))
        rows = {(entity.id, entity.canonical_name, norm_canon, entity.lang)}
        for alias, lang in entity.aliases:
            rows.add((entity.id, alias, normalize(alias), lang))
        # Ensure one row per (entity_id, norm_alias, lang) primary key.
        dedup: dict[tuple[str, str, str], str] = {}
        for eid, alias, norm, lang in rows:
            dedup.setdefault((eid, norm, lang), alias)
        db.executemany(
            "INSERT INTO entity_aliases(entity_id, alias, norm_alias, lang) VALUES(?,?,?,?)",
            [(eid, alias, norm, lang) for (eid, norm, lang), alias in dedup.items()],
        )


def resolve_entities(
    db: sqlite3.Connection,
    name: str,
    *,
    kind: EntityKind | None = None,
    lang: str | None = None,
) -> list[dict]:
    """Return all distinct entities matching a normalized name or alias."""
    norm = normalize(name)
    if not norm:
        return []
    conds = ["a.norm_alias=?"]
    params: list[object] = [norm]
    if kind is not None:
        conds.append("e.kind=?")
        params.append(kind)
    if lang is not None:
        conds.append("a.lang=?")
        params.append(lang)
    rows = db.execute(
        f"""SELECT DISTINCT e.id, e.kind, e.canonical_name, e.lang, e.description, e.external_id,
                   (SELECT count(*) FROM edges ed
                    JOIN documents d ON d.id=ed.evidence_doc AND d.revision=ed.evidence_version
                    WHERE ed.src=e.id OR ed.dst=e.id) AS verified_edge_count
            FROM entity_aliases a
            JOIN entities e ON e.id=a.entity_id
            WHERE {" AND ".join(conds)}
            ORDER BY verified_edge_count DESC, e.id ASC""",
        params,
    ).fetchall()
    return [dict(row) for row in rows]


def record_edge(db: sqlite3.Connection, edge: Edge) -> None:
    """Record a relation backed by an existing document revision."""
    with db:
        doc = db.execute(
            "SELECT revision FROM documents WHERE id=?",
            (edge.evidence_doc,),
        ).fetchone()
        if doc is None or doc[0] != edge.evidence_version:
            raise ValueError("evidence-revision-mismatch")
        for eid in (edge.src, edge.dst):
            if not db.execute("SELECT 1 FROM entities WHERE id=?", (eid,)).fetchone():
                raise ValueError("unknown-entity")
        db.execute(
            """INSERT OR REPLACE INTO edges(
                 src, relation, dst, evidence_doc, evidence_version, evidence_span, confidence
               ) VALUES(?,?,?,?,?,?,?)""",
            (
                edge.src,
                edge.relation,
                edge.dst,
                edge.evidence_doc,
                edge.evidence_version,
                edge.evidence_span,
                edge.confidence,
            ),
        )


def verified_edges(
    db: sqlite3.Connection,
    entity_id: str,
    *,
    relation: EdgeRelation | None = None,
    direction: Literal["out", "in", "both"] = "both",
    include_heuristic: bool = False,
) -> list[dict]:
    """Return edges whose backing document still exists at the exact recorded revision."""
    conds: list[str] = []
    params: list[object] = []
    if direction == "out":
        conds.append("e.src=?")
        params.append(entity_id)
    elif direction == "in":
        conds.append("e.dst=?")
        params.append(entity_id)
    else:
        conds.append("(e.src=? OR e.dst=?)")
        params.extend((entity_id, entity_id))
    if relation is not None:
        conds.append("e.relation=?")
        params.append(relation)
    elif not include_heuristic:
        conds.append("e.relation!='similar_to'")

    rows = db.execute(
        f"""SELECT e.src, e.relation, e.dst, e.evidence_doc, e.evidence_version,
                   e.evidence_span, e.confidence,
                   d.url AS evidence_url, d.title AS evidence_title,
                   s.canonical_name AS src_name, t.canonical_name AS dst_name
            FROM edges e
            JOIN documents d ON d.id=e.evidence_doc AND d.revision=e.evidence_version
            JOIN entities s ON s.id=e.src
            JOIN entities t ON t.id=e.dst
            WHERE {" AND ".join(conds)}
            ORDER BY e.confidence DESC, e.relation, e.src, e.dst""",
        params,
    ).fetchall()
    return [dict(row) | {"verified": row["relation"] != "similar_to"} for row in rows]

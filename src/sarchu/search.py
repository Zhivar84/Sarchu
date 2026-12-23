"""Local lexical retrieval, stable windows of results and evidence for shared topics."""

import hashlib
import json
import re
import sqlite3
import time
from collections import Counter
from dataclasses import dataclass
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from .store import DOI
from .text import normalize

WINDOW = 100
STOP = set(
    "درباره در مورد از و را به که برای با یک چه چیست است مقاله مقالات the an a about of for in and is what".split()
)


class Filters(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    type: str | None = Field(default=None, pattern=r"^[a-z_]{1,32}$")
    available_offline: bool = False
    topic: str | None = Field(default=None, min_length=1, max_length=150)


class Search(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)
    query: str = Field(max_length=256)
    languages: list[str] = Field(default_factory=list, max_length=12)
    filters: Filters = Field(default_factory=Filters)
    limit: int = Field(default=10, ge=1, le=20)
    allow_partial: bool = True
    cursor: str | None = Field(default=None, max_length=96)


class StaleCursor(ValueError):
    pass


@dataclass(frozen=True)
class Literal:
    """One safe atom of the query grammar. Multiple tokens indicate an ordered phrase."""

    tokens: tuple[str, ...]

    def render(self) -> str:
        # Keep quoting here, even if a future tokenizer permits literal punctuation.
        return '"' + " ".join(self.tokens).replace('"', '""') + '"'


@dataclass(frozen=True)
class AllOf:
    children: tuple[Literal, ...]

    def render(self) -> str:
        return " AND ".join(child.render() for child in self.children)


def parse(query: str) -> AllOf:
    """Compile explicit phrases and terms. Never pass user syntax to MATCH."""
    q = query.replace("«", '"').replace("»", '"')
    if q.count('"') % 2:
        raise ValueError("unclosed-quote")
    terms: list[str] = []
    fallback = []
    for i, chunk in enumerate(q.split('"')):
        part = normalize(chunk)
        if i % 2:
            if part:
                terms.append(part)
        else:
            fallback.extend(part.split())
            terms.extend(w for w in part.split() if w not in STOP)
    words = list(dict.fromkeys(terms or fallback))
    if sum(len(w.split()) for w in words) > 16:
        raise ValueError("too-many-terms")
    return AllOf(tuple(Literal(tuple(word.split())) for word in words))


def snippet(text: str, words: list[str], width: int = 236) -> str:
    if len(text) <= width:
        return text
    # Search in the original text so offsets survive Persian normalization.
    offsets = [text.find(w) for w in words]
    offset = min((o for o in offsets if o >= 0), default=0)
    start = min(len(text) - width, max(0, offset - width // 4))
    return (
        ("…" if start else "")
        + text[start : start + width].strip()
        + ("…" if start + width < len(text) else "")
    )


def document(
    db: sqlite3.Connection, doc_id: int, words: list[str] | None = None
) -> dict[str, Any] | None:
    row = db.execute("SELECT * FROM documents WHERE id=?", (doc_id,)).fetchone()
    if row is None:
        return None
    tags = json.loads(row["topics"])
    result = {
        k: row[k]
        for k in ("id", "title", "lang", "license", "fetched_at", "published_at", "doi", "revision")
    }
    result.update(source_url=row["url"], type=row["kind"], content_level=row["level"], topics=tags)
    if words is None:
        result["text"] = row["body"]
        result["aliases"] = json.loads(row["aliases"])
    else:
        matches = []
        for key, text in [
            ("title", row["title"]),
            ("alias", " ".join(json.loads(row["aliases"]))),
            ("topic", " ".join(tags)),
        ]:
            target = " " + normalize(text) + " "
            if any(f" {w} " in target for w in words):
                matches.append(key)
        result["matched_by"] = matches or ["text"]
        result["snippet"] = snippet(row["body"], words)
    return result


def related(db: sqlite3.Connection, doc_id: int) -> list[dict]:
    # Only shared, explicit topic labels. Do not infer identity or coauthorship.
    rows = db.execute(
        """WITH matches AS (
            SELECT b.doc, count(*) AS overlap
            FROM topics a JOIN topics b ON b.topic=a.topic
            WHERE a.doc=? AND b.doc!=?
            GROUP BY b.doc ORDER BY overlap DESC, b.doc LIMIT 6
        )
        SELECT d.id,d.title,d.lang,d.topics FROM matches m
        JOIN documents d ON d.id=m.doc ORDER BY m.overlap DESC, m.doc""",
        (doc_id, doc_id),
    ).fetchall()
    tags = {r[0] for r in db.execute("SELECT topic FROM topics WHERE doc=?", (doc_id,))}
    return [
        dict(
            id=r["id"],
            title=r["title"],
            lang=r["lang"],
            shared_topics=sorted(tags.intersection(json.loads(r["topics"]))),
        )
        for r in rows
    ]


# Keep ordinary keyword searches and quoted phrases strict. Question words and
# auxiliaries may be absent from an otherwise relevant declarative passage.
MAX_ANCHOR_DOCS = 512
QUESTION_FILLER = set(
    (
        "who whose whom when where why how which did does do had has have was were "
        "will would could can are be been being it its this that these those there "
        "to on at by as from into with or than s many much "
        "کجا کدام کی چرا چطور چگونه چند چندم چقدر چه کسی دارد دارند شد شده شوند "
        "بود بوده بودند کرد کردند می شود میشود میکند کنند این آن یا ای های ها نام"
    ).split()
)


def _partial_match(
    db: sqlite3.Connection, query: str, words: list[str]
) -> tuple[str, list[str]] | None:
    """Build a bounded fallback from normalized unquoted terms only."""
    if not query.endswith(("?", "؟")) or any(c in query for c in '"«»'):
        return None
    if {"not", "never", "without", "no", "نیست", "بدون", "نشد", "نبود"}.intersection(words):
        return None
    candidates = [term for term in words if term not in QUESTION_FILLER and len(term) > 1]
    if len(candidates) < 2:
        return None
    # Probe postings, not document bodies. Stop counting high-frequency terms early.
    frequencies = []
    for term in candidates:
        count = db.execute(
            "SELECT count(*) FROM (SELECT rowid FROM fts WHERE fts MATCH ? LIMIT ?)",
            (Literal((term,)).render(), MAX_ANCHOR_DOCS + 1),
        ).fetchone()[0]
        if count:
            frequencies.append((count, term))
    if len(frequencies) < max(2, (len(candidates) + 1) // 2):
        return None
    frequencies.sort()
    # At least one selective term and one distinct corroborating term must match.
    anchors = min(
        2, len(frequencies) // 2, sum(count <= MAX_ANCHOR_DOCS for count, _ in frequencies)
    )
    if not anchors:
        return None
    terms = [term for _, term in frequencies]
    parts = [Literal((term,)).render() for term in terms]
    expression = "(" + " OR ".join(parts[:anchors]) + ") AND (" + " OR ".join(parts[anchors:]) + ")"
    return expression, terms


def retrieve(db: sqlite3.Connection, request: Search) -> dict[str, Any]:
    start = time.monotonic()
    version = str(db.execute("SELECT generation FROM state").fetchone()[0])
    signature = hashlib.sha256(request.model_dump_json(exclude={"cursor"}).encode()).hexdigest()[
        :16
    ]
    offset = 0
    if request.cursor is not None:
        parts = request.cursor.split(".")
        if (
            len(parts) != 3
            or parts[:2] != [version, signature]
            or not re.fullmatch(r"[0-9]{1,3}", parts[2])
        ):
            raise StaleCursor("stale-cursor")
        offset = int(parts[2])
        if offset < 1 or offset >= WINDOW or offset % request.limit:
            raise StaleCursor("stale-cursor")
    if any(not re.fullmatch("[a-z]{2,3}", lang) for lang in request.languages):
        raise ValueError("invalid-language")
    doi = request.query.lower().removeprefix("https://doi.org/")
    exact = bool(DOI.fullmatch(doi))
    plan = AllOf(()) if exact else parse(request.query)
    words = [" ".join(x.tokens) for x in plan.children]
    filters = request.filters
    conditions = []
    params: list[Any] = []
    source = "documents d"
    order = "d.id"
    if exact:
        conditions.append("d.doi=?")
        params.append(doi)
    elif words:
        source += " JOIN fts ON fts.rowid=d.id"
        conditions.append("fts MATCH ?")
        params.append(plan.render())
        order = "bm25(fts,8.0,5.0,3.0,1.0),d.id"
    elif not filters.topic:
        raise ValueError("empty-query")
    if filters.topic:
        source += " JOIN topics t ON t.doc=d.id"
        conditions.append("t.topic=?")
        params.append(filters.topic)
    if filters.type:
        conditions.append("d.kind=?")
        params.append(filters.type)
    if filters.available_offline:
        conditions.append("d.level!='metadata'")
    if request.languages:
        conditions.append("d.lang IN (" + ",".join("?" for _ in request.languages) + ")")
        params.extend(request.languages)
    limit = min(request.limit, WINDOW - offset)
    base_sql = f"SELECT d.id FROM {source} WHERE {' AND '.join(conditions)}"
    sql = f"{base_sql} ORDER BY {order} LIMIT ? OFFSET ?"
    rows = db.execute(sql, (*params, limit + 1, offset)).fetchall()
    retriever = "doi" if exact else "fts5" if words else "topic"
    if not rows and words and request.allow_partial:
        # Never change ranking halfway through a strict result set.
        if not offset or not db.execute(base_sql + " LIMIT 1", params).fetchone():
            partial = _partial_match(db, request.query, words)
            if partial:
                expression, words = partial
                # Passage bodies carry more evidence than the shared article title.
                partial_sql = f"{base_sql} ORDER BY bm25(fts),d.id LIMIT ? OFFSET ?"
                rows = db.execute(
                    partial_sql, (expression, *params[1:], limit + 1, offset)
                ).fetchall()
                if rows:
                    retriever = "fts5-partial"
    elapsed = time.monotonic()
    items = []
    topics: Counter[str] = Counter()
    for row in rows[:limit]:
        result = document(db, row["id"], words)
        if result is None:
            continue
        if not words:
            result["matched_by"] = ["doi" if exact else "topic"]
        items.append(result)
        topics.update(result["topics"])
    new_offset = offset + limit
    cursor = None
    if len(rows) > limit and new_offset < WINDOW:
        cursor = f"{version}.{signature}.{new_offset}"
    suggestions = [
        {
            "label": tag,
            "reason": "topic",
            "evidence_ids": [r["id"] for r in items if tag in r["topics"]],
        }
        for tag, _ in topics.most_common(7)
        if tag != filters.topic and normalize(tag) != normalize(request.query)
    ][:5]
    return dict(
        mode="local",
        index_version=version,
        retrievers=[retriever],
        degraded=[],
        items=items,
        related=suggestions,
        next_cursor=cursor,
        truncated=len(rows) > limit and new_offset >= WINDOW,
        timing_ms={
            "retrieval": round((elapsed - start) * 1000, 3),
            "total": round((time.monotonic() - start) * 1000, 3),
        },
    )

"""Optional semantic retrieval contract, exact vector baseline and RRF fusion (P09).

No ML runtime is imported and no model is ever downloaded here. Local BM25
remains the authoritative baseline; any missing, stale, slow or failing semantic
retriever degrades cleanly back to lexical results without raising an error.
"""

import hashlib
import json
import math
import re
import sqlite3
import time
import uuid
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Protocol

from .search import WINDOW, Search, StaleCursor, document, parse, retrieve
from .text import normalize


@dataclass(frozen=True)
class VectorConfig:
    model_id: str
    tokenizer_id: str
    pooling: str
    dimension: int
    metric: str = "cosine"
    version: str = "1"
    allow_auto_download: bool = False

    def __post_init__(self) -> None:
        if self.allow_auto_download:
            raise ValueError("auto-download-forbidden")
        if self.dimension < 1 or self.metric != "cosine":
            raise ValueError("invalid-vector-config")


@dataclass(frozen=True)
class ChunkVector:
    doc_id: int
    revision: int
    chunk_index: int
    config_version: str
    vector: tuple[float, ...]


class Embedder(Protocol):
    config: VectorConfig

    def embed(self, text: str) -> tuple[float, ...]: ...


def chunk_text(text: str, *, max_words: int = 120, overlap: int = 20) -> list[str]:
    """Split text into bounded overlapping word windows for offline vector indexing."""
    if max_words < 10 or overlap < 0 or overlap >= max_words:
        raise ValueError("invalid-chunk-params")
    words = text.split()
    if not words:
        return []
    chunks: list[str] = []
    step = max_words - overlap
    for start in range(0, len(words), step):
        piece = " ".join(words[start : start + max_words])
        if piece:
            chunks.append(piece)
        if start + max_words >= len(words):
            break
    return chunks


def _cosine(a: tuple[float, ...], b: tuple[float, ...]) -> float:
    if len(a) != len(b) or not a:
        return 0.0
    dot = sum(x * y for x, y in zip(a, b, strict=True))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    if na == 0.0 or nb == 0.0:
        return 0.0
    return dot / (na * nb)


class VectorIndex:
    """In-memory exact cosine baseline scoped by config version and doc revision."""

    def __init__(self, config: VectorConfig) -> None:
        self.config = config
        self._items: list[ChunkVector] = []
        self._instance_id: str = uuid.uuid4().hex
        self._mutation_version: int = 0

    def add(self, item: ChunkVector) -> None:
        if item.config_version != self.config.version or len(item.vector) != self.config.dimension:
            raise ValueError("vector-config-mismatch")
        self._items.append(item)
        self._mutation_version += 1

    def remove_doc(self, doc_id: int) -> int:
        before = len(self._items)
        self._items = [x for x in self._items if x.doc_id != doc_id]
        removed = before - len(self._items)
        if removed:
            self._mutation_version += 1
        return removed

    def search(
        self,
        db: sqlite3.Connection,
        query_vec: tuple[float, ...],
        *,
        limit: int = 50,
        predicate: Callable[[int], bool] | None = None,
    ) -> tuple[list[int], int]:
        """Return unique doc IDs sorted by best valid chunk cosine, plus stale skipped count."""
        if len(query_vec) != self.config.dimension:
            raise ValueError("query-dim-mismatch")
        best_by_doc: dict[int, float] = {}
        stale_skipped = 0
        rev_cache: dict[int, int | None] = {}
        allowed_cache: dict[int, bool] = {}
        for item in self._items:
            if item.config_version != self.config.version:
                stale_skipped += 1
                continue
            if item.doc_id not in rev_cache:
                row = db.execute(
                    "SELECT revision FROM documents WHERE id=?", (item.doc_id,)
                ).fetchone()
                rev_cache[item.doc_id] = int(row[0]) if row else None
            if rev_cache[item.doc_id] != item.revision:
                stale_skipped += 1
                continue
            if predicate is not None:
                if item.doc_id not in allowed_cache:
                    allowed_cache[item.doc_id] = predicate(item.doc_id)
                if not allowed_cache[item.doc_id]:
                    continue
            score = _cosine(query_vec, item.vector)
            prev = best_by_doc.get(item.doc_id)
            if prev is None or score > prev:
                best_by_doc[item.doc_id] = score
        ranked = sorted(best_by_doc.items(), key=lambda kv: (-kv[1], kv[0]))[:limit]
        return [doc_id for doc_id, _ in ranked], stale_skipped


def rrf_fuse(*ranked_lists: list[int], k: int = 60) -> list[tuple[int, float]]:
    """Reciprocal Rank Fusion matching README section 6: sum(1 / (k + rank))."""
    if k < 1:
        raise ValueError("invalid-rrf-k")
    scores: dict[int, float] = {}
    for docs in ranked_lists:
        seen: set[int] = set()
        for rank, doc_id in enumerate(docs, 1):
            if doc_id in seen:
                continue
            seen.add(doc_id)
            scores[doc_id] = scores.get(doc_id, 0.0) + 1.0 / (k + rank)
    return sorted(scores.items(), key=lambda kv: (-kv[1], kv[0]))


def _filter_clauses(request: Search) -> tuple[list[str], list[Any]]:
    conditions: list[str] = []
    params: list[Any] = []
    filters = request.filters
    if filters.topic:
        conditions.append("EXISTS (SELECT 1 FROM topics t WHERE t.doc=d.id AND t.topic=?)")
        params.append(filters.topic)
    if filters.type:
        conditions.append("d.kind=?")
        params.append(filters.type)
    if filters.available_offline:
        conditions.append("d.level!='metadata'")
    if request.languages:
        conditions.append("d.lang IN (" + ",".join("?" for _ in request.languages) + ")")
        params.extend(request.languages)
    return conditions, params


def _matches_filters(db: sqlite3.Connection, doc_id: int, request: Search) -> bool:
    conditions, params = _filter_clauses(request)
    if not conditions:
        return db.execute("SELECT 1 FROM documents WHERE id=?", (doc_id,)).fetchone() is not None
    sql = f"SELECT 1 FROM documents d WHERE d.id=? AND {' AND '.join(conditions)}"
    return db.execute(sql, (doc_id, *params)).fetchone() is not None


def _lexical_candidate_ids(
    db: sqlite3.Connection,
    request: Search,
    *,
    plan_sql: str,
    pool_limit: int = WINDOW,
) -> list[int]:
    conditions = ["fts MATCH ?"]
    params: list[Any] = [plan_sql]
    extra_conds, extra_params = _filter_clauses(request)
    conditions.extend(extra_conds)
    params.extend(extra_params)
    sql = (
        "SELECT d.id FROM documents d JOIN fts ON fts.rowid=d.id "
        f"WHERE {' AND '.join(conditions)} "
        "ORDER BY bm25(fts,8.0,5.0,3.0,1.0),d.id LIMIT ?"
    )
    return [int(row[0]) for row in db.execute(sql, (*params, pool_limit)).fetchall()]


def _request_signature(request: Search) -> str:
    return hashlib.sha256(request.model_dump_json(exclude={"cursor"}).encode()).hexdigest()[:16]


def _hybrid_signature(embedder: Embedder, vector_index: VectorIndex, rrf_k: int) -> str:
    payload = json.dumps(
        [
            embedder.config.model_id,
            embedder.config.tokenizer_id,
            embedder.config.pooling,
            embedder.config.dimension,
            embedder.config.version,
            vector_index.config.version,
            vector_index._instance_id,
            vector_index._mutation_version,
            rrf_k,
        ],
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()[:12]


def _is_hybrid_cursor(cursor: str | None) -> bool:
    if cursor is None:
        return False
    parts = cursor.split(".")
    return len(parts) == 5 and parts[2] == "h"


def _parse_hybrid_cursor(cursor: str, version: str, signature: str, limit: int) -> tuple[str, int]:
    parts = cursor.split(".")
    if (
        len(parts) != 5
        or parts[:3] != [version, signature, "h"]
        or not re.fullmatch(r"[0-9a-f]{12}", parts[3])
        or not re.fullmatch(r"[0-9]{1,3}", parts[4])
    ):
        raise StaleCursor("stale-cursor")
    offset = int(parts[4])
    if offset < 1 or offset >= WINDOW or offset % limit:
        raise StaleCursor("stale-cursor")
    return parts[3], offset


def hybrid_retrieve(
    db: sqlite3.Connection,
    request: Search,
    *,
    embedder: Embedder | None = None,
    vector_index: VectorIndex | None = None,
    deadline_ms: float = 350.0,
    rrf_k: int = 60,
) -> dict:
    """Combine lexical BM25 with optional semantic retrieval; always fall back to BM25.

    Hybrid cursors bind to index generation, query signature, semantic config version,
    vector index mutations and rrf_k so pagination never mixes lexical and hybrid rankings.
    """
    start = time.monotonic()
    is_hybrid_cursor = _is_hybrid_cursor(request.cursor)
    base_request = request.model_copy(update={"cursor": None}) if is_hybrid_cursor else request
    lexical = retrieve(db, base_request)
    version = str(lexical["index_version"])
    signature = _request_signature(request)
    degraded: list[str] = list(lexical["degraded"])
    retrievers: list[str] = list(lexical["retrievers"])

    cursor_hsig: str | None = None
    if is_hybrid_cursor and request.cursor is not None:
        cursor_hsig, offset = _parse_hybrid_cursor(
            request.cursor, version, signature, request.limit
        )
    else:
        offset = int(request.cursor.split(".")[2]) if request.cursor is not None else 0

    def _fallback_or_restart(extra_degraded: str | None = None) -> dict:
        if is_hybrid_cursor:
            raise StaleCursor("hybrid-cursor-stale")
        if extra_degraded is not None:
            lexical["degraded"] = [*degraded, extra_degraded]
        else:
            lexical["degraded"] = degraded
        return lexical

    # Keep exact DOI, explicit quoted queries and topic-only browses strictly lexical.
    if (
        lexical["retrievers"] != ["fts5"]
        or '"' in request.query
        or "«" in request.query
        or not request.query.strip()
    ):
        return _fallback_or_restart()
    if embedder is None or vector_index is None:
        return _fallback_or_restart()
    if embedder.config.version != vector_index.config.version:
        return _fallback_or_restart("semantic-version-mismatch")

    current_hsig = _hybrid_signature(embedder, vector_index, rrf_k)
    if is_hybrid_cursor and cursor_hsig != current_hsig:
        raise StaleCursor("hybrid-cursor-stale")

    plan = parse(request.query)
    words = [" ".join(x.tokens) for x in plan.children]
    if not words:
        return _fallback_or_restart()

    try:
        q_vec = embedder.embed(request.query)
        elapsed_ms = (time.monotonic() - start) * 1000.0
        if elapsed_ms > deadline_ms:
            return _fallback_or_restart("semantic-timeout")
        # Fetch WINDOW + 1 after filtering on ALL constraints so truncation at WINDOW is exact.
        sem_ids, stale = vector_index.search(
            db,
            q_vec,
            limit=WINDOW + 1,
            predicate=lambda doc_id: _matches_filters(db, doc_id, request),
        )
        if stale:
            degraded.append("semantic-stale-skipped")
        if (time.monotonic() - start) * 1000.0 > deadline_ms:
            return _fallback_or_restart("semantic-timeout")
    except Exception:
        return _fallback_or_restart("semantic-unavailable")

    if not sem_ids:
        return _fallback_or_restart()

    # Never silently reuse a lexical 3-part cursor on a hybrid ranking.
    if request.cursor is not None and not is_hybrid_cursor:
        raise StaleCursor("stale-cursor")

    lex_ids = _lexical_candidate_ids(db, request, plan_sql=plan.render(), pool_limit=WINDOW + 1)
    lex_set = set(lex_ids)
    fused = rrf_fuse(lex_ids, sem_ids, k=rrf_k)

    page_limit = min(request.limit, WINDOW - offset)
    new_offset = offset + page_limit

    lex_by_id = {int(item["id"]): item for item in lexical["items"]}
    items = []
    topics: Counter[str] = Counter()
    for doc_id, score in fused[offset:new_offset]:
        if doc_id in lex_by_id:
            entry = dict(lex_by_id[doc_id])
        else:
            fetched = document(db, doc_id, words)
            if fetched is None or not _matches_filters(db, doc_id, request):
                continue
            if doc_id not in lex_set:
                fetched["matched_by"] = ["semantic"]
            entry = fetched
        entry["rrf_score"] = round(score, 6)
        items.append(entry)
        topics.update(entry["topics"])

    suggestions = [
        {
            "label": tag,
            "reason": "topic",
            "evidence_ids": [r["id"] for r in items if tag in r["topics"]],
        }
        for tag, _ in topics.most_common(7)
        if tag != request.filters.topic and normalize(tag) != normalize(request.query)
    ][:5]
    has_more = len(fused) > new_offset
    next_cursor = (
        f"{version}.{signature}.h.{current_hsig}.{new_offset}"
        if has_more and new_offset < WINDOW
        else None
    )
    retrievers.append("semantic")
    lexical["items"] = items
    lexical["related"] = suggestions
    lexical["next_cursor"] = next_cursor
    lexical["truncated"] = has_more and new_offset >= WINDOW
    lexical["retrievers"] = retrievers
    lexical["degraded"] = degraded
    return lexical

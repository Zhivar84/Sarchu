"""Optional semantic retrieval contract, exact vector baseline and RRF fusion (P09).

No ML runtime is imported and no model is ever downloaded here. Local BM25
remains the authoritative baseline; any missing, stale, slow or failing semantic
retriever degrades cleanly back to lexical results without raising an error.
"""

import math
import sqlite3
import time
from dataclasses import dataclass
from typing import Protocol

from .search import Search, document, retrieve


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

    def add(self, item: ChunkVector) -> None:
        if item.config_version != self.config.version or len(item.vector) != self.config.dimension:
            raise ValueError("vector-config-mismatch")
        self._items.append(item)

    def remove_doc(self, doc_id: int) -> int:
        before = len(self._items)
        self._items = [x for x in self._items if x.doc_id != doc_id]
        return before - len(self._items)

    def search(
        self,
        db: sqlite3.Connection,
        query_vec: tuple[float, ...],
        *,
        limit: int = 50,
    ) -> tuple[list[int], int]:
        """Return unique doc IDs sorted by best valid chunk cosine, plus stale skipped count."""
        if len(query_vec) != self.config.dimension:
            raise ValueError("query-dim-mismatch")
        best_by_doc: dict[int, float] = {}
        stale_skipped = 0
        rev_cache: dict[int, int | None] = {}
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


def hybrid_retrieve(
    db: sqlite3.Connection,
    request: Search,
    *,
    embedder: Embedder | None = None,
    vector_index: VectorIndex | None = None,
    deadline_ms: float = 350.0,
    rrf_k: int = 60,
) -> dict:
    """Combine lexical BM25 with optional semantic retrieval; always fall back to BM25."""
    start = time.monotonic()
    lexical = retrieve(db, request)
    degraded: list[str] = list(lexical["degraded"])
    retrievers: list[str] = list(lexical["retrievers"])

    # Keep exact DOI and explicit quoted queries strictly on the lexical path.
    if lexical["retrievers"] == ["doi"] or '"' in request.query or "«" in request.query:
        return lexical
    if embedder is None or vector_index is None:
        return lexical
    if embedder.config.version != vector_index.config.version:
        lexical["degraded"] = [*degraded, "semantic-version-mismatch"]
        return lexical

    try:
        q_vec = embedder.embed(request.query)
        elapsed_ms = (time.monotonic() - start) * 1000.0
        if elapsed_ms > deadline_ms:
            lexical["degraded"] = [*degraded, "semantic-timeout"]
            return lexical
        sem_ids, stale = vector_index.search(db, q_vec, limit=50)
        if stale:
            degraded.append("semantic-stale-skipped")
    except Exception:
        lexical["degraded"] = [*degraded, "semantic-unavailable"]
        return lexical

    if not sem_ids:
        lexical["degraded"] = degraded
        return lexical

    lex_ids = [int(item["id"]) for item in lexical["items"]]
    fused = rrf_fuse(lex_ids, sem_ids, k=rrf_k)[: request.limit]
    lex_by_id = {int(item["id"]): item for item in lexical["items"]}
    items = []
    for doc_id, score in fused:
        if doc_id in lex_by_id:
            entry = dict(lex_by_id[doc_id])
            entry["rrf_score"] = round(score, 6)
            items.append(entry)
        else:
            fetched = document(db, doc_id, request.query.split())
            if fetched is not None:
                if request.languages and fetched["lang"] not in request.languages:
                    continue
                if request.filters.type and fetched["type"] != request.filters.type:
                    continue
                if request.filters.available_offline and fetched["content_level"] == "metadata":
                    continue
                fetched["matched_by"] = ["semantic"]
                fetched["rrf_score"] = round(score, 6)
                items.append(fetched)
    retrievers.append("semantic")
    lexical["items"] = items
    lexical["retrievers"] = retrievers
    lexical["degraded"] = degraded
    return lexical

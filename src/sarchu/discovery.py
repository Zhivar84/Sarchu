"""Local discovery, evidence-backed related items, autocomplete and safe spell suggestions.

Uses only the local SQLite database. Never logs queries, never calls external
services, never mutates search state and never collapses distinct entities or
invents unverified authorship claims.
"""

import math
import re
import sqlite3
import threading
from collections import Counter, defaultdict
from dataclasses import dataclass
from typing import Any

from .extract import content_digest
from .store import DOI, origin_of
from .text import normalize

_TOKEN_RE = re.compile(r"[^\W_]+")
_SUGGEST_MAX = 10


@dataclass(frozen=True)
class _CachedVocab:
    generation: int
    vocab: Counter[str]
    vocab_by_len: dict[int, tuple[tuple[str, int], ...]]
    top_topics: tuple[tuple[str, int, str], ...]


class SuggestCache:
    """Thread-safe generation-keyed cache invalidated automatically on any index write."""

    def __init__(self, *, max_docs: int = 2000) -> None:
        self._max_docs = max_docs
        self._lock = threading.Lock()
        self._entry: _CachedVocab | None = None

    def get(self, db: sqlite3.Connection, *, max_docs: int | None = None) -> _CachedVocab:
        limit = max_docs if max_docs is not None else self._max_docs
        gen = int(db.execute("SELECT generation FROM state").fetchone()[0])
        with self._lock:
            if self._entry is not None and self._entry.generation == gen:
                return self._entry
        built = _build_vocab(db, generation=gen, max_docs=limit)
        with self._lock:
            if self._entry is None or self._entry.generation < gen:
                self._entry = built
            return self._entry


def _build_vocab(db: sqlite3.Connection, *, generation: int, max_docs: int) -> _CachedVocab:
    counts: Counter[str] = Counter()
    rows = db.execute(
        "SELECT title, aliases, headings FROM search_rows ORDER BY id DESC LIMIT ?",
        (max_docs,),
    ).fetchall()
    for row in rows:
        tokens = set(_TOKEN_RE.findall(f"{row['title']} {row['aliases']} {row['headings']}"))
        counts.update(t for t in tokens if len(t) >= 2)
    buckets: dict[int, list[tuple[str, int]]] = defaultdict(list)
    for token, freq in counts.items():
        buckets[len(token)].append((token, freq))
    vocab_by_len = {
        length: tuple(sorted(items, key=lambda kv: (-kv[1], kv[0])))
        for length, items in buckets.items()
    }
    topic_rows = db.execute(
        "SELECT topic, count(*) AS total FROM topics GROUP BY topic ORDER BY total DESC LIMIT 200"
    ).fetchall()
    top_topics = tuple(
        (str(r["topic"]), int(r["total"]), normalize(str(r["topic"]))) for r in topic_rows
    )
    return _CachedVocab(
        generation=generation,
        vocab=counts,
        vocab_by_len=vocab_by_len,
        top_topics=top_topics,
    )


def _damerau_within_one(a: str, b: str) -> bool:
    """Return True iff optimal string alignment distance between a and b is <= 1."""
    if a == b:
        return True
    la, lb = len(a), len(b)
    if abs(la - lb) > 1:
        return False
    if la == lb:
        diffs = [i for i in range(la) if a[i] != b[i]]
        if len(diffs) == 1:
            return True
        if len(diffs) == 2:
            i, j = diffs
            return j == i + 1 and a[i] == b[j] and a[j] == b[i]
        return False
    short, long = (a, b) if la < lb else (b, a)
    i = j = 0
    skipped = False
    while i < len(short) and j < len(long):
        if short[i] == long[j]:
            i += 1
            j += 1
        elif skipped:
            return False
        else:
            skipped = True
            j += 1
    return True


def _local_vocabulary(
    db: sqlite3.Connection, *, max_docs: int = 2000, cache: SuggestCache | None = None
) -> _CachedVocab:
    if cache is not None:
        return cache.get(db, max_docs=max_docs)
    gen = int(db.execute("SELECT generation FROM state").fetchone()[0])
    return _build_vocab(db, generation=gen, max_docs=max_docs)


def _fts_prefix_titles(db: sqlite3.Connection, norm_prefix: str, *, limit: int) -> list[str]:
    """Use the FTS5 index for O(log N) prefix matching across the entire corpus."""
    tokens = [t for t in norm_prefix.split() if _TOKEN_RE.fullmatch(t)]
    if not tokens:
        return []
    # Restrict prefix match to title and alias columns using safe quoted atoms.
    parts = [f'"{t}"*' if i == len(tokens) - 1 else f'"{t}"' for i, t in enumerate(tokens)]
    expr = "{title aliases} : (" + " AND ".join(parts) + ")"
    try:
        rows = db.execute(
            """SELECT d.title FROM fts JOIN documents d ON d.id=fts.rowid
               WHERE fts MATCH ? ORDER BY bm25(fts,8.0,5.0,3.0,1.0), d.id LIMIT ?""",
            (expr, limit),
        ).fetchall()
    except sqlite3.OperationalError:
        return []
    return [str(r[0]) for r in rows]


def suggest_terms(
    db: sqlite3.Connection,
    prefix: str,
    *,
    limit: int = 8,
    max_docs: int = 2000,
    cache: SuggestCache | None = None,
) -> list[dict[str, Any]]:
    """Return bounded prefix completions across topics, FTS5 titles/aliases and cached vocab."""
    if limit < 1 or limit > _SUGGEST_MAX:
        raise ValueError("invalid-limit")
    norm_prefix = normalize(prefix)
    if len(norm_prefix) < 2 or len(norm_prefix) > 64:
        return []
    cached = _local_vocabulary(db, max_docs=max_docs, cache=cache)
    candidates: Counter[str] = Counter()
    for topic, total, norm_topic in cached.top_topics:
        if norm_topic.startswith(norm_prefix):
            candidates[topic] += total * 3

    for title in _fts_prefix_titles(db, norm_prefix, limit=max(limit * 2, 16)):
        candidates[title] += 2

    if len(candidates) < limit and " " not in norm_prefix:
        for token, freq in cached.vocab.most_common():
            if token.startswith(norm_prefix) and token not in candidates:
                candidates[token] += freq
            if len(candidates) >= limit * 3:
                break

    ranked = sorted(candidates.items(), key=lambda kv: (-kv[1], kv[0]))[:limit]
    return [{"term": term, "score": score} for term, score in ranked]


def spell_suggest(
    db: sqlite3.Connection,
    query: str,
    *,
    min_doc_freq: int = 2,
    max_docs: int = 2000,
    cache: SuggestCache | None = None,
) -> dict[str, Any]:
    """Suggest conservative edit-distance-1 alternatives while preserving original query."""
    original = query.strip()
    if not original or '"' in original or "«" in original or "»" in original:
        return {"original": original, "suggestion": None, "replacements": []}
    doi = original.lower().removeprefix("https://doi.org/")
    if DOI.fullmatch(doi):
        return {"original": original, "suggestion": None, "replacements": []}

    norm = normalize(original)
    tokens = norm.split()
    if not tokens or len(tokens) > 8:
        return {"original": original, "suggestion": None, "replacements": []}

    cached = _local_vocabulary(db, max_docs=max_docs, cache=cache)
    vocab = cached.vocab
    replacements: list[dict[str, str]] = []
    suggested_tokens: list[str] = []
    changed = False
    for token in tokens:
        if len(token) < 4 or vocab.get(token, 0) > 0:
            suggested_tokens.append(token)
            continue
        best: tuple[int, str] | None = None
        # Only inspect candidate lengths within +-1 (exact for Damerau distance 1).
        for cand_len in (len(token) - 1, len(token), len(token) + 1):
            for cand, freq in cached.vocab_by_len.get(cand_len, ()):
                if freq < min_doc_freq:
                    break
                if _damerau_within_one(token, cand):
                    if best is None or (freq, cand) > (best[0], best[1]):
                        best = (freq, cand)
                    break
        if best is not None:
            replacements.append({"from": token, "to": best[1]})
            suggested_tokens.append(best[1])
            changed = True
        else:
            suggested_tokens.append(token)

    return {
        "original": original,
        "suggestion": " ".join(suggested_tokens) if changed else None,
        "replacements": replacements,
    }


def discover_related(
    db: sqlite3.Connection,
    doc_id: int,
    *,
    limit: int = 6,
    max_per_origin: int = 2,
) -> list[dict[str, Any]]:
    """Rank similar documents by rare-topic IDF overlap with dedup and domain diversity."""
    if limit < 1 or limit > 20:
        raise ValueError("invalid-limit")
    if max_per_origin < 1:
        raise ValueError("invalid-max-per-origin")
    base = db.execute("SELECT id, url, body FROM documents WHERE id=?", (doc_id,)).fetchone()
    if base is None:
        return []
    base_topics = {r[0] for r in db.execute("SELECT topic FROM topics WHERE doc=?", (doc_id,))}
    if not base_topics:
        return []

    total_docs = max(1, db.execute("SELECT count(*) FROM documents").fetchone()[0])
    topic_df: dict[str, int] = {}
    for topic in base_topics:
        topic_df[topic] = int(
            db.execute("SELECT count(*) FROM topics WHERE topic=?", (topic,)).fetchone()[0]
        )

    candidates = db.execute(
        """SELECT d.id, d.title, d.lang, d.url, d.body, t.topic
           FROM topics t
           JOIN documents d ON d.id=t.doc
           WHERE t.topic IN (SELECT topic FROM topics WHERE doc=?)
             AND d.id!=?""",
        (doc_id, doc_id),
    ).fetchall()

    scores: dict[int, float] = {}
    shared: dict[int, set[str]] = {}
    meta: dict[int, sqlite3.Row] = {}
    body_hashes: dict[int, str] = {}
    seen_digests = {content_digest(base["body"])}
    for row in candidates:
        did = int(row["id"])
        digest = body_hashes.get(did)
        if digest is None:
            digest = content_digest(row["body"])
            body_hashes[did] = digest
        if digest in seen_digests:
            continue
        meta[did] = row
        topic = row["topic"]
        idf = math.log((total_docs + 1) / (topic_df.get(topic, 1) + 1)) + 1.0
        scores[did] = scores.get(did, 0.0) + idf
        shared.setdefault(did, set()).add(topic)

    ranked = sorted(scores.items(), key=lambda kv: (-kv[1], kv[0]))
    results: list[dict[str, Any]] = []
    origin_counts: Counter[str] = Counter()
    deferred: list[tuple[int, float]] = []
    for did, score in ranked:
        row = meta[did]
        digest = body_hashes[did]
        if digest in seen_digests:
            continue
        origin = origin_of(row["url"])
        if origin_counts[origin] >= max_per_origin:
            deferred.append((did, score))
            continue
        seen_digests.add(digest)
        origin_counts[origin] += 1
        common = sorted(shared[did])
        results.append(
            {
                "id": did,
                "title": row["title"],
                "lang": row["lang"],
                "origin": origin,
                "shared_topics": common,
                "reason": "shared-rare-topics",
                "score": round(score, 4),
                "verified": False,
            }
        )
        if len(results) >= limit:
            break

    # Backfill only if strict diversity left fewer items than requested.
    if len(results) < limit:
        for did, score in deferred:
            row = meta[did]
            digest = body_hashes[did]
            if digest in seen_digests:
                continue
            seen_digests.add(digest)
            results.append(
                {
                    "id": did,
                    "title": row["title"],
                    "lang": row["lang"],
                    "origin": origin_of(row["url"]),
                    "shared_topics": sorted(shared[did]),
                    "reason": "shared-rare-topics",
                    "score": round(score, 4),
                    "verified": False,
                }
            )
            if len(results) >= limit:
                break
    return results

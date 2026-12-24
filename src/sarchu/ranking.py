"""Tunable multi-signal ranking, RRF fusion and evidence-backed entity discovery (Phase 6).

Preserves SQLite FTS5 BM25 as the baseline signal and combines exact title, phrase,
query coverage, alias, entity, source quality, intent-aware freshness, language,
completeness, link analysis, duplicate penalty and domain diversity. Older high-value
articles are never suppressed purely for age. No relation is surfaced without evidence.
"""

import math
import sqlite3
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from .discovery import discover_related
from .entities import resolve_entities, verified_edges
from .extract import content_digest
from .hybrid import rrf_fuse
from .store import origin_of
from .text import normalize


@dataclass(frozen=True)
class RankingWeights:
    bm25_rrf: float = 1.0
    exact_title: float = 0.50
    phrase_match: float = 0.25
    query_coverage: float = 0.30
    alias_match: float = 0.18
    entity_match: float = 0.22
    source_quality: float = 0.12
    freshness_time_sensitive: float = 0.35
    freshness_evergreen: float = 0.03
    language_match: float = 0.15
    completeness: float = 0.12
    link_analysis: float = 0.10
    duplicate_penalty: float = 0.35
    diversity_penalty: float = 0.08
    max_per_origin_soft: int = 2


def _freshness_score(published_at: str | None, fetched_at: str | None, *, now_ts: float) -> float:
    raw = published_at or fetched_at
    if not raw:
        return 0.2
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        age_days = max(0.0, (now_ts - dt.timestamp()) / 86400.0)
    except ValueError:
        return 0.2
    # Gentle decay so evergreen articles stay strong (never drops to 0).
    return 1.0 / (1.0 + math.log1p(age_days / 30.0))


def _completeness_score(content_level: str) -> float:
    if content_level == "full_text":
        return 1.0
    if content_level == "abstract":
        return 0.65
    return 0.25


def _doc_in_degree_map(db: sqlite3.Connection, urls: list[str]) -> dict[str, int]:
    if not urls:
        return {}
    placeholders = ",".join("?" for _ in urls)
    rows = db.execute(
        f"SELECT dst_url, count(*) AS cnt FROM document_links "
        f"WHERE dst_url IN ({placeholders}) GROUP BY dst_url",
        urls,
    ).fetchall()
    return {str(r["dst_url"]): int(r["cnt"]) for r in rows}


def _entity_doc_matches(db: sqlite3.Connection, norm_query: str) -> set[int]:
    if not norm_query:
        return set()
    rows = db.execute(
        """SELECT DISTINCT ed.evidence_doc
           FROM entity_aliases a
           JOIN edges ed ON ed.src=a.entity_id OR ed.dst=a.entity_id
           JOIN documents d ON d.id=ed.evidence_doc AND d.revision=ed.evidence_version
           WHERE a.norm_alias=?""",
        (norm_query,),
    ).fetchall()
    return {int(r[0]) for r in rows}


def rank_candidates(
    db: sqlite3.Connection,
    query: str,
    items: list[dict[str, Any]],
    *,
    query_lang: str = "und",
    intent: str = "informational",
    semantic_ids: list[int] | None = None,
    online_items: list[dict[str, Any]] | None = None,
    weights: RankingWeights = RankingWeights(),
    rrf_k: int = 60,
    now_ts: float | None = None,
) -> list[dict[str, Any]]:
    """Fuse local/semantic/online lists via RRF and apply explainable ranking signals."""
    if not items and not online_items:
        return []
    ts = datetime.now(tz=UTC).timestamp() if now_ts is None else float(now_ts)
    norm_query = normalize(query)
    q_terms = norm_query.split()
    q_term_set = set(q_terms)

    local_ids = [int(it["id"]) for it in items if "id" in it]
    ranked_lists: list[list[int]] = [local_ids]
    if semantic_ids:
        ranked_lists.append(list(semantic_ids))
    rrf_scores = dict(rrf_fuse(*ranked_lists, k=rrf_k)) if local_ids else {}
    max_rrf = max(rrf_scores.values(), default=1.0) or 1.0

    urls = [str(it.get("source_url", "")) for it in items if it.get("source_url")]
    in_degrees = _doc_in_degree_map(db, urls)
    entity_docs = _entity_doc_matches(db, norm_query)
    meta_scores: dict[int, float] = {}
    if local_ids:
        ph = ",".join("?" for _ in local_ids)
        for row in db.execute(
            f"SELECT doc_id, quality_score FROM document_meta WHERE doc_id IN ({ph})", local_ids
        ):
            meta_scores[int(row[0])] = float(row[1])

    seen_digests: dict[str, int] = {}
    scored: list[tuple[float, int, str, dict[str, Any]]] = []
    combined: list[dict[str, Any]] = [dict(it) for it in items]
    for online in online_items or []:
        entry = dict(online)
        entry.setdefault("origin_mode", "live")
        combined.append(entry)

    is_time_sensitive = intent == "time_sensitive"
    fresh_weight = (
        weights.freshness_time_sensitive if is_time_sensitive else weights.freshness_evergreen
    )

    for idx, entry in enumerate(combined):
        is_live = entry.get("origin_mode") == "live"
        title = str(entry.get("title", ""))
        body_or_snip = str(entry.get("snippet") or entry.get("text") or "")
        norm_title = normalize(title)
        norm_text = normalize(f"{title} {body_or_snip}")
        doc_tokens = set(norm_text.split())

        if is_live:
            base_rrf = (1.0 / (rrf_k + idx + 1)) / max_rrf
            doc_id = -1 - idx
            url = str(entry.get("url", ""))
            source_q = 0.45
            link_sig = 0.0
            ent_hit = 0.0
            alias_hit = 0.0
        else:
            doc_id = int(entry["id"])
            url = str(entry.get("source_url", ""))
            base_rrf = rrf_scores.get(doc_id, 0.0) / max_rrf
            source_q = max(0.0, min(1.0, meta_scores.get(doc_id, 0.5)))
            link_sig = min(1.0, math.log1p(in_degrees.get(url, 0)) / math.log1p(20))
            ent_hit = 1.0 if doc_id in entity_docs else 0.0
            matched_by = entry.get("matched_by") or []
            alias_hit = 1.0 if "alias" in matched_by else 0.0

        exact_title = 1.0 if norm_query and norm_title == norm_query else 0.0
        phrase = 1.0 if norm_query and len(q_terms) > 1 and norm_query in norm_text else 0.0
        coverage = (len(q_term_set & doc_tokens) / len(q_term_set)) if q_term_set else 0.0
        freshness = _freshness_score(entry.get("published_at"), entry.get("fetched_at"), now_ts=ts)
        doc_lang = str(entry.get("lang", "und")).casefold()
        lang_score = 1.0 if (query_lang != "und" and doc_lang == query_lang) else 0.0
        completeness = _completeness_score(str(entry.get("content_level", "metadata")))

        digest = content_digest(f"{title}\n{body_or_snip}")
        dup_penalty = 0.0
        if digest in seen_digests:
            dup_penalty = weights.duplicate_penalty
        else:
            seen_digests[digest] = doc_id

        score = (
            weights.bm25_rrf * base_rrf
            + weights.exact_title * exact_title
            + weights.phrase_match * phrase
            + weights.query_coverage * coverage
            + weights.alias_match * alias_hit
            + weights.entity_match * ent_hit
            + weights.source_quality * source_q
            + fresh_weight * freshness
            + weights.language_match * lang_score
            + weights.completeness * completeness
            + weights.link_analysis * link_sig
            - dup_penalty
        )
        entry["rank_signals"] = {
            "rrf": round(base_rrf, 4),
            "exact_title": exact_title,
            "phrase": phrase,
            "coverage": round(coverage, 4),
            "alias": alias_hit,
            "entity": ent_hit,
            "source_quality": round(source_q, 4),
            "freshness": round(freshness, 4),
            "language": lang_score,
            "completeness": completeness,
            "links": round(link_sig, 4),
            "duplicate_penalty": dup_penalty,
        }
        entry["rank_score"] = round(score, 6)
        scored.append((score, 0 if not is_live else 1, url, entry))

    # Deterministic primary sort by score, local before live on exact tie, then URL.
    scored.sort(key=lambda t: (-t[0], t[1], t[2]))

    # Soft domain diversity rerank preserving top scores while demoting excess same-origin hits.
    origin_counts: Counter[str] = Counter()
    diversified: list[tuple[float, dict[str, Any]]] = []
    for base_score, _, url, entry in scored:
        try:
            origin = origin_of(url) if url else ""
        except ValueError:
            origin = ""
        count = origin_counts[origin]
        origin_counts[origin] += 1
        adj = base_score
        if origin and count >= weights.max_per_origin_soft:
            adj -= weights.diversity_penalty * (count - weights.max_per_origin_soft + 1)
        entry["rank_score"] = round(adj, 6)
        diversified.append((adj, entry))

    diversified.sort(key=lambda t: (-t[0], str(t[1].get("source_url") or t[1].get("url", ""))))
    return [entry for _, entry in diversified]


def entity_knowledge_panel(db: sqlite3.Connection, query: str) -> dict[str, Any]:
    """Return strictly evidence-backed entity info, cross-language aliases and relations."""
    matches = resolve_entities(db, query)
    if not matches:
        return {
            "entities": [],
            "related_people": [],
            "related_topics": [],
            "cross_language_aliases": [],
            "similar_documents": [],
        }

    people: list[dict[str, Any]] = []
    topics: list[dict[str, Any]] = []
    aliases_out: list[dict[str, Any]] = []
    similar_docs: list[dict[str, Any]] = []
    seen_edges: set[tuple[str, str, str, int]] = set()
    seen_docs: set[int] = set()

    for ent in matches[:5]:
        eid = str(ent["id"])
        alias_rows = db.execute(
            "SELECT alias, lang FROM entity_aliases WHERE entity_id=? ORDER BY lang, alias",
            (eid,),
        ).fetchall()
        for ar in alias_rows:
            aliases_out.append({"entity_id": eid, "alias": str(ar[0]), "lang": str(ar[1])})

        for ed in verified_edges(db, eid, include_heuristic=False):
            key = (str(ed["src"]), str(ed["relation"]), str(ed["dst"]), int(ed["evidence_doc"]))
            if key in seen_edges:
                continue
            seen_edges.add(key)
            other_id = str(ed["dst"]) if str(ed["src"]) == eid else str(ed["src"])
            other_row = db.execute(
                "SELECT id, kind, canonical_name, lang FROM entities WHERE id=?", (other_id,)
            ).fetchone()
            if other_row is None:
                continue
            payload = {
                "entity_id": str(other_row["id"]),
                "name": str(other_row["canonical_name"]),
                "lang": str(other_row["lang"]),
                "relation": str(ed["relation"]),
                "evidence_doc": int(ed["evidence_doc"]),
                "evidence_version": int(ed["evidence_version"]),
                "evidence_span": str(ed["evidence_span"]),
            }
            if other_row["kind"] == "person":
                people.append(payload)
            elif other_row["kind"] == "topic":
                topics.append(payload)
            doc_id = int(ed["evidence_doc"])
            if doc_id not in seen_docs:
                seen_docs.add(doc_id)
                similar_docs.extend(discover_related(db, doc_id, limit=3))

    return {
        "entities": matches[:5],
        "related_people": people[:10],
        "related_topics": topics[:10],
        "cross_language_aliases": aliases_out[:32],
        "similar_documents": similar_docs[:6],
    }

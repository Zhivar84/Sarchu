"""Central 11-stage Search Orchestrator with quality estimation and phased SSE delivery (P1).

Pipeline:
  1. Query normalization     7. Online retrieval (when needed & allowed)
  2. Language detection      8. Result fusion (RRF)
  3. Intent detection        9. Deduplication (URL + content digest)
  4. Local lexical retrieval 10. Final ranking (intent-aware freshness & diversity)
  5. Optional semantic       11. Privacy-safe background gap recording
  6. Quality estimation

Modes: `local` (strictly zero network), `online`, `hybrid`, `auto`.
In `auto`, local retrieval executes first and returns immediately; online retrieval
runs only when multi-signal quality estimation finds insufficient coverage/quality
and online access + consent are explicitly granted.
"""

import hashlib
import re
import secrets
import sqlite3
import threading
import time
from collections import OrderedDict
from collections.abc import Iterator
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from .expansion import persist_storable_live_items, record_expansion_gap
from .extract import content_digest
from .hybrid import Embedder, VectorIndex, hybrid_retrieve
from .policy import get_crawler_state
from .providers import (
    LiveSearchProvider,
    ProviderBudget,
    ProviderPolicy,
    ResilientProviderRunner,
)
from .ranking import RankingWeights, entity_knowledge_panel, rank_candidates
from .resources import ResourceProfile, evaluate_resource_pressure, sample_system_resources
from .search import WINDOW, AllOf, Search, StaleCursor, document, parse, retrieve
from .store import DOI, canonical, database, origin_of
from .text import normalize

SearchMode = Literal["local", "online", "hybrid", "auto"]

# Bounded in-memory snapshot cursors minted strictly when a request persists its own
# supplemental documents, bound to (post_gen, request_signature, db_key) so any later
# independent write immediately invalidates them with StaleCursor (409).
_MAX_CURSOR_SNAPSHOTS = 256
_SNAPSHOT_LOCK = threading.Lock()
_CURSOR_SNAPSHOTS: OrderedDict[str, tuple[str, str, str, tuple[int, ...], bool, list[str]]] = (
    OrderedDict()
)


def _request_signature(request: Search) -> str:
    return hashlib.sha256(request.model_dump_json(exclude={"cursor"}).encode()).hexdigest()[:16]


def _db_identity(db: sqlite3.Connection) -> str:
    rows = db.execute("PRAGMA database_list").fetchall()
    for row in rows:
        if str(row[1]) == "main":
            return str(row[2] or "")
    return ""


def _capture_local_window(
    db: sqlite3.Connection, request: Search
) -> tuple[tuple[int, ...], bool, list[str]]:
    """Capture the exact pre-persist ordered local IDs within WINDOW using the read snapshot."""
    doi = request.query.lower().removeprefix("https://doi.org/")
    exact = bool(DOI.fullmatch(doi))
    plan = AllOf(()) if exact else parse(request.query)
    words = [" ".join(x.tokens) for x in plan.children]
    filters = request.filters
    conditions: list[str] = []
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
        return (), False, []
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
    base_sql = f"SELECT d.id FROM {source} WHERE {' AND '.join(conditions)}"
    rows = db.execute(f"{base_sql} ORDER BY {order} LIMIT ?", (*params, WINDOW + 1)).fetchall()
    if not rows and words and request.allow_partial:
        from .search import _partial_match

        partial = _partial_match(db, request.query, words)
        if partial:
            expression, words = partial
            rows = db.execute(
                f"{base_sql} ORDER BY bm25(fts),d.id LIMIT ?",
                (expression, *params[1:], WINDOW + 1),
            ).fetchall()
    ids = tuple(int(r[0]) for r in rows[:WINDOW])
    return ids, len(rows) > WINDOW, words


def _store_cursor_snapshot(
    *,
    post_gen: str,
    sig: str,
    db_key: str,
    offset: int,
    ids: tuple[int, ...],
    truncated: bool,
    words: list[str],
) -> str:
    token = secrets.token_hex(6)
    with _SNAPSHOT_LOCK:
        _CURSOR_SNAPSHOTS[token] = (post_gen, sig, db_key, ids, truncated, list(words))
        _CURSOR_SNAPSHOTS.move_to_end(token)
        while len(_CURSOR_SNAPSHOTS) > _MAX_CURSOR_SNAPSHOTS:
            _CURSOR_SNAPSHOTS.popitem(last=False)
    return f"{post_gen}.{sig}.s.{offset}.{token}"


def _read_snapshot_page(
    db: sqlite3.Connection,
    request: Search,
    *,
    mode: SearchMode,
    started: float,
) -> dict[str, Any] | None:
    """Resolve a self-persist continuation cursor, raising StaleCursor on any external change."""
    raw = request.cursor
    if raw is None or ".s." not in raw:
        return None
    parts = raw.split(".")
    if len(parts) != 5 or parts[2] != "s" or not re.fullmatch(r"[0-9]{1,3}", parts[3]):
        raise StaleCursor("stale-cursor")
    expected_gen, expected_sig, _, offset_str, token = parts
    current_gen = str(db.execute("SELECT generation FROM state").fetchone()[0])
    sig = _request_signature(request)
    if current_gen != expected_gen or sig != expected_sig:
        raise StaleCursor("stale-cursor")
    offset = int(offset_str)
    if offset < 1 or offset >= WINDOW or offset % request.limit:
        raise StaleCursor("stale-cursor")
    with _SNAPSHOT_LOCK:
        entry = _CURSOR_SNAPSHOTS.get(token)
    if entry is None:
        raise StaleCursor("stale-cursor")
    snap_gen, snap_sig, snap_db, ids, orig_truncated, words = entry
    if snap_gen != current_gen or snap_sig != sig or snap_db != _db_identity(db):
        raise StaleCursor("stale-cursor")
    page_ids = ids[offset : offset + request.limit]
    items: list[dict[str, Any]] = []
    for doc_id in page_ids:
        row = document(db, doc_id, words)
        if row is not None:
            if not words:
                row["matched_by"] = ["topic"]
            items.append(row)
    next_offset = offset + request.limit
    has_more = next_offset < len(ids)
    next_cursor = (
        f"{expected_gen}.{sig}.s.{next_offset}.{token}"
        if (has_more and next_offset < WINDOW)
        else None
    )
    return {
        "mode": mode,
        "index_version": current_gen,
        "retrievers": ["fts5-snapshot" if words else "topic"],
        "degraded": [],
        "items": items,
        "related": [],
        "next_cursor": next_cursor,
        "truncated": bool(orig_truncated and next_offset >= WINDOW),
        "timing_ms": {
            "retrieval": 0.0,
            "total": round((time.monotonic() - started) * 1000.0, 3),
        },
    }


_CYRILLIC_RE = re.compile(r"[\u0400-\u04ff]")
_HAN_RE = re.compile(r"[\u4e00-\u9fff]")
_ARABIC_SCRIPT_RE = re.compile(r"[\u0600-\u06ff]")
_PERSIAN_CHARS = frozenset("پچژگکی")
_ARABIC_CHARS = frozenset("ةىأإيك")
_PERSIAN_WORDS = frozenset(
    {"است", "در", "از", "که", "با", "برای", "را", "این", "بود", "شود", "چیست", "چه", "مریم"}
)
_ARABIC_WORDS = frozenset({"في", "من", "على", "إلى", "هذا", "التي", "الذي", "عن", "ما", "هل"})
_TURKISH_CHARS = frozenset("ğşıöüçİĞŞÖÜÇ")
_GERMAN_CHARS = frozenset("äöüßÄÖÜ")
_FRENCH_WORDS = frozenset({"le", "la", "les", "de", "des", "une", "est", "pour", "avec"})
_SPANISH_WORDS = frozenset({"el", "la", "los", "las", "una", "del", "para", "con", "que"})
_TIME_WORDS = frozenset(
    {
        "today",
        "latest",
        "recent",
        "news",
        "price",
        "2025",
        "2026",
        "now",
        "امروز",
        "جدید",
        "تازه",
        "اخیر",
        "خبر",
        "قیمت",
        "اکنون",
    }
)


@dataclass(frozen=True)
class QualityThresholds:
    min_results: int = 2
    min_term_coverage: float = 0.65
    min_title_relevance: float = 0.30
    min_composite_score: float = 0.55
    max_duplicate_ratio: float = 0.50
    min_content_availability: float = 0.25


@dataclass(frozen=True)
class QualityReport:
    result_count: int
    query_term_coverage: float
    exact_match: bool
    title_relevance: float
    source_diversity: float
    freshness: float
    language_compatibility: float
    duplicate_ratio: float
    content_availability: float
    score: float
    sufficient: bool
    reasons: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["reasons"] = list(self.reasons)
        return data


def detect_query_language(query: str) -> str:
    """Deterministic lightweight query language detector covering 9 initial languages."""
    if _HAN_RE.search(query):
        return "zh"
    if _CYRILLIC_RE.search(query):
        return "ru"
    if _ARABIC_SCRIPT_RE.search(query):
        words = set(re.findall(r"[\u0600-\u06ff]+", query))
        fa_hits = sum(query.count(c) for c in _PERSIAN_CHARS) + len(words & _PERSIAN_WORDS) * 3
        ar_hits = sum(query.count(c) for c in _ARABIC_CHARS) + len(words & _ARABIC_WORDS) * 3
        return "ar" if ar_hits > fa_hits else "fa"
    low = query.casefold()
    if any(ch in query for ch in _TURKISH_CHARS) and any(c in "ğşıİĞŞ" for c in query):
        return "tr"
    if any(ch in query for ch in _GERMAN_CHARS) and "ß" in query:
        return "de"
    tokens = set(re.findall(r"[a-z]+", low))
    if len(tokens & _FRENCH_WORDS) >= 2:
        return "fr"
    if len(tokens & _SPANISH_WORDS) >= 2:
        return "es"
    if tokens:
        return "en"
    return "und"


def detect_intent(query: str, *, has_topic_filter: bool = False) -> str:
    """Classify query intent to guide ranking freshness and online escalation."""
    q = query.strip()
    if not q and has_topic_filter:
        return "topic_browse"
    doi = q.lower().removeprefix("https://doi.org/")
    if DOI.fullmatch(doi):
        return "doi"
    if '"' in q or "«" in q:
        return "quoted"
    tokens = set(normalize(q).split())
    if tokens & _TIME_WORDS:
        return "time_sensitive"
    if q.endswith(("?", "؟")):
        return "question"
    if 1 <= len(tokens) <= 3:
        return "entity_or_navigational"
    return "informational"


def estimate_quality(
    query: str,
    items: list[dict[str, Any]],
    *,
    query_lang: str,
    intent: str,
    thresholds: QualityThresholds = QualityThresholds(),
    now_ts: float | None = None,
) -> QualityReport:
    """Evaluate result quality across all 8 signals (never by count alone)."""
    if not items:
        return QualityReport(
            result_count=0,
            query_term_coverage=0.0,
            exact_match=False,
            title_relevance=0.0,
            source_diversity=0.0,
            freshness=0.0,
            language_compatibility=0.0,
            duplicate_ratio=0.0,
            content_availability=0.0,
            score=0.0,
            sufficient=False,
            reasons=("no-results",),
        )

    ts = datetime.now(tz=UTC).timestamp() if now_ts is None else float(now_ts)
    norm_q = normalize(query)
    q_terms = set(norm_q.split())
    top = items[:10]
    n = len(top)

    coverages: list[float] = []
    title_hits: list[float] = []
    origins: set[str] = set()
    digests: set[str] = set()
    dup_count = 0
    fresh_vals: list[float] = []
    lang_ok = 0
    content_ok = 0
    exact = False

    for item in top:
        title = str(item.get("title", ""))
        body = str(item.get("snippet") or item.get("text") or "")
        nt = normalize(title)
        nb = normalize(f"{title} {body}")
        tokens = set(nb.split())
        title_tokens = set(nt.split())
        if norm_q and (nt == norm_q or (intent == "doi" and item.get("doi"))):
            exact = True
        if q_terms:
            coverages.append(len(q_terms & tokens) / len(q_terms))
            title_hits.append(len(q_terms & title_tokens) / len(q_terms))
        else:
            coverages.append(1.0)
            title_hits.append(1.0)
        url = str(item.get("source_url") or item.get("url") or "")
        try:
            if url:
                origins.add(origin_of(url))
        except ValueError:
            pass
        dig = content_digest(f"{title}\n{body}")
        if dig in digests:
            dup_count += 1
        else:
            digests.add(dig)
        raw_date = item.get("published_at") or item.get("fetched_at")
        if raw_date:
            try:
                dt = datetime.fromisoformat(str(raw_date).replace("Z", "+00:00"))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=UTC)
                age_days = max(0.0, (ts - dt.timestamp()) / 86400.0)
                fresh_vals.append(1.0 / (1.0 + age_days / 180.0))
            except ValueError:
                fresh_vals.append(0.2)
        else:
            fresh_vals.append(0.2)
        if query_lang == "und" or str(item.get("lang", "")).casefold() == query_lang:
            lang_ok += 1
        if str(item.get("content_level", "metadata")) in ("abstract", "full_text"):
            content_ok += 1

    term_cov = sum(coverages) / n
    title_rel = sum(title_hits) / n
    src_div = min(1.0, len(origins) / min(n, 3)) if n else 0.0
    freshness = sum(fresh_vals) / n
    lang_compat = lang_ok / n
    dup_ratio = dup_count / n
    content_avail = content_ok / n

    score = (
        0.25 * term_cov
        + 0.15 * (1.0 if exact else 0.0)
        + 0.20 * title_rel
        + 0.10 * src_div
        + 0.10 * freshness
        + 0.10 * lang_compat
        + 0.10 * content_avail
        - 0.20 * dup_ratio
    )
    score = max(0.0, min(1.0, score))

    reasons: list[str] = []
    if n < thresholds.min_results and not exact:
        reasons.append("few-results")
    if term_cov < thresholds.min_term_coverage and not exact:
        reasons.append("low-term-coverage")
    if title_rel < thresholds.min_title_relevance and not exact:
        reasons.append("low-title-relevance")
    if dup_ratio > thresholds.max_duplicate_ratio:
        reasons.append("high-duplicate-ratio")
    if content_avail < thresholds.min_content_availability:
        reasons.append("low-content-availability")
    if intent == "time_sensitive" and freshness < 0.5:
        reasons.append("stale-for-time-sensitive")
    if score < thresholds.min_composite_score and not exact:
        reasons.append("low-quality-score")

    sufficient = len(reasons) == 0
    return QualityReport(
        result_count=len(items),
        query_term_coverage=round(term_cov, 4),
        exact_match=exact,
        title_relevance=round(title_rel, 4),
        source_diversity=round(src_div, 4),
        freshness=round(freshness, 4),
        language_compatibility=round(lang_compat, 4),
        duplicate_ratio=round(dup_ratio, 4),
        content_availability=round(content_avail, 4),
        score=round(score, 4),
        sufficient=sufficient,
        reasons=tuple(reasons),
    )


def _deduplicate_items(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    seen_urls: set[str] = set()
    seen_digests: set[str] = set()
    out: list[dict[str, Any]] = []
    for item in items:
        raw_url = str(item.get("source_url") or item.get("url") or "")
        canon_url = raw_url
        if raw_url:
            try:
                canon_url = canonical(raw_url)
            except ValueError:
                pass
        if canon_url and canon_url in seen_urls:
            continue
        title = str(item.get("title", ""))
        body = str(item.get("snippet") or item.get("text") or "")
        dig = content_digest(f"{title}\n{body}")
        if body and dig in seen_digests:
            continue
        if canon_url:
            seen_urls.add(canon_url)
        if body:
            seen_digests.add(dig)
        out.append(item)
    return out


def _matches_search_filters(item: dict[str, Any], request: Search) -> bool:
    """Apply language, type, offline availability and topic filters to live results."""
    if request.languages:
        allowed_langs = {lang.casefold() for lang in request.languages}
        if str(item.get("lang", "")).casefold() not in allowed_langs:
            return False
    if request.filters.type:
        if str(item.get("type", "article")) != request.filters.type:
            return False
    if request.filters.available_offline:
        # Live-only results are NOT stored in the local archive.
        if (
            item.get("origin_mode") == "live"
            or str(item.get("content_level", "metadata")) == "metadata"
        ):
            return False
    if request.filters.topic:
        target_topic = normalize(request.filters.topic)
        item_topics = {normalize(str(t)) for t in (item.get("topics") or [])}
        if target_topic not in item_topics:
            return False
    return True


def orchestrate_stream(
    db: sqlite3.Connection,
    request: Search,
    *,
    mode: SearchMode = "local",
    embedder: Embedder | None = None,
    vector_index: VectorIndex | None = None,
    providers: list[tuple[LiveSearchProvider, ProviderPolicy]] | None = None,
    runner: ResilientProviderRunner | None = None,
    budget: ProviderBudget | None = None,
    quota_db_path: Path | None = None,
    persist_storable_to: Path | None = None,
    resource_profile: ResourceProfile | None = None,
    consent: bool = False,
    online_allowed: bool = False,
    thresholds: QualityThresholds = QualityThresholds(),
    weights: RankingWeights = RankingWeights(),
    record_gaps: bool = False,
    queue_gap_consent: bool = False,
    apply_rerank: bool = False,
    now_ts: float | None = None,
) -> Iterator[tuple[str, dict[str, Any]]]:
    """Yield phased results: local immediately (zero wait), then online supplement if triggered."""
    if mode not in ("local", "online", "hybrid", "auto"):
        raise ValueError("invalid-search-mode")
    started = time.monotonic()
    norm_query = normalize(request.query)
    detected_lang = detect_query_language(request.query)
    intent = detect_intent(request.query, has_topic_filter=bool(request.filters.topic))
    ts = datetime.now(tz=UTC).timestamp() if now_ts is None else float(now_ts)

    degraded: list[str] = []
    retrievers: list[str] = []
    local_result: dict[str, Any]
    local_items: list[dict[str, Any]] = []

    # Stages 4 & 5: local retrieval (NEVER blocked by online providers; 'local' never calls net).
    snap_page = _read_snapshot_page(db, request, mode=mode, started=started)
    if snap_page is not None:
        local_result = snap_page
        local_items = list(local_result["items"])
        retrievers.extend(local_result["retrievers"])
        degraded.extend(local_result["degraded"])
    elif mode == "online":
        local_result = {
            "mode": "online",
            "index_version": str(db.execute("SELECT generation FROM state").fetchone()[0]),
            "retrievers": [],
            "degraded": [],
            "items": [],
            "related": [],
            "next_cursor": None,
            "truncated": False,
            "timing_ms": {"retrieval": 0.0, "total": 0.0},
        }
    elif mode == "hybrid" and embedder is not None and vector_index is not None:
        local_result = hybrid_retrieve(db, request, embedder=embedder, vector_index=vector_index)
        local_items = list(local_result["items"])
        retrievers.extend(local_result["retrievers"])
        degraded.extend(local_result["degraded"])
    else:
        local_result = retrieve(db, request)
        local_items = list(local_result["items"])
        retrievers.extend(local_result["retrievers"])
        degraded.extend(local_result["degraded"])
        if mode == "hybrid":
            degraded.append("semantic-unavailable")

    # Stage 6: multi-signal quality estimation.
    quality = estimate_quality(
        request.query,
        local_items,
        query_lang=detected_lang,
        intent=intent,
        thresholds=thresholds,
        now_ts=ts,
    )

    # Preserve exact pagination order when continuing a cursor; only rerank page 1.
    final_local = list(local_items)
    if apply_rerank and request.cursor is None and final_local and intent not in ("doi", "quoted"):
        final_local = rank_candidates(
            db,
            request.query,
            final_local,
            query_lang=detected_lang,
            intent=intent,
            weights=weights,
            now_ts=ts,
        )
    panel = entity_knowledge_panel(db, request.query) if request.query else {}

    local_payload: dict[str, Any] = {
        **local_result,
        "mode": mode,
        "phase": "local",
        "normalized_query": norm_query,
        "detected_language": detected_lang,
        "intent": intent,
        "quality": quality.to_dict(),
        "items": final_local,
        "knowledge_panel": panel,
        "retrievers": retrievers,
        "degraded": degraded,
        "online_triggered": False,
        "live_items": [],
        "timing_ms": {
            "retrieval": local_result["timing_ms"]["retrieval"],
            "total": round((time.monotonic() - started) * 1000.0, 3),
        },
    }
    yield "local", local_payload

    # Stage 7: decide whether online retrieval is warranted and permitted.
    # Continuing a local cursor never repeats external provider queries.
    if mode == "local" or (request.cursor is not None and mode != "online"):
        return
    need_online = mode == "online" or (mode == "auto" and not quality.sufficient)
    if not need_online:
        return
    if not online_allowed:
        degraded.append("online-disabled")
        yield "supplement", {**local_payload, "phase": "supplement", "degraded": list(degraded)}
        return
    if not consent:
        degraded.append("consent-required")
        yield "supplement", {**local_payload, "phase": "supplement", "degraded": list(degraded)}
        return
    if not providers:
        degraded.append("no-providers-configured")
        yield "supplement", {**local_payload, "phase": "supplement", "degraded": list(degraded)}
        return

    # Execute online providers cleanly (never breaks local results on timeout/failure).
    exec_runner = runner or ResilientProviderRunner()
    local_urls = {str(it.get("source_url", "")) for it in local_items if it.get("source_url")}
    pre_persist_gen = str(local_payload["index_version"])
    has_more_local = bool(local_payload.get("next_cursor"))
    pre_window: tuple[tuple[int, ...], bool, list[str]] | None = None
    self_persisted_gen: str | None = None
    external_write_during_persist = False
    online_items: list[dict[str, Any]] = []
    online_used = False
    persisted_count = 0
    for prov, policy in providers:
        try:
            res = exec_runner.execute(
                request.query,
                consent=consent,
                provider=prov,
                policy=policy,
                budget=budget,
                local_urls=local_urls,
                db=db,
                quota_db_path=quota_db_path,
                now=ts,
            )
        except Exception:
            degraded.append(f"{prov.provider_id}:live-provider-failed")
            continue
        if res["degraded"]:
            degraded.extend(f"{prov.provider_id}:{d}" for d in res["degraded"])
            continue
        if res["live_items"]:
            # Persist ONLY explicitly allowed storable items when operator opted into indexing.
            if persist_storable_to is not None and consent and policy.allow_storage:
                storable_only = [it for it in res["live_items"] if it.get("storable")]
                if storable_only:
                    if pre_window is None and has_more_local and request.cursor is None:
                        try:
                            pre_window = _capture_local_window(db, request)
                        except (sqlite3.Error, ValueError):
                            pre_window = None
                    try:
                        with database(persist_storable_to, write=True) as wdb:
                            before_gen = str(
                                wdb.execute("SELECT generation FROM state").fetchone()[0]
                            )
                            if before_gen != (self_persisted_gen or pre_persist_gen):
                                external_write_during_persist = True
                            paused = bool(get_crawler_state(wdb)["paused"])
                            can_ingest = not paused
                            if can_ingest and resource_profile is not None:
                                pressure = evaluate_resource_pressure(
                                    resource_profile, sample_system_resources(persist_storable_to)
                                )
                                can_ingest = bool(
                                    pressure["allow_ingest"] and not pressure["pause_crawl"]
                                )
                            if can_ingest:
                                saved = persist_storable_live_items(
                                    wdb,
                                    storable_only,
                                    provider_id=prov.provider_id,
                                    policy_allow_storage=policy.allow_storage,
                                    fallback_lang=detected_lang,
                                    now=ts,
                                )
                                if saved["indexed"] > 0:
                                    persisted_count += saved["indexed"]
                                    self_persisted_gen = str(
                                        wdb.execute("SELECT generation FROM state").fetchone()[0]
                                    )
                    except (sqlite3.Error, OSError, ValueError):
                        degraded.append(f"{prov.provider_id}:persist-unavailable")
            filtered_live = [it for it in res["live_items"] if _matches_search_filters(it, request)]
            if filtered_live:
                online_used = True
                retrievers.append(f"live:{prov.provider_id}")
                online_items.extend(filtered_live)

    # Stages 8, 9, 10: fusion, deduplication, final ranking and lossless pagination.
    if request.cursor is not None or (has_more_local and mode == "auto"):
        # Keep local pages strictly lossless (zero skipped/duplicated docs) while preserving cursor.
        merged_items = list(final_local)[: request.limit]
        next_cursor = local_payload.get("next_cursor")
        truncated = bool(local_payload.get("truncated", False))
        # When THIS request persisted docs with no intervening external write, bind a snapshot
        # cursor to post_gen so page 2 walks the exact pre-persist local ordering cleanly while
        # any subsequent external write still triggers 409 StaleCursor.
        if (
            self_persisted_gen is not None
            and self_persisted_gen != pre_persist_gen
            and not external_write_during_persist
            and pre_window is not None
            and request.cursor is None
            and pre_window[0]
        ):
            win_ids, win_truncated, win_words = pre_window
            if len(win_ids) > request.limit:
                next_cursor = _store_cursor_snapshot(
                    post_gen=self_persisted_gen,
                    sig=_request_signature(request),
                    db_key=_db_identity(db),
                    offset=request.limit,
                    ids=win_ids,
                    truncated=win_truncated,
                    words=win_words,
                )
    elif online_items:
        deduped_online = _deduplicate_items(online_items)
        merged_items = rank_candidates(
            db,
            request.query,
            final_local,
            query_lang=detected_lang,
            intent=intent,
            online_items=deduped_online,
            weights=weights,
            now_ts=ts,
        )
        merged_items = _deduplicate_items(merged_items)[: request.limit]
        next_cursor = None
        truncated = False
    else:
        merged_items = list(final_local)[: request.limit]
        next_cursor = local_payload.get("next_cursor")
        truncated = bool(local_payload.get("truncated", False))
    online_items = _deduplicate_items(online_items)[: request.limit]

    final_quality = estimate_quality(
        request.query,
        merged_items,
        query_lang=detected_lang,
        intent=intent,
        thresholds=thresholds,
        now_ts=ts,
    )

    # Stage 11: explicit opt-in gap queuing using a separate short writer connection.
    gap_queued = False
    if (
        record_gaps
        and queue_gap_consent
        and mode != "local"
        and not final_quality.sufficient
        and intent not in ("doi", "quoted", "topic_browse")
    ):
        try:
            terms = parse(request.query).children
        except ValueError:
            terms = ()
        if terms and len(terms) <= 4:
            topic_key = " ".join(" ".join(t.tokens) for t in terms)
            try:
                if quota_db_path is not None:
                    with database(quota_db_path, write=True) as wdb:
                        gap_queued = record_expansion_gap(
                            wdb,
                            topic_key,
                            lang=detected_lang,
                            consent=True,
                            reason=",".join(final_quality.reasons)[:64] or "insufficient",
                            now=ts,
                        )
                else:
                    gap_queued = record_expansion_gap(
                        db,
                        topic_key,
                        lang=detected_lang,
                        consent=True,
                        reason=",".join(final_quality.reasons)[:64] or "insufficient",
                        now=ts,
                    )
            except (sqlite3.Error, OSError, ValueError):
                degraded.append("gap-record-failed")

    yield (
        "supplement",
        {
            **local_payload,
            "phase": "supplement",
            "online_triggered": True,
            "online_used": online_used,
            "persisted_count": persisted_count,
            "gap_queued": gap_queued,
            "items": merged_items,
            "live_items": online_items,
            "next_cursor": next_cursor,
            "truncated": truncated,
            "quality": final_quality.to_dict(),
            "retrievers": list(dict.fromkeys(retrievers)),
            "degraded": list(dict.fromkeys(degraded)),
            "timing_ms": {
                "retrieval": local_result["timing_ms"]["retrieval"],
                "total": round((time.monotonic() - started) * 1000.0, 3),
            },
        },
    )


def orchestrate_search(db: sqlite3.Connection, request: Search, **kwargs: Any) -> dict[str, Any]:
    """Run all orchestrated stages and return the final merged response payload."""
    last: dict[str, Any] = {}
    for _, payload in orchestrate_stream(db, request, **kwargs):
        last = payload
    return last

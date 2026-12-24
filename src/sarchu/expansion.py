"""Self-expanding index pipeline turning privacy-safe gaps into vetted records (P4).

Pipeline:
  Gap signal (aggregated topic_key, NO raw user query without consent)
  -> Source discovery (registered strictly as 'unverified')
  -> Permission & license check (storable=True + license required)
  -> Extract / Validate / Deduplicate (canonical URL + content_digest)
  -> Classify (domain category & topic labels)
  -> Index (documents + document_meta)
  -> Schedule next refresh timestamp
"""

import json
import sqlite3
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .extract import content_digest
from .policy import get_crawler_state
from .providers import (
    LiveSearchProvider,
    ProviderBudget,
    ProviderPolicy,
    ResilientProviderRunner,
)
from .resources import ResourceProfile, evaluate_resource_pressure, sample_system_resources
from .sources_registry import infer_category, register_discovered_source
from .store import Document, canonical, origin_of, upsert
from .text import normalize


def _utc_iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def recover_expansion_jobs(
    db: sqlite3.Connection,
    *,
    now: float | None = None,
    stale_after_seconds: float | None = None,
) -> int:
    """Return interrupted running/paused jobs to pending without granting consent.

    When `stale_after_seconds` is set, active `running` jobs updated more recently
    than the cutoff are left untouched so recovery never hijacks another worker.
    """
    ts = time.time() if now is None else float(now)
    ts_iso = _utc_iso(ts)
    with db:
        if stale_after_seconds is None:
            cur = db.execute(
                """UPDATE expansion_jobs
                   SET status='pending', last_reason='recovered', updated_at=?
                   WHERE status IN ('running', 'paused')""",
                (ts_iso,),
            )
        else:
            cutoff_iso = _utc_iso(ts - max(0.0, float(stale_after_seconds)))
            cur = db.execute(
                """UPDATE expansion_jobs
                   SET status='pending', last_reason='recovered', updated_at=?
                   WHERE status='paused'
                      OR (status='running' AND updated_at <= ?)""",
                (ts_iso, cutoff_iso),
            )
        return cur.rowcount


def _claim_next_job(db: sqlite3.Connection, *, ts_iso: str) -> sqlite3.Row | None:
    """Atomically claim one consented pending job inside a short write transaction."""
    with db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute(
            """SELECT id, topic_key, lang FROM expansion_jobs
               WHERE status='pending' AND consented=1
               ORDER BY deficit_count DESC, id ASC LIMIT 1"""
        ).fetchone()
        if row is None:
            return None
        cur = db.execute(
            """UPDATE expansion_jobs
               SET status='running', updated_at=?
               WHERE id=? AND status='pending' AND consented=1""",
            (ts_iso, int(row["id"])),
        )
        if cur.rowcount != 1:
            return None
        return row


_LEVEL_RANK = {"metadata": 0, "abstract": 1, "full_text": 2}


def record_expansion_gap(
    db: sqlite3.Connection,
    topic_key: str,
    *,
    lang: str = "und",
    consent: bool = False,
    reason: str = "low-quality",
    now: float | None = None,
) -> bool:
    """Record a gap signal with explicit per-job consent; refuse long unconsented queries.

    An unconsented repeat ONLY increments the anonymous deficit counter: it never
    reactivates a completed/failed job and never borrows prior consent.
    """
    cleaned = normalize(topic_key)
    if not cleaned:
        return False
    tokens = cleaned.split()
    # Without explicit consent, only keep bounded 1-4 term local aggregates (never auto-sent).
    if not consent and (len(tokens) > 4 or len(cleaned) > 64):
        return False
    key = " ".join(tokens[:8])[:128]
    clean_lang = lang.strip().casefold()
    if (
        len(clean_lang) < 2
        or len(clean_lang) > 3
        or not clean_lang.isascii()
        or not clean_lang.isalpha()
    ):
        clean_lang = "und"
    ts_iso = _utc_iso(time.time() if now is None else float(now))
    consent_flag = 1 if consent else 0
    with db:
        if consent:
            db.execute(
                """INSERT INTO expansion_jobs(
                     topic_key, lang, deficit_count, status, consented, last_reason,
                     created_at, updated_at
                   ) VALUES(?, ?, 1, 'pending', 1, ?, ?, ?)
                   ON CONFLICT(topic_key) DO UPDATE SET
                     deficit_count=expansion_jobs.deficit_count+1,
                     consented=1,
                     status=CASE
                       WHEN expansion_jobs.status IN ('done', 'failed') THEN 'pending'
                       ELSE expansion_jobs.status
                     END,
                     last_reason=excluded.last_reason,
                     updated_at=excluded.updated_at""",
                (key, clean_lang, reason[:64], ts_iso, ts_iso),
            )
        else:
            db.execute(
                """INSERT INTO expansion_jobs(
                     topic_key, lang, deficit_count, status, consented, last_reason,
                     created_at, updated_at
                   ) VALUES(?, ?, 1, 'pending', ?, ?, ?, ?)
                   ON CONFLICT(topic_key) DO UPDATE SET
                     deficit_count=expansion_jobs.deficit_count+1,
                     updated_at=excluded.updated_at""",
                (key, clean_lang, consent_flag, reason[:64], ts_iso, ts_iso),
            )
    return True


def persist_storable_live_items(
    db: sqlite3.Connection,
    items: list[dict[str, Any]],
    *,
    provider_id: str,
    policy_allow_storage: bool,
    allow_full_text: bool = False,
    allow_metadata: bool = True,
    refresh_interval_seconds: float = 86400.0 * 7,
    fallback_lang: str = "en",
    now: float | None = None,
) -> dict[str, int]:
    """Persist ONLY licensed, storable live items into local documents and document_meta."""
    ts = time.time() if now is None else float(now)
    stats = {
        "indexed": 0,
        "preserved": 0,
        "skipped_license": 0,
        "duplicates": 0,
        "discovered_sources": 0,
    }
    existing_digests = {
        content_digest(str(r[0]))
        for r in db.execute("SELECT body FROM documents WHERE length(body) > 0 LIMIT 2000")
    }
    for item in items:
        try:
            url = canonical(str(item["url"]))
            origin = origin_of(url)
        except (KeyError, ValueError):
            continue
        category = infer_category(f"{item.get('title', '')} {item.get('snippet', '')}")
        lang = str(item.get("lang") or fallback_lang or "en")
        if lang == "und" or len(lang) not in (2, 3):
            lang = "en"
        if register_discovered_source(
            db,
            origin,
            category=category,
            lang=lang,
            license_hint=str(item.get("license", "")),
            discovered_from=f"expansion:{provider_id}",
        ):
            stats["discovered_sources"] += 1

        # Enforce strict storage licensing: non-storable results NEVER enter the index.
        if not item.get("storable") or not policy_allow_storage or not item.get("license"):
            stats["skipped_license"] += 1
            continue

        raw_text = str(item.get("snippet", "")).strip()
        raw_level = str(item.get("content_level", "metadata"))
        if allow_full_text and raw_level == "full_text" and raw_text:
            level = "full_text"
            text = raw_text
        elif raw_level in ("abstract", "full_text") and raw_text:
            level = "abstract"
            text = raw_text
        elif allow_metadata:
            level = "metadata"
            text = ""
        else:
            stats["skipped_license"] += 1
            continue

        if text:
            digest = content_digest(text)
            if digest in existing_digests:
                stats["duplicates"] += 1
                continue
            existing_digests.add(digest)

        topics = list(dict.fromkeys([category, *(item.get("topics") or [])]))[:24]
        with db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM tombstones WHERE url=?", (url,)).fetchone():
                stats["skipped_license"] += 1
                continue
            existing = db.execute(
                """SELECT id, title, lang, kind, level, body, license, aliases, topics,
                          fetched_at, published_at, doi
                   FROM documents WHERE url=?""",
                (url,),
            ).fetchone()
            final_title = str(item["title"])[:512]
            final_lang = lang
            final_kind = "article"
            final_level = level
            final_text = text
            final_license = str(item["license"])[:256]
            final_aliases: list[str] = []
            final_topics = topics
            final_fetched_at: str | None = _utc_iso(ts)
            final_published_at: str | None = item.get("published_at")
            final_doi: str | None = item.get("doi")
            if existing is not None:
                ex_level = str(existing["level"])
                ex_body = str(existing["body"])
                ex_aliases = json.loads(existing["aliases"]) if existing["aliases"] else []
                ex_topics = json.loads(existing["topics"]) if existing["topics"] else []
                final_aliases = list(dict.fromkeys(ex_aliases))[:32]
                final_topics = list(dict.fromkeys([*ex_topics, *topics]))[:24]
                final_kind = str(existing["kind"])
                final_lang = str(existing["lang"]) or lang
                final_published_at = existing["published_at"] or final_published_at
                final_doi = existing["doi"] or final_doi
                ex_rank = _LEVEL_RANK.get(ex_level, 0)
                in_rank = _LEVEL_RANK.get(level, 0)
                if ex_rank > in_rank or (ex_rank == in_rank and len(ex_body) >= len(text)):
                    # Never downgrade or replace richer archived text, title or license.
                    final_title = str(existing["title"])
                    final_level = ex_level
                    final_text = ex_body
                    final_license = str(existing["license"])
                    final_fetched_at = existing["fetched_at"]
                    if (
                        final_aliases == ex_aliases
                        and final_topics == ex_topics
                        and final_published_at == existing["published_at"]
                        and final_doi == existing["doi"]
                    ):
                        stats["preserved"] += 1
                        continue
            try:
                doc = Document(
                    url=url,
                    title=final_title,
                    lang=final_lang,
                    kind=final_kind,
                    content_level=final_level,  # type: ignore[arg-type]
                    license=final_license,
                    text=final_text,
                    aliases=final_aliases,
                    topics=final_topics,
                    fetched_at=final_fetched_at,
                    published_at=final_published_at,
                    doi=final_doi,
                )
            except (KeyError, ValueError):
                continue

            outcome = upsert(db, doc)
            if outcome in ("inserted", "updated"):
                row = db.execute("SELECT id FROM documents WHERE url=?", (doc.url,)).fetchone()
                if row is not None:
                    doc_id = int(row[0])
                    q_score = (
                        0.7
                        if final_level == "abstract"
                        else 0.9
                        if final_level == "full_text"
                        else 0.35
                    )
                    db.execute(
                        """INSERT INTO document_meta(
                             doc_id, author, source_name, updated_at, quality_score,
                             next_refresh_at, entity_refs
                           ) VALUES(?,?,?,?,?,?,?)
                           ON CONFLICT(doc_id) DO UPDATE SET
                             author=COALESCE(document_meta.author, excluded.author),
                             source_name=COALESCE(document_meta.source_name, excluded.source_name),
                             updated_at=excluded.updated_at,
                             quality_score=MAX(document_meta.quality_score, excluded.quality_score),
                             next_refresh_at=excluded.next_refresh_at""",
                        (
                            doc_id,
                            item.get("author"),
                            str(item.get("source_name") or provider_id)[:128],
                            _utc_iso(ts),
                            q_score,
                            ts + refresh_interval_seconds,
                            json.dumps([], ensure_ascii=False),
                        ),
                    )
                if existing is not None and final_text == str(existing["body"]):
                    stats["preserved"] += 1
                else:
                    stats["indexed"] += 1
            elif outcome == "blocked":
                stats["skipped_license"] += 1
    return stats


def run_expansion_pipeline(
    db: sqlite3.Connection,
    *,
    providers: list[tuple[LiveSearchProvider, ProviderPolicy]],
    runner: ResilientProviderRunner | None = None,
    budget: ProviderBudget | None = None,
    db_path: Path | None = None,
    profile: ResourceProfile | None = None,
    max_jobs: int = 3,
    allow_full_text: bool = False,
    allow_metadata: bool = True,
    refresh_interval_seconds: float = 86400.0 * 7,
    consent: bool = False,
    respect_crawl_pause: bool = False,
    now: float | None = None,
) -> dict[str, Any]:
    """Process ONLY consented pending expansion jobs respecting licenses and storage pressure."""
    ts = time.time() if now is None else float(now)
    empty_stats: dict[str, Any] = {
        "paused": False,
        "jobs_processed": 0,
        "indexed": 0,
        "preserved": 0,
        "skipped_license": 0,
        "skipped_consent": 0,
        "duplicates": 0,
        "discovered_sources": 0,
    }
    if not consent:
        unconsented = int(
            db.execute("SELECT count(*) FROM expansion_jobs WHERE status='pending'").fetchone()[0]
        )
        return {
            **empty_stats,
            "paused": True,
            "reason": "consent-required",
            "skipped_consent": unconsented,
        }
    if respect_crawl_pause:
        c_state = get_crawler_state(db)
        if c_state["paused"]:
            return {**empty_stats, "paused": True, "reason": str(c_state["pause_reason"])}
    if profile is not None and db_path is not None:
        pressure = evaluate_resource_pressure(profile, sample_system_resources(db_path))
        if not pressure["allow_ingest"] or pressure["pause_crawl"]:
            return {
                **empty_stats,
                "paused": True,
                "reason": ",".join(pressure["reasons"]) or "resource-pressure",
            }

    if not providers:
        return empty_stats

    exec_runner = runner or ResilientProviderRunner()
    ts_iso = _utc_iso(ts)
    unconsented_pending = int(
        db.execute(
            "SELECT count(*) FROM expansion_jobs WHERE status='pending' AND consented=0"
        ).fetchone()[0]
    )
    stats: dict[str, Any] = {**empty_stats, "skipped_consent": unconsented_pending}
    limit_jobs = max(1, max_jobs)
    while stats["jobs_processed"] < limit_jobs:
        job = _claim_next_job(db, ts_iso=ts_iso)
        if job is None:
            break
        jid = int(job["id"])
        topic_key = str(job["topic_key"])
        job_ok = False
        last_err = ""
        for prov, policy in providers:
            if not policy.enabled:
                continue
            res = exec_runner.execute(
                topic_key,
                consent=True,
                provider=prov,
                policy=policy,
                budget=budget,
                db=db,
                now=ts,
            )
            if res["degraded"]:
                last_err = ",".join(res["degraded"])
                continue
            job_ok = True
            saved = persist_storable_live_items(
                db,
                res["live_items"],
                provider_id=prov.provider_id,
                policy_allow_storage=policy.allow_storage,
                allow_full_text=allow_full_text,
                allow_metadata=allow_metadata,
                refresh_interval_seconds=refresh_interval_seconds,
                fallback_lang=str(job["lang"] or "en"),
                now=ts,
            )
            for k in (
                "indexed",
                "preserved",
                "skipped_license",
                "duplicates",
                "discovered_sources",
            ):
                stats[k] += saved[k]

        with db:
            db.execute(
                "UPDATE expansion_jobs SET status=?, consented=0, last_reason=?, updated_at=? "
                "WHERE id=? AND status='running'",
                (
                    "done" if job_ok else "failed",
                    "" if job_ok else (last_err or "no-enabled-provider")[:64],
                    _utc_iso(ts),
                    jid,
                ),
            )
        stats["jobs_processed"] += 1
    return stats

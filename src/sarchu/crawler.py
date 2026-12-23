"""Autonomous bounded crawler integrating policy, queue, fetch, extract and refresh (P3).

Single SQLite writer invariant: network fetches execute concurrently inside a bounded
thread pool controlled by asyncio Semaphore, while all database reads/writes execute
sequentially on the coordinator thread. Upserts ALWAYS commit before marking a queue
item completed/rescheduled so DB errors never silently drop unindexed pages.
"""

import asyncio
import json
import sqlite3
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .connectivity import ConnectivityManager
from .extract import (
    ExistingSignature,
    build_shingles,
    classify_duplicate,
    content_digest,
    extract_html,
    parse_robots_directives,
)
from .fetch import FetchError, FetchLimits, FetchResponse, safe_fetch
from .policy import get_crawler_state, reset_stale_in_flight
from .queue import (
    QueueItem,
    TrapPolicy,
    enqueue,
    lease_next,
    parse_rss_or_atom,
    parse_sitemap,
    reset_stale_leases,
)
from .refresh import FetchOutcome, apply_fetch_outcome, get_validators
from .resources import ResourceProfile, evaluate_resource_pressure, sample_system_resources
from .sources_registry import infer_category, register_discovered_source
from .store import Document, canonical, delete, origin_of, upsert

Fetcher = Callable[..., FetchResponse]


@dataclass(frozen=True)
class CrawlLicenseRule:
    license_label: str
    allow_full_text: bool = False
    allow_abstract: bool = True
    allow_metadata: bool = True
    abstract_max_chars: int = 1200


@dataclass(frozen=True)
class CrawlConfig:
    max_pages: int = 20
    revisit_seconds: float | None = 86400.0
    max_concurrency: int = 2
    max_discovered_links_per_page: int = 15
    discover_external_origins: bool = True
    limits: FetchLimits = FetchLimits()
    trap_policy: TrapPolicy = TrapPolicy()
    adaptive_backoff_multiplier: float = 1.5
    max_adaptive_interval_seconds: float = 300.0


def _utc_iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def recover_crawler(db: sqlite3.Connection, *, now: float | None = None) -> dict[str, int]:
    """Recover stale in-flight host flags and leased queue items after restart/crash."""
    ts = time.time() if now is None else float(now)
    in_flight = reset_stale_in_flight(db)
    leases = reset_stale_leases(db, now=ts)
    return {"reset_in_flight": in_flight, "reset_leases": leases}


def _existing_signatures(db: sqlite3.Connection, *, limit: int = 500) -> list[ExistingSignature]:
    rows = db.execute(
        "SELECT url, lang, body FROM documents ORDER BY id DESC LIMIT ?", (limit,)
    ).fetchall()
    sigs: list[ExistingSignature] = []
    for row in rows:
        body = str(row["body"])
        if not body:
            continue
        sigs.append(
            ExistingSignature(
                url=str(row["url"]),
                canonical_url=str(row["url"]),
                lang=str(row["lang"]),
                digest=content_digest(body),
                shingles=build_shingles(body),
            )
        )
    return sigs


def _bump_host_interval(
    db: sqlite3.Connection, origin: str, *, multiplier: float, cap: float
) -> None:
    with db:
        row = db.execute(
            "SELECT min_interval_seconds FROM sources WHERE origin=?", (origin,)
        ).fetchone()
        if row is None:
            return
        new_interval = min(cap, max(1.0, float(row[0]) * multiplier))
        db.execute(
            "UPDATE sources SET min_interval_seconds=? WHERE origin=?",
            (new_interval, origin),
        )


def _store_document_meta(
    db: sqlite3.Connection,
    doc_id: int,
    *,
    author: str | None,
    source_name: str,
    updated_at: str,
    quality_score: float,
    next_refresh_at: float | None,
    entity_refs: list[str] | None = None,
) -> None:
    db.execute(
        """INSERT INTO document_meta(
             doc_id, author, source_name, updated_at, quality_score, next_refresh_at, entity_refs
           ) VALUES(?,?,?,?,?,?,?)
           ON CONFLICT(doc_id) DO UPDATE SET
             author=excluded.author,
             source_name=excluded.source_name,
             updated_at=excluded.updated_at,
             quality_score=excluded.quality_score,
             next_refresh_at=excluded.next_refresh_at,
             entity_refs=excluded.entity_refs""",
        (
            doc_id,
            author[:256] if author else None,
            source_name[:128],
            updated_at,
            max(0.0, min(1.0, float(quality_score))),
            next_refresh_at,
            json.dumps(entity_refs or [], ensure_ascii=False),
        ),
    )


def _process_fetched_item(
    db: sqlite3.Connection,
    item: QueueItem,
    lease: Any,
    resp: FetchResponse | None,
    err: FetchError | None,
    *,
    now: float,
    config: CrawlConfig,
    license_rules: dict[str, CrawlLicenseRule],
    connectivity: ConnectivityManager | None,
) -> str:
    """Apply extracted content BEFORE completing the queue job; honor all HTTP statuses."""
    if err is not None:
        if connectivity is not None:
            connectivity.record_failure(item.origin, error=err.reason, now=now)
        status = err.status
        outcome = apply_fetch_outcome(
            db,
            item,
            lease,
            FetchOutcome(status=status, bytes_received=0, error=err.reason),
            now=now,
            revisit_seconds=config.revisit_seconds,
        )
        if status == 429 or (status is not None and status >= 500):
            _bump_host_interval(
                db,
                item.origin,
                multiplier=config.adaptive_backoff_multiplier,
                cap=config.max_adaptive_interval_seconds,
            )
        return outcome

    assert resp is not None
    if resp.status == 304:
        if connectivity is not None:
            connectivity.record_success(item.origin, now=now)
        return apply_fetch_outcome(
            db,
            item,
            lease,
            FetchOutcome(
                status=304,
                bytes_received=resp.compressed_bytes,
                etag=resp.etag,
                last_modified=resp.last_modified,
                x_robots_tags=resp.x_robots_tags,
            ),
            now=now,
            revisit_seconds=config.revisit_seconds,
        )

    if resp.status == 429 or resp.status >= 500:
        if connectivity is not None:
            connectivity.record_failure(item.origin, error=f"http-{resp.status}", now=now)
        _bump_host_interval(
            db,
            item.origin,
            multiplier=config.adaptive_backoff_multiplier,
            cap=config.max_adaptive_interval_seconds,
        )
        return apply_fetch_outcome(
            db,
            item,
            lease,
            FetchOutcome(
                status=resp.status,
                bytes_received=resp.compressed_bytes,
                retry_after=resp.retry_after,
            ),
            now=now,
            revisit_seconds=config.revisit_seconds,
        )

    if not (200 <= resp.status <= 299):
        if connectivity is not None and resp.status in (404, 410, 451):
            connectivity.record_success(item.origin, now=now)
        return apply_fetch_outcome(
            db,
            item,
            lease,
            FetchOutcome(
                status=resp.status,
                bytes_received=resp.compressed_bytes,
                etag=resp.etag,
                last_modified=resp.last_modified,
                x_robots_tags=resp.x_robots_tags,
            ),
            now=now,
            revisit_seconds=config.revisit_seconds,
        )

    if connectivity is not None:
        connectivity.record_success(item.origin, now=now)

    # Check publisher X-Robots-Tag before attempting extraction/storage.
    header_directives = parse_robots_directives(resp.x_robots_tags)
    if header_directives.noindex:
        return apply_fetch_outcome(
            db,
            item,
            lease,
            FetchOutcome(
                status=resp.status,
                bytes_received=resp.compressed_bytes,
                x_robots_tags=resp.x_robots_tags,
                meta_robots_noindex=True,
            ),
            now=now,
            revisit_seconds=config.revisit_seconds,
        )

    # Handle feed/sitemap items through safe XML parser.
    if item.kind in ("feed", "sitemap"):
        try:
            feed = (
                parse_sitemap(resp.body, base_url=resp.url)
                if item.kind == "sitemap"
                else parse_rss_or_atom(resp.body, base_url=resp.url)
            )
        except ValueError:
            return apply_fetch_outcome(
                db,
                item,
                lease,
                FetchOutcome(
                    status=None, bytes_received=resp.compressed_bytes, error="invalid-feed"
                ),
                now=now,
                revisit_seconds=config.revisit_seconds,
            )
        for disc in feed.items[: config.max_discovered_links_per_page * 4]:
            try:
                disc_origin = origin_of(disc.url)
            except ValueError:
                continue
            if disc_origin == item.origin:
                enqueue(
                    db,
                    disc.url,
                    kind=disc.kind,
                    depth=item.depth + 1,
                    discovered_from=resp.url,
                    now=now,
                    trap_policy=config.trap_policy,
                )
            elif config.discover_external_origins:
                register_discovered_source(db, disc_origin, discovered_from=resp.url)
        return apply_fetch_outcome(
            db,
            item,
            lease,
            FetchOutcome(
                status=resp.status,
                bytes_received=resp.compressed_bytes,
                etag=resp.etag,
                last_modified=resp.last_modified,
                x_robots_tags=resp.x_robots_tags,
            ),
            now=now,
            revisit_seconds=config.revisit_seconds,
        )

    # Extract HTML safely.
    try:
        page = extract_html(
            resp.body,
            page_url=resp.url,
            content_type=resp.content_type,
            x_robots_tags=resp.x_robots_tags,
        )
    except ValueError:
        return apply_fetch_outcome(
            db,
            item,
            lease,
            FetchOutcome(status=None, bytes_received=resp.compressed_bytes, error="extract-failed"),
            now=now,
            revisit_seconds=config.revisit_seconds,
        )

    if page.directives.noindex:
        return apply_fetch_outcome(
            db,
            item,
            lease,
            FetchOutcome(
                status=resp.status,
                bytes_received=resp.compressed_bytes,
                x_robots_tags=resp.x_robots_tags,
                meta_robots_noindex=True,
            ),
            now=now,
            revisit_seconds=config.revisit_seconds,
        )

    rule = license_rules.get(item.origin)
    if rule is None:
        rule = CrawlLicenseRule(
            license_label="source-policy-metadata",
            allow_full_text=False,
            allow_abstract=False,
            allow_metadata=True,
        )
    if not (rule.allow_full_text or rule.allow_abstract or rule.allow_metadata):
        delete(db, item.url, reason="license-denied")
        return apply_fetch_outcome(
            db,
            item,
            lease,
            FetchOutcome(status=451, bytes_received=resp.compressed_bytes),
            now=now,
            revisit_seconds=config.revisit_seconds,
        )

    if rule.allow_full_text and page.text.strip():
        level = "full_text"
        body_text = page.text
    elif rule.allow_abstract and page.text.strip():
        level = "abstract"
        body_text = page.text[: rule.abstract_max_chars]
    elif rule.allow_metadata:
        level = "metadata"
        body_text = ""
    else:
        return apply_fetch_outcome(
            db,
            item,
            lease,
            FetchOutcome(status=451, bytes_received=resp.compressed_bytes),
            now=now,
            revisit_seconds=config.revisit_seconds,
        )

    # Deduplicate exact/near reposts without suppressing same-canonical updates.
    if body_text:
        dup = classify_duplicate(page, _existing_signatures(db))
        if dup.kind in ("exact", "near"):
            return apply_fetch_outcome(
                db,
                item,
                lease,
                FetchOutcome(
                    status=resp.status,
                    bytes_received=resp.compressed_bytes,
                    etag=resp.etag,
                    last_modified=resp.last_modified,
                    x_robots_tags=resp.x_robots_tags,
                ),
                now=now,
                revisit_seconds=config.revisit_seconds,
            )

    safe_lang = page.lang if len(page.lang) in (2, 3) and page.lang.isascii() else "und"
    if safe_lang == "und":
        safe_lang = "en"
    category = infer_category(f"{page.title} {body_text[:500]}")
    try:
        doc = Document(
            url=canonical(page.canonical_url or item.url),
            title=(page.title or item.url)[:512],
            lang=safe_lang,
            kind="article",
            content_level=level,  # type: ignore[arg-type]
            license=rule.license_label,
            text=body_text,
            topics=[category] if category else [],
            fetched_at=_utc_iso(now),
            published_at=page.published_at,
        )
    except ValueError:
        return apply_fetch_outcome(
            db,
            item,
            lease,
            FetchOutcome(status=None, bytes_received=resp.compressed_bytes, error="invalid-doc"),
            now=now,
            revisit_seconds=config.revisit_seconds,
        )

    # CRITICAL: persist document, metadata and links BEFORE marking queue item done/pending.
    try:
        with db:
            outcome = upsert(db, doc)
            if outcome != "blocked":
                row = db.execute("SELECT id FROM documents WHERE url=?", (doc.url,)).fetchone()
                if row is not None:
                    doc_id = int(row[0])
                    next_refresh = (
                        now + float(config.revisit_seconds)
                        if config.revisit_seconds is not None
                        else None
                    )
                    q_score = 0.8 if level == "full_text" else 0.55 if level == "abstract" else 0.3
                    _store_document_meta(
                        db,
                        doc_id,
                        author=page.author,
                        source_name=item.origin,
                        updated_at=_utc_iso(now),
                        quality_score=q_score,
                        next_refresh_at=next_refresh,
                    )
                    db.execute("DELETE FROM document_links WHERE src_doc=?", (doc_id,))
                    internal_links: list[tuple[int, str]] = []
                    for link in page.links[: config.max_discovered_links_per_page]:
                        try:
                            l_canon = canonical(link)
                            l_origin = origin_of(l_canon)
                        except ValueError:
                            continue
                        if l_origin == item.origin:
                            internal_links.append((doc_id, l_canon))
                    if internal_links:
                        db.executemany(
                            "INSERT OR IGNORE INTO document_links(src_doc, dst_url) VALUES(?, ?)",
                            internal_links,
                        )
    except (sqlite3.Error, OSError, ValueError):
        return apply_fetch_outcome(
            db,
            item,
            lease,
            FetchOutcome(status=None, bytes_received=resp.compressed_bytes, error="ingest-failed"),
            now=now,
            revisit_seconds=config.revisit_seconds,
        )

    # Enqueue allowed same-origin links and register newly discovered external origins as unverified.
    if not page.directives.nofollow:
        for link in page.links[: config.max_discovered_links_per_page]:
            try:
                l_origin = origin_of(link)
            except ValueError:
                continue
            if l_origin == item.origin:
                enqueue(
                    db,
                    link,
                    kind="page",
                    depth=item.depth + 1,
                    discovered_from=resp.url,
                    now=now,
                    trap_policy=config.trap_policy,
                )
            elif config.discover_external_origins:
                register_discovered_source(db, l_origin, lang=safe_lang, discovered_from=resp.url)

    return apply_fetch_outcome(
        db,
        item,
        lease,
        FetchOutcome(
            status=resp.status,
            bytes_received=resp.compressed_bytes,
            etag=resp.etag,
            last_modified=resp.last_modified,
            x_robots_tags=resp.x_robots_tags,
        ),
        now=now,
        revisit_seconds=config.revisit_seconds,
    )


async def crawl_batch_async(
    db: sqlite3.Connection,
    *,
    db_path: Path | None = None,
    config: CrawlConfig = CrawlConfig(),
    license_rules: dict[str, CrawlLicenseRule] | None = None,
    fetcher: Fetcher = safe_fetch,
    profile: ResourceProfile | None = None,
    connectivity: ConnectivityManager | None = None,
    now: float | None = None,
) -> dict[str, Any]:
    """Run one bounded async crawl wave using a single SQLite writer thread."""
    ts = time.time() if now is None else float(now)
    c_state = get_crawler_state(db)
    if c_state["paused"]:
        return {"paused": True, "reason": c_state["pause_reason"], "processed": 0, "outcomes": {}}

    effective_concurrency = max(1, config.max_concurrency)
    if profile is not None and db_path is not None:
        sample = sample_system_resources(db_path)
        pressure = evaluate_resource_pressure(profile, sample)
        if pressure["pause_crawl"] or not pressure["allow_ingest"]:
            return {
                "paused": True,
                "reason": ",".join(pressure["reasons"]) or "resource-pressure",
                "processed": 0,
                "outcomes": {},
            }
        effective_concurrency = max(
            1, min(effective_concurrency, pressure["effective_crawler_concurrency"])
        )

    rules = license_rules or {}
    ua = str(c_state["user_agent"])
    sem = asyncio.Semaphore(effective_concurrency)
    outcomes: dict[str, int] = {}
    processed = 0

    async def _run_fetch(
        item: QueueItem, etag: str | None, last_mod: str | None
    ) -> tuple[FetchResponse | None, FetchError | None]:
        async with sem:
            try:
                resp = await asyncio.to_thread(
                    fetcher,
                    item.url,
                    user_agent=ua,
                    limits=config.limits,
                    if_none_match=etag,
                    if_modified_since=last_mod,
                )
                return resp, None
            except FetchError as exc:
                return None, exc
            except Exception as exc:
                return None, FetchError(type(exc).__name__)

    while processed < config.max_pages:
        batch_items: list[tuple[QueueItem, Any, str | None, str | None]] = []
        while (
            len(batch_items) < effective_concurrency
            and processed + len(batch_items) < config.max_pages
        ):
            decision, item, lease = lease_next(db, now=ts)
            if item is None or lease is None:
                _ = decision
                break
            if connectivity is not None and not connectivity.allow_request(item.origin, now=ts):
                apply_fetch_outcome(
                    db,
                    item,
                    lease,
                    FetchOutcome(status=None, error="source-offline"),
                    now=ts,
                    revisit_seconds=config.revisit_seconds,
                )
                outcomes["source-offline"] = outcomes.get("source-offline", 0) + 1
                processed += 1
                continue
            vals = get_validators(db, item.url)
            batch_items.append(
                (
                    item,
                    lease,
                    vals.get("etag") if vals else None,
                    vals.get("last_modified") if vals else None,
                )
            )
        if not batch_items:
            break

        results = await asyncio.gather(
            *(_run_fetch(item, etag, lm) for item, _, etag, lm in batch_items)
        )
        for (item, lease, _, _), (resp, err) in zip(batch_items, results, strict=True):
            status_label = _process_fetched_item(
                db,
                item,
                lease,
                resp,
                err,
                now=ts,
                config=config,
                license_rules=rules,
                connectivity=connectivity,
            )
            outcomes[status_label] = outcomes.get(status_label, 0) + 1
            processed += 1

    return {"paused": False, "processed": processed, "outcomes": outcomes}


def crawl_batch(
    db: sqlite3.Connection,
    **kwargs: Any,
) -> dict[str, Any]:
    """Synchronous convenience wrapper around crawl_batch_async."""
    return asyncio.run(crawl_batch_async(db, **kwargs))

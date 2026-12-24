"""Autonomous bounded crawler integrating policy, queue, fetch, extract and refresh (P3).

Single SQLite writer invariant: network fetches execute concurrently inside a bounded
thread pool controlled by asyncio Semaphore, while all database reads/writes execute
sequentially on the coordinator thread. Upserts ALWAYS commit before marking a queue
item completed/rescheduled so DB errors never silently drop unindexed pages.
"""

import asyncio
import json
import math
import sqlite3
import sys
import threading
import time
from collections import OrderedDict, defaultdict
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .connectivity import ConnectivityManager
from .extract import (
    DuplicateMatch,
    ExistingSignature,
    ExtractedPage,
    build_shingles,
    content_digest,
    extract_html,
    jaccard_similarity,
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


_SigKey = tuple[int, int, str]  # (doc_id, revision, row_digest)


def _bitmap_bits(count: int) -> int:
    return 65536 if count > 4096 else 4096


def _bitmap(shingles: frozenset[int], bits: int) -> int:
    data = bytearray(bits // 8)
    for value in shingles:
        slot = value & (bits - 1)
        data[slot >> 3] |= 1 << (slot & 7)
    return int.from_bytes(data, "little")


def _could_match(a: int, b: int, na: int, nb: int, threshold: float) -> bool:
    # Each occupied slot absent on the other side proves at least one
    # non-shared shingle. Collisions only weaken this upper bound.
    overlap = min(na - (a & ~b).bit_count(), nb - (b & ~a).bit_count())
    return overlap / (na + nb - overlap) >= threshold


@dataclass(frozen=True)
class _EntryMeta:
    url: str
    canonical_url: str
    lang: str
    digest: str
    shingle_count: int
    bitmap: int


@dataclass
class _WindowIndex:
    sync_lock: threading.Lock = field(default_factory=threading.Lock)
    entries: OrderedDict[_SigKey, _EntryMeta] = field(default_factory=OrderedDict)
    by_canonical: dict[str, set[_SigKey]] = field(default_factory=lambda: defaultdict(set))
    by_lang_digest: dict[tuple[str, str], set[_SigKey]] = field(
        default_factory=lambda: defaultdict(set)
    )
    retained_shingles: OrderedDict[_SigKey, frozenset[int]] = field(default_factory=OrderedDict)
    inv: dict[tuple[str, int], set[_SigKey]] = field(default_factory=lambda: defaultdict(set))
    disk_fallback_by_lang: dict[str, set[_SigKey]] = field(default_factory=lambda: defaultdict(set))
    stored_signature_shingles: int = 0
    inverted_index_shingles: int = 0


class SignatureCache:
    """Memory-bounded, version-keyed dedup signature cache with exact shingle lookup.

    Enforces exact parity with the reference `SELECT ... ORDER BY id DESC LIMIT 500`
    window (metadata rows count toward the window). Retains multi-key sets for
    `by_canonical` and `by_lang_digest` so deleting or editing one duplicate never
    hides remaining copies. Both retained signature shingle sets and inverted-index
    postings are strictly bounded by `max_total_shingles`; oversized documents stay
    detectable via staged single-row SQLite fallback without inflating RAM.
    """

    def __init__(
        self,
        *,
        max_entries: int = 500,
        max_total_shingles: int = 250_000,
        max_indexed_shingles_per_doc: int = 4096,
        max_databases: int = 4,
    ) -> None:
        self._max_entries = max(1, int(max_entries))
        self._max_total_shingles = max(1, int(max_total_shingles))
        self._max_indexed_per_doc = max(1, int(max_indexed_shingles_per_doc))
        self._max_databases = max(1, int(max_databases))
        self._lock = threading.Lock()
        self._windows: OrderedDict[str, _WindowIndex] = OrderedDict()
        self.hits = 0
        self.misses = 0
        self.evictions = 0
        self.disk_fallback_reads = 0

    def reset(self) -> None:
        with self._lock:
            self._windows.clear()
            self.hits = 0
            self.misses = 0
            self.evictions = 0
            self.disk_fallback_reads = 0

    def stats(self) -> dict[str, int]:
        with self._lock:
            stored = sum(w.stored_signature_shingles for w in self._windows.values())
            indexed = sum(w.inverted_index_shingles for w in self._windows.values())
            fallback = sum(
                sum(len(s) for s in w.disk_fallback_by_lang.values())
                for w in self._windows.values()
            )
            return {
                "databases": len(self._windows),
                "entries": sum(len(w.entries) for w in self._windows.values()),
                "retained_docs": sum(len(w.retained_shingles) for w in self._windows.values()),
                "disk_fallback_docs": fallback,
                "bitmap_bytes": sum(
                    sys.getsizeof(m.bitmap)
                    for w in self._windows.values()
                    for m in w.entries.values()
                ),
                "stored_signature_shingles": stored,
                "inverted_index_shingles": indexed,
                "total_shingles": indexed,
                "hits": self.hits,
                "misses": self.misses,
                "evictions": self.evictions,
                "disk_fallback_reads": self.disk_fallback_reads,
            }

    @staticmethod
    def _db_key(db: sqlite3.Connection) -> str:
        for row in db.execute("PRAGMA database_list"):
            if str(row[1]) == "main":
                return str(row[2] or "")
        return ""

    def _release_shingles(self, win: _WindowIndex, key: _SigKey, lang: str) -> None:
        shingles = win.retained_shingles.pop(key, None)
        if shingles is None:
            return
        for sh in shingles:
            bucket = win.inv.get((lang, sh))
            if bucket is not None:
                bucket.discard(key)
                if not bucket:
                    del win.inv[(lang, sh)]
        win.stored_signature_shingles -= len(shingles)
        win.inverted_index_shingles -= len(shingles)
        win.disk_fallback_by_lang[lang].add(key)

    def _evict_key(self, win: _WindowIndex, key: _SigKey) -> None:
        meta = win.entries.pop(key, None)
        if meta is None:
            return
        c_bucket = win.by_canonical.get(meta.canonical_url)
        if c_bucket is not None:
            c_bucket.discard(key)
            if not c_bucket:
                del win.by_canonical[meta.canonical_url]
        ld = (meta.lang, meta.digest)
        ld_bucket = win.by_lang_digest.get(ld)
        if ld_bucket is not None:
            ld_bucket.discard(key)
            if not ld_bucket:
                del win.by_lang_digest[ld]
        shingles = win.retained_shingles.pop(key, None)
        if shingles is not None:
            for sh in shingles:
                bucket = win.inv.get((meta.lang, sh))
                if bucket is not None:
                    bucket.discard(key)
                    if not bucket:
                        del win.inv[(meta.lang, sh)]
            win.stored_signature_shingles -= len(shingles)
            win.inverted_index_shingles -= len(shingles)
        fb_bucket = win.disk_fallback_by_lang.get(meta.lang)
        if fb_bucket is not None:
            fb_bucket.discard(key)
            if not fb_bucket:
                del win.disk_fallback_by_lang[meta.lang]
        self.evictions += 1

    def _add_entry(
        self, win: _WindowIndex, key: _SigKey, meta: _EntryMeta, shingles: frozenset[int]
    ) -> None:
        win.entries[key] = meta
        win.by_canonical[meta.canonical_url].add(key)
        if meta.digest:
            win.by_lang_digest[(meta.lang, meta.digest)].add(key)
        sh_len = len(shingles)
        if not sh_len:
            return
        if sh_len > self._max_indexed_per_doc or sh_len > self._max_total_shingles:
            # Never retain oversized shingle sets in RAM; use staged SQLite fallback instead.
            win.disk_fallback_by_lang[meta.lang].add(key)
            return
        while (
            win.stored_signature_shingles + sh_len > self._max_total_shingles
            and win.retained_shingles
        ):
            oldest_key = next(iter(win.retained_shingles))
            oldest_meta = win.entries.get(oldest_key)
            if oldest_meta is not None:
                self._release_shingles(win, oldest_key, oldest_meta.lang)
            else:
                win.retained_shingles.pop(oldest_key, None)
        if win.stored_signature_shingles + sh_len <= self._max_total_shingles:
            for sh in shingles:
                win.inv[(meta.lang, sh)].add(key)
            win.retained_shingles[key] = shingles
            win.stored_signature_shingles += sh_len
            win.inverted_index_shingles += sh_len
        else:
            win.disk_fallback_by_lang[meta.lang].add(key)

    @contextmanager
    def _sync_window(self, db: sqlite3.Connection, *, limit: int) -> Iterator[_WindowIndex]:
        db_key = self._db_key(db)
        with self._lock:
            win = self._windows.get(db_key)
            if win is None:
                win = _WindowIndex()
                if db_key:  # Never share in-memory DBs by path.
                    self._windows[db_key] = win
                    while len(self._windows) > self._max_databases:
                        self._windows.popitem(last=False)
            else:
                self._windows.move_to_end(db_key)
        # Keep readers of this window from seeing partial updates. Never
        # wait for this lock while holding the global cache lock.
        with win.sync_lock:
            self._refresh(db, win, limit)
            yield win

    def _refresh(self, db: sqlite3.Connection, win: _WindowIndex, limit: int) -> None:
        eff_limit = max(1, min(int(limit), self._max_entries))
        # Preserve EXACT reference window semantics: take the newest `limit` rows FIRST
        # (including metadata rows), then skip rows without text.
        rows = db.execute(
            "SELECT id, url, lang, revision, digest, level FROM documents ORDER BY id DESC LIMIT ?",
            (eff_limit,),
        ).fetchall()

        active_keys: list[_SigKey] = []
        row_meta: dict[_SigKey, tuple[str, str]] = {}
        for row in rows:
            if str(row["level"]) == "metadata":
                continue
            key: _SigKey = (int(row["id"]), int(row["revision"]), str(row["digest"]))
            active_keys.append(key)
            row_meta[key] = (str(row["url"]), str(row["lang"]))

        with self._lock:
            active_set = set(active_keys)
            for stale_key in [k for k in win.entries if k not in active_set]:
                self._evict_key(win, stale_key)
            missing = []
            for key in active_keys:
                if key in win.entries:
                    self.hits += 1
                else:
                    missing.append(key)

        # Insert oldest first. Discard oversized sets before building the next.
        for key in reversed(missing):
            doc_id, rev, row_digest = key
            body_row = db.execute(
                "SELECT body FROM documents WHERE id=? AND revision=? AND digest=?",
                (doc_id, rev, row_digest),
            ).fetchone()
            if body_row is None:
                continue
            body = str(body_row[0])
            if not body:
                continue
            url, lang = row_meta[key]
            sh = build_shingles(body)
            meta = _EntryMeta(
                url=url,
                canonical_url=url,
                lang=lang,
                digest=content_digest(body),
                shingle_count=len(sh),
                bitmap=_bitmap(sh, _bitmap_bits(len(sh))),
            )
            with self._lock:
                self.misses += 1
                self._add_entry(win, key, meta, sh)
            del sh

    def get_signatures(
        self, db: sqlite3.Connection, *, limit: int = 500
    ) -> list[ExistingSignature]:
        with self._sync_window(db, limit=limit) as win:
            snapshot = [
                (key, meta, win.retained_shingles.get(key))
                for key, meta in reversed(win.entries.items())
            ]
        out: list[ExistingSignature] = []
        for key, meta, cached_sh in snapshot:
            if cached_sh is not None:
                sh = cached_sh
            else:
                doc_id, rev, row_digest = key
                row = db.execute(
                    "SELECT body FROM documents WHERE id=? AND revision=? AND digest=?",
                    (doc_id, rev, row_digest),
                ).fetchone()
                if row is None or not row[0]:
                    continue
                sh = build_shingles(str(row[0]))
            out.append(
                ExistingSignature(
                    url=meta.url,
                    canonical_url=meta.canonical_url,
                    lang=meta.lang,
                    digest=meta.digest,
                    shingles=sh,
                )
            )
        return out

    def classify(
        self,
        db: sqlite3.Connection,
        page: ExtractedPage,
        *,
        limit: int = 500,
        near_threshold: float = 0.80,
        min_near_tokens: int = 20,
    ) -> DuplicateMatch:
        """Match `page` against cached signatures with exact reference parity."""
        from .text import normalize

        token_count = len(normalize(page.text).split())
        la = len(page.shingles)
        best_sim = 0.0
        best_url: str | None = None
        best_id = -1
        fallback_candidates: list[tuple[_SigKey, _EntryMeta]] = []
        with self._sync_window(db, limit=limit) as win:
            canon_keys = win.by_canonical.get(page.canonical_url)
            if canon_keys:
                newest = max(canon_keys, key=lambda k: k[0])
                meta = win.entries.get(newest)
                if meta is not None:
                    return DuplicateMatch("same_canonical", meta.url, 1.0)
            if page.digest:
                exact_keys = win.by_lang_digest.get((page.lang, page.digest))
                if exact_keys:
                    newest = max(exact_keys, key=lambda k: k[0])
                    meta = win.entries.get(newest)
                    if meta is not None:
                        return DuplicateMatch("exact", meta.url, 1.0)
            if token_count < min_near_tokens or not la:
                return DuplicateMatch("unique", None, 0.0)
            # Exact pigeonhole bound: ANY subset of size p MUST share >= 1 shingle with any B
            # satisfying |A & B| / |A | B| >= near_threshold.
            probe_count = max(1, la - math.floor(near_threshold * la) + 1)
            candidates: set[_SigKey] = set()
            for idx, sh in enumerate(page.shingles):
                if idx >= probe_count:
                    break
                bucket = win.inv.get((page.lang, sh))
                if bucket:
                    candidates.update(bucket)
            for key in candidates:
                meta = win.entries.get(key)
                other_sh = win.retained_shingles.get(key)
                if meta is None or other_sh is None or meta.lang != page.lang:
                    continue
                lb = len(other_sh)
                if min(la, lb) < near_threshold * max(la, lb) - 1e-12:
                    continue
                sim = jaccard_similarity(page.shingles, other_sh)
                if sim > best_sim or (sim == best_sim and key[0] > best_id):
                    best_sim = sim
                    best_url = meta.url
                    best_id = key[0]
            # Collect only size-compatible oversized/evicted docs for transient SQLite check.
            for key in win.disk_fallback_by_lang.get(page.lang, ()):
                meta = win.entries.get(key)
                if meta is None or meta.shingle_count == 0:
                    continue
                lb = meta.shingle_count
                if min(la, lb) >= near_threshold * max(la, lb) - 1e-12:
                    fallback_candidates.append((key, meta))

        # Staged single-row SQLite fallback outside lock; never retains large sets in RAM.
        probes: dict[int, int] = {}
        for key, meta in fallback_candidates:
            bits = _bitmap_bits(meta.shingle_count)
            if bits not in probes:
                probes[bits] = _bitmap(page.shingles, bits)
            if not _could_match(probes[bits], meta.bitmap, la, meta.shingle_count, near_threshold):
                continue
            doc_id, rev, row_digest = key
            row = db.execute(
                "SELECT body FROM documents WHERE id=? AND revision=? AND digest=?",
                (doc_id, rev, row_digest),
            ).fetchone()
            if row is None or not row[0]:
                continue
            other_sh = build_shingles(str(row[0]))
            with self._lock:
                self.disk_fallback_reads += 1
            sim = jaccard_similarity(page.shingles, other_sh)
            if sim > best_sim or (sim == best_sim and key[0] > best_id):
                best_sim = sim
                best_url = meta.url
                best_id = key[0]

        if best_url is not None and best_sim >= near_threshold:
            return DuplicateMatch("near", best_url, round(best_sim, 4))
        return DuplicateMatch("unique", None, round(best_sim, 4))


_DEFAULT_SIG_CACHE = SignatureCache()


def reset_signature_cache() -> None:
    """Clear the process-level crawler signature cache and telemetry counters."""
    _DEFAULT_SIG_CACHE.reset()


def signature_cache_stats() -> dict[str, int]:
    """Return current bounded signature cache usage and hit/miss counters."""
    return _DEFAULT_SIG_CACHE.stats()


def _existing_signatures(db: sqlite3.Connection, *, limit: int = 500) -> list[ExistingSignature]:
    return _DEFAULT_SIG_CACHE.get_signatures(db, limit=limit)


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
        dup = _DEFAULT_SIG_CACHE.classify(db, page, limit=500)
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

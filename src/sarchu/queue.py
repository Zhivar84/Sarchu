"""Persistent crawl queue, local RSS/Atom/Sitemap parsers and crawl-trap controls.

No network I/O occurs here. Discovery parses local bytes/strings safely (DTD and
ENTITY declarations rejected), canonicalizes and deduplicates URLs, blocks known
traps and tombstones, and leases work strictly through P04-1 source policies.
"""

import math
import posixpath
import re
import sqlite3
import xml.etree.ElementTree as ET
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Literal
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit, urlunsplit

from .policy import (
    Decision,
    Lease,
    acquire,
    get_crawler_state,
    release,
    reset_stale_in_flight,
)
from .store import canonical, origin_of

MAX_FEED_BYTES = 2 * 1024 * 1024
MAX_URL_LENGTH = 2048
_EXTRA_TRACKING_KEYS = frozenset(
    {
        "mc_cid",
        "mc_eid",
        "ref",
        "ref_src",
        "igshid",
        "yclid",
        "gbraid",
        "wbraid",
        "msclkid",
        "_ga",
        "_gl",
        "srsltid",
    }
)
DEFAULT_BLOCKED_PARAMS = frozenset(
    {
        "sessionid",
        "phpsessid",
        "jsessionid",
        "sid",
        "sort",
        "order",
        "filter",
        "facet",
        "calendar",
        "month",
        "year",
        "day",
        "date",
        "from",
        "to",
        "print",
        "share",
        "replytocom",
    }
)
_UNSAFE_XML_RE = re.compile(r"<!\s*(?:doctype|entity)\b", re.I)
_DATE_ONLY_PATH_RE = re.compile(r"^/(?:19|20)\d{2}/(?:0[1-9]|1[0-2])/(?:0[1-9]|[12]\d|3[01])/?$")
_CALENDAR_SEGMENTS = frozenset({"calendar", "cal"})

QueueKind = Literal["page", "feed", "sitemap"]


@dataclass(frozen=True)
class TrapPolicy:
    max_depth: int = 4
    max_url_length: int = 1024
    max_path_segments: int = 12
    max_repeated_segment: int = 3
    max_query_params: int = 4
    max_urls_per_origin: int = 500
    blocked_params: frozenset[str] = DEFAULT_BLOCKED_PARAMS


@dataclass(frozen=True)
class DiscoveredURL:
    url: str
    kind: QueueKind = "page"
    title: str | None = None
    published_at: str | None = None


@dataclass(frozen=True)
class FeedResult:
    kind: Literal["rss", "atom", "urlset", "sitemapindex"]
    items: tuple[DiscoveredURL, ...]
    skipped: int


@dataclass(frozen=True)
class EnqueueResult:
    accepted: bool
    reason: str
    url: str | None = None


@dataclass(frozen=True)
class QueueItem:
    url: str
    origin: str
    kind: QueueKind
    depth: int
    priority: int
    attempts: int
    max_attempts: int
    discovered_from: str | None


def _check_now(now: float) -> float:
    if isinstance(now, bool) or not isinstance(now, (int, float)) or not math.isfinite(now):
        raise ValueError("invalid-clock")
    if now < 0:
        raise ValueError("invalid-clock")
    return float(now)


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1].casefold()


def normalize_crawl_url(url: str) -> str:
    """Canonicalize HTTP(S) URL for deduplication while keeping content query params."""
    base = canonical(url)
    if len(base) > MAX_URL_LENGTH:
        raise ValueError("URL too long")
    parsed = urlsplit(base)
    raw_path = parsed.path or "/"
    trailing_slash = raw_path.endswith("/") and raw_path != "/"
    norm_path = posixpath.normpath(raw_path)
    if not norm_path.startswith("/"):
        norm_path = "/" + norm_path
    if trailing_slash and not norm_path.endswith("/"):
        norm_path += "/"
    params = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=False)
        if k.casefold() not in _EXTRA_TRACKING_KEYS
    ]
    params.sort()
    result = urlunsplit((parsed.scheme, parsed.netloc, norm_path, urlencode(params), ""))
    if len(result) > MAX_URL_LENGTH:
        raise ValueError("URL too long")
    return result


def check_trap(url: str, *, depth: int, policy: TrapPolicy = TrapPolicy()) -> str | None:
    """Return a trap reason if URL looks like an infinite/faceted/calendar loop."""
    if depth < 0 or depth > policy.max_depth:
        return "max-depth"
    if len(url) > policy.max_url_length:
        return "url-too-long"
    parsed = urlsplit(url)
    segments = [seg for seg in parsed.path.split("/") if seg]
    if len(segments) > policy.max_path_segments:
        return "path-too-deep"
    lowered = [seg.casefold() for seg in segments]
    if any(seg in _CALENDAR_SEGMENTS for seg in lowered):
        return "calendar-path"
    if _DATE_ONLY_PATH_RE.fullmatch(parsed.path):
        return "calendar-path"
    counts = Counter(lowered)
    if counts and counts.most_common(1)[0][1] >= policy.max_repeated_segment:
        return "repeated-segment"
    pairs = parse_qsl(parsed.query, keep_blank_values=True)
    if len(pairs) > policy.max_query_params:
        return "too-many-params"
    key_counts = Counter(k.casefold() for k, _ in pairs)
    if any(count >= 2 for count in key_counts.values()):
        return "duplicate-param"
    if any(k in policy.blocked_params for k in key_counts):
        return "trap-param"
    return None


def _parse_xml_safe(raw: bytes | str) -> ET.Element:
    data = raw.encode("utf-8") if isinstance(raw, str) else raw
    if len(data) > MAX_FEED_BYTES:
        raise ValueError("feed-too-large")
    text = data.decode("utf-8-sig")
    if "\0" in text or _UNSAFE_XML_RE.search(text):
        raise ValueError("unsafe-xml")
    try:
        return ET.fromstring(text)
    except ET.ParseError as exc:
        raise ValueError("invalid-xml") from exc


def _resolve_link(raw_link: str, base_url: str) -> str | None:
    candidate = raw_link.strip()
    if not candidate:
        return None
    try:
        joined = urljoin(canonical(base_url), candidate)
        return normalize_crawl_url(joined)
    except ValueError:
        return None


def _child_text(node: ET.Element, *names: str) -> str | None:
    targets = set(names)
    for child in node:
        if _local(child.tag) in targets and child.text and child.text.strip():
            return child.text.strip()
    return None


def parse_rss_or_atom(raw: bytes | str, *, base_url: str, max_items: int = 500) -> FeedResult:
    """Parse RSS 1.0/2.0 or Atom locally with DTD/ENTITY disabled."""
    if max_items < 1:
        raise ValueError("invalid-limit")
    root = _parse_xml_safe(raw)
    root_name = _local(root.tag)
    if root_name in ("rss", "rdf"):
        feed_kind: Literal["rss", "atom"] = "rss"
        entries = [el for el in root.iter() if _local(el.tag) == "item"]
    elif root_name == "feed":
        feed_kind = "atom"
        entries = [el for el in root if _local(el.tag) == "entry"]
    else:
        raise ValueError("unsupported-feed")

    seen: set[str] = set()
    items: list[DiscoveredURL] = []
    skipped = 0
    for entry in entries:
        if len(items) >= max_items:
            skipped += 1
            continue
        link_val: str | None = None
        if feed_kind == "rss":
            link_val = _child_text(entry, "link")
        else:
            fallback: str | None = None
            for child in entry:
                if _local(child.tag) != "link":
                    continue
                href = child.attrib.get("href")
                if not href:
                    continue
                rel = child.attrib.get("rel", "alternate").casefold()
                if rel == "alternate":
                    link_val = href
                    break
                if rel not in ("enclosure", "self", "via", "replies") and fallback is None:
                    fallback = href
            if link_val is None:
                link_val = fallback
        resolved = _resolve_link(link_val, base_url) if link_val else None
        if resolved is None:
            skipped += 1
            continue
        if resolved in seen:
            continue
        seen.add(resolved)
        title = _child_text(entry, "title")
        published = _child_text(entry, "pubdate", "published", "updated")
        items.append(DiscoveredURL(url=resolved, kind="page", title=title, published_at=published))
    return FeedResult(kind=feed_kind, items=tuple(items), skipped=skipped)


def parse_sitemap(raw: bytes | str, *, base_url: str, max_urls: int = 5000) -> FeedResult:
    """Parse XML urlset or sitemapindex locally with DTD/ENTITY disabled."""
    if max_urls < 1:
        raise ValueError("invalid-limit")
    root = _parse_xml_safe(raw)
    root_name = _local(root.tag)
    if root_name == "urlset":
        kind: Literal["urlset", "sitemapindex"] = "urlset"
        entry_name = "url"
        item_kind: QueueKind = "page"
    elif root_name == "sitemapindex":
        kind = "sitemapindex"
        entry_name = "sitemap"
        item_kind = "sitemap"
    else:
        raise ValueError("unsupported-sitemap")

    seen: set[str] = set()
    items: list[DiscoveredURL] = []
    skipped = 0
    for node in root:
        if _local(node.tag) != entry_name:
            continue
        if len(items) >= max_urls:
            skipped += 1
            continue
        loc = _child_text(node, "loc")
        resolved = _resolve_link(loc, base_url) if loc else None
        if resolved is None:
            skipped += 1
            continue
        if resolved in seen:
            continue
        seen.add(resolved)
        lastmod = _child_text(node, "lastmod")
        items.append(DiscoveredURL(url=resolved, kind=item_kind, published_at=lastmod))
    return FeedResult(kind=kind, items=tuple(items), skipped=skipped)


def enqueue(
    db: sqlite3.Connection,
    url: str,
    *,
    kind: QueueKind = "page",
    depth: int = 0,
    priority: int = 0,
    max_attempts: int = 3,
    discovered_from: str | None = None,
    now: float,
    trap_policy: TrapPolicy = TrapPolicy(),
) -> EnqueueResult:
    """Validate, deduplicate and insert a URL for an existing source into crawl_queue."""
    ts = _check_now(now)
    if kind not in ("page", "feed", "sitemap"):
        raise ValueError("invalid-kind")
    if (
        isinstance(priority, bool)
        or not isinstance(priority, int)
        or isinstance(max_attempts, bool)
        or not isinstance(max_attempts, int)
        or not (1 <= max_attempts <= 5)
    ):
        raise ValueError("invalid-queue-options")
    try:
        raw_canonical = canonical(url)
        norm_url = normalize_crawl_url(url)
        origin = origin_of(norm_url)
    except ValueError:
        return EnqueueResult(False, "invalid-url")

    norm_from: str | None = None
    if discovered_from is not None:
        try:
            norm_from = normalize_crawl_url(discovered_from)
        except ValueError:
            return EnqueueResult(False, "invalid-discovered-from")

    trap = check_trap(norm_url, depth=depth, policy=trap_policy)
    if trap is not None:
        return EnqueueResult(False, f"trap:{trap}", url=norm_url)

    with db:
        db.execute("BEGIN IMMEDIATE")
        if not db.execute("SELECT 1 FROM sources WHERE origin=?", (origin,)).fetchone():
            return EnqueueResult(False, "unknown-source", url=norm_url)
        if db.execute(
            "SELECT 1 FROM tombstones WHERE url IN (?, ?)",
            (raw_canonical, norm_url),
        ).fetchone():
            return EnqueueResult(False, "tombstoned", url=norm_url)
        if db.execute("SELECT 1 FROM crawl_queue WHERE url=?", (norm_url,)).fetchone():
            return EnqueueResult(False, "duplicate", url=norm_url)
        queued_count = db.execute(
            "SELECT count(*) FROM crawl_queue WHERE origin=?",
            (origin,),
        ).fetchone()[0]
        if queued_count >= trap_policy.max_urls_per_origin:
            return EnqueueResult(False, "origin-queue-full", url=norm_url)
        db.execute(
            """INSERT INTO crawl_queue(
                 url, origin, kind, depth, priority, status, attempts, max_attempts,
                 next_attempt_at, discovered_from, discovered_at, updated_at
               ) VALUES(?,?,?,?,?,'pending',0,?,?,?,?,?)""",
            (
                norm_url,
                origin,
                kind,
                depth,
                priority,
                max_attempts,
                ts,
                norm_from,
                ts,
                ts,
            ),
        )
    return EnqueueResult(True, "queued", url=norm_url)


def enqueue_discovered(
    db: sqlite3.Connection,
    items: Iterable[DiscoveredURL],
    *,
    discovered_from: str,
    depth: int,
    now: float,
    same_origin_only: bool = True,
    trap_policy: TrapPolicy = TrapPolicy(),
) -> dict:
    """Enqueue parsed feed/sitemap items with optional same-origin restriction."""
    parent_origin = origin_of(discovered_from)
    summary: dict = {"queued": 0, "duplicates": 0, "rejected": 0, "reasons": {}}
    reasons: Counter[str] = Counter()
    for item in items:
        try:
            item_origin = origin_of(item.url)
        except ValueError:
            summary["rejected"] += 1
            reasons["invalid-url"] += 1
            continue
        if same_origin_only and item_origin != parent_origin:
            summary["rejected"] += 1
            reasons["cross-origin"] += 1
            continue
        res = enqueue(
            db,
            item.url,
            kind=item.kind,
            depth=depth,
            discovered_from=discovered_from,
            now=now,
            trap_policy=trap_policy,
        )
        if res.accepted:
            summary["queued"] += 1
        elif res.reason == "duplicate":
            summary["duplicates"] += 1
        else:
            summary["rejected"] += 1
            reasons[res.reason] += 1
    summary["reasons"] = dict(reasons)
    return summary


def lease_next(
    db: sqlite3.Connection, *, now: float
) -> tuple[Decision, QueueItem | None, Lease | None]:
    """Select the next eligible URL across hosts without head-of-line blocking."""
    ts = _check_now(now)
    state = get_crawler_state(db)
    if state["paused"]:
        return Decision(False, "global-paused"), None, None

    candidates = db.execute(
        """WITH ranked AS (
             SELECT q.url, q.origin, q.kind, q.depth, q.priority, q.attempts,
                    q.max_attempts, q.discovered_from,
                    ROW_NUMBER() OVER (
                      PARTITION BY q.origin
                      ORDER BY q.priority DESC, q.discovered_at ASC, q.url ASC
                    ) AS rn
             FROM crawl_queue q
             JOIN sources s ON s.origin=q.origin
             WHERE q.status='pending'
               AND q.next_attempt_at<=?
               AND s.allow_crawl=1
               AND s.license_decision='approved'
               AND s.paused=0
               AND s.in_flight=0
               AND s.next_allowed_at<=?
           )
           SELECT url, origin, kind, depth, priority, attempts, max_attempts, discovered_from
           FROM ranked WHERE rn=1
           ORDER BY priority DESC, url ASC
           LIMIT 16""",
        (ts, ts),
    ).fetchall()

    if not candidates:
        has_pending = db.execute(
            "SELECT 1 FROM crawl_queue WHERE status='pending' LIMIT 1"
        ).fetchone()
        return Decision(False, "no-eligible-item" if has_pending else "queue-empty"), None, None

    last_decision = Decision(False, "queue-empty")
    for row in candidates:
        decision, lease = acquire(db, row["url"], now=ts)
        last_decision = decision
        if not decision.allowed or lease is None:
            if decision.reason == "robots-disallowed":
                with db:
                    db.execute(
                        """UPDATE crawl_queue
                           SET status='skipped', last_error=?, updated_at=?
                           WHERE url=? AND status='pending'""",
                        (decision.reason, ts, row["url"]),
                    )
            continue
        with db:
            cur = db.execute(
                """UPDATE crawl_queue
                   SET status='leased', attempts=attempts+1, updated_at=?
                   WHERE url=? AND status='pending'""",
                (ts, row["url"]),
            )
            if cur.rowcount != 1:
                release(db, lease, bytes_received=0, now=ts)
                continue
        item = QueueItem(
            url=row["url"],
            origin=row["origin"],
            kind=row["kind"],
            depth=row["depth"],
            priority=row["priority"],
            attempts=row["attempts"] + 1,
            max_attempts=row["max_attempts"],
            discovered_from=row["discovered_from"],
        )
        return decision, item, lease
    return last_decision, None, None


def complete(
    db: sqlite3.Connection,
    item: QueueItem,
    lease: Lease,
    *,
    bytes_received: int,
    now: float,
    retry_after: float | None = None,
) -> None:
    ts = _check_now(now)
    release(db, lease, bytes_received=bytes_received, now=ts, retry_after=retry_after)
    with db:
        cur = db.execute(
            """UPDATE crawl_queue SET status='done', last_error='', updated_at=?
               WHERE url=? AND status='leased'""",
            (ts, item.url),
        )
        if cur.rowcount != 1:
            raise ValueError("queue-item-not-leased")


def fail(
    db: sqlite3.Connection,
    item: QueueItem,
    lease: Lease,
    *,
    error: str,
    bytes_received: int = 0,
    now: float,
    permanent: bool = False,
    retry_after: float | None = None,
    jitter_seconds: float = 0.0,
) -> str:
    ts = _check_now(now)
    if "\0" in error or len(error) > 256:
        raise ValueError("invalid-error")
    if (
        isinstance(jitter_seconds, bool)
        or not isinstance(jitter_seconds, (int, float))
        or not math.isfinite(jitter_seconds)
        or jitter_seconds < 0
    ):
        raise ValueError("invalid-jitter")
    release(db, lease, bytes_received=bytes_received, now=ts, retry_after=retry_after)
    if permanent or item.attempts >= item.max_attempts:
        new_status = "failed"
        next_at = ts
    else:
        backoff = 30.0 * (2 ** (item.attempts - 1))
        delay = max(float(retry_after or 0.0), backoff) + float(jitter_seconds)
        new_status = "pending"
        next_at = ts + delay
    with db:
        cur = db.execute(
            """UPDATE crawl_queue
               SET status=?, next_attempt_at=?, last_error=?, updated_at=?
               WHERE url=? AND status='leased'""",
            (new_status, next_at, error.strip(), ts, item.url),
        )
        if cur.rowcount != 1:
            raise ValueError("queue-item-not-leased")
    return new_status


def skip(db: sqlite3.Connection, url: str, *, reason: str, now: float) -> None:
    ts = _check_now(now)
    if "\0" in reason or len(reason) > 256:
        raise ValueError("invalid-reason")
    norm_url = normalize_crawl_url(url)
    with db:
        cur = db.execute(
            "UPDATE crawl_queue SET status='skipped', last_error=?, updated_at=? WHERE url=?",
            (reason.strip(), ts, norm_url),
        )
        if cur.rowcount == 0:
            raise ValueError("unknown-queue-url")


def reset_stale_leases(db: sqlite3.Connection, *, now: float) -> int:
    """Return interrupted leased rows to pending and clear stale in-flight flags."""
    ts = _check_now(now)
    reset_stale_in_flight(db)
    with db:
        cur = db.execute(
            """UPDATE crawl_queue SET status='pending', updated_at=?
               WHERE status='leased'""",
            (ts,),
        )
        return cur.rowcount


def queue_stats(db: sqlite3.Connection, *, origin: str | None = None) -> dict[str, int]:
    counts = {k: 0 for k in ("pending", "leased", "done", "failed", "skipped")}
    if origin is None:
        rows = db.execute("SELECT status, count(*) FROM crawl_queue GROUP BY status").fetchall()
    else:
        norm = origin_of(origin)
        rows = db.execute(
            "SELECT status, count(*) FROM crawl_queue WHERE origin=? GROUP BY status",
            (norm,),
        ).fetchall()
    for status, total in rows:
        counts[status] = total
    counts["total"] = sum(counts.values())
    return counts

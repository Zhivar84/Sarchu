"""Freshness handling (304/404/410/429/5xx/policy changes) and idempotent outbox worker.

Operates strictly against local SQLite state with injected clocks and callbacks.
No external network requests are performed.
"""

import json
import math
import sqlite3
from collections.abc import Callable
from dataclasses import dataclass

from .extract import parse_robots_directives
from .policy import Lease, release
from .queue import QueueItem, complete, fail
from .store import canonical, delete

DEFAULT_REVISIT_SECONDS = 86400.0
DEFAULT_404_RETRY_SECONDS = 86400.0
DEFAULT_429_MIN_SECONDS = 60.0
DEFAULT_SOURCE_ERROR_THRESHOLD = 5
DEFAULT_OUTBOX_MAX_ATTEMPTS = 3


@dataclass(frozen=True)
class FetchOutcome:
    status: int | None
    bytes_received: int = 0
    etag: str | None = None
    last_modified: str | None = None
    retry_after: float | None = None
    x_robots_tags: tuple[str, ...] = ()
    meta_robots_noindex: bool = False
    error: str | None = None


@dataclass(frozen=True)
class OutboxEvent:
    seq: int
    event_key: str
    kind: str
    doc_id: int | None
    url: str | None
    version: int | None
    payload: dict
    attempts: int


def _check_now(now: float) -> float:
    if isinstance(now, bool) or not isinstance(now, (int, float)) or not math.isfinite(now):
        raise ValueError("invalid-clock")
    if now < 0:
        raise ValueError("invalid-clock")
    return float(now)


def get_validators(db: sqlite3.Connection, url: str) -> dict | None:
    canon = canonical(url)
    row = db.execute("SELECT * FROM crawl_validators WHERE url=?", (canon,)).fetchone()
    return dict(row) if row else None


def _bump_source_error(db: sqlite3.Connection, origin: str, threshold: int) -> bool:
    row = db.execute(
        """UPDATE sources SET consecutive_errors = consecutive_errors + 1
           WHERE origin=? RETURNING consecutive_errors""",
        (origin,),
    ).fetchone()
    if row and row[0] >= threshold:
        db.execute("UPDATE sources SET paused=1 WHERE origin=?", (origin,))
        return True
    return False


def _reset_source_error(db: sqlite3.Connection, origin: str) -> None:
    db.execute("UPDATE sources SET consecutive_errors=0 WHERE origin=?", (origin,))


def _reschedule_pending(
    db: sqlite3.Connection,
    item: QueueItem,
    lease: Lease,
    *,
    bytes_received: int,
    now: float,
    next_attempt_at: float,
    last_error: str,
    retry_after: float | None = None,
    reset_attempts: bool = False,
) -> None:
    release(db, lease, bytes_received=bytes_received, now=now, retry_after=retry_after)
    with db:
        attempts_expr = "0" if reset_attempts else "attempts"
        cur = db.execute(
            f"""UPDATE crawl_queue
                SET status='pending', attempts={attempts_expr}, next_attempt_at=?,
                    last_error=?, updated_at=?
                WHERE url=? AND status='leased'""",
            (next_attempt_at, last_error, now, item.url),
        )
        if cur.rowcount != 1:
            raise ValueError("queue-item-not-leased")


def _mark_skipped(
    db: sqlite3.Connection,
    item: QueueItem,
    lease: Lease,
    *,
    bytes_received: int,
    now: float,
    reason: str,
) -> None:
    release(db, lease, bytes_received=bytes_received, now=now)
    with db:
        cur = db.execute(
            """UPDATE crawl_queue SET status='skipped', last_error=?, updated_at=?
               WHERE url=? AND status='leased'""",
            (reason, now, item.url),
        )
        if cur.rowcount != 1:
            raise ValueError("queue-item-not-leased")


def apply_fetch_outcome(
    db: sqlite3.Connection,
    item: QueueItem,
    lease: Lease,
    outcome: FetchOutcome,
    *,
    now: float,
    revisit_seconds: float | None = None,
    error_threshold: int = DEFAULT_SOURCE_ERROR_THRESHOLD,
    jitter_seconds: float = 0.0,
) -> str:
    """Apply HTTP status and publisher directives deterministically to queue/source/store."""
    ts = _check_now(now)
    if error_threshold < 1:
        raise ValueError("invalid-threshold")
    if revisit_seconds is not None and (
        isinstance(revisit_seconds, bool)
        or not isinstance(revisit_seconds, (int, float))
        or not math.isfinite(revisit_seconds)
        or revisit_seconds < 0
    ):
        raise ValueError("invalid-revisit")
    canon = canonical(item.url)
    directives = parse_robots_directives(outcome.x_robots_tags)
    noindex = outcome.meta_robots_noindex or directives.noindex

    if outcome.status == 304:
        if noindex:
            with db:
                _reset_source_error(db, lease.origin)
                db.execute("DELETE FROM crawl_validators WHERE url=?", (canon,))
            delete(db, canon, reason="publisher-noindex")
            _mark_skipped(
                db,
                item,
                lease,
                bytes_received=outcome.bytes_received,
                now=ts,
                reason="publisher-noindex",
            )
            return "removed-noindex"
        wait_304 = DEFAULT_REVISIT_SECONDS if revisit_seconds is None else float(revisit_seconds)
        with db:
            db.execute(
                """INSERT INTO crawl_validators(
                     url, etag, last_modified, last_checked_at, not_found_count
                   ) VALUES(?,?,?,?,0)
                   ON CONFLICT(url) DO UPDATE SET
                     etag=COALESCE(excluded.etag, crawl_validators.etag),
                     last_modified=COALESCE(excluded.last_modified, crawl_validators.last_modified),
                     last_checked_at=excluded.last_checked_at,
                     not_found_count=0""",
                (canon, outcome.etag, outcome.last_modified, ts),
            )
            _reset_source_error(db, lease.origin)
        _reschedule_pending(
            db,
            item,
            lease,
            bytes_received=outcome.bytes_received,
            now=ts,
            next_attempt_at=ts + wait_304 + jitter_seconds,
            last_error="",
            reset_attempts=True,
        )
        return "not-modified"

    if outcome.status is not None and 200 <= outcome.status <= 299:
        if noindex:
            with db:
                _reset_source_error(db, lease.origin)
                db.execute("DELETE FROM crawl_validators WHERE url=?", (canon,))
            delete(db, canon, reason="publisher-noindex")
            _mark_skipped(
                db,
                item,
                lease,
                bytes_received=outcome.bytes_received,
                now=ts,
                reason="publisher-noindex",
            )
            return "removed-noindex"
        with db:
            _reset_source_error(db, lease.origin)
            db.execute(
                """INSERT INTO crawl_validators(
                     url, etag, last_modified, last_checked_at, not_found_count
                   ) VALUES(?,?,?,?,0)
                   ON CONFLICT(url) DO UPDATE SET
                     etag=excluded.etag,
                     last_modified=excluded.last_modified,
                     last_checked_at=excluded.last_checked_at,
                     not_found_count=0""",
                (canon, outcome.etag, outcome.last_modified, ts),
            )
        if revisit_seconds is not None:
            _reschedule_pending(
                db,
                item,
                lease,
                bytes_received=outcome.bytes_received,
                now=ts,
                next_attempt_at=ts + float(revisit_seconds) + jitter_seconds,
                last_error="",
                reset_attempts=True,
            )
            return "ok"
        complete(db, item, lease, bytes_received=outcome.bytes_received, now=ts)
        return "ok"

    if outcome.status == 410:
        with db:
            _reset_source_error(db, lease.origin)
            db.execute("DELETE FROM crawl_validators WHERE url=?", (canon,))
        delete(db, canon, reason="http-410")
        _mark_skipped(
            db,
            item,
            lease,
            bytes_received=outcome.bytes_received,
            now=ts,
            reason="http-410",
        )
        return "removed-410"

    if outcome.status == 451:
        with db:
            db.execute("DELETE FROM crawl_validators WHERE url=?", (canon,))
        delete(db, canon, reason="http-451")
        _mark_skipped(
            db,
            item,
            lease,
            bytes_received=outcome.bytes_received,
            now=ts,
            reason="http-451",
        )
        return "removed-451"

    if outcome.status == 404:
        with db:
            _reset_source_error(db, lease.origin)
            row = db.execute(
                """INSERT INTO crawl_validators(
                     url, etag, last_modified, last_checked_at, not_found_count
                   ) VALUES(?,NULL,NULL,?,1)
                   ON CONFLICT(url) DO UPDATE SET
                     last_checked_at=excluded.last_checked_at,
                     not_found_count=crawl_validators.not_found_count+1
                   RETURNING not_found_count""",
                (canon, ts),
            ).fetchone()
            misses = int(row[0])
        if misses >= item.max_attempts:
            delete(db, canon, reason="http-404-persistent")
            _mark_skipped(
                db,
                item,
                lease,
                bytes_received=outcome.bytes_received,
                now=ts,
                reason="http-404-persistent",
            )
            return "removed-404"
        _reschedule_pending(
            db,
            item,
            lease,
            bytes_received=outcome.bytes_received,
            now=ts,
            next_attempt_at=ts + DEFAULT_404_RETRY_SECONDS + jitter_seconds,
            last_error="http-404",
        )
        return "retry-404"

    if outcome.status == 429:
        wait = max(float(outcome.retry_after or 0.0), DEFAULT_429_MIN_SECONDS)
        with db:
            paused = _bump_source_error(db, lease.origin, error_threshold)
        _reschedule_pending(
            db,
            item,
            lease,
            bytes_received=outcome.bytes_received,
            now=ts,
            next_attempt_at=ts + wait + jitter_seconds,
            last_error="http-429",
            retry_after=wait,
        )
        return "source-paused" if paused else "rate-limited"

    if outcome.status is None or outcome.status >= 500:
        err = outcome.error or (f"http-{outcome.status}" if outcome.status else "transport-error")
        with db:
            paused = _bump_source_error(db, lease.origin, error_threshold)
        state = fail(
            db,
            item,
            lease,
            error=err,
            bytes_received=outcome.bytes_received,
            now=ts,
            retry_after=outcome.retry_after,
            jitter_seconds=jitter_seconds,
        )
        return "source-paused" if paused else f"retry:{state}"

    _mark_skipped(
        db,
        item,
        lease,
        bytes_received=outcome.bytes_received,
        now=ts,
        reason=f"http-{outcome.status}",
    )
    return "skipped-4xx"


def lease_outbox(db: sqlite3.Connection, *, now: float, limit: int = 20) -> list[OutboxEvent]:
    """Claim pending outbox events in sequence order."""
    ts = _check_now(now)
    if limit < 1:
        raise ValueError("invalid-limit")
    with db:
        db.execute("BEGIN IMMEDIATE")
        rows = db.execute(
            """SELECT seq, event_key, kind, doc_id, url, version, payload, attempts
               FROM outbox WHERE status='pending' AND available_at<=?
               ORDER BY seq LIMIT ?""",
            (ts, limit),
        ).fetchall()
        events: list[OutboxEvent] = []
        for row in rows:
            db.execute(
                "UPDATE outbox SET status='leased', attempts=attempts+1 WHERE seq=?",
                (row["seq"],),
            )
            events.append(
                OutboxEvent(
                    seq=row["seq"],
                    event_key=row["event_key"],
                    kind=row["kind"],
                    doc_id=row["doc_id"],
                    url=row["url"],
                    version=row["version"],
                    payload=json.loads(row["payload"]),
                    attempts=row["attempts"] + 1,
                )
            )
        return events


def reset_stale_outbox(db: sqlite3.Connection) -> int:
    with db:
        cur = db.execute("UPDATE outbox SET status='pending' WHERE status='leased'")
        return cur.rowcount


def process_outbox(
    db: sqlite3.Connection,
    handler: Callable[[OutboxEvent], None],
    *,
    now: float,
    limit: int = 20,
    max_attempts: int = DEFAULT_OUTBOX_MAX_ATTEMPTS,
) -> dict[str, int]:
    """Process outbox idempotently, skipping superseded document revisions."""
    ts = _check_now(now)
    summary = {"done": 0, "superseded": 0, "retried": 0, "failed": 0}
    for event in lease_outbox(db, now=ts, limit=limit):
        if event.kind == "upsert" and event.doc_id is not None and event.version is not None:
            cur_row = db.execute(
                "SELECT revision FROM documents WHERE id=?",
                (event.doc_id,),
            ).fetchone()
            if cur_row is None or cur_row[0] != event.version:
                with db:
                    db.execute(
                        "UPDATE outbox SET status='done', last_error='superseded' WHERE seq=?",
                        (event.seq,),
                    )
                summary["superseded"] += 1
                continue
        try:
            handler(event)
        except Exception as exc:
            is_final = event.attempts >= max_attempts
            new_status = "failed" if is_final else "pending"
            next_at = ts if is_final else ts + 30.0 * (2 ** (event.attempts - 1))
            with db:
                db.execute(
                    "UPDATE outbox SET status=?, available_at=?, last_error=? WHERE seq=?",
                    (new_status, next_at, type(exc).__name__, event.seq),
                )
            summary["failed" if is_final else "retried"] += 1
        else:
            with db:
                db.execute(
                    "UPDATE outbox SET status='done', last_error='' WHERE seq=?",
                    (event.seq,),
                )
            summary["done"] += 1
    return summary

"""Offline crawl policy, robots.txt evaluation, daily budgets and host scheduling.

This module never performs network I/O and does not touch local search state.
Every decision fails closed: unknown sources, undecided licenses, missing or
stale robots responses, unconfigured User-Agent contacts and the default global
pause all deny crawling.
"""

import math
import re
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator

from .store import canonical, origin_of

MAX_ROBOTS_BYTES = 512 * 1024
DEFAULT_ROBOTS_TTL = 86400
DEFAULT_MIN_INTERVAL = 5.0
DEFAULT_MAX_GLOBAL_IN_FLIGHT = 2
DEFAULT_USER_AGENT = "SarchuBot/0.2 (+contact-not-configured)"
_UNCONFIGURED_CONTACT = "contact-not-configured"
_TOKEN_RE = re.compile(r"^[a-z0-9_-]+$")
_UA_HEAD_RE = re.compile(r"^[A-Za-z][A-Za-z0-9._-]*(?:/[A-Za-z0-9._-]+)?(?:\s|$)")
_CONTACT_RE = re.compile(r"(?:https?://[^\s()<>]+|[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,})")
_CTRL_RE = re.compile(r"[\x00-\x1f\x7f]")


def _check_now(now: float) -> float:
    if isinstance(now, bool) or not isinstance(now, (int, float)) or not math.isfinite(now):
        raise ValueError("invalid-clock")
    if now < 0:
        raise ValueError("invalid-clock")
    return float(now)


def utc_day(now: float) -> str:
    return datetime.fromtimestamp(_check_now(now), tz=UTC).strftime("%Y-%m-%d")


def crawler_product(user_agent: str) -> str:
    head = user_agent.strip().split(None, 1)[0] if user_agent.strip() else ""
    return head.split("/", 1)[0].casefold()


def is_valid_user_agent(user_agent: str) -> bool:
    if not isinstance(user_agent, str):
        return False
    ua = user_agent.strip()
    if not ua or len(ua) > 256 or _CTRL_RE.search(ua):
        return False
    if _UNCONFIGURED_CONTACT in ua.casefold():
        return False
    return bool(_UA_HEAD_RE.match(ua) and _CONTACT_RE.search(ua))


def _compile_rule(pattern: str) -> re.Pattern[str]:
    anchored = pattern.endswith("$")
    core = pattern[:-1] if anchored else pattern
    # Collapse consecutive wildcards to avoid backtracking blowups.
    parts = [re.escape(chunk) for chunk in re.sub(r"\*+", "*", core).split("*")]
    regex = ".*".join(parts)
    if anchored:
        regex += r"\Z"
    return re.compile(regex)


@dataclass(frozen=True)
class RobotsRules:
    rules: tuple[tuple[bool, int, re.Pattern[str]], ...]
    crawl_delay: float | None = None

    def allows(self, target: str) -> bool:
        path = _target_path(target)
        best_len = -1
        allow = True
        for is_allow, length, compiled in self.rules:
            if length < best_len:
                continue
            if compiled.match(path):
                if length > best_len:
                    best_len = length
                    allow = is_allow
                elif not is_allow:
                    # On equal match length, prefer the stricter directive.
                    allow = False
        return allow


def _target_path(target: str) -> str:
    if target.startswith("/"):
        return target.split("#", 1)[0]
    parsed = urlsplit(canonical(target))
    path = parsed.path or "/"
    return f"{path}?{parsed.query}" if parsed.query else path


def _validate_robots_body(body: str | None) -> str | None:
    if body is None:
        return None
    if "\0" in body:
        raise ValueError("invalid-robots")
    if len(body.encode("utf-8")) > MAX_ROBOTS_BYTES:
        raise ValueError("robots-too-large")
    return body


def parse_robots(body: str, user_agent: str) -> RobotsRules:
    """Parse RFC 9309 groups plus Crawl-delay, preferring stricter ties."""
    checked = _validate_robots_body(body)
    assert checked is not None
    product = crawler_product(user_agent)
    text = checked.removeprefix("\ufeff")

    groups: list[tuple[list[str], list[tuple[bool, str]], list[float]]] = []
    agents: list[str] = []
    rules: list[tuple[bool, str]] = []
    delays: list[float] = []
    saw_rule = False

    def flush() -> None:
        if agents:
            groups.append((list(agents), list(rules), list(delays)))

    for raw_line in text.replace("\r\n", "\n").replace("\r", "\n").split("\n"):
        line = raw_line.split("#", 1)[0].strip()
        if not line or ":" not in line:
            continue
        field, value = line.split(":", 1)
        key = field.strip().casefold()
        val = value.strip()
        if key == "user-agent":
            if saw_rule:
                flush()
                agents.clear()
                rules.clear()
                delays.clear()
                saw_rule = False
            token = val.split(None, 1)[0].casefold() if val else ""
            if token:
                agents.append(token)
            continue
        if key == "sitemap":
            continue
        if not agents:
            continue
        saw_rule = True
        if key in ("allow", "disallow"):
            if val and val.startswith("/"):
                rules.append((key == "allow", val))
        elif key == "crawl-delay":
            try:
                delay = float(val)
            except ValueError:
                continue
            if math.isfinite(delay) and delay >= 0:
                delays.append(delay)
    flush()

    best_spec = -1
    matched_rules: list[tuple[bool, str]] = []
    matched_delays: list[float] = []
    wildcard_delays: list[float] = []

    for group_agents, group_rules, group_delays in groups:
        if "*" in group_agents:
            wildcard_delays.extend(group_delays)
        group_spec = -1
        for token in group_agents:
            if token == "*":
                spec = 0
            elif _TOKEN_RE.fullmatch(token) and product and product.startswith(token):
                spec = len(token)
            else:
                continue
            if spec > group_spec:
                group_spec = spec
        if group_spec < 0:
            continue
        if group_spec > best_spec:
            best_spec = group_spec
            matched_rules = list(group_rules)
            matched_delays = list(group_delays)
        elif group_spec == best_spec:
            matched_rules.extend(group_rules)
            matched_delays.extend(group_delays)

    compiled = tuple(
        (is_allow, len(pattern.encode("utf-8")), _compile_rule(pattern))
        for is_allow, pattern in matched_rules
    )
    all_delays = matched_delays or wildcard_delays
    crawl_delay = max(all_delays) if all_delays else None
    return RobotsRules(rules=compiled, crawl_delay=crawl_delay)


class SourcePolicy(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)
    origin: str
    allow_crawl: bool = False
    license_decision: Literal["undecided", "approved", "denied"] = "undecided"
    daily_request_limit: int = Field(default=0, ge=0, le=1_000_000)
    daily_byte_limit: int = Field(default=0, ge=0, le=10 * 1024**3)
    min_interval_seconds: float = Field(default=DEFAULT_MIN_INTERVAL, ge=0.0, le=86400.0)
    paused: bool = False
    robots_ttl_seconds: int = Field(default=DEFAULT_ROBOTS_TTL, ge=60, le=86400 * 30)
    policy_note: str = Field(default="", max_length=512)

    @field_validator("origin")
    @classmethod
    def validate_origin(cls, value: str) -> str:
        norm = canonical(value)
        parsed = urlsplit(norm)
        if parsed.path != "/" or parsed.query:
            raise ValueError("Source origin must not include a path or query")
        return origin_of(norm)

    @field_validator("min_interval_seconds")
    @classmethod
    def validate_interval(cls, value: float) -> float:
        if not math.isfinite(value):
            raise ValueError("Interval must be finite")
        return value

    @field_validator("policy_note")
    @classmethod
    def validate_note(cls, value: str) -> str:
        if "\0" in value:
            raise ValueError("NUL in policy note")
        return value


@dataclass(frozen=True)
class Decision:
    allowed: bool
    reason: str
    origin: str | None = None
    retry_at: float | None = None
    effective_interval: float | None = None
    remaining_requests: int = 0
    remaining_bytes: int = 0


@dataclass(frozen=True)
class Lease:
    origin: str
    url: str
    day: str
    acquired_at: float
    effective_interval: float
    remaining_bytes: int
    user_agent: str


def get_crawler_state(db: sqlite3.Connection) -> dict:
    row = db.execute("SELECT * FROM crawl_state WHERE singleton=1").fetchone()
    if row is None:
        raise ValueError("Missing crawl state")
    result = dict(row)
    result["paused"] = bool(result["paused"])
    return result


def configure_crawler(
    db: sqlite3.Connection,
    *,
    user_agent: str | None = None,
    max_global_in_flight: int | None = None,
    min_host_interval_seconds: float | None = None,
    now: float,
) -> dict:
    ts = _check_now(now)
    updates: list[str] = ["updated_at=?"]
    params: list[object] = [ts]
    if user_agent is not None:
        if not is_valid_user_agent(user_agent):
            raise ValueError("invalid-user-agent")
        updates.append("user_agent=?")
        params.append(user_agent.strip())
    if max_global_in_flight is not None:
        if (
            isinstance(max_global_in_flight, bool)
            or not isinstance(max_global_in_flight, int)
            or not (1 <= max_global_in_flight <= 8)
        ):
            raise ValueError("invalid-concurrency")
        updates.append("max_global_in_flight=?")
        params.append(max_global_in_flight)
    if min_host_interval_seconds is not None:
        if (
            isinstance(min_host_interval_seconds, bool)
            or not isinstance(min_host_interval_seconds, (int, float))
            or not math.isfinite(min_host_interval_seconds)
            or min_host_interval_seconds < 1.0
        ):
            raise ValueError("invalid-interval")
        updates.append("min_host_interval_seconds=?")
        params.append(float(min_host_interval_seconds))
    with db:
        db.execute(
            f"UPDATE crawl_state SET {', '.join(updates)} WHERE singleton=1",
            params,
        )
    return get_crawler_state(db)


def set_global_pause(db: sqlite3.Connection, paused: bool, *, reason: str = "", now: float) -> dict:
    if not isinstance(paused, bool):
        raise ValueError("invalid-pause")
    if "\0" in reason or len(reason) > 256:
        raise ValueError("invalid-reason")
    ts = _check_now(now)
    with db:
        db.execute(
            "UPDATE crawl_state SET paused=?, pause_reason=?, updated_at=? WHERE singleton=1",
            (int(paused), reason.strip(), ts),
        )
    return get_crawler_state(db)


def set_source_policy(db: sqlite3.Connection, policy: SourcePolicy) -> dict:
    with db:
        db.execute(
            """INSERT INTO sources(
                 origin, allow_crawl, daily_byte_limit, license_decision,
                 daily_request_limit, min_interval_seconds, paused,
                 robots_ttl_seconds, policy_note
               ) VALUES(?,?,?,?,?,?,?,?,?)
               ON CONFLICT(origin) DO UPDATE SET
                 allow_crawl=excluded.allow_crawl,
                 daily_byte_limit=excluded.daily_byte_limit,
                 license_decision=excluded.license_decision,
                 daily_request_limit=excluded.daily_request_limit,
                 min_interval_seconds=excluded.min_interval_seconds,
                 paused=excluded.paused,
                 robots_ttl_seconds=excluded.robots_ttl_seconds,
                 policy_note=excluded.policy_note""",
            (
                policy.origin,
                int(policy.allow_crawl),
                policy.daily_byte_limit,
                policy.license_decision,
                policy.daily_request_limit,
                policy.min_interval_seconds,
                int(policy.paused),
                policy.robots_ttl_seconds,
                policy.policy_note,
            ),
        )
    row = db.execute("SELECT * FROM sources WHERE origin=?", (policy.origin,)).fetchone()
    return dict(row)


def set_source_pause(db: sqlite3.Connection, origin: str, paused: bool) -> None:
    if not isinstance(paused, bool):
        raise ValueError("invalid-pause")
    norm = SourcePolicy(origin=origin).origin
    with db:
        cur = db.execute("UPDATE sources SET paused=? WHERE origin=?", (int(paused), norm))
        if cur.rowcount == 0:
            raise ValueError("unknown-source")


def record_robots(
    db: sqlite3.Connection,
    origin: str,
    *,
    status: int,
    body: str | None,
    fetched_at: float,
) -> None:
    norm = SourcePolicy(origin=origin).origin
    if isinstance(status, bool) or not isinstance(status, int) or not (100 <= status <= 599):
        raise ValueError("invalid-robots-status")
    ts = _check_now(fetched_at)
    checked_body = _validate_robots_body(body)
    with db:
        cur = db.execute(
            """UPDATE sources SET robots_status=?, robots_body=?, robots_fetched_at=?
               WHERE origin=?""",
            (status, checked_body, ts, norm),
        )
        if cur.rowcount == 0:
            raise ValueError("unknown-source")


def _decide(db: sqlite3.Connection, url: str, now: float) -> tuple[Decision, str, str]:
    state = get_crawler_state(db)
    user_agent: str = state["user_agent"]
    if state["paused"]:
        return Decision(False, "global-paused"), "", user_agent
    if not is_valid_user_agent(user_agent):
        return Decision(False, "user-agent-unconfigured"), "", user_agent
    try:
        norm_url = canonical(url)
        origin = origin_of(norm_url)
    except ValueError:
        return Decision(False, "invalid-url"), "", user_agent

    src = db.execute("SELECT * FROM sources WHERE origin=?", (origin,)).fetchone()
    if src is None:
        return Decision(False, "unknown-source", origin=origin), norm_url, user_agent
    if not src["allow_crawl"]:
        return Decision(False, "source-disabled", origin=origin), norm_url, user_agent
    if src["license_decision"] != "approved":
        return Decision(False, "license-not-approved", origin=origin), norm_url, user_agent
    if src["paused"]:
        return Decision(False, "source-paused", origin=origin), norm_url, user_agent
    if src["daily_request_limit"] <= 0 or src["daily_byte_limit"] <= 0:
        return Decision(False, "budget-unconfigured", origin=origin), norm_url, user_agent

    status = src["robots_status"]
    fetched_at = src["robots_fetched_at"]
    if status is None or fetched_at is None:
        return Decision(False, "robots-missing", origin=origin), norm_url, user_agent
    if now < fetched_at or now - fetched_at >= src["robots_ttl_seconds"]:
        return Decision(False, "robots-stale", origin=origin), norm_url, user_agent

    robots_delay = 0.0
    if status in (404, 410):
        pass
    elif status in (401, 403):
        return Decision(False, "robots-disallowed", origin=origin), norm_url, user_agent
    elif 200 <= status <= 299:
        if src["robots_body"] is None:
            return Decision(False, "robots-missing", origin=origin), norm_url, user_agent
        parsed = parse_robots(src["robots_body"], user_agent)
        if not parsed.allows(norm_url):
            return Decision(False, "robots-disallowed", origin=origin), norm_url, user_agent
        if parsed.crawl_delay is not None:
            robots_delay = parsed.crawl_delay
    else:
        return Decision(False, "robots-unavailable", origin=origin), norm_url, user_agent

    effective_interval = max(
        float(state["min_host_interval_seconds"]),
        float(src["min_interval_seconds"]),
        robots_delay,
    )

    day = utc_day(now)
    usage = db.execute(
        "SELECT requests, bytes FROM crawl_usage WHERE origin=? AND day=?",
        (origin, day),
    ).fetchone()
    used_requests = usage["requests"] if usage else 0
    used_bytes = usage["bytes"] if usage else 0
    rem_requests = max(0, src["daily_request_limit"] - used_requests)
    rem_bytes = max(0, src["daily_byte_limit"] - used_bytes)
    if used_requests >= src["daily_request_limit"]:
        return (
            Decision(
                False,
                "request-budget-exhausted",
                origin=origin,
                effective_interval=effective_interval,
                remaining_requests=0,
                remaining_bytes=rem_bytes,
            ),
            norm_url,
            user_agent,
        )
    if used_bytes >= src["daily_byte_limit"]:
        return (
            Decision(
                False,
                "byte-budget-exhausted",
                origin=origin,
                effective_interval=effective_interval,
                remaining_requests=rem_requests,
                remaining_bytes=0,
            ),
            norm_url,
            user_agent,
        )

    total_in_flight = db.execute("SELECT COALESCE(SUM(in_flight), 0) FROM sources").fetchone()[0]
    if total_in_flight >= state["max_global_in_flight"]:
        return (
            Decision(
                False,
                "global-concurrency-limit",
                origin=origin,
                effective_interval=effective_interval,
                remaining_requests=rem_requests,
                remaining_bytes=rem_bytes,
            ),
            norm_url,
            user_agent,
        )
    if src["in_flight"] >= 1:
        return (
            Decision(
                False,
                "host-busy",
                origin=origin,
                effective_interval=effective_interval,
                remaining_requests=rem_requests,
                remaining_bytes=rem_bytes,
            ),
            norm_url,
            user_agent,
        )
    next_allowed = float(src["next_allowed_at"])
    if now < next_allowed:
        return (
            Decision(
                False,
                "host-cooldown",
                origin=origin,
                retry_at=next_allowed,
                effective_interval=effective_interval,
                remaining_requests=rem_requests,
                remaining_bytes=rem_bytes,
            ),
            norm_url,
            user_agent,
        )

    return (
        Decision(
            True,
            "ok",
            origin=origin,
            effective_interval=effective_interval,
            remaining_requests=rem_requests,
            remaining_bytes=rem_bytes,
        ),
        norm_url,
        user_agent,
    )


def evaluate(db: sqlite3.Connection, url: str, *, now: float) -> Decision:
    """Inspect whether url may be fetched at `now` without reserving budget or slots."""
    ts = _check_now(now)
    decision, _, _ = _decide(db, url, ts)
    return decision


def acquire(db: sqlite3.Connection, url: str, *, now: float) -> tuple[Decision, Lease | None]:
    """Atomically reserve one request slot and daily request count if policy permits."""
    ts = _check_now(now)
    with db:
        db.execute("BEGIN IMMEDIATE")
        decision, norm_url, user_agent = _decide(db, url, ts)
        if not decision.allowed or decision.origin is None or decision.effective_interval is None:
            return decision, None
        day = utc_day(ts)
        db.execute(
            "UPDATE sources SET in_flight=1, next_allowed_at=? WHERE origin=?",
            (ts + decision.effective_interval, decision.origin),
        )
        db.execute(
            """INSERT INTO crawl_usage(origin, day, requests, bytes) VALUES(?, ?, 1, 0)
               ON CONFLICT(origin, day) DO UPDATE SET requests=requests+1""",
            (decision.origin, day),
        )
        lease = Lease(
            origin=decision.origin,
            url=norm_url,
            day=day,
            acquired_at=ts,
            effective_interval=decision.effective_interval,
            remaining_bytes=decision.remaining_bytes,
            user_agent=user_agent,
        )
        return (
            Decision(
                True,
                "ok",
                origin=decision.origin,
                effective_interval=decision.effective_interval,
                remaining_requests=max(0, decision.remaining_requests - 1),
                remaining_bytes=decision.remaining_bytes,
            ),
            lease,
        )


def release(
    db: sqlite3.Connection,
    lease: Lease,
    *,
    bytes_received: int = 0,
    now: float,
    retry_after: float | None = None,
) -> None:
    """Release an acquired host slot, record transferred bytes and enforce cooldown."""
    if (
        isinstance(bytes_received, bool)
        or not isinstance(bytes_received, int)
        or bytes_received < 0
    ):
        raise ValueError("invalid-bytes")
    ts = _check_now(now)
    if retry_after is not None:
        if (
            isinstance(retry_after, bool)
            or not isinstance(retry_after, (int, float))
            or not math.isfinite(retry_after)
            or retry_after < 0
        ):
            raise ValueError("invalid-retry-after")
    with db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute(
            "SELECT in_flight, next_allowed_at FROM sources WHERE origin=?",
            (lease.origin,),
        ).fetchone()
        if row is None or row["in_flight"] != 1:
            raise ValueError("no-active-request")
        next_time = max(float(row["next_allowed_at"]), ts + lease.effective_interval)
        if retry_after is not None:
            next_time = max(next_time, ts + float(retry_after))
        db.execute(
            "UPDATE sources SET in_flight=0, next_allowed_at=? WHERE origin=?",
            (next_time, lease.origin),
        )
        db.execute(
            """INSERT INTO crawl_usage(origin, day, requests, bytes) VALUES(?, ?, 0, ?)
               ON CONFLICT(origin, day) DO UPDATE SET bytes=bytes+excluded.bytes""",
            (lease.origin, lease.day, bytes_received),
        )


def reset_stale_in_flight(db: sqlite3.Connection) -> int:
    """Clear in-flight flags after worker recovery without resetting budgets or cooldowns."""
    with db:
        cur = db.execute("UPDATE sources SET in_flight=0 WHERE in_flight!=0")
        return cur.rowcount


def get_source_usage(db: sqlite3.Connection, origin: str, *, now: float) -> dict:
    norm = SourcePolicy(origin=origin).origin
    day = utc_day(now)
    src = db.execute("SELECT * FROM sources WHERE origin=?", (norm,)).fetchone()
    if src is None:
        raise ValueError("unknown-source")
    usage = db.execute(
        "SELECT requests, bytes FROM crawl_usage WHERE origin=? AND day=?",
        (norm, day),
    ).fetchone()
    return {
        "origin": norm,
        "day": day,
        "requests": usage["requests"] if usage else 0,
        "bytes": usage["bytes"] if usage else 0,
        "daily_request_limit": src["daily_request_limit"],
        "daily_byte_limit": src["daily_byte_limit"],
        "in_flight": src["in_flight"],
        "next_allowed_at": src["next_allowed_at"],
        "paused": bool(src["paused"]),
        "allow_crawl": bool(src["allow_crawl"]),
        "license_decision": src["license_decision"],
    }

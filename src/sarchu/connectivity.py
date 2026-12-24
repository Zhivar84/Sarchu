"""Per-source connectivity tracking, offline modes and gradual recovery ramp-up (Phase 7).

A failure on one provider never marks the entire internet offline. When connectivity
returns, background work resumes gradually (0.25 -> 0.5 -> 1.0) to avoid traffic spikes.
"""

import math
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Literal

ConnectivityMode = Literal["full", "partial", "domestic_only", "offline", "recovering"]
SourceStatus = Literal["unknown", "online", "degraded", "offline"]

_RAMP_STEPS = (0.25, 0.5, 1.0)


@dataclass
class SourceHealthState:
    name: str
    scope: Literal["international", "domestic", "local"] = "international"
    status: SourceStatus = "unknown"
    consecutive_failures: int = 0
    consecutive_successes: int = 0
    last_success_at: float | None = None
    last_failure_at: float | None = None
    last_error: str = ""
    ramp_index: int = len(_RAMP_STEPS) - 1
    next_probe_at: float = 0.0

    @property
    def ramp_factor(self) -> float:
        return _RAMP_STEPS[max(0, min(self.ramp_index, len(_RAMP_STEPS) - 1))]


class ConnectivityManager:
    """Thread-safe tracker of independent source reachability and recovery pacing."""

    def __init__(
        self,
        *,
        offline_threshold: int = 3,
        base_backoff_seconds: float = 15.0,
        max_backoff_seconds: float = 600.0,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if offline_threshold < 1 or base_backoff_seconds < 0 or max_backoff_seconds < 0:
            raise ValueError("invalid-connectivity-config")
        self._offline_threshold = offline_threshold
        self._base_backoff = base_backoff_seconds
        self._max_backoff = max_backoff_seconds
        self._clock = clock
        self._lock = threading.Lock()
        self._sources: dict[str, SourceHealthState] = {}
        self._manual_offline = False

    def register(
        self,
        name: str,
        *,
        scope: Literal["international", "domestic", "local"] = "international",
    ) -> None:
        with self._lock:
            self._sources.setdefault(name, SourceHealthState(name=name, scope=scope))

    def set_manual_offline(self, offline: bool) -> None:
        with self._lock:
            self._manual_offline = bool(offline)

    def record_success(self, name: str, *, now: float | None = None) -> SourceHealthState:
        ts = self._clock() if now is None else float(now)
        with self._lock:
            state = self._sources.setdefault(name, SourceHealthState(name=name))
            was_down = state.status in ("offline", "degraded")
            state.consecutive_failures = 0
            state.consecutive_successes += 1
            state.last_success_at = ts
            state.last_error = ""
            state.next_probe_at = ts
            if was_down:
                state.ramp_index = 0 if state.status == "offline" else min(state.ramp_index + 1, 2)
                state.status = "online"
            elif state.ramp_index < len(_RAMP_STEPS) - 1:
                state.ramp_index += 1
                state.status = "online"
            else:
                state.status = "online"
            return SourceHealthState(**state.__dict__)

    def record_failure(
        self, name: str, *, error: str = "unreachable", now: float | None = None
    ) -> SourceHealthState:
        ts = self._clock() if now is None else float(now)
        clean_err = error.replace("\0", "").strip()[:128] or "unreachable"
        with self._lock:
            state = self._sources.setdefault(name, SourceHealthState(name=name))
            state.consecutive_successes = 0
            state.consecutive_failures += 1
            state.last_failure_at = ts
            state.last_error = clean_err
            state.ramp_index = 0
            exp = min(state.consecutive_failures - 1, 10)
            wait = min(self._max_backoff, self._base_backoff * (2**exp))
            if not math.isfinite(wait):
                wait = self._max_backoff
            state.next_probe_at = ts + wait
            if state.consecutive_failures >= self._offline_threshold:
                state.status = "offline"
            else:
                state.status = "degraded"
            return SourceHealthState(**state.__dict__)

    def allow_request(self, name: str, *, now: float | None = None) -> bool:
        """Return whether a source may be queried now (independent per source)."""
        ts = self._clock() if now is None else float(now)
        with self._lock:
            if self._manual_offline:
                return False
            state = self._sources.get(name)
            if state is None:
                return True
            if state.status == "offline" and ts < state.next_probe_at:
                return False
            return True

    def effective_batch_limit(self, name: str, base_limit: int) -> int:
        """Scale deferred work batch size smoothly during post-outage ramp-up."""
        if base_limit < 1:
            return 0
        with self._lock:
            if self._manual_offline:
                return 0
            state = self._sources.get(name)
            if state is None:
                return base_limit
            if state.status == "offline":
                return 0
            if state.status == "degraded":
                return max(1, int(base_limit * 0.25))
            return max(1, int(base_limit * state.ramp_factor))

    def mode(self) -> ConnectivityMode:
        with self._lock:
            if self._manual_offline:
                return "offline"
            tracked = [s for s in self._sources.values() if s.scope != "local"]
            if not tracked:
                return "full"
            known = [s for s in tracked if s.status != "unknown"]
            if not known:
                return "full"
            online = [s for s in known if s.status == "online"]
            if not online:
                return "offline"
            intl = [s for s in known if s.scope == "international"]
            dom = [s for s in known if s.scope == "domestic"]
            if (
                intl
                and dom
                and all(s.status == "offline" for s in intl)
                and any(s.status == "online" for s in dom)
            ):
                return "domestic_only"
            if any(s.status in ("offline", "degraded") for s in known):
                return "partial"
            if any(s.ramp_index < len(_RAMP_STEPS) - 1 for s in online):
                return "recovering"
            return "full"

    def snapshot(self) -> dict[str, Any]:
        current_mode = self.mode()
        with self._lock:
            sources = {
                name: {
                    "scope": s.scope,
                    "status": s.status,
                    "consecutive_failures": s.consecutive_failures,
                    "ramp_factor": s.ramp_factor,
                    "last_success_at": s.last_success_at,
                    "last_failure_at": s.last_failure_at,
                    "last_error": s.last_error,
                    "next_probe_at": s.next_probe_at,
                }
                for name, s in sorted(self._sources.items())
            }
        return {
            "mode": current_mode,
            "local_search_available": True,  # Always available regardless of connectivity.
            "sources": sources,
        }


def drain_deferred_tasks(
    connectivity: ConnectivityManager,
    source_name: str,
    pending_count: int,
    *,
    base_batch_limit: int,
    now: float | None = None,
) -> int:
    """Return how many deferred jobs for source_name should run safely right now."""
    if pending_count <= 0 or not connectivity.allow_request(source_name, now=now):
        return 0
    allowed = connectivity.effective_batch_limit(source_name, base_batch_limit)
    return min(pending_count, allowed)

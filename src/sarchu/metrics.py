"""Privacy-safe anonymous metrics and automatic backpressure decisions (P08-2, §10).

Never stores raw query text, client IP addresses or persistent user identifiers.
Tracks bounded latency samples, status buckets and endpoint counts in memory.
"""

import math
import threading
from collections import Counter, deque
from dataclasses import dataclass
from typing import Any


def _percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    idx = max(0, min(len(sorted_values) - 1, math.ceil(pct * len(sorted_values)) - 1))
    return round(sorted_values[idx], 3)


class MetricsCollector:
    """Bounded thread-safe collector storing only anonymous endpoint aggregates."""

    def __init__(self, *, max_samples: int = 1000) -> None:
        if max_samples < 1:
            raise ValueError("invalid-max-samples")
        self._lock = threading.Lock()
        self._latencies: deque[float] = deque(maxlen=max_samples)
        self._endpoints: Counter[str] = Counter()
        self._statuses: Counter[str] = Counter()
        self._errors = 0
        self._total = 0

    def record(self, *, endpoint: str, status_code: int, duration_ms: float) -> None:
        label = endpoint if endpoint.startswith("/") else "/other"
        bucket = f"{status_code // 100}xx"
        dur = max(0.0, float(duration_ms)) if math.isfinite(duration_ms) else 0.0
        with self._lock:
            self._total += 1
            self._endpoints[label] += 1
            self._statuses[bucket] += 1
            if status_code >= 500:
                self._errors += 1
            self._latencies.append(dur)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            samples = sorted(self._latencies)
            total = self._total
            errors = self._errors
            endpoints = dict(self._endpoints)
            statuses = dict(self._statuses)
        error_rate = round(errors / total, 4) if total else 0.0
        return {
            "requests_total": total,
            "error_rate": error_rate,
            "latency_ms": {
                "p50": _percentile(samples, 0.50),
                "p95": _percentile(samples, 0.95),
                "p99": _percentile(samples, 0.99),
            },
            "endpoints": endpoints,
            "statuses": statuses,
        }


@dataclass(frozen=True)
class PressureInput:
    free_disk_bytes: int
    min_free_disk_bytes: int
    available_memory_mib: int
    min_available_memory_mib: int
    swap_in_active: bool
    p95_latency_ms: float
    p95_budget_ms: float = 150.0


def evaluate_pressure(state: PressureInput) -> dict[str, Any]:
    """Return automatic load-shedding actions matching README section 10."""
    reasons: list[str] = []
    pause_crawl = False
    pause_vectors = False
    disable_rerank = False
    if state.free_disk_bytes < state.min_free_disk_bytes:
        reasons.append("low-disk")
        pause_crawl = True
        pause_vectors = True
    if state.available_memory_mib < state.min_available_memory_mib or state.swap_in_active:
        reasons.append("memory-pressure")
        pause_vectors = True
        disable_rerank = True
    if state.p95_latency_ms > state.p95_budget_ms:
        reasons.append("high-latency")
        pause_crawl = True
        disable_rerank = True
    return {
        "healthy": not reasons,
        "reasons": reasons,
        "pause_crawl": pause_crawl,
        "pause_vectors": pause_vectors,
        "disable_rerank": disable_rerank,
    }

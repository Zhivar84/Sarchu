"""Resource profiles, OS sampling and graceful backpressure management (Phase 8).

Targets small (2 vCPU / 4 GB RAM), medium (4 vCPU / 8 GB RAM) and large
(8 vCPU / 16 GB RAM) deployments with zero external infrastructure dependencies.
User search always takes priority over crawling and background ingestion.
"""

import os
import shutil
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Literal

from .metrics import PressureInput, evaluate_pressure

ProfileName = Literal["small", "medium", "large"]


@dataclass(frozen=True)
class ResourceProfile:
    name: ProfileName
    crawler_concurrency: int
    worker_count: int
    sqlite_cache_kib: int
    batch_size: int
    http_pool_size: int
    max_response_bytes: int
    storage_quota_bytes: int
    min_free_disk_bytes: int
    memory_budget_mib: int
    min_available_memory_mib: int
    cpu_pressure_limit: float
    background_priority: int
    p95_budget_ms: float = 150.0


PROFILES: dict[ProfileName, ResourceProfile] = {
    "small": ResourceProfile(
        name="small",
        crawler_concurrency=2,
        worker_count=1,
        sqlite_cache_kib=12288,
        batch_size=50,
        http_pool_size=4,
        max_response_bytes=2 * 1024 * 1024,
        storage_quota_bytes=12 * 1024 * 1024 * 1024,
        min_free_disk_bytes=4 * 1024 * 1024 * 1024,
        memory_budget_mib=3840,
        min_available_memory_mib=512,
        cpu_pressure_limit=1.8,
        background_priority=10,
        p95_budget_ms=150.0,
    ),
    "medium": ResourceProfile(
        name="medium",
        crawler_concurrency=4,
        worker_count=2,
        sqlite_cache_kib=32768,
        batch_size=100,
        http_pool_size=8,
        max_response_bytes=4 * 1024 * 1024,
        storage_quota_bytes=64 * 1024 * 1024 * 1024,
        min_free_disk_bytes=12 * 1024 * 1024 * 1024,
        memory_budget_mib=7680,
        min_available_memory_mib=1024,
        cpu_pressure_limit=3.5,
        background_priority=10,
        p95_budget_ms=120.0,
    ),
    "large": ResourceProfile(
        name="large",
        crawler_concurrency=8,
        worker_count=4,
        sqlite_cache_kib=65536,
        batch_size=250,
        http_pool_size=16,
        max_response_bytes=8 * 1024 * 1024,
        storage_quota_bytes=160 * 1024 * 1024 * 1024,
        min_free_disk_bytes=24 * 1024 * 1024 * 1024,
        memory_budget_mib=15360,
        min_available_memory_mib=2048,
        cpu_pressure_limit=7.0,
        background_priority=10,
        p95_budget_ms=100.0,
    ),
}


def get_profile(name: str | None = None, **overrides: Any) -> ResourceProfile:
    """Resolve a named profile (falling back to SARCHU_PROFILE or 'small') with overrides."""
    raw = (name or os.getenv("SARCHU_PROFILE", "small")).strip().casefold()
    if raw not in PROFILES:
        raise ValueError("unknown-resource-profile")
    profile = PROFILES[raw]
    if not overrides:
        return profile
    updated = replace(profile, **overrides)
    if (
        updated.crawler_concurrency < 1
        or updated.worker_count < 1
        or updated.sqlite_cache_kib < 1024
        or updated.batch_size < 1
        or updated.http_pool_size < 1
        or updated.max_response_bytes < 1024
        or updated.storage_quota_bytes < 1024
        or updated.min_free_disk_bytes < 0
        or updated.memory_budget_mib < 128
        or updated.min_available_memory_mib < 0
        or updated.cpu_pressure_limit <= 0
    ):
        raise ValueError("invalid-resource-profile")
    return updated


@dataclass(frozen=True)
class ResourceSample:
    free_disk_bytes: int
    total_disk_bytes: int
    db_bytes: int
    available_memory_mib: int
    rss_mib: float
    cpu_load_1m: float
    swap_in_active: bool = False
    p95_latency_ms: float = 0.0


def _read_linux_mem_available_mib() -> int | None:
    path = Path("/proc/meminfo")
    if not path.is_file():
        return None
    try:
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.startswith("MemAvailable:"):
                parts = line.split()
                if len(parts) >= 2 and parts[1].isdecimal():
                    return int(parts[1]) // 1024
    except OSError:
        return None
    return None


def _read_process_rss_mib() -> float:
    status_path = Path("/proc/self/status")
    if status_path.is_file():
        try:
            for line in status_path.read_text(encoding="utf-8").splitlines():
                if line.startswith("VmRSS:"):
                    parts = line.split()
                    if len(parts) >= 2 and parts[1].isdecimal():
                        return round(int(parts[1]) / 1024.0, 2)
        except OSError:
            pass
    try:
        import resource

        getrusage = getattr(resource, "getrusage", None)
        rusage_self = getattr(resource, "RUSAGE_SELF", None)
        if getrusage is not None and rusage_self is not None:
            usage = getrusage(rusage_self)
            return round(float(usage.ru_maxrss) / 1024.0, 2)
    except Exception:
        pass
    return 0.0


def _read_cpu_load_1m() -> float:
    getloadavg = getattr(os, "getloadavg", None)
    if getloadavg is None:
        return 0.0
    try:
        return round(float(getloadavg()[0]), 2)
    except OSError:
        return 0.0


def sample_system_resources(
    db_path: Path,
    *,
    p95_latency_ms: float = 0.0,
    fallback_available_memory_mib: int = 2048,
) -> ResourceSample:
    """Measure local disk, DB size (including WAL/SHM), memory and load without extra deps."""
    target = db_path.resolve()
    probe_dir = target.parent if target.parent.exists() else Path.cwd()
    disk = shutil.disk_usage(probe_dir)
    db_bytes = 0
    for suffix in ("", "-wal", "-shm"):
        candidate = target.with_name(target.name + suffix)
        if candidate.is_file():
            db_bytes += candidate.stat().st_size
    mem_avail = _read_linux_mem_available_mib()
    if mem_avail is None:
        mem_avail = fallback_available_memory_mib
    return ResourceSample(
        free_disk_bytes=int(disk.free),
        total_disk_bytes=int(disk.total),
        db_bytes=db_bytes,
        available_memory_mib=mem_avail,
        rss_mib=_read_process_rss_mib(),
        cpu_load_1m=_read_cpu_load_1m(),
        swap_in_active=False,
        p95_latency_ms=max(0.0, float(p95_latency_ms)),
    )


def evaluate_resource_pressure(
    profile: ResourceProfile,
    sample: ResourceSample,
) -> dict[str, Any]:
    """Compute throttling and ingestion pause actions while keeping search highest priority.

    Low disk or exceeded storage quota halts ingestion without ever deleting existing docs.
    """
    base = evaluate_pressure(
        PressureInput(
            free_disk_bytes=sample.free_disk_bytes,
            min_free_disk_bytes=profile.min_free_disk_bytes,
            available_memory_mib=sample.available_memory_mib,
            min_available_memory_mib=profile.min_available_memory_mib,
            swap_in_active=sample.swap_in_active,
            p95_latency_ms=sample.p95_latency_ms,
            p95_budget_ms=profile.p95_budget_ms,
        )
    )
    reasons: list[str] = list(base["reasons"])
    pause_crawl = bool(base["pause_crawl"])
    pause_vectors = bool(base["pause_vectors"])
    disable_rerank = bool(base["disable_rerank"])
    allow_ingest = True
    crawler_scale = 1.0

    if sample.free_disk_bytes < profile.min_free_disk_bytes:
        allow_ingest = False
        crawler_scale = 0.0
    if sample.db_bytes >= profile.storage_quota_bytes:
        reasons.append("storage-quota-exceeded")
        allow_ingest = False
        pause_crawl = True
        crawler_scale = 0.0
    if sample.available_memory_mib < profile.min_available_memory_mib or sample.swap_in_active:
        crawler_scale = min(crawler_scale, 0.25)
    if sample.rss_mib > profile.memory_budget_mib * 0.85:
        if "memory-pressure" not in reasons:
            reasons.append("memory-pressure")
        pause_vectors = True
        disable_rerank = True
        crawler_scale = min(crawler_scale, 0.25)
    if sample.cpu_load_1m > profile.cpu_pressure_limit:
        reasons.append("cpu-pressure")
        crawler_scale = min(crawler_scale, 0.5)
        disable_rerank = True
    if pause_crawl:
        crawler_scale = 0.0

    effective_concurrency = (
        0 if crawler_scale == 0.0 else max(1, int(profile.crawler_concurrency * crawler_scale))
    )
    return {
        "profile": profile.name,
        "healthy": not reasons,
        "reasons": reasons,
        "allow_search": True,  # User search always stays highest priority.
        "allow_ingest": allow_ingest,
        "pause_crawl": pause_crawl,
        "pause_vectors": pause_vectors,
        "disable_rerank": disable_rerank,
        "crawler_scale": crawler_scale,
        "effective_crawler_concurrency": effective_concurrency,
        "delete_existing_docs": False,  # Never auto-delete without explicit retention policy.
        "sample": {
            "free_disk_bytes": sample.free_disk_bytes,
            "total_disk_bytes": sample.total_disk_bytes,
            "db_bytes": sample.db_bytes,
            "available_memory_mib": sample.available_memory_mib,
            "rss_mib": sample.rss_mib,
            "cpu_load_1m": sample.cpu_load_1m,
            "p95_latency_ms": sample.p95_latency_ms,
        },
    }

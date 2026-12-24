"""Protected lightweight monitoring snapshot and management helpers (Phase 9).

Disabled by default: endpoints return 403 unless `SARCHU_ADMIN_TOKEN` is explicitly set.
Token checks use constant-time HMAC comparison. Never returns raw user queries, API keys,
environment secrets or client IP addresses.
"""

import hmac
import os
import sqlite3
import time
from pathlib import Path
from typing import Any

from .metrics import MetricsCollector
from .policy import utc_day
from .resources import get_profile, sample_system_resources
from .store import origin_of


def check_admin_auth(provided_token: str | None) -> tuple[bool, str]:
    """Validate admin bearer/header token against SARCHU_ADMIN_TOKEN using constant-time compare."""
    expected = os.getenv("SARCHU_ADMIN_TOKEN", "").strip()
    if not expected:
        return False, "admin-disabled"
    if not provided_token or not provided_token.strip():
        return False, "admin-unauthorized"
    candidate = provided_token.strip()
    if candidate.casefold().startswith("bearer "):
        candidate = candidate[7:].strip()
    if not hmac.compare_digest(candidate.encode("utf-8"), expected.encode("utf-8")):
        return False, "admin-unauthorized"
    return True, "ok"


def _docs_by_source(db: sqlite3.Connection) -> dict[str, int]:
    counts: dict[str, int] = {}
    for row in db.execute("SELECT url FROM documents"):
        try:
            org = origin_of(str(row[0]))
        except ValueError:
            org = "unknown"
        counts[org] = counts.get(org, 0) + 1
    return dict(sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[:25])


def build_admin_snapshot(
    db: sqlite3.Connection,
    db_path: Path,
    metrics: MetricsCollector,
    *,
    profile_name: str | None = None,
    provider_cache_hits: int = 0,
    provider_cache_misses: int = 0,
    now: float | None = None,
) -> dict[str, Any]:
    """Collect all 13 anonymous operational metrics without leaking queries or secrets."""
    ts = time.time() if now is None else float(now)
    today = utc_day(ts)
    m_snap = metrics.snapshot()
    profile = get_profile(profile_name)
    sample = sample_system_resources(db_path, p95_latency_ms=float(m_snap["latency_ms"]["p95"]))

    total_docs = int(db.execute("SELECT count(*) FROM documents").fetchone()[0])
    by_lang = {
        str(r[0]): int(r[1])
        for r in db.execute(
            "SELECT lang, count(*) AS c FROM documents GROUP BY lang ORDER BY c DESC, lang"
        )
    }
    by_source = _docs_by_source(db)

    queue_by_status = {
        str(r[0]): int(r[1])
        for r in db.execute("SELECT status, count(*) FROM crawl_queue GROUP BY status")
    }
    queue_size = sum(queue_by_status.values())
    failed_jobs = queue_by_status.get("failed", 0)

    recent_docs_hour = int(
        db.execute(
            "SELECT count(*) FROM documents WHERE fetched_at IS NOT NULL "
            "AND fetched_at >= datetime('now', '-60 minutes')"
        ).fetchone()[0]
    )
    docs_per_minute = round(recent_docs_hour / 60.0, 3)

    net_row = db.execute(
        "SELECT COALESCE(SUM(requests), 0), COALESCE(SUM(bytes), 0) FROM crawl_usage WHERE day=?",
        (today,),
    ).fetchone()
    daily_requests = int(net_row[0])
    daily_bytes = int(net_row[1])

    providers = [
        {
            "provider_id": str(r["provider_id"]),
            "last_status": str(r["last_status"]),
            "calls_used": int(r["calls_used"]) if r["day"] == today else 0,
            "consecutive_failures": int(r["consecutive_failures"]),
            "circuit_open": float(r["circuit_open_until"]) > ts,
            "last_success_at": r["last_success_at"],
            "last_error": str(r["last_error"])[:64],
        }
        for r in db.execute("SELECT * FROM provider_health ORDER BY provider_id")
    ]

    sync_row = db.execute(
        "SELECT stream_id, applied_seq, updated_at FROM sync_state WHERE singleton=1"
    ).fetchone()
    crawl_row = db.execute(
        "SELECT paused, pause_reason FROM crawl_state WHERE singleton=1"
    ).fetchone()
    cache_entries = int(db.execute("SELECT count(*) FROM provider_cache").fetchone()[0])
    total_lookups = provider_cache_hits + provider_cache_misses
    cache_hit_rate = round(provider_cache_hits / total_lookups, 4) if total_lookups else 0.0

    recent_errors: list[dict[str, str]] = []
    for r in db.execute(
        "SELECT origin, status, last_error FROM crawl_queue "
        "WHERE last_error != '' ORDER BY updated_at DESC LIMIT 10"
    ):
        recent_errors.append(
            {
                "component": "crawler",
                "origin": str(r["origin"]),
                "status": str(r["status"]),
                "error": str(r["last_error"])[:64],
            }
        )
    for r in db.execute(
        "SELECT provider_id, last_status, last_error FROM provider_health "
        "WHERE last_error != '' ORDER BY provider_id LIMIT 10"
    ):
        recent_errors.append(
            {
                "component": "provider",
                "origin": str(r["provider_id"]),
                "status": str(r["last_status"]),
                "error": str(r["last_error"])[:64],
            }
        )

    return {
        "profile": profile.name,
        "total_indexed_documents": total_docs,
        "documents_by_language": by_lang,
        "documents_by_source": by_source,
        "crawl_queue_size": queue_size,
        "crawl_queue_by_status": queue_by_status,
        "failed_crawl_jobs": failed_jobs,
        "documents_per_minute": docs_per_minute,
        "search_latency_ms": m_snap["latency_ms"],
        "cache_hit_rate": cache_hit_rate,
        "provider_cache_entries": cache_entries,
        "memory_usage": {
            "rss_mib": sample.rss_mib,
            "available_memory_mib": sample.available_memory_mib,
            "budget_mib": profile.memory_budget_mib,
        },
        "disk_usage": {
            "db_bytes": sample.db_bytes,
            "free_disk_bytes": sample.free_disk_bytes,
            "total_disk_bytes": sample.total_disk_bytes,
            "quota_bytes": profile.storage_quota_bytes,
        },
        "provider_availability": providers,
        "daily_network_usage": {
            "day": today,
            "requests": daily_requests,
            "bytes": daily_bytes,
        },
        "last_successful_synchronization": {
            "applied_seq": int(sync_row["applied_seq"]) if sync_row else 0,
            "updated_at": str(sync_row["updated_at"]) if sync_row else None,
        },
        "crawler": {
            "paused": bool(crawl_row["paused"]) if crawl_row else True,
            "pause_reason": str(crawl_row["pause_reason"]) if crawl_row else "unknown",
        },
        "recent_errors": recent_errors[:15],
    }


def render_admin_html(snapshot: dict[str, Any]) -> str:
    """Render a minimal self-contained RTL HTML dashboard with zero external assets."""
    import html

    def _kv_rows(mapping: dict[str, Any]) -> str:
        if not mapping:
            return "<tr><td colspan='2'>—</td></tr>"
        return "".join(
            f"<tr><td>{html.escape(str(k))}</td><td>{html.escape(str(v))}</td></tr>"
            for k, v in mapping.items()
        )

    errs = (
        "".join(
            f"<li>[{html.escape(e['component'])}] {html.escape(e['origin'])}: "
            f"{html.escape(e['error'])}</li>"
            for e in snapshot.get("recent_errors", [])
        )
        or "<li>خطایی ثبت نشده است.</li>"
    )
    lat = snapshot["search_latency_ms"]
    mem = snapshot["memory_usage"]
    disk = snapshot["disk_usage"]
    net = snapshot["daily_network_usage"]
    sync = snapshot["last_successful_synchronization"]
    crawler = snapshot["crawler"]
    return (
        "<!doctype html><html lang='fa' dir='rtl'><head><meta charset='utf-8'>"
        "<meta name='viewport' content='width=device-width,initial-scale=1'>"
        "<title>مدیریت سرچو</title>"
        "<style>body{font-family:system-ui,sans-serif;max-width:960px;margin:2rem auto;"
        "padding:0 1rem;background:#fafaf9;color:#1c1917}table{border-collapse:collapse;width:100%;"
        "margin:.5rem 0 1.5rem}td,th{border:1px solid #d6d3d1;padding:.4rem .6rem;text-align:right}"
        ".grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:.8rem}"
        ".card{background:#fff;border:1px solid #e7e5e4;border-radius:8px;padding:.8rem}</style></head>"
        "<body><h1>داشبورد مدیریت سرچو</h1>"
        "<div class='grid'>"
        f"<div class='card'><b>اسناد نمایه‌شده</b><div>{snapshot['total_indexed_documents']}</div></div>"
        f"<div class='card'><b>صف خزش</b><div>{snapshot['crawl_queue_size']}</div></div>"
        f"<div class='card'><b>کارهای ناموفق</b><div>{snapshot['failed_crawl_jobs']}</div></div>"
        f"<div class='card'><b>تأخیر جست‌وجو p95</b><div>{lat['p95']} ms</div></div>"
        f"<div class='card'><b>نرخ کش</b><div>{snapshot['cache_hit_rate']}</div></div>"
        f"<div class='card'><b>سند در دقیقه</b><div>{snapshot['documents_per_minute']}</div></div>"
        f"<div class='card'><b>رم RSS / آزاد</b><div>{mem['rss_mib']} / {mem['available_memory_mib']} MiB</div></div>"
        f"<div class='card'><b>دیسک آزاد</b><div>{disk['free_disk_bytes']} B</div></div>"
        f"<div class='card'><b>ترافیک امروز</b><div>{net['requests']} req / {net['bytes']} B</div></div>"
        f"<div class='card'><b>آخرین همگام‌سازی</b><div>seq {html.escape(str(sync['applied_seq']))}</div></div>"
        f"<div class='card'><b>وضعیت خزنده</b><div>{'متوقف' if crawler['paused'] else 'فعال'}</div></div>"
        "</div>"
        f"<h2>اسناد بر اساس زبان</h2><table>{_kv_rows(snapshot['documents_by_language'])}</table>"
        f"<h2>اسناد بر اساس منبع</h2><table>{_kv_rows(snapshot['documents_by_source'])}</table>"
        f"<h2>خطاهای اخیر (بی‌نام)</h2><ul>{errs}</ul></body></html>"
    )

"""Staged offline crawl benchmark (1,000 / 10,000 pages) plus long-text FA/EN dedup benchmark.

Supports strict memory bounds via the project's ResourceProfile and reports elapsed time,
CPU time, peak RSS (when available on OS), DB size, document count and local search p95.
Zero external network access.
"""

import argparse
import collections
import json
import math
import sys
import tempfile
import time
from pathlib import Path

from sarchu.crawler import (
    CrawlConfig,
    CrawlLicenseRule,
    crawl_batch,
    reset_signature_cache,
    signature_cache_stats,
)
from sarchu.fetch import FetchResponse
from sarchu.policy import (
    SourcePolicy,
    configure_crawler,
    record_robots,
    set_global_pause,
    set_source_policy,
)
from sarchu.queue import enqueue
from sarchu.resources import get_profile, sample_system_resources
from sarchu.search import Search, retrieve
from sarchu.store import Document, database, upsert

T0 = 1_767_225_600.0
QUERIES = ("SarchuScale", "مقاله", "هندسه", "geometry", "algorithm", "مریم میرزاخانی")


def _pct(vals: list[float], q: float) -> float | None:
    if not vals:
        return None
    s = sorted(vals)
    idx = max(0, min(len(s) - 1, math.ceil(q * len(s)) - 1))
    return round(s[idx], 3)


def run_long_text_dedup_bench(*, doc_count: int = 100, words_per_doc: int = 1200) -> dict:
    """Measure repeated _existing_signatures + duplicate checks on long FA/EN articles."""
    from sarchu.crawler import _existing_signatures
    from sarchu.extract import classify_duplicate, extract_html

    reset_signature_cache()
    with tempfile.TemporaryDirectory(prefix="sarchu-long-dedup-") as tmp:
        db_path = Path(tmp) / "long.db"
        with database(db_path, write=True) as db, db:
            for i in range(doc_count):
                lang = "fa" if i % 2 == 0 else "en"
                if lang == "fa":
                    body = " ".join(f"واژه{i}ن{w} هندسه" for w in range(words_per_doc))
                    title = f"مقاله بلند {i}"
                else:
                    body = " ".join(f"term{i}n{w} geometry" for w in range(words_per_doc))
                    title = f"Long Article {i}"
                upsert(
                    db,
                    Document(
                        url=f"https://long.invalid/{i}",
                        title=title,
                        lang=lang,
                        content_level="full_text",
                        license="synthetic",
                        text=body,
                    ),
                )
        total_chars = 0
        with database(db_path) as db:
            total_chars = int(
                db.execute("SELECT COALESCE(SUM(length(body)), 0) FROM documents").fetchone()[0]
            )
            sample_html = (
                "<html lang='fa'><head><title>New Long</title></head><body><main><p>"
                + " ".join(f"تازه{w} الگوریتم" for w in range(words_per_doc))
                + "</p></main></body></html>"
            ).encode()
            page = extract_html(sample_html, page_url="https://long.invalid/new")
            t0 = time.perf_counter()
            cpu0 = time.process_time()
            # Simulate 20 consecutive incoming pages against the same archive.
            for _ in range(20):
                sigs = _existing_signatures(db, limit=500)
                dup = classify_duplicate(page, sigs)
                assert dup.kind == "unique"
            elapsed = round(time.perf_counter() - t0, 4)
            cpu_s = round(time.process_time() - cpu0, 4)
        return {
            "docs": doc_count,
            "total_chars": total_chars,
            "lookups": 20,
            "elapsed_s": elapsed,
            "cpu_s": cpu_s,
            "cache_stats": signature_cache_stats(),
        }


def run_offline_crawl_scale(
    *,
    total_pages: int = 10000,
    num_hosts: int = 20,
    batch_size: int = 20,
    profile_name: str = "small",
) -> dict:
    assert total_pages % num_hosts == 0
    pages_per_host = total_pages // num_hosts
    origins = [f"https://scale{i}.invalid" for i in range(num_hosts)]
    origin_index = {o: i for i, o in enumerate(origins)}
    profile = get_profile(profile_name)
    checkpoints = sorted(
        {p for p in (100, 500, 1000, 2500, 5000, 7500, total_pages) if p <= total_pages}
    )

    def fetcher(url: str, **kwargs) -> FetchResponse:
        origin, leaf = url.rsplit("/", 1)
        n = int(leaf)
        host = origin_index[origin]
        children = "".join(
            f'<a href="/{i}">next</a>' for i in range(n * 10 + 1, min(n * 10 + 11, pages_per_host))
        )
        lang = "fa" if host % 2 else "en"
        label = "مقاله هندسه" if lang == "fa" else "geometry article"
        words = " ".join(f"h{host}n{n}w{i}" for i in range(65))
        html = (
            f'<html lang="{lang}"><head><title>SarchuScale {host}x{n}</title></head>'
            f"<body><main><p>{label} {words}</p>{children}</main></body></html>"
        ).encode()
        return FetchResponse(url, 200, "text/html", html, len(html), None, None, None, (), ())

    reset_signature_cache()
    with tempfile.TemporaryDirectory(prefix="sarchu-crawl-10k-") as tmp:
        db_path = Path(tmp) / "scale.db"
        stages: list[dict] = []
        outcomes: collections.Counter[str] = collections.Counter()
        with database(db_path, write=True) as db:
            configure_crawler(
                db,
                user_agent="SarchuBot/0.3 (+https://github.com/Zhivar84/Sarchu)",
                max_global_in_flight=2,
                min_host_interval_seconds=3.0,
                now=T0,
            )
            for origin in origins:
                set_source_policy(
                    db,
                    SourcePolicy(
                        origin=origin,
                        allow_crawl=True,
                        license_decision="approved",
                        daily_request_limit=pages_per_host + 10,
                        daily_byte_limit=10 * 1024 * 1024,
                        min_interval_seconds=3.0,
                    ),
                )
                record_robots(
                    db, origin, status=200, body="User-agent: *\nAllow: /\n", fetched_at=T0
                )
                if not enqueue(db, origin + "/0", now=T0).accepted:
                    raise RuntimeError("seed rejected")
            set_global_pause(db, False, reason="scale-bench", now=T0)
            rules = {o: CrawlLicenseRule("synthetic", allow_full_text=True) for o in origins}
            pages = 0
            start = time.monotonic()
            cpu0 = time.process_time()
            step = 0
            while pages < total_pages:
                want = min(batch_size, total_pages - pages)
                wave = crawl_batch(
                    db,
                    db_path=db_path,
                    config=CrawlConfig(
                        max_pages=want,
                        max_concurrency=2,
                        revisit_seconds=None,
                        max_discovered_links_per_page=10,
                    ),
                    profile=profile,
                    license_rules=rules,
                    fetcher=fetcher,
                    now=T0 + 5.0 * (step + 1),
                )
                step += 1
                if wave["paused"] or wave["processed"] == 0:
                    raise RuntimeError(f"stopped early at {pages}: {wave}")
                outcomes.update(wave["outcomes"])
                pages += wave["processed"]
                if pages in checkpoints:
                    latencies: list[float] = []
                    for q in QUERIES * 2:
                        qs = time.perf_counter()
                        retrieve(db, Search(query=q, limit=10))
                        latencies.append((time.perf_counter() - qs) * 1000.0)
                    sample = sample_system_resources(db_path)
                    stage = {
                        "processed": pages,
                        "documents": int(
                            db.execute("SELECT count(*) FROM documents").fetchone()[0]
                        ),
                        "elapsed_s": round(time.monotonic() - start, 3),
                        "crawl_cpu_s": round(time.process_time() - cpu0, 3),
                        "db_bytes": sample.db_bytes,
                        "rss_mib": sample.rss_mib if sample.rss_mib > 0 else None,
                        "search_p95_ms": _pct(latencies, 0.95),
                    }
                    stages.append(stage)
                    print(stage, file=sys.stderr, flush=True)
            integrity = db.execute("PRAGMA integrity_check").fetchone()[0]
        return {
            "total_pages": total_pages,
            "num_hosts": num_hosts,
            "profile": profile_name,
            "stages": stages,
            "outcomes": dict(outcomes),
            "integrity": integrity,
            "cache_stats": signature_cache_stats(),
        }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pages", type=int, default=10000)
    parser.add_argument("--hosts", type=int, default=20)
    parser.add_argument("--long-docs", type=int, default=100)
    parser.add_argument("--long-words", type=int, default=1200)
    parser.add_argument("--skip-long", action="store_true")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    result: dict = {}
    if not args.skip_long:
        result["long_text_dedup"] = run_long_text_dedup_bench(
            doc_count=args.long_docs, words_per_doc=args.long_words
        )
    result["crawl_scale"] = run_offline_crawl_scale(total_pages=args.pages, num_hosts=args.hosts)
    text = json.dumps(result, indent=2)
    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

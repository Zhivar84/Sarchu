"""Linux offline load test: crawl 1,000 linked fixtures while querying a temporary index.

Only loopback HTTP is used. --source, if supplied, is read-only and copied via SQLite backup.
The synthetic sources use a simulated clock. Throughput excludes real network latency.
"""

import argparse
import collections
import json
import math
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

try:
    import resource
except ImportError:  # Windows
    resource = None  # type: ignore[assignment]

import httpx

from sarchu.crawler import CrawlConfig, CrawlLicenseRule, crawl_batch
from sarchu.fetch import FetchResponse
from sarchu.policy import (
    SourcePolicy,
    configure_crawler,
    record_robots,
    set_global_pause,
    set_source_policy,
)
from sarchu.queue import enqueue
from sarchu.resources import get_profile
from sarchu.store import database

ORIGINS = [f"https://pilot{i}.invalid" for i in range(10)]
QUERIES = ("SarchuFixture", "مقاله", "هندسه", "geometry", "algorithm", "مریم میرزاخانی")
T0 = 1767225600.0


def fixture(url, **kwargs):
    origin, leaf = url.rsplit("/", 1)
    n = int(leaf)
    host = ORIGINS.index(origin)
    assert 0 <= n < 100
    children = "".join(f'<a href="/{i}">next</a>' for i in range(n * 10 + 1, min(n * 10 + 11, 100)))
    lang = "fa" if host % 2 else "en"
    label = "مقاله هندسه" if lang == "fa" else "geometry article"
    words = " ".join(f"ref{host}n{n}w{i}" for i in range(65))
    html = (
        f'<html lang="{lang}"><head><title>SarchuFixture {host}x{n}</title></head>'
        f"<body><main><p>{label} {words}</p>{children}</main></body></html>"
    ).encode()
    return FetchResponse(url, 200, "text/html", html, len(html), None, None, None, (), ())


def percentile(times, q):
    return round(sorted(times)[math.ceil(len(times) * q) - 1], 3) if times else None


def load(path, db):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    server = subprocess.Popen(
        [sys.executable, "-m", "sarchu", "--db", str(path), "serve", "--port", str(port)],
        env={**os.environ, "SARCHU_ONLINE_ENABLED": "0"},
        stdout=subprocess.DEVNULL,
    )
    done = threading.Event()
    latencies = []
    errors = collections.Counter()
    counts = collections.Counter()
    stages = []

    def reader():
        with httpx.Client(
            base_url=f"http://127.0.0.1:{port}", timeout=5, trust_env=False
        ) as client:
            for i in range(100):
                try:
                    if client.get("/health/live").status_code == 200:
                        break
                except httpx.HTTPError:
                    pass
                time.sleep(0.1)
            else:
                return
            i = 0
            ready.set()
            while not done.is_set():
                start = time.monotonic()
                try:
                    resp = client.post(
                        "/v1/search/orchestrate",
                        json={"mode": "local", "query": QUERIES[i % len(QUERIES)]},
                    )
                    if resp.status_code != 200:
                        errors[str(resp.status_code)] += 1
                    else:
                        counts["hits" if resp.json()["items"] else "empty"] += 1
                except (httpx.HTTPError, ValueError, KeyError) as err:
                    errors[type(err).__name__] += 1
                latencies.append(1000 * (time.monotonic() - start))
                i += 1
                done.wait(max(0, 0.2 - (time.monotonic() - start)))

    ready = threading.Event()
    thread = threading.Thread(target=reader, daemon=True)
    thread.start()
    try:
        if not ready.wait(15):
            raise RuntimeError("local server failed to start")
        initial = db.execute("select count(*) from documents").fetchone()[0]
        by_host = {o: CrawlLicenseRule("synthetic", allow_full_text=True) for o in ORIGINS}
        outcomes = collections.Counter()
        pages = 0
        start = time.monotonic()
        cpu = time.process_time()
        for step in range(100):
            wave = crawl_batch(
                db,
                db_path=path,
                config=CrawlConfig(max_pages=10, max_concurrency=2, revisit_seconds=None),
                profile=get_profile("small"),
                license_rules=by_host,
                fetcher=fixture,
                now=T0 + 5 * (step + 1),
            )
            if wave["paused"] or wave["processed"] != 10:
                raise RuntimeError(f"unexpected wave {step}: {wave}")
            outcomes.update(wave["outcomes"])
            pages += wave["processed"]
            if pages in (100, 500, 1000):
                stage = dict(
                    processed=pages,
                    elapsed_s=round(time.monotonic() - start, 3),
                    crawl_cpu_s=round(time.process_time() - cpu, 3),
                    added=db.execute("select count(*) from documents").fetchone()[0] - initial,
                    crawler_peak_mib=(
                        round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 2)
                        if resource is not None
                        else None
                    ),
                    http_p95_ms=percentile(latencies, 0.95),
                )
                stages.append(stage)
                print(stage, file=sys.stderr, flush=True)
    finally:
        done.set()
        thread.join(timeout=8)
        server.terminate()
        server.wait(timeout=10)
    if not latencies:
        raise RuntimeError("no concurrent searches")
    return dict(
        initial=initial,
        stages=stages,
        outcomes=dict(outcomes),
        http=dict(
            requests=len(latencies),
            errors=dict(errors),
            results=dict(counts),
            p50_ms=percentile(latencies, 0.5),
            p95_ms=percentile(latencies, 0.95),
            p99_ms=percentile(latencies, 0.99),
            max_ms=max(latencies),
        ),
        server_peak_mib=(
            round(resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / 1024, 2)
            if resource is not None
            else None
        ),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="sarchu-offline-test-") as tmp:
        path = Path(tmp) / "test.db"
        if args.source:
            source = sqlite3.connect(args.source.resolve().as_uri() + "?mode=ro", uri=True)
            dest = sqlite3.connect(path)
            try:
                source.backup(dest)
            finally:
                dest.close()
                source.close()
        with database(path, write=True) as db:
            if db.execute("select count(*) from crawl_queue").fetchone()[0]:
                raise ValueError("use a corpus with an empty crawl queue")
            configure_crawler(
                db,
                user_agent="SarchuBot/0.3 (+https://github.com/Zhivar84/Sarchu)",
                max_global_in_flight=2,
                min_host_interval_seconds=3.0,
                now=T0,
            )
            for origin in ORIGINS:
                set_source_policy(
                    db,
                    SourcePolicy(
                        origin=origin,
                        allow_crawl=True,
                        license_decision="approved",
                        daily_request_limit=110,
                        daily_byte_limit=1024**2,
                        min_interval_seconds=3.0,
                    ),
                )
                record_robots(
                    db, origin, status=200, body="User-agent: *\nAllow: /\n", fetched_at=T0
                )
                if not enqueue(db, origin + "/0", now=T0).accepted:
                    raise RuntimeError("seed rejected")
            set_global_pause(db, False, reason="offline-test", now=T0)
            report = load(path, db)
            report["integrity"] = db.execute("pragma integrity_check").fetchone()[0]
            report["queue"] = dict(
                db.execute("select status,count(*) from crawl_queue group by status")
            )
        report["db_bytes"] = path.stat().st_size
        print(json.dumps(report, indent=2))
        if (
            report["integrity"] != "ok"
            or report["stages"][-1]["added"] != 1000
            or report["http"]["errors"]
        ):
            raise SystemExit(1)


if __name__ == "__main__":
    main()

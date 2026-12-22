"""Real-data scale stations (P05-3..P05-5) and localhost HTTP load test (P08-3/P08-4).

Combines Project Gutenberg public-domain metadata (via tools/catalog.py),
OpenAlex CC0 scientific works (DOI + reconstructed abstracts) and crawled
pilot articles. Never modifies system services or binds beyond 127.0.0.1.
"""

import concurrent.futures
import json
import math
import shutil
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

from sarchu.search import Search, retrieve
from sarchu.store import database, ingest, stats, verify

UA = "SarchuBot/0.2 (+https://github.com/Zhivar84/Sarchu)"
GUTENBERG_URL = "https://www.gutenberg.org/cache/epub/feeds/pg_catalog.csv.gz"
QUERIES = [
    ("Maryam Mirzakhani", ["en"]),
    ("مریم میرزاخانی", ["fa"]),
    ("hyperbolic geometry", ["en"]),
    ("information retrieval", ["en"]),
    ("algorithm", ["en"]),
    ("Shakespeare", ["en"]),
    ("sqlite", ["en"]),
    ("machine learning", ["en"]),
    ("quantum mechanics", ["en"]),
    ("unobtainiumxyz", ["en"]),
]


def _pct(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    idx = max(0, min(len(s) - 1, math.ceil(p * len(s)) - 1))
    return round(s[idx], 3)


def _mem_available_mib() -> int:
    for line in Path("/proc/meminfo").read_text().splitlines():
        if line.startswith("MemAvailable:"):
            return int(line.split()[1]) // 1024
    return -1


def _reconstruct_abstract(inv: dict | None) -> str:
    if not inv or not isinstance(inv, dict):
        return ""
    pos: dict[int, str] = {}
    for word, indices in inv.items():
        for i in indices:
            if isinstance(i, int) and 0 <= i < 2000:
                pos[i] = word
    return " ".join(pos[i] for i in sorted(pos))[:8000]


def fetch_openalex(out_jsonl: Path, *, pages: int = 5, per_page: int = 200) -> int:
    topics = [
        "Maryam Mirzakhani",
        "hyperbolic geometry",
        "information retrieval",
        "machine learning",
        "quantum mechanics",
    ]
    count = 0
    seen: set[str] = set()
    with out_jsonl.open("w", encoding="utf-8") as fh:
        for topic in topics[:pages]:
            q = urllib.parse.quote(topic)
            url = f"https://api.openalex.org/works?search={q}&per-page={per_page}"
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=20) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            for w in data.get("results", []):
                oid = w.get("id")
                title = (w.get("title") or "").strip()
                if not oid or not title or oid in seen:
                    continue
                seen.add(oid)
                doi = w.get("doi")
                if isinstance(doi, str):
                    doi = doi.lower().removeprefix("https://doi.org/")
                    if not doi.startswith("10."):
                        doi = None
                else:
                    doi = None
                abstract = _reconstruct_abstract(w.get("abstract_inverted_index"))
                lang = (w.get("language") or "en")[:2].lower()
                if not lang.isascii() or not lang.isalpha():
                    lang = "en"
                pub = w.get("publication_date")
                pub_ts = f"{pub}T00:00:00Z" if isinstance(pub, str) and len(pub) == 10 else None
                concepts = [
                    str(c["display_name"])[:100]
                    for c in (w.get("concepts") or [])[:6]
                    if c.get("display_name")
                ]
                authors = [
                    str(a["author"]["display_name"])[:100]
                    for a in (w.get("authorships") or [])[:6]
                    if a.get("author", {}).get("display_name")
                ]
                doc = {
                    "url": str(oid),
                    "title": title[:500],
                    "lang": lang,
                    "kind": "paper",
                    "content_level": "abstract" if abstract else "metadata",
                    "license": "CC0-1.0-metadata (OpenAlex)",
                    "text": abstract,
                    "aliases": authors,
                    "topics": concepts,
                    "fetched_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                    "published_at": pub_ts,
                    "doi": doi,
                }
                fh.write(json.dumps(doc, ensure_ascii=False) + "\n")
                count += 1
            time.sleep(0.5)
    return count


def _measure_queries(db_path: Path, *, passes: int = 10) -> dict:
    lat: list[float] = []
    with database(db_path) as db:
        # Warm-up (measure cold once separately before warm passes)
        for q, langs in QUERIES:
            retrieve(db, Search(query=q, languages=langs))
        for _ in range(passes):
            for q, langs in QUERIES:
                t0 = time.perf_counter()
                retrieve(db, Search(query=q, languages=langs))
                lat.append((time.perf_counter() - t0) * 1000.0)
    return {
        "n": len(lat),
        "p50_ms": _pct(lat, 0.50),
        "p95_ms": _pct(lat, 0.95),
        "p99_ms": _pct(lat, 0.99),
    }


def _http_post(port: int, path: str, payload: dict) -> tuple[int, float]:
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}",
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            r.read()
            return r.status, (time.perf_counter() - t0) * 1000.0
    except Exception:
        return 0, (time.perf_counter() - t0) * 1000.0


def run_http_load(db_path: Path, *, port: int = 8790, steady_seconds: int = 60) -> dict:
    proc = subprocess.Popen(
        [sys.executable, "-m", "sarchu", "--db", str(db_path), "serve", "--port", str(port)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        for _ in range(50):
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/health/live", timeout=2) as r:
                    if r.status == 200:
                        break
            except Exception:
                time.sleep(0.2)

        ramps = {}
        for conc in (1, 4, 8):
            lats: list[float] = []
            errors = 0
            total = 40
            with concurrent.futures.ThreadPoolExecutor(max_workers=conc) as pool:
                futs = [
                    pool.submit(
                        _http_post,
                        port,
                        "/v1/search",
                        {
                            "query": QUERIES[i % len(QUERIES)][0],
                            "languages": QUERIES[i % len(QUERIES)][1],
                        },
                    )
                    for i in range(total)
                ]
                for fut in concurrent.futures.as_completed(futs):
                    status, ms = fut.result()
                    if status != 200:
                        errors += 1
                    lats.append(ms)
            ramps[f"c{conc}"] = {
                "requests": total,
                "errors": errors,
                "p50_ms": _pct(lats, 0.50),
                "p95_ms": _pct(lats, 0.95),
                "p99_ms": _pct(lats, 0.99),
            }

        # Steady run (~5 req/s for steady_seconds) mixing search and suggest.
        steady_lats: list[float] = []
        steady_errs = 0
        end = time.monotonic() + steady_seconds
        i = 0
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            pending = []
            while time.monotonic() < end:
                if i % 5 == 0:
                    pending.append(pool.submit(_http_post, port, "/v1/suggest", {"prefix": "مریم"}))
                else:
                    q, langs = QUERIES[i % len(QUERIES)]
                    pending.append(
                        pool.submit(
                            _http_post, port, "/v1/search", {"query": q, "languages": langs}
                        )
                    )
                i += 1
                time.sleep(0.2)
            for fut in pending:
                status, ms = fut.result()
                if status != 200:
                    steady_errs += 1
                steady_lats.append(ms)

        with urllib.request.urlopen(f"http://127.0.0.1:{port}/health/metrics", timeout=5) as r:
            server_metrics = json.loads(r.read().decode("utf-8"))

        return {
            "ramps": ramps,
            "steady": {
                "seconds": steady_seconds,
                "requests": len(steady_lats),
                "errors": steady_errs,
                "error_rate": round(steady_errs / max(1, len(steady_lats)), 4),
                "client_p50_ms": _pct(steady_lats, 0.50),
                "client_p95_ms": _pct(steady_lats, 0.95),
                "client_p99_ms": _pct(steady_lats, 0.99),
            },
            "server_metrics": server_metrics,
            "mem_available_mib_after": _mem_available_mib(),
        }
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()


def main() -> int:
    work = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("data/real_scale")
    work.mkdir(parents=True, exist_ok=True)
    pilot_db = Path(sys.argv[2]) if len(sys.argv) > 2 else None

    # 1. Fetch Gutenberg catalog CSV.gz + OpenAlex scientific papers.
    pg_gz = work / "pg_catalog.csv.gz"
    if not pg_gz.exists():
        req = urllib.request.Request(GUTENBERG_URL, headers={"User-Agent": UA})
        with urllib.request.urlopen(req, timeout=30) as r, pg_gz.open("wb") as fh:
            shutil.copyfileobj(r, fh)
    print("PG_GZ_BYTES", pg_gz.stat().st_size, flush=True)

    pg_jsonl = work / "gutenberg_all.jsonl"
    if not pg_jsonl.exists():
        subprocess.run(
            [
                sys.executable,
                "tools/catalog.py",
                str(pg_gz),
                "--limit",
                "100000",
                "--output",
                str(pg_jsonl),
            ],
            check=True,
        )
    pg_lines = pg_jsonl.read_text(encoding="utf-8").splitlines()
    print("PG_ELIGIBLE_DOCS", len(pg_lines), flush=True)

    oa_jsonl = work / "openalex.jsonl"
    if not oa_jsonl.exists():
        oa_count = fetch_openalex(oa_jsonl, pages=5, per_page=200)
    else:
        oa_count = len(oa_jsonl.read_text(encoding="utf-8").splitlines())
    print("OPENALEX_DOCS", oa_count, flush=True)

    # 2. Scale stations on real documents.
    targets = [n for n in (10_000, 25_000, 50_000) if n < len(pg_lines)] + [len(pg_lines)]
    stations = []
    final_db = work / "scale_final.sqlite3"
    for n in targets:
        db_path = work / f"scale_{n}.sqlite3"
        if db_path.exists():
            db_path.unlink()
        raw_chunk = "\n".join(pg_lines[:n]) + "\n"
        t0 = time.perf_counter()
        with database(db_path, write=True) as db:
            import io

            ingest(db, io.BytesIO(raw_chunk.encode("utf-8")), batch=500)
            with oa_jsonl.open("rb") as fh:
                rep_oa = ingest(db, fh, batch=200)
            if pilot_db and pilot_db.is_file():
                with database(pilot_db) as pdb:
                    pilot_rows = pdb.execute("SELECT * FROM documents").fetchall()
                    from sarchu.store import Document, upsert

                    with db:
                        for pr in pilot_rows:
                            upsert(
                                db,
                                Document(
                                    url=pr["url"],
                                    title=pr["title"],
                                    lang=pr["lang"],
                                    kind=pr["kind"],
                                    content_level=pr["level"],
                                    license=pr["license"],
                                    text=pr["body"],
                                    fetched_at=pr["fetched_at"],
                                ),
                            )
            db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            st = stats(db)
        import_s = round(time.perf_counter() - t0, 2)

        t1 = time.perf_counter()
        with database(db_path, write=True) as db:
            verify(db, rebuild=True)
            db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        rebuild_s = round(time.perf_counter() - t1, 2)

        q_clean = _measure_queries(db_path, passes=10)
        # Measure query latency while a concurrent writer inserts 500 rows.
        write_lats: list[float] = []
        stop = False
        import threading

        def writer():
            nonlocal stop
            with database(db_path, write=True) as wdb:
                with wdb:
                    from sarchu.store import Document, upsert

                    for idx in range(500):
                        upsert(
                            wdb,
                            Document(
                                url=f"https://bench.invalid/w/{idx}",
                                title=f"Concurrent write doc {idx} geometry",
                                lang="en",
                                kind="article",
                                content_level="abstract",
                                license="test-only",
                                text="concurrent indexing load probe",
                            ),
                        )
            stop = True

        wt = threading.Thread(target=writer)
        wt.start()
        with database(db_path) as rdb:
            while not stop:
                t_q = time.perf_counter()
                retrieve(rdb, Search(query="geometry"))
                write_lats.append((time.perf_counter() - t_q) * 1000.0)
        wt.join()
        with database(db_path) as cdb:
            doc_total = cdb.execute("SELECT count(*) FROM documents").fetchone()[0]
            wal_path = Path(str(db_path) + "-wal")
            wal_bytes = wal_path.stat().st_size if wal_path.exists() else 0

        station = {
            "station_pg": n,
            "openalex_inserted": rep_oa["inserted"],
            "documents_with_pilot": st["documents"],
            "documents_after_concurrent_writes": doc_total,
            "db_bytes": st["database_bytes"],
            "bytes_per_doc": round(st["database_bytes"] / max(1, st["documents"]), 1),
            "wal_bytes": wal_bytes,
            "import_s": import_s,
            "rebuild_s": rebuild_s,
            "mem_available_mib": _mem_available_mib(),
            "queries": q_clean,
            "concurrent_write_query_p95_ms": _pct(write_lats, 0.95),
        }
        stations.append(station)
        print("STATION", json.dumps(station), flush=True)
        if n == targets[-1]:
            shutil.copy2(db_path, final_db)
        else:
            db_path.unlink(missing_ok=True)
            Path(str(db_path) + "-wal").unlink(missing_ok=True)
            Path(str(db_path) + "-shm").unlink(missing_ok=True)

    # 3. HTTP load test against largest real DB.
    load_report = run_http_load(final_db, port=8790, steady_seconds=60)
    print("HTTP_LOAD", json.dumps(load_report), flush=True)

    summary = {
        "pg_gz_bytes": pg_gz.stat().st_size,
        "pg_eligible_docs": len(pg_lines),
        "openalex_docs": oa_count,
        "stations": stations,
        "http_load": load_report,
    }
    (work / "scale_load_report.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

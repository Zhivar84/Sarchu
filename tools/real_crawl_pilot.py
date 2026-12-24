"""Bounded real-world HTML crawl pilot using Sarchu's policy, queue, fetch and extract stack.

Strictly respects robots.txt, per-host interval (>=5s), concurrency (1/host, 2 global),
SSRF destination checks, 2 MiB decompressed cap and 15s deadline.
"""

import json
import sys
import time
from pathlib import Path

from sarchu.extract import extract_html
from sarchu.fetch import FetchError, FetchLimits, safe_fetch
from sarchu.policy import (
    SourcePolicy,
    configure_crawler,
    record_robots,
    set_global_pause,
    set_source_policy,
)
from sarchu.queue import complete, enqueue, fail, lease_next
from sarchu.store import Document, database, upsert

USER_AGENT = "SarchuBot/0.2 (+https://github.com/Zhivar84/Sarchu)"

SOURCES: dict[str, tuple[str, list[str]]] = {
    "https://docs.python.org": (
        "PSF-2.0",
        [
            "https://docs.python.org/3/tutorial/introduction.html",
            "https://docs.python.org/3/tutorial/controlflow.html",
            "https://docs.python.org/3/tutorial/datastructures.html",
            "https://docs.python.org/3/tutorial/modules.html",
            "https://docs.python.org/3/tutorial/errors.html",
            "https://docs.python.org/3/library/sqlite3.html",
            "https://docs.python.org/3/library/json.html",
            "https://docs.python.org/3/library/pathlib.html",
            "https://docs.python.org/3/library/urllib.parse.html",
            "https://docs.python.org/3/library/hashlib.html",
        ],
    ),
    "https://en.wikipedia.org": (
        "CC-BY-SA-4.0",
        [
            "https://en.wikipedia.org/wiki/Maryam_Mirzakhani",
            "https://en.wikipedia.org/wiki/Riemann_surface",
            "https://en.wikipedia.org/wiki/Hyperbolic_geometry",
            "https://en.wikipedia.org/wiki/Information_retrieval",
            "https://en.wikipedia.org/wiki/Web_crawler",
            "https://en.wikipedia.org/wiki/Search_engine",
            "https://en.wikipedia.org/wiki/Fields_Medal",
            "https://en.wikipedia.org/wiki/Bernhard_Riemann",
            "https://en.wikipedia.org/wiki/Omar_Khayyam",
            "https://en.wikipedia.org/wiki/Algorithm",
        ],
    ),
    "https://fa.wikipedia.org": (
        "CC-BY-SA-4.0",
        [
            "https://fa.wikipedia.org/wiki/%D9%85%D8%B1%DB%8C%D9%85_%D9%85%DB%8C%D8%B1%D8%B2%D8%A7%D8%AE%D8%A7%D9%86%DB%8C",
            "https://fa.wikipedia.org/wiki/%D9%85%D8%AF%D8%A7%D9%84_%D9%81%DB%8C%D9%84%D8%AF%D8%B2",
            "https://fa.wikipedia.org/wiki/%D9%87%D9%86%D8%AF%D8%B3%D9%87_%D9%87%D8%B0%D9%84%D9%88%D9%84%D9%88%DB%8C",
            "https://fa.wikipedia.org/wiki/%D8%B3%D8%B7%D8%AD_%D8%B1%DB%8C%D9%85%D8%A7%D9%86%DB%8C",
            "https://fa.wikipedia.org/wiki/%D8%A8%D8%B1%D9%86%D9%87%D8%A7%D8%B1%D8%AA_%D8%B1%DB%8C%D9%85%D8%A7%D9%86",
            "https://fa.wikipedia.org/wiki/%D8%AE%DB%8C%D8%A7%D9%85",
            "https://fa.wikipedia.org/wiki/%D8%A7%D9%84%DA%AF%D9%88%D8%B1%DB%8C%D8%AA%D9%85",
            "https://fa.wikipedia.org/wiki/%D8%A8%D8%A7%D8%B2%DB%8C%D8%A7%D8%A8%DB%8C_%D8%A7%D8%B7%D9%84%D8%A7%D8%B9%D8%A7%D8%AA",
            "https://fa.wikipedia.org/wiki/%D8%AE%D8%B2%D9%86%D8%AF%D9%87_%D9%88%D8%A8",
            "https://fa.wikipedia.org/wiki/%D9%85%D9%88%D8%AA%D9%88%D8%B1_%D8%AC%D8%B3%D8%AA%D8%AC%D9%88%DB%8C_%D9%88%D8%A8",
        ],
    ),
}


def main() -> int:
    out_dir = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("data/real_pilot")
    out_dir.mkdir(parents=True, exist_ok=True)
    db_path = out_dir / "pilot.sqlite3"
    limits = FetchLimits(
        max_redirects=5,
        max_compressed_bytes=2 * 1024 * 1024,
        max_decompressed_bytes=2 * 1024 * 1024,
        timeout_seconds=15.0,
    )
    now = time.time()
    report: list[dict] = []

    with database(db_path, write=True) as db:
        configure_crawler(
            db,
            user_agent=USER_AGENT,
            max_global_in_flight=2,
            min_host_interval_seconds=5.0,
            now=now,
        )
        for origin, (lic, urls) in SOURCES.items():
            set_source_policy(
                db,
                SourcePolicy(
                    origin=origin,
                    allow_crawl=True,
                    license_decision="approved",
                    daily_request_limit=50,
                    daily_byte_limit=50 * 1024 * 1024,
                    min_interval_seconds=5.0,
                    policy_note=f"Open-license pilot ({lic})",
                ),
            )
            try:
                rob = safe_fetch(f"{origin}/robots.txt", user_agent=USER_AGENT, limits=limits)
                rob_body = rob.body.decode("utf-8", "replace")
                record_robots(db, origin, status=rob.status, body=rob_body, fetched_at=time.time())
                print(f"ROBOTS {origin} status={rob.status} bytes={len(rob.body)}", flush=True)
            except FetchError as exc:
                print(f"ROBOTS_ERR {origin} {exc.reason}", flush=True)
                continue
            for url in urls:
                enqueue(db, url, now=time.time())

        set_global_pause(db, False, reason="real-pilot-30", now=time.time())

        while True:
            decision, item, lease = lease_next(db, now=time.time())
            if item is None or lease is None:
                if decision.reason == "queue-empty":
                    break
                if decision.reason == "no-eligible-item":
                    pending = db.execute(
                        "SELECT count(*) FROM crawl_queue WHERE status='pending'"
                    ).fetchone()[0]
                    if pending == 0:
                        break
                    time.sleep(1.0)
                    continue
                break

            lic = SOURCES[item.origin][0]
            try:
                resp = safe_fetch(item.url, user_agent=USER_AGENT, limits=limits)
                page = extract_html(
                    resp.body,
                    page_url=resp.url,
                    content_type=resp.content_type,
                    x_robots_tags=resp.x_robots_tags,
                )
                complete(
                    db,
                    item,
                    lease,
                    bytes_received=resp.compressed_bytes or len(resp.body),
                    now=time.time(),
                )
                stored = "skipped-noindex"
                if (
                    resp.status == 200
                    and not page.directives.noindex
                    and page.title
                    and len(page.text) >= 120
                ):
                    doc = Document(
                        url=page.canonical_url,
                        title=page.title,
                        lang=page.lang if page.lang in ("fa", "en", "ar") else "en",
                        kind="article",
                        content_level="full_text",
                        license=lic,
                        text=page.text[:250_000],
                        fetched_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                    )
                    with db:
                        stored = upsert(db, doc)
                entry = {
                    "origin": item.origin,
                    "url": resp.url,
                    "status": resp.status,
                    "compressed_bytes": resp.compressed_bytes,
                    "title": page.title,
                    "lang": page.lang,
                    "text_chars": len(page.text),
                    "noindex": page.directives.noindex,
                    "stored": stored,
                    "usable": bool(resp.status == 200 and page.title and len(page.text) >= 120),
                    "preview": page.text[:140].replace("\n", " "),
                }
            except FetchError as exc:
                fail(
                    db,
                    item,
                    lease,
                    error=exc.reason,
                    now=time.time(),
                    permanent=True,
                )
                entry = {
                    "origin": item.origin,
                    "url": item.url,
                    "error": exc.reason,
                    "usable": False,
                }
            report.append(entry)
            print(
                f"CRAWL {len(report):02d} usable={entry['usable']} "
                f"{entry.get('lang', '-')} chars={entry.get('text_chars', 0)} "
                f"title={str(entry.get('title', entry.get('error', '')))[:60]}",
                flush=True,
            )

        set_global_pause(db, True, reason="pilot-complete", now=time.time())

    usable = sum(1 for r in report if r["usable"])
    out_file = out_dir / "pilot_report.json"
    out_file.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"SUMMARY total={len(report)} usable={usable}/{len(report)} report={out_file}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

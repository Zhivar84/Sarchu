import argparse
import json
import os
import sqlite3
import sys
import time
from pathlib import Path

from .crawler import CrawlConfig, crawl_batch, recover_crawler
from .orchestrator import orchestrate_search
from .policy import set_global_pause
from .resources import evaluate_resource_pressure, get_profile, sample_system_resources
from .search import Search, retrieve
from .sources_registry import (
    approve_source,
    deny_source,
    list_sources,
    register_discovered_source,
    seed_default_sources,
)
from .store import database, delete, ingest, stats, verify


def main():
    parser = argparse.ArgumentParser(prog="sarchu")
    parser.add_argument(
        "--db", type=Path, default=Path(os.getenv("SARCHU_DB", "data/sarchu.sqlite3"))
    )
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("import").add_argument("file", type=Path)
    commands.add_parser("delete").add_argument("url")
    for action in ("stats", "verify", "rebuild"):
        commands.add_parser(action)

    search = commands.add_parser("search")
    search.add_argument("query")
    search.add_argument("--strict", action="store_true", help="Disable partial question matches")
    search.add_argument("--lang", action="append", default=[])

    orch = commands.add_parser("orchestrate")
    orch.add_argument("query")
    orch.add_argument("--mode", choices=("local", "online", "hybrid", "auto"), default="local")
    orch.add_argument("--lang", action="append", default=[])
    orch.add_argument("--consent", action="store_true")

    sources_cmd = commands.add_parser("sources")
    src_sub = sources_cmd.add_subparsers(dest="src_action", required=True)
    src_list = src_sub.add_parser("list")
    src_list.add_argument("--status", choices=("unverified", "approved", "denied"))
    src_list.add_argument("--category")
    src_list.add_argument("--lang")
    src_add = src_sub.add_parser("add")
    src_add.add_argument("origin")
    src_add.add_argument("--category", default="general")
    src_add.add_argument("--lang", default="und")
    src_add.add_argument("--license", default="")
    src_add.add_argument("--notes", default="")
    src_approve = src_sub.add_parser("approve")
    src_approve.add_argument("origin")
    src_approve.add_argument("--license", required=True)
    src_approve.add_argument("--daily-requests", type=int, default=100)
    src_approve.add_argument("--daily-bytes", type=int, default=10 * 1024 * 1024)
    src_approve.add_argument("--interval", type=float, default=5.0)
    src_deny = src_sub.add_parser("deny")
    src_deny.add_argument("origin")
    src_deny.add_argument("--reason", default="operator-denied")
    src_sub.add_parser("seed-defaults")

    crawl_cmd = commands.add_parser("crawl")
    crawl_cmd.add_argument("--max-pages", type=int, default=10)
    crawl_cmd.add_argument("--revisit-seconds", type=float, default=86400.0)
    crawl_cmd.add_argument("--profile", choices=("small", "medium", "large"))

    ctrl_cmd = commands.add_parser("crawl-control")
    ctrl_cmd.add_argument("control", choices=("pause", "resume", "recover"))
    ctrl_cmd.add_argument("--reason", default="cli-control")

    status_cmd = commands.add_parser("status")
    status_cmd.add_argument("--profile", choices=("small", "medium", "large"))

    commands.add_parser("serve").add_argument("--port", type=int, default=8790)
    args = parser.parse_args()
    try:
        if args.action != "import" and not args.db.is_file():
            raise ValueError("Import a JSONL file first.")
        if args.action == "serve":
            import uvicorn

            from .api import create_app

            uvicorn.run(
                create_app(args.db.resolve()),
                host="127.0.0.1",
                port=args.port,
                access_log=False,
                limit_concurrency=16,
            )
            return 0
        read_only = args.action in ("search", "stats", "status", "orchestrate") or (
            args.action == "sources" and args.src_action == "list"
        )
        with database(args.db, write=not read_only) as db:
            if args.action == "search":
                result = retrieve(
                    db, Search(query=args.query, languages=args.lang, allow_partial=not args.strict)
                )
                print(json.dumps(result, ensure_ascii=False, indent=2))
                return 0
            if args.action == "orchestrate":
                result = orchestrate_search(
                    db,
                    Search(query=args.query, languages=args.lang),
                    mode=args.mode,
                    consent=args.consent,
                    online_allowed=False,
                )
                print(json.dumps(result, ensure_ascii=False, indent=2))
                return 0
            if args.action == "status":
                profile = get_profile(args.profile)
                pressure = evaluate_resource_pressure(profile, sample_system_resources(args.db))
                print(json.dumps({"stats": stats(db), "resources": pressure}, indent=2))
                return 0
            if args.action == "sources":
                if args.src_action == "list":
                    result = {
                        "items": list_sources(
                            db, status=args.status, category=args.category, lang=args.lang
                        )
                    }
                elif args.src_action == "add":
                    added = register_discovered_source(
                        db,
                        args.origin,
                        category=args.category,
                        lang=args.lang,
                        license_hint=args.license,
                        discovered_from="cli",
                        notes=args.notes,
                    )
                    result = {"added": added, "status": "unverified"}
                elif args.src_action == "approve":
                    result = approve_source(
                        db,
                        args.origin,
                        license_label=args.license,
                        daily_request_limit=args.daily_requests,
                        daily_byte_limit=args.daily_bytes,
                        min_interval_seconds=args.interval,
                    )
                elif args.src_action == "deny":
                    result = deny_source(db, args.origin, reason=args.reason)
                else:
                    result = {"seeded_unverified": seed_default_sources(db)}
                print(json.dumps(result, ensure_ascii=False, indent=2))
                return 0
            if args.action == "crawl-control":
                if args.control == "recover":
                    result = recover_crawler(db)
                else:
                    set_global_pause(
                        db, args.control == "pause", reason=args.reason, now=time.time()
                    )
                    result = {"paused": args.control == "pause", "reason": args.reason}
                print(json.dumps(result, ensure_ascii=False, indent=2))
                return 0
            if args.action == "crawl":
                profile = get_profile(args.profile)
                result = crawl_batch(
                    db,
                    db_path=args.db,
                    profile=profile,
                    config=CrawlConfig(
                        max_pages=max(1, args.max_pages),
                        revisit_seconds=args.revisit_seconds,
                        max_concurrency=profile.crawler_concurrency,
                    ),
                )
                print(json.dumps(result, ensure_ascii=False, indent=2))
                return 0
            if args.action == "import":
                with args.file.open("rb") as src:
                    result = ingest(db, src)
            else:
                if args.action == "delete":
                    delete(db, args.url)
                if args.action in ("rebuild", "verify"):
                    verify(db, args.action == "rebuild")
                result = stats(db)
            print(json.dumps(result, ensure_ascii=False, indent=2))
            return 2 if result.get("rejected") else 0
    except (ValueError, OSError, sqlite3.Error) as exc:
        print("sarchu:", exc, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())

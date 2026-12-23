import argparse
import json
import os
import sqlite3
import sys
from pathlib import Path

from .search import Search, retrieve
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
        with database(args.db, write=args.action not in ("search", "stats")) as db:
            if args.action == "search":
                result = retrieve(
                    db, Search(query=args.query, languages=args.lang, allow_partial=not args.strict)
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

"""Install or verify the pinned 81,722-record benchmark from the full or compact ZIP."""

import argparse
import hashlib
import json
import shutil
import sqlite3
import tempfile
import zipfile
from pathlib import Path

DEFAULT_FOLDER = Path(__file__).resolve().parents[1] / "data" / "qa" / "bench"
ARCHIVE = "Sarchu-benchmark-81722-v9.zip"
ZIP_SHA256 = "5cbeae2591f31b375c05d4763a6148ec882bf601868c38674b3ebf9d7d4d3e61"
INPUTS_SHA256 = "576c79f0bd00aa9273c194a85f85e109448ef3a788b3855b69ad07dcb763adc0"
DOCUMENTS_SHA256 = "5815b32c175539b0e53f824bb269f3e77ac1a94c64ba0d313bb6ab754949ca41"
FILES = {
    "passages.db": "7e641ca4604c21a94f4d814dcd369f5e3678be66fba925ca060016efb005fce8",
    "cases.json": "1cbcdd3756c746f20e0fb4e78179c230e6c63f1a538e072b01716945f0fc00e4",
    "sources.json": "f79860e48b5eb9bebd2a0ab3985ac26c73e7d9b68e36fee4e2845e2262e43946",
}


def check(folder, *, require_snapshot=False):
    byte_identical = False
    for name, expected in FILES.items():
        with (folder / name).open("rb") as src:
            matches = hashlib.file_digest(src, "sha256").hexdigest() == expected
            if name == "passages.db":
                byte_identical = matches
            if not matches and (require_snapshot or name != "passages.db"):
                raise ValueError(f"{name} differs from the original benchmark")
    wal = folder / "passages.db-wal"
    if wal.exists() and wal.stat().st_size:
        raise ValueError("Nonempty WAL. Close writers and use a clean copy of the benchmark.")
    path = (folder / "passages.db").resolve()
    db = sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)
    try:
        if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
            raise ValueError("Database failed integrity_check")
        if db.execute("PRAGMA user_version").fetchone()[0] != 9:
            raise ValueError("Expected SQLite schema version 9")
        n = db.execute("SELECT COUNT(*) FROM documents").fetchone()[0]
        if n != 81722 or db.execute("SELECT COUNT(*) FROM crawl_queue").fetchone()[0]:
            raise ValueError("Unexpected corpus size or crawl queue")
        digest = hashlib.sha256()
        for row in db.execute("SELECT digest FROM documents ORDER BY id"):
            digest.update(row[0].encode("ascii"))
        if digest.hexdigest() != DOCUMENTS_SHA256:
            raise ValueError("Ordered document digests differ from the benchmark")
        if db.execute("select count(*) from search_rows").fetchone()[0] != n:
            raise ValueError("Search index size mismatch")
    finally:
        db.close()
    return {
        "documents": n,
        "original_sqlite_bytes": byte_identical,
        "schema": 9,
        "questions": len(json.loads((folder / "cases.json").read_text(encoding="utf-8"))),
    }


def restore(archive, folder):
    if folder.exists():
        raise ValueError(f"{folder} exists. Use --check or choose another --dest.")
    folder.parent.mkdir(parents=True, exist_ok=True)
    with archive.open("rb") as src:
        archive_id = hashlib.file_digest(src, "sha256").hexdigest()
        if archive_id not in {ZIP_SHA256, INPUTS_SHA256}:
            raise ValueError(f"Expected {ARCHIVE} or Sarchu-benchmark-81722-inputs.zip")
        src.seek(0)
        with tempfile.TemporaryDirectory(dir=folder.parent) as tmp, zipfile.ZipFile(src) as z:
            staging = Path(tmp) / "bench"
            staging.mkdir()
            full = archive_id == ZIP_SHA256
            prefix = "data/qa/bench/" if full else ""
            names = (
                (*FILES, "NOTICE.txt", "manifest.json")
                if full
                else ("cases.json", "sources.json", "NOTICE.txt")
            )
            for name in names:
                with z.open(prefix + name) as inp, (staging / name).open("xb") as out:
                    shutil.copyfileobj(inp, out)
            if not full:
                from sarchu.store import database, ingest

                with database(staging / "passages.db", write=True) as db:
                    for part, count in (("passages.jsonl", 3170), ("books.jsonl", 78552)):
                        with z.open(part) as inp:
                            result = ingest(db, inp)
                        if result["inserted"] != count or result["rejected"]:
                            raise ValueError(f"Unexpected import result for {part}")
            report = check(staging, require_snapshot=full)
            staging.rename(folder)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "archive", nargs="?", type=Path, help=ARCHIVE + " or Sarchu-benchmark-81722-inputs.zip"
    )
    parser.add_argument("--dest", type=Path, default=DEFAULT_FOLDER)
    parser.add_argument("--check", action="store_true", help="Verify an existing installation")
    args = parser.parse_args()
    if args.check == bool(args.archive):
        parser.error("Provide the ZIP path or use --check")
    try:
        report = check(args.dest) if args.check else restore(args.archive, args.dest)
    except (OSError, ValueError, sqlite3.Error, zipfile.BadZipFile) as exc:
        parser.error(str(exc))
    print(json.dumps({**report, "database": str(args.dest / "passages.db")}, indent=2))


if __name__ == "__main__":
    main()

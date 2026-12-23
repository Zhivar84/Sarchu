"""Offline cold-start and repeated large-document checks through SignatureCache.classify.

The default fixture has 500 similarly sized documents, all over the 4,096-shingle
per-document cache threshold. This tests a worst case, not an average web sample.
No network. SQLite setup and the actual classifier run in separate processes.
"""

import argparse
import json
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from sarchu.crawler import SignatureCache
from sarchu.extract import extract_html
from sarchu.store import Document, database, upsert


def peak_mib():
    if not sys.platform.startswith("linux"):
        return None
    import resource

    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 2)


def text_for(idx, words):
    return " ".join(f"w{idx}x{i}" for i in range(words))


def create(path, count, words):
    with database(path, write=True) as db:
        for i in range(count):
            with db:
                upsert(
                    db,
                    Document(
                        url=f"https://bench.invalid/{i}",
                        title=f"Text {i}",
                        license="synthetic",
                        lang="en",
                        content_level="full_text",
                        text=text_for(i, words),
                    ),
                )


def page(body):
    return extract_html(
        f'<html lang="en"><title>Probe</title><main><p>{body}</p></main></html>'.encode(),
        page_url="https://other.invalid/new",
    )


def measure(path, words):
    cache = SignatureCache()
    with database(path) as db:
        count = db.execute("select count(*) from documents").fetchone()[0]
        target = db.execute("select url,body from documents order by id limit 1").fetchone()
        probes = [
            ("cold_exact", page(target["body"]), "exact"),
            ("warm_exact", page(target["body"]), "exact"),
            ("warm_unrelated", page(text_for("probe", words)), "unique"),
            ("warm_near", page(target["body"] + " additional detail"), "near"),
        ]
        out = {
            "documents": count,
            "words_per_doc": words,
            "baseline_peak_mib": peak_mib(),
            "checks": [],
        }
        for label, probe, expected in probes:
            before = cache.stats()["disk_fallback_reads"]
            cpu = time.process_time()
            start = time.monotonic()
            result = cache.classify(db, probe)
            stats = cache.stats()
            row = dict(
                test=label,
                elapsed_s=round(time.monotonic() - start, 5),
                cpu_s=round(time.process_time() - cpu, 5),
                peak_mib=peak_mib(),
                fallback_reads=stats["disk_fallback_reads"] - before,
                kind=result.kind,
            )
            out["checks"].append(row)
            print(row, file=sys.stderr, flush=True)
            if result.kind != expected or (
                expected != "unique" and result.matched_url != target["url"]
            ):
                raise ValueError(f"{label} failed, got {result}")
        out["stats"] = cache.stats()
        return out


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--documents", type=int, default=500)
    parser.add_argument("--words", type=int, default=6000)
    parser.add_argument("--measure", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not 1 <= args.documents <= 500 or not 100 <= args.words <= 20000:
        parser.error("Use 1..500 documents and 100..20000 words")
    if args.measure:
        print(json.dumps(measure(args.measure, args.words), indent=2))
        return
    with tempfile.TemporaryDirectory(prefix="sarchu-sig-") as tmp:
        path = Path(tmp) / "benchmark.db"
        create(path, args.documents, args.words)
        subprocess.run(
            [sys.executable, __file__, "--measure", str(path), "--words", str(args.words)],
            check=True,
        )


if __name__ == "__main__":
    main()

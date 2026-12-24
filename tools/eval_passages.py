"""Offline bilingual passage retrieval benchmark. See docs/PASSAGES.md."""

import argparse
import hashlib
import json
import math
import sqlite3
import sys
import time
from pathlib import Path

from pydantic import ValidationError

from sarchu.search import Search, retrieve
from sarchu.store import Document, database, upsert

LICENSES = {
    "fa": "PQuAD (AUT-NLP), Persian Wikipedia contributors, CC BY-SA 4.0",
    "en": "SQuAD v1.1 (Rajpurkar et al.), English Wikipedia contributors, CC BY-SA 4.0",
}


def digest(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def build(folder, fa, en):
    """Emit isolated fixtures, never write directly to a serving database."""
    folder.mkdir(parents=True, exist_ok=False)
    cases = []
    summary = {}
    with database(folder / "passages.db", write=True) as db, db:
        for lang, source in [("fa", fa), ("en", en)]:
            raw = source.read_bytes()
            articles = json.loads(raw)["data"]
            split_by_title = {
                title: ("dev" if i % 4 == 0 else "heldout")
                for i, title in enumerate(sorted({a["title"] for a in articles}, key=digest))
            }
            total = skipped = count = 0
            for i, article in enumerate(articles):
                title = article["title"]
                for j, paragraph in enumerate(article["paragraphs"]):
                    url = f"https://passages.invalid/{lang}/{i}/{j}"
                    doc = Document(
                        url=url,
                        lang=lang,
                        title=title.replace("_", " "),
                        text=paragraph["context"],
                        content_level="abstract",
                        license=LICENSES[lang],
                    )
                    if upsert(db, doc) != "inserted":
                        raise ValueError("duplicate passage ID")
                    total += 1
                    for qa in paragraph["qas"]:
                        if qa.get("is_impossible") or not qa["answers"]:
                            skipped += 1
                            continue
                        # Only the query and source ID are used for scoring. Never index answers.
                        cases.append(
                            {
                                "split": split_by_title[title],
                                "lang": lang,
                                "url": url,
                                "key": digest(lang + ":" + str(qa["id"])),
                                "query": qa["question"],
                            }
                        )
                        count += 1
            summary[lang] = dict(
                sha256=hashlib.sha256(raw).hexdigest(),
                articles=len(articles),
                passages=total,
                answerable=count,
                excluded_unanswerable=skipped,
            )
    cases.sort(key=lambda c: c["key"])
    (folder / "cases.json").write_text(json.dumps(cases, ensure_ascii=False), encoding="utf-8")
    (folder / "sources.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary


def sample(folder, split, per_language):
    cases = json.loads((folder / "cases.json").read_text(encoding="utf-8"))
    return {
        lang: [c for c in cases if c["lang"] == lang and c["split"] == split][:per_language]
        for lang in LICENSES
    }


def score(db, cases):
    if not cases:
        raise ValueError("no questions for this language and split")
    ranks = []
    durations = []
    invalid = partial = empty = 0
    for case in cases:
        started = time.perf_counter()
        try:
            result = retrieve(db, Search(query=case["query"], limit=10))
        except ValueError as exc:
            if not isinstance(exc, ValidationError) and str(exc) not in {
                "too-many-terms",
                "empty-query",
                "unclosed-quote",
            }:
                raise
            invalid += 1
            ranks.append(0)
            continue
        durations.append((time.perf_counter() - started) * 1000)
        partial += int("fts5-partial" in result["retrievers"])
        empty += int(not result["items"])
        ranks.append(
            next(
                (
                    i
                    for i, item in enumerate(result["items"], 1)
                    if item["source_url"] == case["url"]
                ),
                0,
            )
        )
    n = len(cases)
    durations.sort()
    return dict(
        n=n,
        invalid=invalid,
        empty=empty,
        partial=partial,
        top1=ranks.count(1),
        top10=n - ranks.count(0),
        hit_at_10=round(1 - ranks.count(0) / n, 4),
        mrr_at_10=round(sum(1 / r for r in ranks if r) / n, 4),
        latency_ms={
            f"p{p}": round(durations[math.ceil(p * len(durations) / 100) - 1], 3)
            for p in (50, 95, 99)
        }
        if durations
        else {},
    )


def evaluate(folder, split, per_language):
    cases = sample(folder, split, per_language)
    path = folder / "passages.db"
    with database(path) as db:
        return dict(
            split=split,
            sqlite=sqlite3.sqlite_version,
            db_bytes=path.stat().st_size,
            documents=db.execute("SELECT COUNT(*) FROM documents").fetchone()[0],
            sources=json.loads((folder / "sources.json").read_text(encoding="utf-8")),
            scores={lang: score(db, rows) for lang, rows in cases.items()},
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    prepare = sub.add_parser("build")
    prepare.add_argument("folder", type=Path)
    prepare.add_argument("--fa", type=Path, required=True)
    prepare.add_argument("--en", type=Path, required=True)
    run = sub.add_parser("run")
    run.add_argument("folder", type=Path)
    run.add_argument("--split", choices=["dev", "heldout"], default="dev")
    run.add_argument("--per-language", type=int, default=250)
    args = parser.parse_args()
    if args.action == "build":
        report = build(args.folder, args.fa, args.en)
    else:
        if args.per_language < 1:
            parser.error("--per-language must be positive")
        report = evaluate(args.folder, args.split, args.per_language)
    if sys.platform == "linux":
        import resource

        report["process_peak_mib"] = round(
            resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 2
        )
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()

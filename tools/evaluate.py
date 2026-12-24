"""Evaluate the fixed demo, independent of any database used by the web UI."""

import csv
import json
import tempfile
from pathlib import Path
from statistics import median

from sarchu.search import Search, retrieve
from sarchu.store import database, ingest

ROOT = Path(__file__).resolve().parents[1] / "examples"


def evaluate():
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "eval.db"
        with database(path, write=True) as db, (ROOT / "demo.jsonl").open("rb") as f:
            ingest(db, f)
        with database(path) as db, (ROOT / "queries.tsv").open(encoding="utf-8", newline="") as src:
            for case in csv.DictReader(src, delimiter="\t"):
                expected = case["expected_title"]
                response = retrieve(db, Search(query=case["query"], languages=[case["language"]]))
                hits = [d["title"] for d in response["items"]]
                correct = not hits if expected == "-" else bool(hits) and expected == hits[0]
                yield dict(
                    **case,
                    first=hits[0] if hits else None,
                    correct=correct,
                    **response["timing_ms"],
                )


def main():
    rows = list(evaluate())
    for row in rows:
        print(json.dumps(row, ensure_ascii=False))
    for group in ("dev", "test"):
        cases = [r for r in rows if r["split"] == group]
        print(
            group,
            sum(c["correct"] for c in cases),
            "/",
            len(cases),
            "median retrieval ms",
            round(median(c["retrieval"] for c in cases), 3),
            "median overall ms",
            round(median(c["total"] for c in cases), 3),
        )

    if len(rows) != 30 or not all(row["correct"] for row in rows):
        raise SystemExit(1)


if __name__ == "__main__":
    main()

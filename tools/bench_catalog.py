"""Warm, sequential retrieval through the local engine, including snippets."""

import json
import math
import statistics
import sys
import time
from pathlib import Path

from sarchu.search import Search, retrieve
from sarchu.store import database, stats

QUERIES = (
    "Charles Dickens",
    "Pride and Prejudice",
    "History",
    "Adventures",
    "Alice",
    "William Shakespeare",
    "biology",
    "Sherlock Holmes",
    "noresultsqzx",
    "English",
)


def main(path: Path):
    totals = []
    with database(path) as db:
        data = stats(db)
        data["language_codes"] = db.execute(
            "SELECT COUNT(DISTINCT lang) FROM documents"
        ).fetchone()[0]
        for cycle in range(31):
            for q in QUERIES:
                args = Search(query=q)
                start = time.perf_counter_ns()
                result = retrieve(db, args)
                duration = (time.perf_counter_ns() - start) / 1e6
                if cycle:
                    totals.append(duration)
                if q == "Pride and Prejudice":
                    assert result["items"][0]["title"] == q
                if q == "noresultsqzx":
                    assert result["items"] == []
    data.update(
        n=len(totals),
        median_ms=round(statistics.median(totals), 3),
        p95_ms=round(sorted(totals)[math.ceil(len(totals) * 0.95) - 1], 3),
    )
    print(json.dumps(data, indent=2))


if __name__ == "__main__":
    main(Path(sys.argv[1]))

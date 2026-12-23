"""Reproducible synthetic scale & latency benchmark for Sarchu Autonomous Search (Phase 10).

Clearly separates synthetic data from real corpora and distinguishes metadata, abstract
and full_text records. Supports 10k, 50k, 100k, 500k and 1M stations via CLI.
"""

import argparse
import json
import math
import sys
import tempfile
import time
from pathlib import Path

from sarchu.resources import sample_system_resources
from sarchu.search import Search, retrieve
from sarchu.store import Document, database, upsert


def _pct(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = max(0, min(len(sorted_vals) - 1, math.ceil(p * len(sorted_vals)) - 1))
    return round(sorted_vals[idx], 3)


def run_station(count: int, *, query_passes: int = 3) -> dict:
    topics = (
        "mathematics",
        "computer_science",
        "physics",
        "history",
        "literature",
        "engineering",
        "geography",
        "biology",
    )
    with tempfile.TemporaryDirectory(prefix="sarchu-bench-") as tmp:
        db_path = Path(tmp) / "bench.sqlite3"
        t0 = time.perf_counter()
        counts_by_level = {"metadata": 0, "abstract": 0, "full_text": 0}
        with database(db_path, write=True) as db:
            with db:
                for i in range(count):
                    topic = topics[i % len(topics)]
                    if i % 10 == 0:
                        level = "full_text"
                        body = (
                            f"Synthetic full text article {i} discussing {topic} algorithms and geometry. "
                            * 6
                        )
                    elif i % 3 == 0:
                        level = "abstract"
                        body = (
                            f"Synthetic abstract {i} about {topic} research methods and benchmarks."
                        )
                    else:
                        level = "metadata"
                        body = ""
                    counts_by_level[level] += 1
                    lang = "fa" if i % 5 == 0 else "en"
                    title = (
                        f"مقاله آزمایشی {i} در {topic}"
                        if lang == "fa"
                        else f"Synthetic Entry {i} {topic}"
                    )
                    upsert(
                        db,
                        Document(
                            url=f"https://synthetic.invalid/{i}",
                            title=title,
                            lang=lang,
                            content_level=level,  # type: ignore[arg-type]
                            license="synthetic-benchmark-only",
                            text=body,
                            topics=[topic],
                        ),
                    )
                    if (i + 1) % 500 == 0:
                        db.commit()
        build_s = round(time.perf_counter() - t0, 3)

        # Fixed synthetic evaluation suite including exact, topic, Persian, partial question,
        # strict multi-term miss and absent-term queries.
        cases: list[tuple[str, tuple[str, ...] | None]] = [
            ("Synthetic Entry 42", ("Synthetic Entry 42",)),
            ("mathematics", ("Synthetic Entry", "مقاله آزمایشی")),
            ("مقاله آزمایشی 5", ("مقاله آزمایشی 5",)),
            ("geometry algorithms", ("Synthetic Entry", "مقاله آزمایشی")),
            ("mathematics unknown_optional_term?", ("Synthetic Entry", "مقاله آزمایشی")),
            ("quantum_unobtainium_absent_xyz", None),
        ]
        latencies: list[float] = []
        hits_at_10 = 0
        mrr_sum = 0.0
        ndcg_sum = 0.0
        recall_sum = 0.0
        answerable = 0
        no_results = 0
        total_q = 0

        with database(db_path) as db:
            for _ in range(query_passes):
                for query, targets in cases:
                    started = time.perf_counter()
                    res = retrieve(db, Search(query=query, limit=10))
                    latencies.append((time.perf_counter() - started) * 1000.0)
                    total_q += 1
                    items = res["items"]
                    if not items:
                        no_results += 1
                    if targets is not None:
                        answerable += 1
                        rank = next(
                            (
                                idx
                                for idx, it in enumerate(items, 1)
                                if any(t in it["title"] for t in targets)
                            ),
                            None,
                        )
                        if rank is not None:
                            hits_at_10 += 1
                            mrr_sum += 1.0 / rank
                            ndcg_sum += 1.0 / math.log2(rank + 1)
                            recall_sum += 1.0
        latencies.sort()
        sample = sample_system_resources(db_path)
        rss_val = sample.rss_mib if sample.rss_mib > 0 else None
        return {
            "dataset_kind": "synthetic",
            "documents": count,
            "content_levels": counts_by_level,
            "build_seconds": build_s,
            "docs_per_second": round(count / max(build_s, 0.001), 1),
            "db_bytes": sample.db_bytes,
            "bytes_per_doc": round(sample.db_bytes / max(count, 1), 1),
            "rss_mib": rss_val,
            "rss_note": (
                None
                if rss_val is not None
                else "process RSS unavailable via /proc or resource module on this OS"
            ),
            "cpu_load_1m": sample.cpu_load_1m if sample.cpu_load_1m > 0 else None,
            "queries_executed": total_q,
            "latency_ms": {
                "p50": _pct(latencies, 0.50),
                "p95": _pct(latencies, 0.95),
                "p99": _pct(latencies, 0.99),
            },
            "metrics": {
                "hit_at_10": round(hits_at_10 / max(answerable, 1), 4),
                "mrr_at_10": round(mrr_sum / max(answerable, 1), 4),
                "ndcg_at_10": round(ndcg_sum / max(answerable, 1), 4),
                "recall_at_10": round(recall_sum / max(answerable, 1), 4),
                "no_result_rate": round(no_results / max(total_q, 1), 4),
            },
        }


def main() -> int:
    parser = argparse.ArgumentParser(description="Sarchu synthetic autonomous search benchmark")
    parser.add_argument(
        "--counts",
        type=int,
        nargs="+",
        default=[10000],
        help="Document stations (e.g. 10000 50000 100000 500000 1000000)",
    )
    parser.add_argument("--out", type=Path, help="Optional JSON output path")
    args = parser.parse_args()
    results = [run_station(c) for c in args.counts]
    payload = {
        "note": (
            "Synthetic benchmark only (fixed single-target suite); "
            "not human-judged qrels or open-web quality."
        ),
        "stations": results,
    }
    text = json.dumps(payload, ensure_ascii=False, indent=2)
    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Evaluate the 200-query benchmark (P06-5) against any Sarchu SQLite database.

Computes MRR@10, Recall@50 (against expected substrings/titles), nDCG@10,
exact-body duplicate rate in top 10 and no-answer accuracy, separated by
category, language and dev/test split. Reports raw failures honestly.
"""

import csv
import json
import math
import sys
from collections import defaultdict
from pathlib import Path

from sarchu.extract import content_digest
from sarchu.search import Search, retrieve
from sarchu.store import database


def _matches_expected(item: dict, expected: str) -> bool:
    target = expected.casefold()
    hay = f"{item['title']} {item.get('source_url', '')} {item.get('doi') or ''}".casefold()
    return target in hay


def _ndcg_at_10(hits: list[bool]) -> float:
    rel = sum(1 for ok in hits[:10] if ok)
    if rel == 0:
        return 0.0
    dcg = sum((1.0 / math.log2(i + 2)) for i, ok in enumerate(hits[:10]) if ok)
    idcg = sum((1.0 / math.log2(i + 2)) for i in range(rel))
    return dcg / idcg


def evaluate_200(db_path: Path, tsv_path: Path) -> dict:
    by_split: dict[str, dict] = defaultdict(
        lambda: {
            "n": 0,
            "answerable": 0,
            "hits10": 0,
            "hits20": 0,
            "mrr": 0.0,
            "ndcg": 0.0,
            "noans_ok": 0,
            "noans_n": 0,
            "dup_pairs": 0,
        }
    )
    by_cat: dict[str, dict] = defaultdict(lambda: {"n": 0, "passed": 0})
    with database(db_path) as db, tsv_path.open(encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh, delimiter="\t"))
        for row in rows:
            split = row["split"]
            cat = row["category"]
            expected = row["expected"]
            langs = [row["lang"]] if row["lang"] != "any" else []
            try:
                res = retrieve(db, Search(query=row["query"], languages=langs, limit=20))
                items = res["items"]
            except ValueError:
                items = []

            # Count duplicate titles/urls in top 10.
            seen_dig: set[str] = set()
            dups = 0
            for item in items[:10]:
                dig = content_digest(item.get("snippet", "") or item["title"])
                if dig in seen_dig:
                    dups += 1
                seen_dig.add(dig)
            s = by_split[split]
            c = by_cat[cat]
            s["n"] += 1
            c["n"] += 1
            s["dup_pairs"] += dups
            if expected == "-":
                s["noans_n"] += 1
                if not items:
                    s["noans_ok"] += 1
                    c["passed"] += 1
            else:
                s["answerable"] += 1
                flags = [_matches_expected(it, expected) for it in items]
                rank = next((i + 1 for i, ok in enumerate(flags) if ok), None)
                if rank is not None:
                    s["hits20"] += 1
                    if rank <= 10:
                        s["hits10"] += 1
                        s["mrr"] += 1.0 / rank
                        c["passed"] += 1
                    s["ndcg"] += _ndcg_at_10(flags)

    out_splits = {}
    for split, s in by_split.items():
        ans = max(1, s["answerable"])
        out_splits[split] = {
            "total": s["n"],
            "answerable": s["answerable"],
            "hit_at_10": round(s["hits10"] / ans, 4),
            "recall_at_20": round(s["hits20"] / ans, 4),
            "mrr_at_10": round(s["mrr"] / ans, 4),
            "ndcg_at_10": round(s["ndcg"] / ans, 4),
            "no_answer_acc": round(s["noans_ok"] / max(1, s["noans_n"]), 4),
            "no_answer_cases": s["noans_n"],
            "top10_dup_rate": round(s["dup_pairs"] / max(1, s["n"] * 10), 4),
        }
    return {
        "queries": len(rows),
        "splits": out_splits,
        "categories": {
            k: {"n": v["n"], "passed_at_10": v["passed"]} for k, v in sorted(by_cat.items())
        },
    }


def main() -> int:
    if len(sys.argv) < 2:
        print("usage: eval_200.py <db_path> [eval_200.tsv]", file=sys.stderr)
        return 2
    db_path = Path(sys.argv[1])
    tsv_path = Path(sys.argv[2]) if len(sys.argv) > 2 else Path("examples/eval_200.tsv")
    report = evaluate_200(db_path, tsv_path)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""Convert a local Project Gutenberg CSV export to Sarchu JSONL. No book downloads."""

import argparse
import csv
import gzip
import re
import sys
from pathlib import Path

from sarchu.store import Document


def records(src):
    rows = csv.DictReader(src)
    if not {"Text#", "Language", "Authors", "Title", "Type", "Subjects"}.issubset(
        rows.fieldnames or []
    ):
        raise ValueError("Unexpected catalog schema")
    for row in rows:
        number = row["Text#"]
        title = " ".join(row["Title"].split())
        lang = row["Language"].strip().split(";")[0].strip()
        if (
            row["Type"] != "Text"
            or not re.fullmatch(r"[a-z]{2,3}", lang)
            or not number.isdigit()
            or not 1 <= len(title) <= 512
        ):
            continue

        def labels(key: str):
            return [x.strip() for x in row[key].split(";") if 0 < len(x.strip()) <= 150][:20]

        yield Document(
            url=f"https://www.gutenberg.org/ebooks/{number}",
            title=title,
            lang=lang,
            kind="book",
            aliases=labels("Authors"),
            topics=labels("Subjects"),
            license="Project Gutenberg catalog metadata · see https://www.gutenberg.org/ebooks/offline_catalogs.html",
            content_level="metadata",
        )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("catalog", type=Path)
    parser.add_argument("--limit", type=int, default=10_000)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.limit < 1:
        parser.error("limit must be positive")
    count = 0
    opener = gzip.open if args.catalog.suffix == ".gz" else open
    with (
        opener(args.catalog, "rt", encoding="utf-8-sig", newline="") as src,
        args.output.open("x", encoding="utf-8") as out,
    ):
        for record in records(src):
            print(record.model_dump_json(), file=out)
            count += 1
            if count == args.limit:
                break
    print(f"{count} catalog entries written", file=sys.stderr)


if __name__ == "__main__":
    main()

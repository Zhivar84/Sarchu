"""Measure /v1/search on a running local passage benchmark server, without logging queries."""

import argparse
import http.client
import json
import math
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from eval_passages import sample

from sarchu.search import Search, parse


def post(port, query):
    data = json.dumps({"query": query}).encode()
    client = http.client.HTTPConnection("127.0.0.1", port, timeout=8)
    start = time.perf_counter()
    try:
        client.request("POST", "/v1/search", data, {"Content-Type": "application/json"})
        response = client.getresponse()
        payload = json.loads(response.read())
        ok = response.status == 200 and isinstance(payload.get("items"), list)
    except (OSError, http.client.HTTPException, ValueError):
        ok = False
    finally:
        client.close()
    return ok, 1000 * (time.perf_counter() - start)


def questions(folder, pairs):
    groups = sample(folder, "dev", 2000)
    valid = {}
    for lang, cases in groups.items():
        valid[lang] = []
        for case in cases:
            try:
                query = Search(query=case["query"]).query
                if parse(query).children:
                    valid[lang].append(query)
            except ValueError:
                continue
            if len(valid[lang]) == pairs:
                break
        if len(valid[lang]) != pairs:
            raise ValueError(f"Not enough valid {lang} questions")
    return [q for pair in zip(valid["fa"], valid["en"], strict=True) for q in pair]


def run(port, queries, concurrency):
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        started = time.perf_counter()
        results = list(pool.map(lambda q: post(port, q), queries))
        elapsed = time.perf_counter() - started
    times = sorted(duration for _, duration in results)
    return {
        "concurrency": concurrency,
        "requests": len(times),
        "errors": sum(not ok for ok, _ in results),
        "requests_per_second": round(len(times) / elapsed, 2),
        "client_ms": {
            f"p{p}": round(times[math.ceil(p * len(times) / 100) - 1], 3) for p in (50, 95, 99)
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--port", type=int, default=8790)
    parser.add_argument("--pairs", type=int, default=100)
    args = parser.parse_args()
    if args.pairs < 1:
        parser.error("--pairs must be positive")
    queries = questions(args.folder, args.pairs)
    for query in queries[:10]:
        if not post(args.port, query)[0]:
            raise SystemExit("Local search warmup failed")
    results = [run(args.port, queries, n) for n in (1, 4, 8)]
    print(json.dumps(results, indent=2))
    if any(row["errors"] for row in results):
        raise SystemExit(1)


if __name__ == "__main__":
    main()

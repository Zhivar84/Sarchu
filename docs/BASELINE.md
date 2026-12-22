# Sarchu 0.2 · reproducible checks

These are development-machine measurements, not VPS capacity estimates. Python 3.12.14, SQLite 3.53.1, Linux x86-64, CPU quota equivalent to two cores. No user infrastructure accessed.

## Functional checks

Run `uv sync --frozen` then `bash tools/check.sh`. The 15 tests cover JSONL input limits, replay after interruption, URL identity, updates, cascading deletes, blocked reimport, FTS rebuild, v1→v2 migration, Persian spacing, numeric variants, technical terms, quoted phrases, DOI, language/type filters, metadata restrictions, stable result windows, bad input, API restart with sockets and DNS patched out, missing indexes and local UI files.

Browser smoke was run on localhost from a separate Python environment with Playwright and /usr/bin/chromium. Run `python3 tools/browser_smoke.py` while serving a demo-only database. Fresh contexts at 1280×920 and 390×844 blocked every non-local URL. Both traversed search → document → related → back → English filter → topic → empty state → help, with zero non-local requests. Repeated against a clean wheel installation using `--port 8791`. Network simulation applies to the tested processes, not the host firewall.

## Search baseline

`uv run --frozen python tools/evaluate.py` creates a temporary database and prints JSON per case, including query, expected and actual first title, retrieval time and overall engine time. The 30 hand-authored [cases](../examples/queries.tsv) have a fixed 21/9 split by subject. A dash is an intentional no-answer case for an absent topic. Correct if the named document ranks first in the requested language or the expected empty result is empty. The small test split has now been observed, so use a separate unseen set for future decisions.

| Split | Hits or correct empties | Median retrieval | Median including formatting |
|---|---:|---:|---:|
| Development | 21/21 | 0.089 ms | 0.198 ms |
| Test | 9/9 | 0.077 ms | 0.153 ms |

These deliberately simple lookups cover 21 Wikipedia extracts and curated alternate titles. They do not measure open-web recall, factual accuracy or semantic similarity. The 200-query evaluation in P06 is still open.

## Catalog scale check

See [OFFLINE.md](OFFLINE.md) for reproduction. Compressed Project Gutenberg catalog SHA-256 `e33e83b15ddd77a83557796384b6d4b1720827c4581c9b8b35cfa7f37cd125ea`. First 10,000 eligible text records, 21 distinct language codes, no book bodies, zero rejected. A clean v2 import took 2.294 s. Logical database size was 12,242,944 bytes (11.68 MiB), excluding side files and source data. The older v1 file also migrated and passed integrity checks. Migration may temporarily use extra space.

`tools/bench_catalog.py` cycles through 10 fixed queries for one warm-up pass followed by 30 measured passes over one read transaction. Median 0.632 ms and p95 1.875 ms for 300 sequential retrievals with result hydration. No HTTP, concurrent writing or network time. Book editions may duplicate titles. The data source changes over time. Do not extrapolate these figures to full articles, a million URLs or a public server.

## Before any VPS deployment

Run `python3 tools/diagnose.py` on the target to see local OS, Python/SQLite capability, cgroup limits and disk. Keep host reports private. Separately record the provider's transfer quota, network location and latency from intended clients. Run the independent 10k/100k README benchmark in a disposable directory and compare with the application on representative licensed articles. No automatic purchase or deployment is configured.

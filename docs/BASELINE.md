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

## VPS isolated baseline (sanitized)

Tested on a separate Linux x86-64 VPS (Ubuntu `22.04.5 LTS`, `2 vCPU`, `~2.5 GiB MemAvailable` with no swap, `13G` free disk, no root/system changes, no host identifiers committed). Managed Python `3.12.16`, SQLite `3.55.0`.

- `bash tools/check.sh` (without line-ending conversion after `.gitattributes`): passed (`ruff format`, `ruff check`, `mypy`, `pytest` 36/36 at `v6`, `evaluate.py` dev 21/21 median `0.16 ms` retrieval / `0.264 ms` overall, test 9/9 median `0.135 ms` / `0.265 ms`).
- Air-gapped wheel bundle (`prepare_offline.sh` -> `install_offline.sh`, `--no-index --require-hashes`): SHA-256 verified, `pip check` clean, demo search returned `[1, 2]`.
- Independent README FTS5 benchmark (`ulimit -v 1048576`):
  - `N=10,000` (`66.8 MiB`, build `2.23 s`): `id` `0.135/0.215 ms`, `pair` `0.337/0.846 ms`, `common` `0.897/1.151 ms` (median/p95).
  - `N=100,000` (`651.2 MiB`, build `25.29 s`): `id` `0.091/0.150 ms`, `pair` `1.519/1.864 ms`, `common` `8.284/10.786 ms` (median/p95).

## Real-data pilot, scale, 200-query and HTTP load results (sanitized VPS)

Structured machine-readable result files live in [docs/results/](results/README.md).

Run on the same isolated Linux x86-64 VPS (`Ubuntu 22.04.5`, `2 vCPU`, `~2.5 GiB MemAvailable`, no swap, `13G` free disk, `Python 3.12.16`, `SQLite 3.55.0`). No server identifiers or raw crawled pages are committed.

### Live crawl & extraction pilot (`P04-5`, `tools/real_crawl_pilot.py`)
- Polled live `robots.txt` for `docs.python.org` (`200`, no delay), `en.wikipedia.org` (`200`, no delay), `fa.wikipedia.org` (`200`, no delay), `www.gutenberg.org` (`200`, no delay) and `arxiv.org` (`200`, `Crawl-delay: 15.0s` parsed automatically).
- Real bug caught & fixed in `src/sarchu/extract.py`: Wikipedia Vector 2022 puts CSS flags like `vector-feature-language-in-header-enabled` on `<html>`, which caused boilerplate regex skipping to drop the whole document. Root/main tags (`html`, `body`, `main`, `article`) are now exempt from class/id regex skipping (regression test added).
- Re-run across 30 URLs (10 per host, `>=5s`/host spacing, max 1/host, 2 global, SSRF checks, 2 MiB cap, 15s deadline): **29/30 usable** (`docs.python.org` 10/10, `en.wikipedia.org` 10/10, `fa.wikipedia.org` 9/10 — page 12 `سطح ریمانی` returned genuine HTTP `404`; `real_crawl_pilot.py` was tightened to skip non-200 pages before upsert).

### Real dataset scale stations (`P05-3..P05-5`, `tools/real_scale_load.py`)
Combined full Project Gutenberg catalog (`pg_catalog.csv.gz` `5,606,223` bytes, `78,552` eligible metadata docs), `1,000` OpenAlex CC0 scientific works (with DOI & reconstructed abstracts) and the crawled pilot articles, plus `500` concurrent writes at each station:

| Gutenberg docs | Total before writes | Logical DB (bytes/doc) | Import / Rebuild | `MemAvailable` | Query p50/p95/p99 | Concurrent-write p95 |
|---:|---:|---:|---:|---:|---:|---:|
| 10,000 | 11,030 | 20.0 MB (`1,816 B`) | `5.62 / 0.46 s` | `2,489 MiB` | `0.811 / 1.124 / 1.265 ms` | `1.536 ms` |
| 25,000 | 26,030 | 40.4 MB (`1,553 B`) | `20.95 / 1.02 s` | `2,483 MiB` | `0.897 / 1.686 / 1.936 ms` | `2.012 ms` |
| 50,000 | 51,030 | 73.8 MB (`1,447 B`) | `62.21 / 1.88 s` | `2,452 MiB` | `0.880 / 1.262 / 1.373 ms` | `2.192 ms` |
| 78,552 | 79,582 | 113.4 MB (`1,425 B`) | `139.07 / 2.88 s` | `2,406 MiB` | `0.807 / 1.293 / 1.547 ms` | `2.168 ms` |

### Localhost HTTP load test on 80,082 real docs (`P08-3/P08-4`)
- Concurrency ramps (40 requests each, `0` errors): `c=1` `p50=6.301 / p95=9.586 ms`, `c=4` `p50=20.026 / p95=35.785 ms`, `c=8` `p50=36.819 / p95=50.662 ms`.
- 60s steady run at ~5 req/s mixing `/v1/search` and `/v1/suggest` (`421` total requests incl. ramps, `0.0%` errors, `2,367 MiB MemAvailable` after): server `p50=4.895 ms`, **`p95=98.731 ms`**, **`p99=122.305 ms`** (client `p95=104.301 ms`).
- **Real profiling finding:** `/v1/suggest` scans and tokenizes up to 2,000 titles/aliases per call, pushing mixed `p95` from `~10 ms` to `~99 ms`. Caching or indexing vocabulary prefixes is the top latency optimization target for `P08-4` / `P12-1`.

### 200-query benchmark on 80,082 real docs (`P06-5`, `tools/eval_200.py`)
Fixed `140` dev / `60` test split across all 6 README categories (`examples/eval_200.tsv`, binary target matching):
- `dev` (`120` answerable, `20` no-answer): `Hit@10 = 0.8500`, `Recall@20 = 0.8500`, `MRR@10 = 0.8271`, `nDCG@10 = 0.8265`, `no_answer_acc = 1.0000`, `top10_dup_rate = 0.0193`.
- `test` (`56` answerable, `4` no-answer): `Hit@10 = 0.8393`, `Recall@20 = 0.8393`, `MRR@10 = 0.7562`, `nDCG@10 = 0.7742`, `no_answer_acc = 1.0000`, `top10_dup_rate = 0.0400`.
- Categories (`passed_at_10`): `ambiguous_absent 20/20`, `name_id 48/50`, `colloquial_spelling 38/40`, `time_sensitive 18/20`, `work_author 35/40`, **`cross_lingual 14/30`** (shows clearly why Wikidata multilingual aliases / `P09` semantic retrieval are the #1 quality gap).

### Optimization pass (`P08-4` / `P12-1` & `P06-1`) — same 80,082-doc VPS DB
1. **`/v1/suggest` (`SuggestCache` keyed by `state.generation` + FTS5 prefix + length-bucketed Damerau-1 lookup):**
   - 60s steady 5 req/s client `p95`: `104.301 ms` -> **`10.085 ms`** (**10.3x faster**), `p99`: `124.360 ms` -> **`13.610 ms`**.
   - All 421 HTTP requests (incl. `c1/c4/c8` ramps) server `p95`: `98.731 ms` -> **`26.037 ms`**, `p99`: `122.305 ms` -> **`36.213 ms`**, `0.0%` errors, `2,455 MiB MemAvailable`.
   - Cache invalidation on deletion verified in `tests/test_discovery.py`.
2. **Cross-lingual aliases (`tools/attach_langlinks.py`, 2 batched MediaWiki `langlinks` calls: `en_updated=10`, `fa_updated=9`, `entities=10`):**
   - `cross_lingual` (`passed_at_10`): `14/30` -> **`25/30` (+36.7 pp)**.
   - `dev`: `Hit@10` `0.8500 -> 0.9333`, `MRR@10` `0.8271 -> 0.9104`, `nDCG@10` `0.8265 -> 0.9098`.
   - `test`: `Hit@10` `0.8393 -> 0.8571`, `MRR@10` `0.7562 -> 0.7740`, `nDCG@10` `0.7742 -> 0.7906`.
   - `no_answer_acc` remained `1.0000` and `top10_dup_rate` stayed `0.0193` / `0.0400`.

## Before any public deployment

Run `python3 tools/diagnose.py` on the target to see local OS, Python/SQLite capability, cgroup limits and disk. Keep host reports private. Separately record the provider's transfer quota, network location and latency from intended clients. Review `ops/sarchu-web.service`, `ops/nginx-sarchu.conf` and `ops/RUNBOOK.md` before exposing any service. No automatic purchase or deployment is configured.

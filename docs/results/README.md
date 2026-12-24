# Sarchu Test & Benchmark Results

The [bilingual passage benchmark](bilingual-passages.json) runs on a separate Linux cloud machine. See [method and limits](../PASSAGES.md).

The table below lists sanitized machine-readable outputs recorded on a disposable Linux x86-64 VPS
(`Ubuntu 22.04.5 LTS`, `2 vCPU`, `~2.5 GiB MemAvailable`, no swap,
`Python 3.12.16`, `SQLite 3.55.0`). No host IPs, hostnames, keys or raw service
inventories are included.

| File | Phase | What it records | Reproducible command |
|---|---|---|---|
| [p00-2-fts5-synthetic-10k-100k.json](p00-2-fts5-synthetic-10k-100k.json) | `P00-2` | Independent README SQLite FTS5 benchmark at 10k and 100k synthetic docs (`ulimit -v 1048576`) | See README §11 (`N=10000` / `N=100000`) |
| [p04-5-crawl-pilot-30-pages.json](p04-5-crawl-pilot-30-pages.json) | `P04-5` | Real 30-page crawl audit across `docs.python.org` (PSF-2.0), `en.wikipedia.org` and `fa.wikipedia.org` (CC BY-SA 4.0) with `29/30` usable (page 12 returned HTTP `404`) | `python tools/real_crawl_pilot.py <out_dir>` |
| [p05-scale-and-p08-http-load-80k.json](p05-scale-and-p08-http-load-80k.json) | `P05-3..P05-5`, `P08-3/P08-4` | Scale stations (`10k`, `25k`, `50k`, `78,552` Gutenberg + `1,000` OpenAlex + pilot + `500` concurrent writes) and 60s localhost HTTP load test (`0%` errors, `server p95=98.73 ms`) | `python tools/real_scale_load.py <out_dir> <pilot_db>` |
| [p06-5-eval-200-queries-80k.json](p06-5-eval-200-queries-80k.json) | `P06-5` | 200-query bilingual evaluation BEFORE `langlinks` (`140 dev / 60 test`, `cross_lingual: 14/30`) | `python tools/eval_200.py <db_path> examples/eval_200.tsv` |
| [p06-5-eval-200-after-langlinks-80k.json](p06-5-eval-200-after-langlinks-80k.json) | `P06-5`, `P06-1` | 200-query bilingual evaluation AFTER real Wikimedia `langlinks` (`cross_lingual: 25/30`, `dev nDCG@10: 0.9098`) | `python tools/attach_langlinks.py <db_path>` then `eval_200.py` |
| [p08-http-load-after-suggest-opt-80k.json](p08-http-load-after-suggest-opt-80k.json) | `P08-4`, `P12-1` | 60s localhost HTTP load test on 80,082 real docs AFTER `SuggestCache` + FTS5 prefix (`client p95: 104.30 -> 10.09 ms`) | `python tools/real_scale_load.py` (`run_http_load`) |
| [p07-offline-wheel-and-bundle-check.json](p07-offline-wheel-and-bundle-check.json) | `P07`, `P08` | Linux `tools/check.sh` summaries (`36/36` at v6, `42/42` at `230d4bc`), air-gapped wheel install, signed bundle/delta/rollback check and anonymous metrics smoke test | `bash tools/check.sh`, `tools/prepare_offline.sh`, `tools/install_offline.sh` |

See [docs/BASELINE.md](../BASELINE.md) for narrative analysis and [docs/SOURCES.md](../SOURCES.md) for license attribution.

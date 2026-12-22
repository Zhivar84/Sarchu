# Source Registry & Open-License Policy (`P00-3`)

This registry documents the initial four domains and two independent open-license
source families per domain selected for Sarchu's local-first pilots. Live crawling
remains **paused by default** (`crawl_state.paused=1`) until each deployment
explicitly verifies local legal requirements, contact `User-Agent` and transfer quota.

| Domain | Family A | Family B | License & Attribution | Observed `robots.txt` (`2026-12-22`) |
|---|---|---|---|---|
| Science & Mathematics | Wikimedia (`en`/`fa.wikipedia.org`, Wikidata) | OpenAlex API (`api.openalex.org`) & arXiv (`arxiv.org`) | CC BY-SA 4.0 (Wikimedia) · CC0 1.0 metadata (OpenAlex) · arXiv metadata terms | Wikipedia: `200`, no crawl-delay · arXiv: `200`, `Crawl-delay: 15.0s` (honored automatically by `policy.py`) |
| Technology & Documentation | Python Official Docs (`docs.python.org`) | MDN / open developer docs (metadata/licensed subsets) | PSF-2.0 (`docs.python.org`) · CC BY-SA 2.5+ (MDN) | `docs.python.org`: `200`, no crawl-delay, clean extraction (`10/10`) |
| Culture & Literature | Project Gutenberg (`gutenberg.org` catalog) | Wikimedia / Wikisource / Wikidata | Public domain catalog metadata (Gutenberg) · CC BY-SA 4.0 / CC0 (Wikimedia) | `gutenberg.org`: `200`, catalog feed `pg_catalog.csv.gz` (`~5.6 MB`) |
| Everyday Reference | Wikipedia FA/EN & Wikibooks | Open public-sector manuals / licensed JSONL imports | CC BY-SA 4.0 (Wikimedia) · source-specific open licenses | Verified per origin before enabling `allow_crawl=1` |

## Operational Rules
- **User-Agent:** `SarchuBot/0.2 (+https://github.com/Zhivar84/Sarchu)` (replace with operator contact email/URL in production deployments).
- **Manual import ≠ crawl permission:** Every imported origin enters `sources` with `allow_crawl=0`, `license_decision='undecided'`, `daily_request_limit=0`, `daily_byte_limit=0`.
- **Per-host limits:** `1` in flight per host, `2` global, `>= 5s` interval (or stricter publisher `Crawl-delay`, e.g. `15s` for arXiv).
- **Content-level truthfulness:** Gutenberg catalog records are stored strictly as `content_level="metadata"`; OpenAlex records without abstracts are `metadata`; OpenAlex records with reconstructed abstracts are `abstract`; extracted Wikipedia/Python docs pages with full text are `full_text` with attribution.

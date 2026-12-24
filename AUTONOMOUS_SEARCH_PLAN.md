# Sarchu Autonomous Search Architecture & Execution Plan

**Branch:** `feat/autonomous-search` (branched from `feat/bilingual-search` at `408929f`)  
**Baseline:** 87/87 pytest tests, 30/30 `tools/evaluate.py`, SQLite schema v7 (upgraded atomically to **v8** below).  
**Hardware Targets:**
- **Current VPS (`small`):** 2 vCPU, 4 GB RAM, 40 GB SSD
- **Target VPS (`medium`):** 4 vCPU, 8 GB RAM, 100–200 GB NVMe
- **Growth profile (`large`):** 8 vCPU, 16 GB RAM

**Hard Constraints:** Offline-first by default; zero new heavy dependencies (no Elasticsearch, Redis, Docker, Kubernetes, GPU, or large ML models); no secrets/keys in Git; zero paid API calls or broad live crawling without explicit operator approval; no modifications to prior branches or `main`; all 87 baseline tests preserved without deletion or weakening.

---

## Official Search Engine API Status (Verified `2026-12-23`)

| Service | Official Status | Decision in Sarchu |
|---|---|---|
| **Google Custom Search JSON API** | Closed to new customers; full discontinuation scheduled **January 1, 2027** (legacy only; \$5/1k beyond 100/day; no drop-in open-web JSON replacement). | **Not implemented** (deprecated/closed). Documented in `PROVIDER_REGISTRY`. |
| **Bing Web Search API (Azure)** | **Retired August 11, 2025.** All standalone REST endpoints decommissioned; redirected to Grounding with Bing Search inside Azure AI Agent Service (no standalone ranked JSON API). | **Not implemented** (retired). Documented in `PROVIDER_REGISTRY`. |
| **Brave Search API** | Active official REST API (`api.search.brave.com/res/v1/web/search`), requires `BRAVE_SEARCH_API_KEY` and prepaid billing (\$5/1k, \$5/mo credit with card). Standard terms forbid permanent storage/indexing. | **Optional live-only connector** (`allow_storage=False`, `storable=False`, disabled unless env key + explicit consent + budget cap). |
| **Wikimedia / Wikipedia API** | Active, open (`{lang}.wikipedia.org/w/api.php`), CC BY-SA 4.0. | **Implemented** (`storable=True`, multi-lang). |
| **Wikidata API** | Active, open (`www.wikidata.org/w/api.php`), CC0 1.0. | **Implemented** (`storable=True`, multilingual labels/aliases). |
| **OpenAlex API** | Active, open (`api.openalex.org/works`), CC0 1.0 metadata + reconstructed abstracts. | **Implemented** (`storable=True`). |
| **Crossref API** | Active, open (`api.crossref.org/works`), public bibliographic metadata; polite pool via `SARCHU_CONTACT_EMAIL`. | **Implemented** (`storable=True`). |
| **arXiv API** | Active, open (`export.arxiv.org/api/query`), Atom XML metadata/abstracts; honors `Crawl-delay`. | **Implemented** (`storable=True`, safe XML parser without DTD/ENTITY). |
| **Europe PMC API** | Active, open (`www.ebi.ac.uk/europepmc/webservices/rest/search`), metadata/abstracts. | **Implemented** (`storable=True`). |
| **PubMed E-utilities** | Active, open (`eutils.ncbi.nlm.nih.gov/entrez/eutils/`), optional `NCBI_API_KEY`, metadata. | **Implemented** (`storable=True`). |

---

## Database Schema Migration (`v7 → v8`)

Additive, atomic (`migrate_v7` in `src/sarchu/store.py`), preserving `state.generation` and all existing `v1..v7` data:

1. `discovered_sources` — newly discovered domains/origins (`status` defaults to `'unverified'`; never grants crawl permission).
2. `expansion_jobs` — privacy-safe aggregated gap queue (`topic_key`, `lang`, `deficit_count`, `status`; never stores raw queries without consent).
3. `provider_cache` — TTL cache strictly for **storable** provider responses (`allow_storage=True`).
4. `provider_health` — per-provider daily quota/cost, consecutive failures, circuit breaker open timestamp, last success timestamp, sanitized last error.
5. `document_meta` — extended autonomous metadata (`author`, `source_name`, `updated_at`, `quality_score`, `next_refresh_at`, `entity_refs`) referencing `documents(id) ON DELETE CASCADE`.
6. `document_links` — internal link graph (`src_doc`, `dst_url`) for bounded link-analysis ranking signal.

Distributed bundles sanitize `provider_cache`, `provider_health`, and `expansion_jobs` in `_sanitize_snapshot()`.

---

## Execution Phases, Dependencies & Acceptance Criteria

| Phase | Module(s) | Dependencies | Key Acceptance Criteria |
|---|---|---|---|
| **P8** Resources | `src/sarchu/resources.py` | `metrics.py` | `small`/`medium`/`large` profiles; OS memory/disk sampling; crawler throttled before search; ingest paused on low disk without deleting docs. |
| **P2** Online Providers | `src/sarchu/providers.py` | `fetch.py`, `store.py` (v8) | Real connectors (Wikipedia, Wikidata, OpenAlex, Crossref, arXiv, Europe PMC, PubMed, optional Brave live-only); timeout, exponential backoff + jitter, rate limit, circuit breaker, daily quota/cost cap, response validation, storable-only cache, health tracking, missing-key graceful fallback. |
| **P6** Ranking & Quality | `src/sarchu/ranking.py` | `search.py`, `entities.py`, `discovery.py`, `hybrid.py` | Tunable `RankingWeights`; BM25, exact title, phrase, coverage, alias, entity, source quality, intent-aware freshness, language, completeness, link analysis, duplicate penalty, domain diversity; RRF fusion; evidence-backed related people/topics/docs/cross-language aliases. |
| **P1** Search Orchestrator | `src/sarchu/orchestrator.py`, `api.py` | P2, P6, P7, `search.py`, `hybrid.py` | 11-stage pipeline; `local`/`online`/`hybrid`/`auto`; `local` zero network; multi-signal `QualityReport` (not count-only); non-blocking phased/SSE delivery (`POST /v1/search/orchestrate`, `GET /v1/search/stream`); pagination order preserved. |
| **P7** Offline & Connectivity | `src/sarchu/connectivity.py` | P2 (`provider_health`) | Independent per-source state; `full`/`partial`/`domestic_only`/`offline`/`recovering`; gradual recovery ramp-up preventing traffic spikes; deferred work drain with caps. |
| **P3** Autonomous Crawler | `src/sarchu/crawler.py` | `policy.py`, `queue.py`, `fetch.py`, `extract.py`, `refresh.py`, `store.py` | Async bounded concurrency + single SQLite writer; upsert-before-complete ordering; HTTP `200`/`304`/`404`/`410`/`429`/`451`/`5xx`; `noindex` on `200` and `304`; sitemap/RSS discovery; adaptive throttling; SSRF protection; crash recovery; license storage level enforcement. |
| **P4** Self-Expanding Index | `src/sarchu/expansion.py` | P2, P3, P5 | Gap-triggered pipeline (`topic_key` → discover → permission check → fetch → extract → validate → deduplicate → classify → index → refresh schedule); strict license check (`full_text` vs `metadata` vs deny); no raw query storage without consent. |
| **P5** Source Discovery | `src/sarchu/sources_registry.py`, `__main__.py` | `store.py` (v8) | 12 domains × 9 initial languages (`fa, en, ar, de, fr, es, ru, tr, zh`, open-ended); newly discovered always `'unverified'`; CLI commands (`sources list/add/approve/deny/seed-defaults`, `crawl`, `crawl-control`, `orchestrate`, `status`). |
| **P9** Monitoring & Admin | `src/sarchu/admin.py`, `api.py` | `metrics.py`, `resources.py`, `store.py` (v8) | Token-protected (`/admin`, disabled when `SARCHU_ADMIN_TOKEN` unset); all 13 metrics; pause/resume crawler, quota updates, source approval/denial, sanitized errors; zero external assets. |
| **P10** Testing & Benchmarks | `tests/test_autonomous_*.py`, `tools/bench_autonomous.py` | All phases | Real offline tests for all 20 required scenarios; preserve `eval_passages.py`, `load_passages.py`, `eval_200.py`, `check.sh`; synthetic 10k benchmark executed (50k–1M stations supported in CLI; unrun stations reported honestly). |

---

## Multilingual Tokenization Limits

- **Supported directly with `text.normalize` + SQLite FTS5 `unicode61 remove_diacritics 2`:** `fa`, `en`, `ar`, `de`, `fr`, `es`, `ru` (space-delimited scripts; Persian/Arabic character folding, digits, ZWNJ handling, technical tokens `C++`/`C#`/`.NET`).
- **Known limits documented honestly:**
  - **Turkish (`tr`):** `unicode61` lowercasing is locale-independent, so dotted/dotless `İ/i` vs `I/ı` folding needs Turkish-aware casefold rules in a future normalizer version (v3), plus agglutinative suffix handling.
  - **Chinese (`zh`) & CJK:** `unicode61` does not segment unspaced Han characters into words. Exact multi-character substring matches degrade unless a character-bigram projection or CJK tokenizer extension (e.g., ICU/Jieba optional plugin) is added behind a versioned normalizer bump.
  - **Scaling path:** Stateless API workers can sit behind Nginx sharing versioned immutable SQLite read bundles (`bundle.py`), while crawl/expansion/vector workers migrate independently to PostgreSQL + dedicated writer queues when moving beyond a single 4–8 vCPU node.

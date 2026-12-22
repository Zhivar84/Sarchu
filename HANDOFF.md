# Sarchu · checkpoint 3

Use the Git branch **feat/offline-search**. Read README.md for the full Persian roadmap.
Python 3.12 with SQLite FTS5, uv. No network calls from the importer.
Run from the root:

```bash
uv sync --frozen
uv run --frozen sarchu import examples/demo.jsonl
uv run --frozen sarchu verify
uv run --frozen pytest -q
```

Storage and CLI implemented (P01). Input examples under examples/ with NOTICE. Import is local and replayable. Use a disposable database for testing tombstones. P02 lexical retrieval, local HTTP API, exact phrases, DOI and shared tags now work. P03 web UI runs at http://127.0.0.1:8790/ with local assets. Next task is offline packaging, a 30-query evaluation and a scale test. VPS and corpus validation in P00 remain outstanding. No deployment.

Run `uv run --frozen sarchu search 'مریم میرزاخانی'` or `uv run --frozen sarchu serve` on 127.0.0.1:8790. POST /v1/search with {"query":"Maryam Mirzakhani"} then GET /v1/documents/1 and /v1/documents/1/related. No live search, generated answers or embeddings. See tests/test_search.py for failure modes. Ingest and serve from separate processes using the same --db path. One importer at a time.

Browser check (optional Python Playwright with Chromium installed) while the demo runs: `python3 tools/browser_smoke.py`. Tested 390px and 1280px with all non-local requests blocked. Font attribution is in src/sarchu/web/OFL.txt.

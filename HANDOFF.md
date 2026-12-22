# Sarchu · checkpoint 1

Use the Git branch **feat/offline-search**. Read README.md for the full Persian roadmap.
Python 3.12 with SQLite FTS5, uv. No network calls from the importer.
Run from the root:

```bash
uv sync --frozen
uv run --frozen sarchu import examples/demo.jsonl
uv run --frozen sarchu verify
uv run --frozen pytest -q
```

Storage and CLI implemented (P01). Input examples under examples/ with NOTICE. Import is local and replayable. Use a disposable database for testing tombstones. Next work is P02 retrieval, then P03 offline UI. VPS and corpus validation in P00 remain outstanding. No deployment.

#!/usr/bin/env bash
# Execute from a trusted offline bundle. No registry access or sudo.
set -euo pipefail
cd "$(dirname "$0")"
sha256sum --check SHA256SUMS
if [ -e .venv ]; then
    echo "A .venv exists. Choose a clean bundle directory." >&2
    exit 1
fi
python3 -c 'import sqlite3; sqlite3.connect(":memory:").execute("CREATE VIRTUAL TABLE x USING fts5(y)")'
python3 -m venv .venv
export PIP_DISABLE_PIP_VERSION_CHECK=1 PIP_NO_INDEX=1 PIP_NO_CACHE_DIR=1
.venv/bin/python -m pip install --no-index --only-binary=:all: --find-links=wheels --require-hashes -r requirements.txt
.venv/bin/python -m pip install --no-index --no-deps wheels/sarchu-*.whl
.venv/bin/python -m pip check
.venv/bin/sarchu --db data/demo.db import demo.jsonl
.venv/bin/sarchu --db data/demo.db verify
echo "Run .venv/bin/sarchu --db data/demo.db serve here, then open http://127.0.0.1:8790/"

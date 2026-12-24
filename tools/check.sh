#!/usr/bin/env bash
set -euo pipefail
uv run --frozen ruff format --check src tools tests
uv run --frozen ruff check src tools tests
uv run --frozen mypy src
uv run --frozen pytest -q
uv run --frozen python tools/evaluate.py

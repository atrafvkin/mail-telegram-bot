#!/bin/sh
set -eu
uv sync --locked
uv run ruff check src tests scripts migrations
uv run ruff format --check src tests scripts migrations
uv run pytest -q
uv run mailbot validate-rules
uv run mailbot dry-run tests/fixtures/*.eml


#!/usr/bin/env bash
set -euo pipefail

uv run mypy nemus tests examples docs_src
uv run ruff check nemus tests examples docs_src
uv run ruff format --check nemus tests examples docs_src

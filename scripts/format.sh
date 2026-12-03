#!/usr/bin/env bash
set -euo pipefail

uv run ruff check --fix nemus tests examples docs_src
uv run ruff format nemus tests examples docs_src

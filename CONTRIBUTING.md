# Contributing to Nemus

Thank you for considering contributing to **Nemus**! All contributor guidelines live in a single source of truth under [`docs/contributing/`](docs/contributing/):

- [**Coding Standards**](docs/contributing/coding-standards.md) — Python 3.12+, `mypy --strict`, `ruff`, Google-style docstrings, and testing rules.
- [**Commit & Pull Request Conventions**](docs/contributing/commits-and-prs.md) — Conventional Commits, scopes, branching, and SemVer.
- [**Architecture Invariants**](docs/contributing/architecture-invariants.md) — strict subpackage isolation, immutable IR, state isolation, and reliability guarantees.

## Quick Setup

```bash
uv sync --all-extras --dev --group docs
./scripts/check.sh
uv run mkdocs build --strict
```

Please make sure both `./scripts/check.sh` and `uv run mkdocs build --strict` pass cleanly before opening a pull request.

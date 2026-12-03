# AGENTS.md — Repository Instructions for AI Coding Agents

This file points AI coding assistants to the canonical rules of the **Nemus** repository. Always follow the documents below as the single source of truth:

1. **Architecture Invariants:** [`docs/contributing/architecture-invariants.md`](docs/contributing/architecture-invariants.md)
   - Never add dependencies to core `nemus.flows` beyond `pydantic` and `anyio`.
   - Preserve strict acyclic subpackage isolation (`tests/test_import_isolation.py`).
   - Keep `Way` / `Flow` IR immutable and never prefix user REST routes with `/_nemus/`.
2. **Coding Standards:** [`docs/contributing/coding-standards.md`](docs/contributing/coding-standards.md)
   - Python 3.12+, `mypy --strict`, `ruff` (with Google-style docstrings on all public symbols), explicit `__all__` exports, and regression tests for every bug fix.
3. **Commit Conventions:** [`docs/contributing/commits-and-prs.md`](docs/contributing/commits-and-prs.md)
   - Use Conventional Commits (`<type>(<scope>): <summary>`).

## Required Verification Before Finishing Any Change

```bash
./scripts/check.sh                # mypy --strict, ruff check, ruff format --check, pytest + coverage
uv run mkdocs build --strict      # whenever docs/, README.md, or public docstrings change
```

Do not claim a change is complete if any check fails.

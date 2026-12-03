# Coding Standards

All code in **Nemus** follows strict static typing, minimal dependencies, and clean, readable Python 3.12+.

## Python & Typing

- **Target version:** Python `3.12+` (PEP 695 generic syntax `class Foo[T]:`, `type Alias[T] = ...`, native `asyncio.TaskGroup`, `asyncio.timeout`).
- **Strict `mypy`:** All library code under `nemus/` must pass `mypy --strict` with zero errors.
  - Avoid `Any` unless required at dynamic boundaries (such as heterogeneous IR node wrappers or FastAPI dependency injection); prefer explicit `Protocol`, `TypeVar`/PEP 695 generics, and `@overload`.
  - Keep `nemus/py.typed` intact (PEP 561).
- **Formatting & Linting:** Enforced via `ruff` (`pyproject.toml`):
  - Line length `88`.
  - Rule sets: `E`, `F`, `I`, `UP`, `B`, `SIM`, `RUF`, `ASYNC`, `D`.
  - Run `./scripts/format.sh` to auto-format and `./scripts/lint.sh` to verify.

## Docstrings & Public API

- Every public module, class, function, method, and exception under `nemus/` must have a **Google-style docstring** (`pydocstyle` convention `google`), because the API Reference site is generated directly from docstrings via `mkdocstrings`.
- Every public symbol must be explicitly listed in its package `__all__` and re-exported consistently (verified by `tests/test_public_api.py`).
- Private helpers start with a leading underscore (`_helper`) and are excluded from public docs and `__all__`.

## Async & Concurrency

- Prefer `async def` for I/O-bound waypoints, repositories, and FastAPI dependencies so the event loop is never blocked.
- Sync `def` waypoints are supported for CPU-light or legacy logic (dispatched cleanly by the engine), but avoid blocking network/disk calls inside `async def` functions.
- Use structured concurrency (`asyncio.TaskGroup` / `anyio.create_task_group`) — never leave untracked background `asyncio.create_task(...)` calls outside `SideEffectManager`.

## Testing Requirements

- Every new feature or bug fix requires automated tests under `tests/`.
- Every confirmed bug fix must include a **regression test** reproducing the failure before the fix.
- Public code examples in documentation should remain runnable and verified (`docs_src/` + `tests/test_docs_src.py`).
- Before opening a PR, run the full verification pipeline:

```bash
./scripts/check.sh
```

This runs `mypy --strict`, `ruff check`, `ruff format --check`, and `pytest` with branch coverage.

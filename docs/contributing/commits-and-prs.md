# Commit & Pull Request Conventions

Nemus uses **Conventional Commits** so the Git history stays readable and release notes / changelogs can be generated reliably.

## Commit Message Format

```text
<type>(<scope>): <short imperative summary in English>
```

- Use the imperative mood in lowercase, no trailing period (e.g. `add`, `fix`, `simplify`, not `added` or `fixes`).
- Keep the subject line under **72 characters**.
- For breaking changes, append `!` after the type/scope and describe the migration in a `BREAKING CHANGE:` footer.

### Allowed Types

| Type | When to Use |
|---|---|
| `feat` | A new user-facing feature or public API addition |
| `fix` | A bug fix |
| `perf` | A performance improvement with no behavior change |
| `refactor` | Internal restructuring without changing behavior |
| `docs` | Documentation, docstrings, or README updates |
| `test` | Adding or updating tests |
| `bench` | Benchmark suites, baselines, or result updates |
| `chore` | Tooling, dependency bumps, repo maintenance |
| `ci` | GitHub Actions workflows or build automation |

### Recommended Scopes

Scopes mirror the repository layout (optional when a change spans the entire repository):

- `flows` — core engine, IR, combinators, validation, visualizer (`nemus/flows/`)
- `fastapi` — FastAPI subclass, extension, REST routing, introspection (`nemus/fastapi/`)
- `observability` — OpenTelemetry, Prometheus, structured logging (`nemus/observability/`)
- `testing` — `FlowTestHarness` and test assertions (`nemus/testing/`)
- `docs` — MkDocs site and `README.md`
- `benchmarks` — benchmark suite (`benchmarks/`)
- `examples` — reference applications (`examples/`)
- `ci` / `release` — workflows, packaging, publishing

### Examples

```text
feat(flows): support multi-way parallel composition
fix(fastapi): hide internal exception details in HTTP 500 responses
perf(observability): cache Prometheus labeled child handles
test(flows): verify Saga rollback on asyncio.CancelledError
docs(readme): streamline quickstart example
feat(fastapi)!: disable /_nemus introspection endpoints by default
```

## Branches & Pull Requests

- Keep `main` always green (`./scripts/check.sh` and `uv run mkdocs build --strict` must pass).
- Use short-lived feature/fix branches (`feat/<topic>`, `fix/<topic>`, `docs/<topic>`).
- Keep PRs focused on a single logical change; include tests and update relevant docs in the same PR.
- Versioning follows **Semantic Versioning (SemVer)**. While on `0.x`, minor versions (`0.2.0`) may introduce breaking changes (documented clearly in release notes), while patch versions (`0.1.x`) stay strictly backward-compatible.

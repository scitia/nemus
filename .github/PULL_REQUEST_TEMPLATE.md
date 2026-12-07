## Summary

<!-- Briefly describe what this PR changes and why. -->

## Related Issue

<!-- Fixes #... (if applicable) -->

## Checklist

- [ ] Commit / PR title follows [Conventional Commits](docs/contributing/commits-and-prs.md)
- [ ] Core `nemus.flows` has no new runtime dependencies beyond `pydantic` and `anyio`
- [ ] New features and bug fixes include unit/regression tests
- [ ] Public symbols include Google-style docstrings and `__all__` exports
- [ ] `./scripts/check.sh` passes (`mypy --strict`, `ruff`, `pytest` + coverage)
- [ ] `uv run mkdocs build --strict` passes (if docs or public docstrings changed)

"""Public API contract & docstring completeness tests (mkdocstrings readiness)."""

from __future__ import annotations

import importlib
import inspect

import pytest

PUBLIC_MODULES = [
    "nemus",
    "nemus.flows",
    "nemus.flows.api",
    "nemus.flows.builder",
    "nemus.flows.contracts",
    "nemus.flows.engine",
    "nemus.flows.execution",
    "nemus.flows.hooks",
    "nemus.flows.policies",
    "nemus.flows.validation",
    "nemus.flows.visualizer",
    "nemus.flows.way",
    "nemus.observability",
    "nemus.observability.logging",
    "nemus.observability.metrics",
    "nemus.observability.tracing",
    "nemus.testing",
    "nemus.testing.harness",
    "nemus.fastapi",
    "nemus.fastapi.app",
    "nemus.fastapi.config",
    "nemus.fastapi.router",
]


@pytest.mark.parametrize("module_name", PUBLIC_MODULES)
def test_public_module_has_docstring_and_valid_all(module_name: str) -> None:
    module = importlib.import_module(module_name)
    assert inspect.getdoc(module), f"Module '{module_name}' is missing a docstring"
    exports = getattr(module, "__all__", None)
    assert exports is not None, f"Module '{module_name}' must declare __all__"
    assert len(exports) > 0, f"Module '{module_name}' has empty __all__"

    for symbol_name in exports:
        assert hasattr(module, symbol_name), (
            f"Export '{symbol_name}' missing from '{module_name}'"
        )
        symbol = getattr(module, symbol_name)
        if inspect.isclass(symbol) or inspect.isfunction(symbol):
            assert inspect.getdoc(symbol), (
                f"Exported symbol '{module_name}.{symbol_name}' is missing a docstring"
            )

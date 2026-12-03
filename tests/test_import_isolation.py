"""Architectural guard tests enforcing strict module & dependency isolation."""

from __future__ import annotations

import subprocess
import sys


def _run_python_check(code: str) -> None:
    proc = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, (
        "Import isolation check failed:\n"
        f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    )


def test_import_nemus_core_has_no_optional_dependencies() -> None:
    _run_python_check(
        """
import sys
import nemus
import nemus.flows

forbidden = ("fastapi", "starlette", "opentelemetry", "prometheus_client")
leaked = [
    m for m in forbidden
    if any(k == m or k.startswith(m + ".") for k in sys.modules)
]
assert not leaked, f"Leaked optional modules into nemus core: {leaked}"
"""
    )


def test_import_nemus_testing_has_no_optional_dependencies() -> None:
    _run_python_check(
        """
import sys
import nemus.testing

forbidden = ("fastapi", "starlette", "opentelemetry", "prometheus_client")
leaked = [
    m for m in forbidden
    if any(k == m or k.startswith(m + ".") for k in sys.modules)
]
assert not leaked, f"Leaked optional modules into nemus.testing: {leaked}"
"""
    )


def test_import_nemus_observability_root_has_no_otel_or_prometheus() -> None:
    _run_python_check(
        """
import sys
import nemus.observability

forbidden = ("fastapi", "starlette", "opentelemetry", "prometheus_client")
leaked = [
    m for m in forbidden
    if any(k == m or k.startswith(m + ".") for k in sys.modules)
]
assert not leaked, f"Leaked optional modules into nemus.observability root: {leaked}"
"""
    )


def test_import_nemus_fastapi_has_no_observability_or_prometheus() -> None:
    _run_python_check(
        """
import sys
import nemus.fastapi

forbidden = ("nemus.observability", "prometheus_client")
leaked = [
    m for m in forbidden
    if any(k == m or k.startswith(m + ".") for k in sys.modules)
]
assert not leaked, f"Leaked observability modules into nemus.fastapi: {leaked}"
"""
    )

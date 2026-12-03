"""Uvicorn ASGI entrypoints for real TCP HTTP + on-disk SQLite WAL benchmarks."""

from __future__ import annotations

import os
from typing import Any

from benchmarks.baselines.django_app.app import create_django_asgi_app
from benchmarks.baselines.langgraph_app.app import create_langgraph_app
from benchmarks.baselines.pure_fastapi.app import create_pure_fastapi_app
from examples.ecommerce.app import create_ecommerce_app

_DB_PATH = os.environ.get("BENCHMARK_DB_PATH", ":memory:")
_BIG_STOCK = {"SKU-KEYBOARD": 100_000}


def build_nemus_app() -> Any:
    app, _ = create_ecommerce_app(db_path=_DB_PATH, initial_stock=_BIG_STOCK)
    return app


def build_pure_fastapi_app() -> Any:
    app, _, _ = create_pure_fastapi_app(db_path=_DB_PATH, initial_stock=_BIG_STOCK)
    return app


def build_django_app() -> Any:
    app, container, _ = create_django_asgi_app(db_path=_DB_PATH)
    container.stock["SKU-KEYBOARD"] = 100_000
    return app


def build_langgraph_app() -> Any:
    app, _, _ = create_langgraph_app(db_path=_DB_PATH, initial_stock=_BIG_STOCK)
    return app

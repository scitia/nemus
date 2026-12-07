"""Verify that runnable examples in docs_src/ stay in sync with the framework."""

from __future__ import annotations

from fastapi.testclient import TestClient

from docs_src.quickstart.app import app


def test_quickstart_app_end_to_end() -> None:
    with TestClient(app) as client:
        resp = client.post("/api/v1/greetings", json={"name": "  ada lovelace  "})
        assert resp.status_code == 200
        assert resp.json() == {"message": "Hello, Ada Lovelace!"}

        # Diagnostic introspection is disabled by default (secure by default)
        assert client.get("/_nemus/flows/greeting_flow/mermaid").status_code == 404

    mermaid = app.flow_registry.get("greeting_flow").to_mermaid()
    assert "normalize_name" in mermaid
    assert "build_greeting" in mermaid

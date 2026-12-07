"""FastAPI application mounted via ``NemusExtension`` alongside a plain CRUD route."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from typing import Any

from fastapi import FastAPI, HTTPException

from examples.knowledge_hub.clients import (
    KnowledgeHubServices,
    QdrantVectorStore,
    build_llm_from_env,
)
from examples.knowledge_hub.flows import (
    build_ask_knowledge_base_flow,
    build_publish_document_flow,
)
from examples.knowledge_hub.models import PageVersion
from examples.knowledge_hub.telemetry import create_otel_hooks
from nemus.fastapi import NemusExtension, NemusSettings, RestRoute
from nemus.observability import StructuredLoggingHooks


def create_knowledge_hub_app(
    services: KnowledgeHubServices | None = None,
    *,
    otel_exporter: Any | None = None,
) -> tuple[FastAPI, NemusExtension, KnowledgeHubServices]:
    """Build a FastAPI app attaching Nemus via composition (``NemusExtension``)."""
    resolved_services = services or KnowledgeHubServices(
        llm=build_llm_from_env(),
        vector_store=QdrantVectorStore(url=os.getenv("QDRANT_URL", "").strip() or None),
    )
    otel_hooks, _provider = create_otel_hooks(exporter=otel_exporter)

    app = FastAPI(
        title="Nemus Knowledge Hub",
        description=(
            "Confluence-style Knowledge Publishing & Grounded RAG Q&A "
            "via NemusExtension."
        ),
    )

    # Plain FastAPI CRUD endpoint coexisting directly alongside Nemus flows
    @app.get(
        "/api/v1/spaces/{space}/documents/{slug}",
        response_model=PageVersion,
        tags=["CRUD"],
    )
    async def get_document(space: str, slug: str) -> PageVersion:
        page = resolved_services.latest_published(space, slug)
        if page is None:
            raise HTTPException(status_code=404, detail="Document not found")
        return page

    async def get_resources() -> AsyncIterator[dict[str, Any]]:
        yield {"services": resolved_services}

    nemus = NemusExtension(
        settings=NemusSettings(
            wait_for_side_effects=True,
            expose_introspection=True,
        ),
        hooks=(otel_hooks, StructuredLoggingHooks()),
    )
    nemus.register_flow(
        build_publish_document_flow(),
        rest_route=RestRoute(
            method="POST",
            path="/api/v1/documents",
            status_code=201,
            resources_dependency=get_resources,
        ),
    )
    nemus.register_flow(
        build_ask_knowledge_base_flow(),
        rest_route=RestRoute(
            method="POST",
            path="/api/v1/ask",
            status_code=200,
            resources_dependency=get_resources,
        ),
    )
    nemus.init_app(app)
    return app, nemus, resolved_services


app, _nemus_ext, _services = create_knowledge_hub_app()

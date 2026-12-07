"""Standalone CLI runner proving Knowledge Hub works with core ``nemus``."""

from __future__ import annotations

import asyncio
import os

from examples.knowledge_hub.clients import (
    KnowledgeHubServices,
    QdrantVectorStore,
    build_llm_from_env,
)
from examples.knowledge_hub.flows import build_knowledge_registry
from examples.knowledge_hub.models import AskRequest, PublishDocumentRequest
from examples.knowledge_hub.telemetry import create_otel_hooks
from nemus import ExecutionOptions, FlowEngine


async def run_demo() -> None:
    """Publish a technical RFC and ask a grounded question without FastAPI."""
    llm = build_llm_from_env()
    qdrant_url = os.getenv("QDRANT_URL", "").strip() or None
    vector_store = QdrantVectorStore(url=qdrant_url)
    services = KnowledgeHubServices(llm=llm, vector_store=vector_store)
    otel_hooks, provider = create_otel_hooks()

    registry = build_knowledge_registry()
    engine = FlowEngine(ExecutionOptions.wait_for_all(), hooks=(otel_hooks,))

    try:
        pub = await engine.run(
            registry.get("publish_document"),
            PublishDocumentRequest(
                space="engineering",
                slug="rfc-042-saga-timeouts",
                title="RFC-042: Structured Timeouts and LIFO Saga Rollbacks",
                body=(
                    "All multi-step backend flows must run parallel calls under "
                    "structured concurrency so timeouts cancel siblings cleanly.\n\n"
                    "When persisting across SQL and Qdrant, register compensating "
                    "handlers for LIFO rollbacks. Contact: ops@example.com."
                ),
                author="kacper",
            ),
            resources={"services": services},
        )
        print("Published:", pub.model_dump_json(indent=2))

        ans = await engine.run(
            registry.get("ask_knowledge_base"),
            AskRequest(
                space="engineering",
                question=(
                    "How should multi-step flows handle timeouts and Qdrant rollbacks?"
                ),
            ),
            resources={"services": services},
        )
        print("Answer:", ans.model_dump_json(indent=2))
        print("\n--- Process Forest Mermaid ---")
        print(registry.to_forest_mermaid())
    finally:
        await engine.aclose()
        await vector_store.aclose()
        provider.force_flush()


if __name__ == "__main__":
    asyncio.run(run_demo())

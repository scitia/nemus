"""Dogfooding E2E & unit tests for the Knowledge Hub Process Forest."""

from __future__ import annotations

import asyncio
import os

import pytest
from fastapi.testclient import TestClient
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

pytest.importorskip("qdrant_client")

from examples.knowledge_hub.app import create_knowledge_hub_app
from examples.knowledge_hub.clients import (
    KnowledgeHubServices,
    OfflineLLMClient,
    OpenAICompatibleLLMClient,
    QdrantVectorStore,
)
from examples.knowledge_hub.flows import (
    build_ask_knowledge_base_flow,
    build_knowledge_registry,
    build_publish_document_flow,
)
from examples.knowledge_hub.models import AskRequest, PublishDocumentRequest
from examples.knowledge_hub.telemetry import create_otel_hooks
from nemus import (
    ExecutionContext,
    ExecutionOptions,
    FlowEngine,
    FlowExecutionError,
    FlowTimeoutError,
)
from nemus.testing import FlowTestHarness


def _make_services(
    *,
    transient_failures: int = 0,
    force_low_confidence: bool = False,
) -> KnowledgeHubServices:
    return KnowledgeHubServices(
        llm=OfflineLLMClient(
            transient_failures_remaining=transient_failures,
            force_low_confidence=force_low_confidence,
        ),
        vector_store=QdrantVectorStore(),  # embedded :memory: Qdrant
    )


@pytest.mark.asyncio
async def test_publish_and_ask_grounded_rag_end_to_end() -> None:
    services = _make_services()
    pub_flow = build_publish_document_flow()
    ask_flow = build_ask_knowledge_base_flow()

    pub_run = await (
        FlowTestHarness(pub_flow)
        .with_resources({"services": services})
        .run(
            PublishDocumentRequest(
                space="engineering",
                slug="rfc-042-saga",
                title="RFC-042: LIFO Saga Rollbacks",
                body=(
                    "Use LIFO Saga compensations across SQL and Qdrant. "
                    "Never leak sk-1234567890abcdef or admin@example.com in docs."
                ),
                author="kacper",
            )
        )
    )
    pub = pub_run.assert_succeeded()
    assert pub.status == "PUBLISHED"
    assert pub.redactions_applied == 2
    assert pub.indexed_chunks >= 1
    assert pub.refined_with_strong_model is False
    pub_run.assert_node_not_executed("refine_with_stronger_model")
    pub_run.assert_no_side_effect_errors()

    # Verify Qdrant actually holds indexed chunks and PII was redacted
    assert await services.vector_store.count_chunks() == pub.indexed_chunks
    stored_page = services.latest_published("engineering", "rfc-042-saga")
    assert stored_page is not None
    assert "sk-1234567890abcdef" not in stored_page.body
    assert "admin@example.com" not in stored_page.body

    # Flow 2: Ask grounded question using Qdrant chunks indexed by Flow 1
    ask_run = await (
        FlowTestHarness(ask_flow)
        .with_resources({"services": services})
        .run(
            AskRequest(
                space="engineering",
                question="How should we handle LIFO Saga rollbacks for Qdrant?",
            )
        )
    )
    ans = ask_run.assert_succeeded()
    assert ans.grounded is True
    assert "rfc-042-saga" in ans.sources
    ask_run.assert_branch_taken("has_relevant_context", "positive")

    # Flow 2: Ask in an empty space -> no-context fallback (zero LLM calls)
    llm_calls_before = len(services.llm.calls)  # type: ignore[attr-defined]
    empty_run = await (
        FlowTestHarness(ask_flow)
        .with_resources({"services": services})
        .run(AskRequest(space="security", question="What is the TLS rotation policy?"))
    )
    empty_ans = empty_run.assert_succeeded()
    assert empty_ans.grounded is False
    assert empty_ans.model_used is None
    assert len(services.llm.calls) == llm_calls_before  # type: ignore[attr-defined]
    empty_run.assert_branch_taken("has_relevant_context", "negative")

    await services.vector_store.aclose()


@pytest.mark.asyncio
async def test_optional_strong_model_refinement_and_retry() -> None:
    services = _make_services(transient_failures=2, force_low_confidence=True)
    pub_run = await (
        FlowTestHarness(build_publish_document_flow())
        .with_resources({"services": services})
        .run(
            PublishDocumentRequest(
                space="engineering",
                slug="rfc-099-retries",
                title="RFC-099: Retries and Backoff",
                body=(
                    "Exponential backoff with jitter prevents thundering herds "
                    "on LLM APIs."
                ),
                author="kacper",
            )
        )
    )
    pub = pub_run.assert_succeeded()
    assert pub.refined_with_strong_model is True
    assert pub.model_used == "offline-strong-14b"
    pub_run.assert_retried("extract_metadata_llm", min_attempts=2)
    pub_run.assert_node_executed("refine_with_stronger_model")
    await services.vector_store.aclose()


@pytest.mark.asyncio
async def test_two_level_saga_rolls_back_qdrant_and_page_in_strict_lifo_order() -> None:
    services = _make_services()
    services.fail_on_publish_mark = True

    run = await (
        FlowTestHarness(build_publish_document_flow())
        .with_resources({"services": services})
        .run(
            PublishDocumentRequest(
                space="engineering",
                slug="rfc-500-rollback",
                title="RFC-500: Rollback Verification",
                body=(
                    "If publishing fails after Qdrant upsert, chunks and draft "
                    "version must vanish."
                ),
                author="kacper",
            )
        )
    )
    run.assert_failed(FlowExecutionError)
    run.assert_compensated("index_rag_chunks")
    run.assert_compensated("save_page_version")
    # Strict LIFO: Qdrant chunks deleted FIRST (2 chunks), then draft rolled back
    assert services.compensation_log == [
        "delete_rag_chunks:2",
        "rollback_page_version:engineering/rfc-500-rollback@v1",
    ]
    assert await services.vector_store.count_chunks() == 0
    assert services.latest_published("engineering", "rfc-500-rollback") is None
    await services.vector_store.aclose()


@pytest.mark.asyncio
async def test_parallel_timeout_cancels_sibling_branch() -> None:
    services = _make_services()
    sibling_cancelled = False

    async def slow_extract(_text: str, _ctx: ExecutionContext[object]) -> object:
        await asyncio.sleep(2.0)
        raise AssertionError("should have timed out")

    async def slow_rag(_text: str, _ctx: ExecutionContext[object]) -> list[object]:
        nonlocal sibling_cancelled
        try:
            await asyncio.sleep(5.0)
            return []
        except asyncio.CancelledError:
            sibling_cancelled = True
            raise

    flow = (
        build_publish_document_flow()
        .override("extract_metadata_llm", slow_extract)
        .override("retrieve_related_chunks", slow_rag)
    )
    run = await (
        FlowTestHarness(flow)
        .with_timeout(0.08)
        .with_resources({"services": services})
        .run(
            PublishDocumentRequest(
                space="engineering",
                slug="rfc-timeout",
                title="RFC-Timeout",
                body="Testing structured concurrency sibling cancellation on timeout.",
                author="kacper",
            )
        )
    )
    run.assert_failed(FlowTimeoutError)
    assert sibling_cancelled is True
    await services.vector_store.aclose()


@pytest.mark.asyncio
async def test_otel_genai_span_attributes_for_langfuse() -> None:
    """Verify ``trace.get_current_span()`` inside a waypoint gets the node span."""
    services = _make_services()
    exporter = InMemorySpanExporter()
    otel_hooks, provider = create_otel_hooks(exporter=exporter)
    engine = FlowEngine(ExecutionOptions.wait_for_all(), hooks=(otel_hooks,))

    await engine.run(
        build_publish_document_flow(),
        PublishDocumentRequest(
            space="engineering",
            slug="rfc-otel",
            title="RFC-OTel: Langfuse GenAI Attributes",
            body=(
                "Verifying OpenTelemetry span activation and GenAI attributes in Nemus."
            ),
            author="kacper",
        ),
        resources={"services": services},
    )
    await engine.aclose()
    provider.force_flush()

    spans = exporter.get_finished_spans()
    llm_spans = [s for s in spans if s.name == "nemus.node.extract_metadata_llm"]
    assert len(llm_spans) == 1
    attrs = dict(llm_spans[0].attributes or {})
    assert attrs["nemus.node.name"] == "extract_metadata_llm"
    assert attrs["gen_ai.request.model"] == "offline-fast-7b"
    in_tok = attrs["gen_ai.usage.input_tokens"]
    out_tok = attrs["gen_ai.usage.output_tokens"]
    assert isinstance(in_tok, int) and in_tok > 0
    assert isinstance(out_tok, int) and out_tok > 0
    assert attrs["langfuse.observation.type"] == "generation"
    await services.vector_store.aclose()


def test_fastapi_nemus_extension_and_forest_introspection() -> None:
    services = _make_services()
    app, nemus, _ = create_knowledge_hub_app(services=services)

    with TestClient(app) as client:
        # Publish via Nemus RestRoute
        pub_resp = client.post(
            "/api/v1/documents",
            json={
                "space": "engineering",
                "slug": "rfc-http-1",
                "title": "RFC-HTTP: NemusExtension Coexistence",
                "body": (
                    "NemusExtension mounts flows alongside regular FastAPI CRUD routes."
                ),
                "author": "kacper",
            },
        )
        assert pub_resp.status_code == 201
        assert pub_resp.json()["status"] == "PUBLISHED"

        # Read via plain FastAPI CRUD route
        get_resp = client.get("/api/v1/spaces/engineering/documents/rfc-http-1")
        assert get_resp.status_code == 200
        assert get_resp.json()["slug"] == "rfc-http-1"

        # Ask via second Nemus RestRoute
        ask_resp = client.post(
            "/api/v1/ask",
            json={
                "space": "engineering",
                "question": "How does NemusExtension work with FastAPI CRUD endpoints?",
            },
        )
        assert ask_resp.status_code == 200
        assert ask_resp.json()["grounded"] is True

        # Forest Mermaid shows shared waypoints across both flows
        mermaid = client.get("/_nemus/forest/mermaid")
        assert mermaid.status_code == 200
        for shared_name in (
            "load_space_policy",
            "redact_secrets_and_pii",
            "retrieve_related_chunks",
            "audit_log_emission",
        ):
            assert shared_name in mermaid.text

    shared = nemus.registry.shared_waypoints()
    assert set(shared.keys()) == {
        "load_space_policy",
        "redact_secrets_and_pii",
        "retrieve_related_chunks",
        "audit_log_emission",
    }


def test_registry_standalone_without_fastapi() -> None:
    registry = build_knowledge_registry()
    assert len(registry) == 2
    assert set(registry.shared_waypoints().keys()) == {
        "load_space_policy",
        "redact_secrets_and_pii",
        "retrieve_related_chunks",
        "audit_log_emission",
    }


@pytest.mark.integration
@pytest.mark.asyncio
async def test_live_ollama_and_qdrant_integration() -> None:
    """Optional live E2E test against local Ollama (qwen2.5:7b) and Docker Qdrant."""
    base_url = os.getenv("LLM_BASE_URL", "http://localhost:11434/v1")
    model = os.getenv("LLM_MODEL", "qwen2.5:7b")
    embed_model = os.getenv("EMBEDDING_MODEL", "").strip() or None
    qdrant_url = os.getenv("QDRANT_URL", "").strip() or None
    collection = (
        "knowledge_hub_live_embed" if embed_model else "knowledge_hub_live_test"
    )

    llm = OpenAICompatibleLLMClient(
        base_url=base_url,
        fast_model=model,
        strong_model=model,
        embedding_model=embed_model,
    )
    vector_store = QdrantVectorStore(url=qdrant_url, collection_name=collection)
    services = KnowledgeHubServices(llm=llm, vector_store=vector_store)
    otel_hooks, provider = create_otel_hooks()
    engine = FlowEngine(ExecutionOptions.wait_for_all(), hooks=(otel_hooks,))
    try:
        pub = await engine.run(
            build_publish_document_flow(),
            PublishDocumentRequest(
                space="engineering",
                slug="live-ollama-rfc",
                title="RFC-Live: Structured Workflows with Nemus",
                body=(
                    "Nemus runs multi-step Python workflows in-process with timeouts, "
                    "exponential backoff retries, and LIFO Saga rollbacks."
                ),
                author="kacper",
            ),
            resources={"services": services},
        )
        assert pub.status == "PUBLISHED"
        ans = await engine.run(
            build_ask_knowledge_base_flow(),
            AskRequest(
                space="engineering",
                question="What reliability features does Nemus have?",
            ),
            resources={"services": services},
        )
        assert ans.grounded is True
        assert ans.answer.strip()
    finally:
        await engine.aclose()
        await vector_store.aclose()
        await llm.aclose()
        provider.force_flush()

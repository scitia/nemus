"""Process Forest assembly for Knowledge Hub (publish_document + ask_knowledge_base)."""

from __future__ import annotations

from examples.knowledge_hub.models import (
    AskRequest,
    AskResponse,
    ChunkHit,
    ExtractedMetadata,
    PublishDocumentRequest,
    PublishDocumentResponse,
)
from examples.knowledge_hub.stores import AskStore, PublishStore
from examples.knowledge_hub.waypoints import (
    audit_log_emission,
    build_no_context_fallback,
    check_space_rules,
    extract_metadata_llm,
    generate_grounded_answer_llm,
    index_rag_chunks,
    load_space_policy,
    mark_page_published,
    merge_parallel_analysis,
    redact_secrets_and_pii,
    refine_with_stronger_model,
    retrieve_related_chunks,
    save_page_version,
    webhook_emission,
)
from nemus import ExecutionContext, Flow, FlowRegistry


def _is_low_confidence(
    meta: ExtractedMetadata,
    ctx: ExecutionContext[PublishStore],
) -> bool:
    threshold = ctx.store.policy.min_confidence if ctx.store.policy else 0.75
    return meta.confidence < threshold


def _has_relevant_context(
    chunks: list[ChunkHit],
    ctx: ExecutionContext[AskStore],
) -> bool:
    if not chunks:
        return False
    threshold = ctx.store.policy.min_rag_score if ctx.store.policy else 0.25
    return max(c.score for c in chunks) >= threshold


def build_publish_document_flow() -> Flow[
    PublishDocumentRequest, PublishDocumentResponse, PublishStore
]:
    """Assemble ``publish_document`` with 3-way parallel, optional refine, and Saga."""
    return (
        Flow.builder(
            name="publish_document",
            description=(
                "Redact secrets, run RAG + LLM metadata + style checks in parallel, "
                "optionally refine with a stronger model, persist & index in Qdrant "
                "under a 2-step LIFO Saga, and emit audit/webhook notifications."
            ),
            input_model=PublishDocumentRequest,
            output_model=PublishDocumentResponse,
            tags=("Knowledge Hub",),
        )
        .start(load_space_policy, PublishStore)
        .then(redact_secrets_and_pii)
        .parallel(
            retrieve_related_chunks,
            extract_metadata_llm,
            check_space_rules,
            name="parallel_document_analysis",
        )
        .then(merge_parallel_analysis)
        .when(
            _is_low_confidence,
            refine_with_stronger_model,
            name="needs_strong_model_refinement",
        )
        .then(save_page_version)
        .then(index_rag_chunks)
        .then(mark_page_published)
        .emit(audit_log_emission)
        .emit(webhook_emission)
        .build()
    )


def build_ask_knowledge_base_flow() -> Flow[AskRequest, AskResponse, AskStore]:
    """Assemble ``ask_knowledge_base`` sharing policy, redaction, RAG, and audit."""
    return (
        Flow.builder(
            name="ask_knowledge_base",
            description=(
                "Redact secrets from user question, retrieve chunks from Qdrant, "
                "and answer from grounded context or abstain without an LLM call."
            ),
            input_model=AskRequest,
            output_model=AskResponse,
            tags=("Knowledge Hub",),
        )
        .start(load_space_policy, AskStore)
        .then(redact_secrets_and_pii)
        .then(retrieve_related_chunks)
        .when(
            _has_relevant_context,
            generate_grounded_answer_llm,
            build_no_context_fallback,
            name="has_relevant_context",
        )
        .emit(audit_log_emission)
        .build()
    )


def build_knowledge_registry() -> FlowRegistry:
    """Create a ``FlowRegistry`` containing the Knowledge Hub Process Forest."""
    registry = FlowRegistry()
    registry.register(build_publish_document_flow())
    registry.register(build_ask_knowledge_base_flow())
    return registry

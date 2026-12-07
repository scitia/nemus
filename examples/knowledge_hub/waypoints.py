"""Waypoints and emission points for the Knowledge Hub Process Forest.

Deliberately prefers ``@waypoint`` / ``@emission_point`` decorators over subclasses
to stress-test decorator ergonomics, type inference, and cross-flow sharing.
"""

from __future__ import annotations

import json
import re
from typing import Any

from examples.knowledge_hub.clients import KnowledgeHubServices, TransientLLMError
from examples.knowledge_hub.models import (
    AskRequest,
    AskResponse,
    ChunkHit,
    ExtractedMetadata,
    PageVersion,
    PublishDocumentRequest,
    PublishDocumentResponse,
    SpacePolicy,
    StyleCheckResult,
)
from examples.knowledge_hub.stores import AskStore, PublishStore
from examples.knowledge_hub.telemetry import attach_genai_span_attributes
from nemus import (
    ExecutionContext,
    RetryPolicy,
    WaypointContractType,
    emission_point,
    waypoint,
)

_SECRET_PATTERNS = (
    re.compile(r"\b(?:sk|pk|lf)-[A-Za-z0-9_-]{8,}\b"),
    re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"),
    re.compile(r"(?i)(?:api[_-]?key|secret|token)\s*[:=]\s*\S+"),
)


def _chunk_text(text: str, max_chars: int = 280) -> list[str]:
    paragraphs = [p.strip() for p in re.split(r"\n\s*\n", text) if p.strip()]
    chunks: list[str] = []
    for para in paragraphs:
        if len(para) <= max_chars:
            chunks.append(para)
        else:
            for start in range(0, len(para), max_chars):
                piece = para[start : start + max_chars].strip()
                if piece:
                    chunks.append(piece)
    return chunks or [text[:max_chars]]


# ---------------------------------------------------------------------------
# Shared waypoints & emission point (used by BOTH publish_document & ask_knowledge_base)
# ---------------------------------------------------------------------------


@waypoint(
    name="load_space_policy",
    contract_type=WaypointContractType.POLICY,
    is_datapoint=True,
)
async def load_space_policy(
    req: PublishDocumentRequest | AskRequest,
    ctx: ExecutionContext[Any],
) -> str:
    """Load governance policy for the target space and pass raw text forward."""
    services = ctx.get_resource("services", KnowledgeHubServices)
    policy = services.policies.get(req.space) or SpacePolicy(space=req.space)
    ctx.store.policy = policy
    if isinstance(req, PublishDocumentRequest):
        ctx.store.request = req
        if len(req.body) > policy.max_body_chars:
            raise ValueError(
                f"Document body ({len(req.body)} chars) exceeds "
                f"limit {policy.max_body_chars}"
            )
        return f"{req.title}\n\n{req.body}"
    ctx.store.space = req.space
    ctx.store.raw_question = req.question
    ctx.store.top_k = req.top_k
    return req.question


@waypoint(name="redact_secrets_and_pii", contract_type=WaypointContractType.POLICY)
def redact_secrets_and_pii(
    raw_text: str,
    ctx: ExecutionContext[Any],
) -> str:
    """Mask API keys, secrets, and email addresses before any LLM or vector call."""
    sanitized = raw_text
    count = 0
    for pattern in _SECRET_PATTERNS:
        sanitized, n = pattern.subn("[REDACTED]", sanitized)
        count += n
    ctx.store.sanitized_text = sanitized
    ctx.store.redactions_applied = count
    return sanitized


@waypoint(
    name="retrieve_related_chunks",
    contract_type=WaypointContractType.TRANSFORM,
    is_datapoint=True,
)
async def retrieve_related_chunks(
    sanitized_text: str,
    ctx: ExecutionContext[Any],
) -> list[ChunkHit]:
    """Embed sanitized text and query Qdrant for top-K related knowledge chunks."""
    services = ctx.get_resource("services", KnowledgeHubServices)
    vector = await services.llm.embed(sanitized_text)
    if isinstance(ctx.store, PublishStore):
        assert ctx.store.request is not None
        space = ctx.store.request.space
        limit = 3
    else:
        space = ctx.store.space
        limit = ctx.store.top_k
    hits = await services.vector_store.search(
        space=space,
        query_vector=vector,
        limit=limit,
    )
    if isinstance(ctx.store, PublishStore):
        ctx.store.related_chunks = hits
    else:
        ctx.store.retrieved_chunks = hits
    return hits


@emission_point(
    name="audit_log_emission",
    contract_type=WaypointContractType.CLOSED_OUTPUT,
)
async def audit_log_emission(
    response: PublishDocumentResponse | AskResponse,
    ctx: ExecutionContext[Any],
) -> None:
    """Record a structured audit trail entry for both publish and Q&A flows."""
    services = ctx.get_resource("services", KnowledgeHubServices)
    services.audit_events.append(
        {
            "execution_id": ctx.execution_id,
            "flow": ctx.flow_name,
            "space": response.space,
            "payload": response.model_dump(),
        }
    )


# ---------------------------------------------------------------------------
# Flow 1: publish_document waypoints (LLM, rules, optional refine, 2-step Saga)
# ---------------------------------------------------------------------------


@waypoint(
    name="extract_metadata_llm",
    contract_type=WaypointContractType.TRANSFORM,
    is_datapoint=True,
    retry=RetryPolicy(
        max_attempts=3,
        initial_delay_seconds=0.01,
        backoff_factor=2.0,
        jitter=False,
        retry_on=(TransientLLMError,),
    ),
    timeout_seconds=15.0,
)
async def extract_metadata_llm(
    sanitized_text: str,
    ctx: ExecutionContext[PublishStore],
) -> ExtractedMetadata:
    """Extract summary, tags, and confidence score via the configured fast LLM."""
    services = ctx.get_resource("services", KnowledgeHubServices)
    system_prompt = (
        "EXTRACT_METADATA: Return a strict JSON object with keys "
        "'summary' (string), 'tags' (list of 2-4 lowercase strings), "
        "and 'confidence' (float between 0.0 and 1.0)."
    )
    completion = await services.llm.complete_json(
        system_prompt=system_prompt,
        user_prompt=sanitized_text,
        model=services.llm.fast_model,
        temperature=0.0,
    )
    attach_genai_span_attributes(
        model=completion.model,
        input_tokens=completion.input_tokens,
        output_tokens=completion.output_tokens,
        prompt_preview=sanitized_text,
        output_preview=completion.content,
        extra={"knowledge_hub.stage": "extract_metadata"},
    )
    parsed = json.loads(completion.content)
    meta = ExtractedMetadata(
        summary=str(parsed.get("summary", "")) or sanitized_text[:100],
        tags=[str(t).lower() for t in parsed.get("tags", ["general"])][:5],
        confidence=max(0.0, min(1.0, float(parsed.get("confidence", 0.8)))),
        model_used=completion.model,
        refined=False,
    )
    ctx.store.metadata = meta
    return meta


@waypoint(name="check_space_rules", contract_type=WaypointContractType.POLICY)
def check_space_rules(
    sanitized_text: str,
    ctx: ExecutionContext[PublishStore],
) -> StyleCheckResult:
    """Run deterministic governance & style rules for the target space."""
    assert ctx.store.request is not None
    assert ctx.store.policy is not None
    warnings: list[str] = []
    prefix = ctx.store.policy.require_title_prefix
    if prefix and not ctx.store.request.title.startswith(prefix):
        warnings.append(f"Title should start with '{prefix}'")
    if "[REDACTED]" in sanitized_text:
        warnings.append("Secrets or PII were automatically redacted before indexing")
    result = StyleCheckResult(passed=True, warnings=warnings)
    ctx.store.style_check = result
    return result


@waypoint(name="merge_parallel_analysis", contract_type=WaypointContractType.TRANSFORM)
def merge_parallel_analysis(
    results: tuple[list[ChunkHit], ExtractedMetadata, StyleCheckResult],
    ctx: ExecutionContext[PublishStore],
) -> ExtractedMetadata:
    """Unpack the 3-way parallel tuple and hand extracted metadata downstream."""
    _chunks, metadata, _style = results
    return metadata


@waypoint(
    name="refine_with_stronger_model",
    contract_type=WaypointContractType.TRANSFORM,
    is_datapoint=True,
    retry=RetryPolicy(
        max_attempts=2,
        initial_delay_seconds=0.01,
        jitter=False,
        retry_on=(TransientLLMError,),
    ),
    timeout_seconds=20.0,
)
async def refine_with_stronger_model(
    initial_meta: ExtractedMetadata,
    ctx: ExecutionContext[PublishStore],
) -> ExtractedMetadata:
    """Re-run extraction using strong model + RAG context when confidence is low."""
    services = ctx.get_resource("services", KnowledgeHubServices)
    related_snippets = "\n".join(
        f"- [{h.slug}] {h.text[:120]}" for h in ctx.store.related_chunks
    )
    user_prompt = (
        f"Document:\n{ctx.store.sanitized_text}\n\n"
        f"Related existing pages:\n{related_snippets or '(none)'}\n\n"
        f"Previous low-confidence summary: {initial_meta.summary}"
    )
    system_prompt = (
        "EXTRACT_METADATA: Refine summary and tags using related context. "
        "Return strict JSON with keys 'summary', 'tags', 'confidence'."
    )
    completion = await services.llm.complete_json(
        system_prompt=system_prompt,
        user_prompt=user_prompt,
        model=services.llm.strong_model,
        temperature=0.0,
    )
    attach_genai_span_attributes(
        model=completion.model,
        input_tokens=completion.input_tokens,
        output_tokens=completion.output_tokens,
        prompt_preview=user_prompt,
        output_preview=completion.content,
        extra={"knowledge_hub.stage": "refine_metadata"},
    )
    parsed = json.loads(completion.content)
    refined = ExtractedMetadata(
        summary=str(parsed.get("summary", initial_meta.summary)),
        tags=[str(t).lower() for t in parsed.get("tags", initial_meta.tags)][:5],
        confidence=max(
            initial_meta.confidence, min(1.0, float(parsed.get("confidence", 0.9)))
        ),
        model_used=completion.model,
        refined=True,
    )
    ctx.store.metadata = refined
    return refined


async def _rollback_page_version(
    _meta: ExtractedMetadata,
    page: PageVersion,
    ctx: ExecutionContext[PublishStore],
) -> None:
    services = ctx.get_resource("services", KnowledgeHubServices)
    services.rollback_version(page.space, page.slug, page.version)


@waypoint(
    name="save_page_version",
    contract_type=WaypointContractType.TRANSFORM,
    is_datapoint=True,
    compensate=_rollback_page_version,
)
async def save_page_version(
    meta: ExtractedMetadata,
    ctx: ExecutionContext[PublishStore],
) -> PageVersion:
    """Saga step 1: persist draft version of the sanitized document."""
    assert ctx.store.request is not None
    services = ctx.get_resource("services", KnowledgeHubServices)
    draft = PageVersion(
        space=ctx.store.request.space,
        slug=ctx.store.request.slug,
        version=0,
        title=ctx.store.request.title,
        body=ctx.store.sanitized_text,
        summary=meta.summary,
        tags=meta.tags,
        author=ctx.store.request.author,
        published=False,
        redactions_applied=ctx.store.redactions_applied,
    )
    stored = services.save_draft_version(draft)
    ctx.store.saved_version = stored
    return stored


async def _delete_rag_chunks(
    _page: PageVersion,
    chunk_ids: list[str],
    ctx: ExecutionContext[PublishStore],
) -> None:
    services = ctx.get_resource("services", KnowledgeHubServices)
    await services.vector_store.delete_chunks(chunk_ids)
    services.compensation_log.append(f"delete_rag_chunks:{len(chunk_ids)}")


@waypoint(
    name="index_rag_chunks",
    contract_type=WaypointContractType.TRANSFORM,
    is_datapoint=True,
    compensate=_delete_rag_chunks,
)
async def index_rag_chunks(
    page: PageVersion,
    ctx: ExecutionContext[PublishStore],
) -> list[str]:
    """Saga step 2: chunk, embed, and upsert document vectors into Qdrant."""
    services = ctx.get_resource("services", KnowledgeHubServices)
    chunks = _chunk_text(page.body)
    vectors = [await services.llm.embed(chunk) for chunk in chunks]
    chunk_ids = await services.vector_store.upsert_chunks(
        space=page.space,
        slug=page.slug,
        title=page.title,
        chunks=chunks,
        vectors=vectors,
    )
    ctx.store.indexed_chunk_ids = chunk_ids
    return chunk_ids


@waypoint(
    name="mark_page_published",
    contract_type=WaypointContractType.TRANSFORM,
    is_datapoint=True,
)
async def mark_page_published(
    chunk_ids: list[str],
    ctx: ExecutionContext[PublishStore],
) -> PublishDocumentResponse:
    """Commit step: flip version to published (failures trigger LIFO Saga rollback)."""
    assert ctx.store.saved_version is not None
    assert ctx.store.metadata is not None
    services = ctx.get_resource("services", KnowledgeHubServices)
    published = services.mark_published(
        ctx.store.saved_version.space,
        ctx.store.saved_version.slug,
        ctx.store.saved_version.version,
    )
    related_slugs = list(
        dict.fromkeys(
            h.slug
            for h in ctx.store.related_chunks
            if h.slug and h.slug != published.slug
        )
    )
    return PublishDocumentResponse(
        space=published.space,
        slug=published.slug,
        version=published.version,
        status="PUBLISHED",
        summary=published.summary,
        tags=published.tags,
        confidence=ctx.store.metadata.confidence,
        model_used=ctx.store.metadata.model_used,
        refined_with_strong_model=ctx.store.metadata.refined,
        redactions_applied=published.redactions_applied,
        indexed_chunks=len(chunk_ids),
        related_slugs=related_slugs,
        style_warnings=ctx.store.style_check.warnings if ctx.store.style_check else [],
    )


@emission_point(
    name="webhook_emission",
    contract_type=WaypointContractType.OPEN_OUTPUT,
)
async def webhook_emission(
    response: PublishDocumentResponse,
    ctx: ExecutionContext[PublishStore],
) -> None:
    """Notify downstream team channels when a knowledge page is published."""
    services = ctx.get_resource("services", KnowledgeHubServices)
    services.webhook_events.append(
        {"space": response.space, "slug": response.slug, "version": response.version}
    )


# ---------------------------------------------------------------------------
# Flow 2: ask_knowledge_base waypoints (grounded RAG Q&A vs no-context fallback)
# ---------------------------------------------------------------------------


@waypoint(
    name="generate_grounded_answer_llm",
    contract_type=WaypointContractType.DECISION,
    is_datapoint=True,
    retry=RetryPolicy(
        max_attempts=3,
        initial_delay_seconds=0.01,
        backoff_factor=2.0,
        jitter=False,
        retry_on=(TransientLLMError,),
    ),
    timeout_seconds=20.0,
)
async def generate_grounded_answer_llm(
    chunks: list[ChunkHit],
    ctx: ExecutionContext[AskStore],
) -> AskResponse:
    """Generate a grounded answer strictly from retrieved Qdrant chunks."""
    services = ctx.get_resource("services", KnowledgeHubServices)
    context_block = "\n".join(f"[{c.slug}] ({c.title}): {c.text}" for c in chunks)
    system_prompt = (
        "ANSWER_QUESTION: Answer strictly from the provided documentation snippets. "
        "Return a strict JSON object with a single key 'answer' (string)."
    )
    user_prompt = f"Question: {ctx.store.sanitized_text}\n\nContext:\n{context_block}"
    completion = await services.llm.complete_json(
        system_prompt=system_prompt,
        user_prompt=user_prompt,
        model=services.llm.fast_model,
        temperature=0.0,
    )
    attach_genai_span_attributes(
        model=completion.model,
        input_tokens=completion.input_tokens,
        output_tokens=completion.output_tokens,
        prompt_preview=user_prompt,
        output_preview=completion.content,
        extra={
            "knowledge_hub.stage": "grounded_qa",
            "knowledge_hub.chunks": len(chunks),
        },
    )
    parsed = json.loads(completion.content)
    sources = list(dict.fromkeys(c.slug for c in chunks if c.slug))
    return AskResponse(
        space=ctx.store.space,
        answer=str(parsed.get("answer", "")),
        grounded=True,
        sources=sources,
        model_used=completion.model,
        redactions_applied=ctx.store.redactions_applied,
    )


@waypoint(
    name="build_no_context_fallback",
    contract_type=WaypointContractType.DECISION,
)
def build_no_context_fallback(
    _chunks: list[ChunkHit],
    ctx: ExecutionContext[AskStore],
) -> AskResponse:
    """Return a deterministic abstention without an LLM call when no context matches."""
    return AskResponse(
        space=ctx.store.space,
        answer=(
            f"No sufficiently relevant docs found in space '{ctx.store.space}' "
            "to answer this question reliably."
        ),
        grounded=False,
        sources=[],
        model_used=None,
        redactions_applied=ctx.store.redactions_applied,
    )

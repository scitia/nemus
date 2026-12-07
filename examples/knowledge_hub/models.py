"""Pydantic v2 domain and HTTP schemas for the Knowledge Hub Process Forest."""

from __future__ import annotations

from pydantic import BaseModel, Field


class SpacePolicy(BaseModel):
    """Governance rules for a documentation space (e.g. engineering, security)."""

    space: str
    min_confidence: float = Field(default=0.75, ge=0.0, le=1.0)
    min_rag_score: float = Field(default=0.25, ge=0.0, le=1.0)
    max_body_chars: int = Field(default=20_000, gt=0)
    require_title_prefix: str | None = None


class PublishDocumentRequest(BaseModel):
    """Input payload for publishing or updating a knowledge page."""

    space: str = Field(min_length=2)
    slug: str = Field(min_length=2, pattern=r"^[a-z0-9-]+$")
    title: str = Field(min_length=3)
    body: str = Field(min_length=10)
    author: str = Field(min_length=2)


class ChunkHit(BaseModel):
    """A retrieved document chunk from the vector store."""

    chunk_id: str
    space: str
    slug: str
    title: str
    text: str
    score: float


class ExtractedMetadata(BaseModel):
    """Structured metadata produced by an LLM waypoint."""

    summary: str
    tags: list[str]
    confidence: float = Field(ge=0.0, le=1.0)
    model_used: str
    refined: bool = False


class StyleCheckResult(BaseModel):
    """Outcome of deterministic space rule & formatting checks."""

    passed: bool
    warnings: list[str] = Field(default_factory=list)


class PageVersion(BaseModel):
    """Persisted version of a knowledge page."""

    space: str
    slug: str
    version: int
    title: str
    body: str
    summary: str
    tags: list[str]
    author: str
    published: bool = False
    redactions_applied: int = 0


class PublishDocumentResponse(BaseModel):
    """Response returned after publishing and indexing a knowledge page."""

    space: str
    slug: str
    version: int
    status: str
    summary: str
    tags: list[str]
    confidence: float
    model_used: str
    refined_with_strong_model: bool
    redactions_applied: int
    indexed_chunks: int
    related_slugs: list[str] = Field(default_factory=list)
    style_warnings: list[str] = Field(default_factory=list)


class AskRequest(BaseModel):
    """Input payload for grounded RAG question answering."""

    space: str = Field(min_length=2)
    question: str = Field(min_length=3)
    top_k: int = Field(default=3, ge=1, le=10)


class AskResponse(BaseModel):
    """Grounded answer response with explicit source citations."""

    space: str
    answer: str
    grounded: bool
    sources: list[str] = Field(default_factory=list)
    model_used: str | None = None
    redactions_applied: int = 0

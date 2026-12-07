"""Per-run isolated stores for Knowledge Hub flows.

Deliberately distinct store types (`PublishStore` vs `AskStore`) to stress-test
how shared waypoints interact with `mypy --strict` across different flows.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from examples.knowledge_hub.models import (
    ChunkHit,
    ExtractedMetadata,
    PageVersion,
    PublishDocumentRequest,
    SpacePolicy,
    StyleCheckResult,
)


@dataclass
class PublishStore:
    """Mutable per-execution state for ``publish_document``."""

    request: PublishDocumentRequest | None = None
    policy: SpacePolicy | None = None
    sanitized_text: str = ""
    redactions_applied: int = 0
    related_chunks: list[ChunkHit] = field(default_factory=list)
    metadata: ExtractedMetadata | None = None
    style_check: StyleCheckResult | None = None
    saved_version: PageVersion | None = None
    indexed_chunk_ids: list[str] = field(default_factory=list)


@dataclass
class AskStore:
    """Mutable per-execution state for ``ask_knowledge_base``."""

    space: str = ""
    raw_question: str = ""
    top_k: int = 3
    policy: SpacePolicy | None = None
    sanitized_text: str = ""
    redactions_applied: int = 0
    retrieved_chunks: list[ChunkHit] = field(default_factory=list)

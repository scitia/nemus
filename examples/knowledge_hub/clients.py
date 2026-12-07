"""Collaborators for Knowledge Hub: LLMClient, QdrantVectorStore, and repositories."""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import os
import re
import uuid
from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable

import httpx
from qdrant_client import AsyncQdrantClient
from qdrant_client.models import (
    Distance,
    FieldCondition,
    Filter,
    MatchValue,
    PointIdsList,
    PointStruct,
    VectorParams,
)

from examples.knowledge_hub.models import ChunkHit, PageVersion, SpacePolicy

VECTOR_DIM = 128


class TransientLLMError(RuntimeError):
    """Retryable upstream LLM failure (HTTP 429 / 503 / connection blip)."""


class PublishCommitError(RuntimeError):
    """Failure while marking a page live, triggering LIFO Saga rollback."""


@dataclass(frozen=True, slots=True)
class LLMCompletion:
    """Normalized response from any ``LLMClient`` implementation."""

    content: str
    model: str
    input_tokens: int
    output_tokens: int


@runtime_checkable
class LLMClient(Protocol):
    """Minimal provider-agnostic LLM & embedding protocol."""

    fast_model: str
    strong_model: str

    async def complete_json(
        self,
        *,
        system_prompt: str,
        user_prompt: str,
        model: str,
        temperature: float = 0.0,
    ) -> LLMCompletion: ...

    async def embed(self, text: str) -> list[float]: ...


def local_hash_embedding(text: str, dim: int = VECTOR_DIM) -> list[float]:
    """Deterministic lightweight bag-of-tokens + char-trigram vector for Qdrant.

    Used automatically in offline mode or when the configured OpenAI-compatible
    server (such as raw ``mlx_lm.server``) does not expose ``/v1/embeddings``.
    """
    vec = [0.0] * dim
    tokens = re.findall(r"[a-z0-9]{2,}", text.lower())
    features: list[str] = list(tokens)
    for token in tokens:
        if len(token) >= 4:
            features.extend(token[i : i + 3] for i in range(len(token) - 2))
    if not features:
        vec[0] = 1.0
        return vec
    for feat in features:
        digest = hashlib.blake2b(feat.encode("utf-8"), digest_size=8).digest()
        bucket = int.from_bytes(digest[:4], "little") % dim
        sign = 1.0 if (digest[4] & 1) == 0 else -1.0
        vec[bucket] += sign
    norm = math.sqrt(sum(v * v for v in vec)) or 1.0
    return [v / norm for v in vec]


def _extract_json_object(raw: str) -> str:
    """Strip optional markdown code fences around a JSON object."""
    cleaned = raw.strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned)
        cleaned = re.sub(r"\s*```$", "", cleaned)
    start = cleaned.find("{")
    end = cleaned.rfind("}")
    if start != -1 and end != -1 and end > start:
        return cleaned[start : end + 1]
    return cleaned


class OpenAICompatibleLLMClient:
    """HTTP client targeting Ollama, LM Studio (MLX), vLLM, or cloud OpenAI APIs."""

    def __init__(
        self,
        *,
        base_url: str,
        fast_model: str = "qwen2.5:7b",
        strong_model: str | None = None,
        api_key: str = "ollama",
        embedding_base_url: str | None = None,
        embedding_model: str | None = None,
        timeout_seconds: float = 30.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.fast_model = fast_model
        self.strong_model = strong_model or fast_model
        self.api_key = api_key
        self.embedding_base_url = (embedding_base_url or base_url).rstrip("/")
        self.embedding_model = embedding_model
        self._timeout = timeout_seconds
        self._client = httpx.AsyncClient(timeout=timeout_seconds)

    async def complete_json(
        self,
        *,
        system_prompt: str,
        user_prompt: str,
        model: str,
        temperature: float = 0.0,
    ) -> LLMCompletion:
        headers = {"Authorization": f"Bearer {self.api_key}"}
        payload: dict[str, Any] = {
            "model": model,
            "temperature": temperature,
            "response_format": {"type": "json_object"},
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        }
        try:
            resp = await self._client.post(
                f"{self.base_url}/chat/completions",
                headers=headers,
                json=payload,
            )
        except (httpx.ConnectError, httpx.TimeoutException) as exc:
            raise TransientLLMError(f"LLM transport error: {exc}") from exc

        if resp.status_code in {429, 500, 502, 503, 504}:
            raise TransientLLMError(f"LLM upstream HTTP {resp.status_code}")
        resp.raise_for_status()
        data = resp.json()
        content = _extract_json_object(data["choices"][0]["message"]["content"])
        usage = data.get("usage") or {}
        return LLMCompletion(
            content=content,
            model=str(data.get("model", model)),
            input_tokens=int(usage.get("prompt_tokens", 0)),
            output_tokens=int(usage.get("completion_tokens", 0)),
        )

    async def embed(self, text: str) -> list[float]:
        if not self.embedding_model:
            return local_hash_embedding(text)
        headers = {"Authorization": f"Bearer {self.api_key}"}
        try:
            resp = await self._client.post(
                f"{self.embedding_base_url}/embeddings",
                headers=headers,
                json={"model": self.embedding_model, "input": text},
            )
            if resp.status_code == 404:
                return local_hash_embedding(text)
            resp.raise_for_status()
            embedding = resp.json()["data"][0]["embedding"]
            return [float(x) for x in embedding]
        except httpx.HTTPError:
            return local_hash_embedding(text)

    async def aclose(self) -> None:
        await self._client.aclose()


class OfflineLLMClient:
    """Deterministic zero-network LLM client for fast CI tests and offline demos."""

    def __init__(
        self,
        *,
        fast_model: str = "offline-fast-7b",
        strong_model: str = "offline-strong-14b",
        transient_failures_remaining: int = 0,
        force_low_confidence: bool = False,
    ) -> None:
        self.fast_model = fast_model
        self.strong_model = strong_model
        self.transient_failures_remaining = transient_failures_remaining
        self.force_low_confidence = force_low_confidence
        self.calls: list[dict[str, Any]] = []

    async def complete_json(
        self,
        *,
        system_prompt: str,
        user_prompt: str,
        model: str,
        temperature: float = 0.0,
    ) -> LLMCompletion:
        self.calls.append({"model": model, "temperature": temperature})
        if self.transient_failures_remaining > 0:
            self.transient_failures_remaining -= 1
            raise TransientLLMError("Simulated HTTP 429 rate limit")

        in_tokens = max(12, len(user_prompt.split()))
        if "EXTRACT_METADATA" in system_prompt:
            confidence = (
                0.55
                if (self.force_low_confidence and model == self.fast_model)
                else 0.91
            )
            words = [
                w
                for w in re.findall(r"[a-zA-Z]{4,}", user_prompt.lower())
                if w not in {"title", "body", "space"}
            ]
            tags = list(dict.fromkeys(words[:4])) or ["knowledge"]
            first_line = user_prompt.strip().splitlines()[0][:120]
            payload = {
                "summary": f"Summary ({model}): {first_line}",
                "tags": tags,
                "confidence": confidence,
            }
        else:
            snippet = user_prompt[:160].strip()
            payload = {
                "answer": f"Based on the indexed documentation ({model}): {snippet}",
            }
        content = json.dumps(payload)
        return LLMCompletion(
            content=content,
            model=model,
            input_tokens=in_tokens,
            output_tokens=max(8, len(content.split())),
        )

    async def embed(self, text: str) -> list[float]:
        return local_hash_embedding(text)


class QdrantVectorStore:
    """Async Qdrant wrapper supporting ``:memory:``, local path, or Docker server."""

    def __init__(
        self,
        *,
        url: str | None = None,
        path: str | None = None,
        collection_name: str = "knowledge_hub_chunks",
    ) -> None:
        if url:
            self._client = AsyncQdrantClient(url=url, check_compatibility=False)
        elif path:
            self._client = AsyncQdrantClient(path=path)
        else:
            self._client = AsyncQdrantClient(location=":memory:")
        self.collection_name = collection_name
        self._vector_size: int | None = None
        self._collection_lock = asyncio.Lock()

    async def _ensure_collection(self, vector_size: int) -> None:
        if self._vector_size is not None:
            return
        async with self._collection_lock:
            if self._vector_size is not None:
                return
            exists = await self._client.collection_exists(self.collection_name)
            if not exists:
                await self._client.create_collection(
                    collection_name=self.collection_name,
                    vectors_config=VectorParams(
                        size=vector_size, distance=Distance.COSINE
                    ),
                )
            self._vector_size = vector_size

    async def upsert_chunks(
        self,
        *,
        space: str,
        slug: str,
        title: str,
        chunks: list[str],
        vectors: list[list[float]],
    ) -> list[str]:
        if not chunks:
            return []
        await self._ensure_collection(len(vectors[0]))
        chunk_ids: list[str] = []
        points: list[PointStruct] = []
        for idx, (chunk_text, vector) in enumerate(zip(chunks, vectors, strict=True)):
            point_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{space}/{slug}#{idx}"))
            chunk_ids.append(point_id)
            points.append(
                PointStruct(
                    id=point_id,
                    vector=vector,
                    payload={
                        "space": space,
                        "slug": slug,
                        "title": title,
                        "text": chunk_text,
                    },
                )
            )
        await self._client.upsert(collection_name=self.collection_name, points=points)
        return chunk_ids

    async def search(
        self,
        *,
        space: str,
        query_vector: list[float],
        limit: int = 3,
    ) -> list[ChunkHit]:
        exists = await self._client.collection_exists(self.collection_name)
        if not exists:
            return []
        result = await self._client.query_points(
            collection_name=self.collection_name,
            query=query_vector,
            query_filter=Filter(
                must=[FieldCondition(key="space", match=MatchValue(value=space))]
            ),
            limit=limit,
        )
        hits: list[ChunkHit] = []
        for point in result.points:
            payload = point.payload or {}
            hits.append(
                ChunkHit(
                    chunk_id=str(point.id),
                    space=str(payload.get("space", space)),
                    slug=str(payload.get("slug", "")),
                    title=str(payload.get("title", "")),
                    text=str(payload.get("text", "")),
                    score=float(point.score),
                )
            )
        return hits

    async def delete_chunks(self, chunk_ids: list[str]) -> None:
        if not chunk_ids:
            return
        exists = await self._client.collection_exists(self.collection_name)
        if not exists:
            return
        await self._client.delete(
            collection_name=self.collection_name,
            points_selector=PointIdsList(points=list(chunk_ids)),
        )

    async def count_chunks(self) -> int:
        exists = await self._client.collection_exists(self.collection_name)
        if not exists:
            return 0
        res = await self._client.count(collection_name=self.collection_name, exact=True)
        return int(res.count)

    async def aclose(self) -> None:
        await self._client.close()


@dataclass
class KnowledgeHubServices:
    """Container bundling repositories and external clients injected into flows."""

    llm: LLMClient
    vector_store: QdrantVectorStore
    policies: dict[str, SpacePolicy] = field(
        default_factory=lambda: {
            "engineering": SpacePolicy(
                space="engineering", min_confidence=0.75, min_rag_score=0.15
            ),
            "security": SpacePolicy(
                space="security",
                min_confidence=0.80,
                min_rag_score=0.20,
                require_title_prefix="SEC:",
            ),
        }
    )
    pages: dict[tuple[str, str], list[PageVersion]] = field(default_factory=dict)
    audit_events: list[dict[str, Any]] = field(default_factory=list)
    webhook_events: list[dict[str, Any]] = field(default_factory=list)
    compensation_log: list[str] = field(default_factory=list)
    fail_on_publish_mark: bool = False

    def save_draft_version(self, page: PageVersion) -> PageVersion:
        key = (page.space, page.slug)
        versions = self.pages.setdefault(key, [])
        next_version = len(versions) + 1
        stored = page.model_copy(update={"version": next_version, "published": False})
        versions.append(stored)
        return stored

    def rollback_version(self, space: str, slug: str, version: int) -> None:
        key = (space, slug)
        versions = self.pages.get(key, [])
        self.pages[key] = [v for v in versions if v.version != version]
        if not self.pages[key]:
            self.pages.pop(key, None)
        self.compensation_log.append(f"rollback_page_version:{space}/{slug}@v{version}")

    def mark_published(self, space: str, slug: str, version: int) -> PageVersion:
        if self.fail_on_publish_mark:
            raise PublishCommitError(
                "Primary catalog lock timeout while marking page published"
            )
        versions = self.pages[(space, slug)]
        for idx, item in enumerate(versions):
            if item.version == version:
                published = item.model_copy(update={"published": True})
                versions[idx] = published
                return published
        raise KeyError(f"Page version not found: {space}/{slug}@v{version}")

    def latest_published(self, space: str, slug: str) -> PageVersion | None:
        for item in reversed(self.pages.get((space, slug), [])):
            if item.published:
                return item
        return None


def build_llm_from_env() -> LLMClient:
    """Build an Ollama/OpenAI-compatible client if configured, else offline mode."""
    base_url = os.getenv("LLM_BASE_URL", "").strip()
    if not base_url:
        return OfflineLLMClient()
    fast_model = os.getenv("LLM_MODEL", "qwen2.5:7b").strip()
    strong_model = os.getenv("LLM_STRONG_MODEL", fast_model).strip()
    api_key = os.getenv("LLM_API_KEY", "ollama").strip()
    embed_url = os.getenv("EMBEDDING_BASE_URL", "").strip() or None
    embed_model = os.getenv("EMBEDDING_MODEL", "").strip() or None
    return OpenAICompatibleLLMClient(
        base_url=base_url,
        fast_model=fast_model,
        strong_model=strong_model,
        api_key=api_key,
        embedding_base_url=embed_url,
        embedding_model=embed_model,
    )

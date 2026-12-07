"""Internal immutable Intermediate Representation (IR) for Nemus process graphs.

Every combinator on ``Way`` builds a persistent tree of frozen IR nodes rather
than opaque closures. This representation enables:

- Deterministic graph visualization (Mermaid and JSON) for flows and forests.
- Fail-fast static validation before a flow is ever executed.
- Non-mutating node substitution via ``Way.override()`` for unit testing.
"""

from __future__ import annotations

import itertools
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from nemus.flows.api import CompensationHandler, EmissionPoint, SideEffect, Waypoint
from nemus.flows.execution import ExecutionContext
from nemus.flows.policies import RetryPolicy

_ID_COUNTER = itertools.count(1)


def next_node_id(prefix: str) -> str:
    """Allocate a unique node identifier for an IR node.

    Args:
        prefix: Short structural prefix (e.g. ``wp``, ``seq``, ``br``).

    Returns:
        Unique identifier string such as ``wp_1``.
    """
    return f"{prefix}_{next(_ID_COUNTER)}"


@dataclass(frozen=True, slots=True)
class IdentityNode:
    """No-op IR node that forwards its input unchanged."""

    node_id: str
    name: str = "identity"


@dataclass(frozen=True, slots=True)
class WaypointNode:
    """Leaf IR node wrapping a concrete ``Waypoint`` instance."""

    node_id: str
    name: str
    waypoint: Waypoint[Any, Any, Any]


@dataclass(frozen=True, slots=True)
class SequenceNode:
    """Sequential composition ``first -> second``."""

    node_id: str
    first: IRNode
    second: IRNode


@dataclass(frozen=True, slots=True)
class BranchNode:
    """Conditional routing node ``if condition -> positive else negative``."""

    node_id: str
    name: str
    condition: Callable[..., bool | Awaitable[bool]]
    positive: IRNode
    negative: IRNode


@dataclass(frozen=True, slots=True)
class ParallelNode:
    """Concurrent fan-out / fan-in node executing two or more ``branches`` together."""

    node_id: str
    name: str
    branches: tuple[IRNode, ...]

    @property
    def left(self) -> IRNode:
        """First parallel branch (alias for ``branches[0]``)."""
        return self.branches[0]

    @property
    def right(self) -> IRNode:
        """Second parallel branch (alias for ``branches[1]``)."""
        return self.branches[1]


@dataclass(frozen=True, slots=True)
class EmitNode:
    """Side-effect attachment executing ``effect`` on the output of ``inner``."""

    node_id: str
    name: str
    inner: IRNode
    effect: SideEffect[Any, Any] | EmissionPoint[Any, Any]


@dataclass(frozen=True, slots=True)
class RetryNode:
    """Resilience wrapper retrying ``inner`` according to ``policy``."""

    node_id: str
    name: str
    inner: IRNode
    policy: RetryPolicy


@dataclass(frozen=True, slots=True)
class TimeoutNode:
    """Resilience wrapper enforcing a wall-clock timeout on ``inner``."""

    node_id: str
    name: str
    inner: IRNode
    timeout_seconds: float


@dataclass(frozen=True, slots=True)
class CompensationNode:
    """Saga wrapper registering ``handler`` for LIFO rollback after success."""

    node_id: str
    name: str
    inner: IRNode
    handler: CompensationHandler[Any, Any, Any]


type IRNode = (
    IdentityNode
    | WaypointNode
    | SequenceNode
    | BranchNode
    | ParallelNode
    | EmitNode
    | RetryNode
    | TimeoutNode
    | CompensationNode
)


def collect_named_nodes(node: IRNode) -> list[tuple[str, str]]:
    """Collect ``(name, kind)`` pairs for all waypoints and emissions in an IR tree.

    Args:
        node: Root IR node of a ``Way``.

    Returns:
        Ordered list of ``(node_name, kind)`` pairs (preserving traversal order).
    """
    found: list[tuple[str, str]] = []

    def _walk(current: IRNode) -> None:
        if isinstance(current, WaypointNode):
            found.append((current.name, "waypoint"))
        elif isinstance(current, SequenceNode):
            _walk(current.first)
            _walk(current.second)
        elif isinstance(current, BranchNode):
            _walk(current.positive)
            _walk(current.negative)
        elif isinstance(current, ParallelNode):
            for branch in current.branches:
                _walk(branch)
        elif isinstance(current, EmitNode):
            _walk(current.inner)
            found.append((current.name, "emit"))
        elif isinstance(current, (RetryNode, TimeoutNode, CompensationNode)):
            _walk(current.inner)

    _walk(node)
    return found


def replace_named_node(
    node: IRNode,
    target_name: str,
    replacement: Waypoint[Any, Any, Any],
) -> tuple[IRNode, int]:
    """Immutably rewrite an IR tree, replacing nodes matching ``target_name``.

    Traverses all composite wrappers (``SequenceNode``, ``BranchNode``,
    ``ParallelNode``, ``EmitNode``, ``RetryNode``, ``TimeoutNode``,
    ``CompensationNode``) without mutating the original tree.

    Args:
        node: Root IR node to rewrite.
        target_name: Name of the waypoint or emission point to replace.
        replacement: Replacement ``Waypoint`` instance.

    Returns:
        Tuple ``(new_node, replaced_count)``.
    """
    if isinstance(node, WaypointNode):
        if node.name == target_name:
            return (
                WaypointNode(
                    node_id=next_node_id("wp"),
                    name=target_name,
                    waypoint=replacement,
                ),
                1,
            )
        return (node, 0)

    if isinstance(node, IdentityNode):
        return (node, 0)

    if isinstance(node, SequenceNode):
        new_first, c1 = replace_named_node(node.first, target_name, replacement)
        new_second, c2 = replace_named_node(node.second, target_name, replacement)
        if c1 + c2 == 0:
            return (node, 0)
        return (
            SequenceNode(
                node_id=next_node_id("seq"), first=new_first, second=new_second
            ),
            c1 + c2,
        )

    if isinstance(node, BranchNode):
        new_pos, c1 = replace_named_node(node.positive, target_name, replacement)
        new_neg, c2 = replace_named_node(node.negative, target_name, replacement)
        if c1 + c2 == 0:
            return (node, 0)
        return (
            BranchNode(
                node_id=next_node_id("br"),
                name=node.name,
                condition=node.condition,
                positive=new_pos,
                negative=new_neg,
            ),
            c1 + c2,
        )

    if isinstance(node, ParallelNode):
        new_branches: list[IRNode] = []
        total_replaced = 0
        for branch in node.branches:
            updated, count = replace_named_node(branch, target_name, replacement)
            new_branches.append(updated)
            total_replaced += count
        if total_replaced == 0:
            return (node, 0)
        return (
            ParallelNode(
                node_id=next_node_id("par"),
                name=node.name,
                branches=tuple(new_branches),
            ),
            total_replaced,
        )

    if isinstance(node, EmitNode):
        new_inner, inner_count = replace_named_node(
            node.inner, target_name, replacement
        )
        if node.name == target_name:

            async def _replaced_effect(value: Any, ctx: ExecutionContext[Any]) -> None:
                await replacement.execute(value, ctx)

            return (
                EmitNode(
                    node_id=next_node_id("emit"),
                    name=target_name,
                    inner=new_inner,
                    effect=_replaced_effect,
                ),
                inner_count + 1,
            )
        if inner_count == 0:
            return (node, 0)
        return (
            EmitNode(
                node_id=next_node_id("emit"),
                name=node.name,
                inner=new_inner,
                effect=node.effect,
            ),
            inner_count,
        )

    if isinstance(node, RetryNode):
        new_inner, count = replace_named_node(node.inner, target_name, replacement)
        if count == 0:
            return (node, 0)
        return (
            RetryNode(
                node_id=next_node_id("retry"),
                name=node.name,
                inner=new_inner,
                policy=node.policy,
            ),
            count,
        )

    if isinstance(node, TimeoutNode):
        new_inner, count = replace_named_node(node.inner, target_name, replacement)
        if count == 0:
            return (node, 0)
        return (
            TimeoutNode(
                node_id=next_node_id("to"),
                name=node.name,
                inner=new_inner,
                timeout_seconds=node.timeout_seconds,
            ),
            count,
        )

    # CompensationNode
    new_inner, count = replace_named_node(node.inner, target_name, replacement)
    if count == 0:
        return (node, 0)
    return (
        CompensationNode(
            node_id=next_node_id("saga"),
            name=node.name,
            inner=new_inner,
            handler=node.handler,
        ),
        count,
    )

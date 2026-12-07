"""Fail-fast static validation for Nemus flows and IR graphs.

Runs during ``FlowBuilder.build()`` and ``FlowRegistry.register()`` so structural
mistakes, invalid resilience policies, broken Pydantic schemas, or incompatible
adjacent waypoint types fail immediately at startup rather than at runtime.
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel

from nemus.flows._ir import (
    BranchNode,
    CompensationNode,
    EmitNode,
    IdentityNode,
    IRNode,
    ParallelNode,
    RetryNode,
    SequenceNode,
    TimeoutNode,
    WaypointNode,
)
from nemus.flows.execution import FlowDefinitionError


def _infer_node_io(
    node: IRNode,
) -> tuple[type[Any] | None, type[Any] | None]:
    """Infer ``(input_type, output_type)`` for an IR node where statically known."""
    if isinstance(node, WaypointNode):
        return node.waypoint.inferred_types()
    if isinstance(node, IdentityNode):
        return (None, None)
    if isinstance(node, SequenceNode):
        first_in, _ = _infer_node_io(node.first)
        _, second_out = _infer_node_io(node.second)
        return (first_in, second_out)
    if isinstance(node, (EmitNode, RetryNode, TimeoutNode, CompensationNode)):
        return _infer_node_io(node.inner)
    if isinstance(node, BranchNode):
        pos_in, pos_out = _infer_node_io(node.positive)
        neg_in, neg_out = _infer_node_io(node.negative)
        return (pos_in or neg_in, pos_out if pos_out == neg_out else None)
    # ParallelNode produces a tuple of all branch results
    inferred_in: type[Any] | None = None
    for branch in node.branches:
        branch_in, _ = _infer_node_io(branch)
        if branch_in is not None:
            inferred_in = branch_in
            break
    return (inferred_in, tuple)


def _types_compatible(output_type: type[Any], input_type: type[Any]) -> bool:
    """Return ``True`` if ``output_type`` is assignable to ``input_type``."""
    if input_type in (Any, object) or output_type in (Any, object):
        return True
    try:
        return issubclass(output_type, input_type)
    except TypeError:
        return True


def validate_ir_tree(node: IRNode) -> None:
    """Validate structural invariants and adjacent type compatibility of an IR tree.

    Checks performed:
    - All waypoint and emission names are non-empty strings.
    - All ``TimeoutNode`` durations are strictly positive.
    - Adjacent steps in ``SequenceNode(first, second)`` with concrete static type
      annotations satisfy ``issubclass(output_of_first, input_of_second)``.

    Args:
        node: Root ``IRNode`` to validate.

    Raises:
        FlowDefinitionError: If any structural or static type check fails.
    """
    if isinstance(node, WaypointNode):
        if not node.name or not node.name.strip():
            raise FlowDefinitionError("Waypoint name cannot be empty")
        return

    if isinstance(node, IdentityNode):
        return

    if isinstance(node, TimeoutNode):
        if node.timeout_seconds <= 0:
            raise FlowDefinitionError(
                f"TimeoutNode '{node.name}' must have timeout_seconds > 0"
            )
        validate_ir_tree(node.inner)
        return

    if isinstance(node, (RetryNode, CompensationNode)):
        validate_ir_tree(node.inner)
        return

    if isinstance(node, EmitNode):
        if not node.name or not node.name.strip():
            raise FlowDefinitionError("Emit node name cannot be empty")
        validate_ir_tree(node.inner)
        return

    if isinstance(node, BranchNode):
        validate_ir_tree(node.positive)
        validate_ir_tree(node.negative)
        return

    if isinstance(node, ParallelNode):
        if len(node.branches) < 2:
            raise FlowDefinitionError(
                f"ParallelNode '{node.name}' must have at least 2 branches"
            )
        for branch in node.branches:
            validate_ir_tree(branch)
        return

    # SequenceNode
    validate_ir_tree(node.first)
    validate_ir_tree(node.second)
    _, first_out = _infer_node_io(node.first)
    second_in, _ = _infer_node_io(node.second)
    if (
        first_out is not None
        and second_in is not None
        and not _types_compatible(first_out, second_in)
    ):
        raise FlowDefinitionError(
            "Incompatible types in sequential composition: "
            f"upstream outputs {first_out.__name__}, "
            f"downstream expects {second_in.__name__}"
        )


def validate_flow_definition(
    *,
    name: str,
    root: IRNode,
    input_model: type[BaseModel] | None = None,
    output_model: type[BaseModel] | None = None,
) -> None:
    """Validate a complete flow definition before exposing or registering it.

    Args:
        name: Unique flow identifier.
        root: Root IR node of the flow's ``Way``.
        input_model: Optional Pydantic ``BaseModel`` class for flow input.
        output_model: Optional Pydantic ``BaseModel`` class for flow output.

    Raises:
        FlowDefinitionError: If name, schemas, or IR graph invariants fail.
    """
    if not name or not name.strip():
        raise FlowDefinitionError("Flow name cannot be empty")

    if input_model is not None:
        if not (isinstance(input_model, type) and issubclass(input_model, BaseModel)):
            raise FlowDefinitionError(
                "input_model must be a Pydantic BaseModel subclass"
            )
        try:
            input_model.model_json_schema()
        except Exception as exc:
            raise FlowDefinitionError(
                f"Failed to generate JSON schema for input_model "
                f"'{input_model.__name__}': {exc}"
            ) from exc

    if output_model is not None:
        if not (isinstance(output_model, type) and issubclass(output_model, BaseModel)):
            raise FlowDefinitionError(
                "output_model must be a Pydantic BaseModel subclass"
            )
        try:
            output_model.model_json_schema()
        except Exception as exc:
            raise FlowDefinitionError(
                f"Failed to generate JSON schema for output_model "
                f"'{output_model.__name__}': {exc}"
            ) from exc

    validate_ir_tree(root)


__all__ = [
    "validate_flow_definition",
    "validate_ir_tree",
]

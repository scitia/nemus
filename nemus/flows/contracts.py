"""Contract annotations and metadata descriptors for Nemus process graphs.

Contracts classify the architectural responsibility of each ``Waypoint`` and
``Flow`` so that process graphs can be validated, inspected, and visualized
directly from source code definitions.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, TypeVar

T = TypeVar("T")

_WAYPOINT_METADATA_ATTR = "__nemus_waypoint_metadata__"
_FLOW_METADATA_ATTR = "__nemus_flow_metadata__"


class WaypointContractType(StrEnum):
    """Architectural role of a waypoint inside a business process graph.

    Attributes:
        TRANSFORM: Pure or stateful data transformation / persistence step.
        DECISION: Routing or domain decision step selecting an outcome.
        POLICY: Validation, compliance, risk, or invariant enforcement step.
        CLOSED_OUTPUT: Internal side effect (audit log, internal event store).
        OPEN_OUTPUT: External side effect (email, webhook, third-party push).
    """

    TRANSFORM = "TRANSFORM"
    DECISION = "DECISION"
    POLICY = "POLICY"
    CLOSED_OUTPUT = "CLOSED_OUTPUT"
    OPEN_OUTPUT = "OPEN_OUTPUT"


@dataclass(frozen=True, slots=True)
class WaypointMetadata:
    """Immutable metadata attached to a waypoint or datapoint contract.

    Attributes:
        name: Human-readable, stable identifier of the waypoint in graphs and traces.
        contract_type: Semantic role of the waypoint in the business process.
        description: Optional explanation of the waypoint's domain purpose.
        is_datapoint: Whether this contract represents a resource-backed datapoint.
    """

    name: str
    contract_type: WaypointContractType
    description: str = ""
    is_datapoint: bool = False


@dataclass(frozen=True, slots=True)
class FlowMetadata:
    """Immutable metadata attached to a business flow definition.

    Attributes:
        name: Unique identifier of the business flow inside a ``FlowRegistry``.
        description: Human-readable summary of the business capability.
        tags: Logical grouping tags (also forwarded to OpenAPI when exposed via REST).
    """

    name: str
    description: str = ""
    tags: tuple[str, ...] = ()


def waypoint_contract(
    name: str,
    contract_type: WaypointContractType,
    description: str = "",
) -> Callable[[T], T]:
    """Attach a ``WaypointMetadata`` contract to a waypoint class or callable.

    Args:
        name: Stable waypoint name used in graphs, Mermaid diagrams, and traces.
        contract_type: Architectural category of the waypoint.
        description: Optional human-readable description.

    Returns:
        A decorator returning the annotated target unchanged except for metadata.

    Example:
        ```python
        @waypoint_contract(
            name="validate_order",
            contract_type=WaypointContractType.POLICY,
            description="Ensure the order payload satisfies domain invariants.",
        )
        class ValidateOrderWaypoint(Waypoint[OrderIn, OrderIn, OrderStore]):
            ...
        ```
    """

    def decorator(target: T) -> T:
        setattr(
            target,
            _WAYPOINT_METADATA_ATTR,
            WaypointMetadata(
                name=name,
                contract_type=contract_type,
                description=description,
                is_datapoint=False,
            ),
        )
        return target

    return decorator


def datapoint_contract(
    name: str,
    contract_type: WaypointContractType,
    description: str = "",
) -> Callable[[T], T]:
    """Attach a resource-backed datapoint contract to a waypoint class or callable.

    Datapoints denote waypoints that interact with external state or injected
    resources (such as databases, repositories, or remote APIs).

    Args:
        name: Stable identifier of the datapoint.
        contract_type: Architectural category of the datapoint.
        description: Optional human-readable description.

    Returns:
        A decorator attaching ``WaypointMetadata(is_datapoint=True)``.
    """

    def decorator(target: T) -> T:
        setattr(
            target,
            _WAYPOINT_METADATA_ATTR,
            WaypointMetadata(
                name=name,
                contract_type=contract_type,
                description=description,
                is_datapoint=True,
            ),
        )
        return target

    return decorator


def business_flow(
    name: str,
    description: str = "",
    tags: tuple[str, ...] = (),
) -> Callable[[T], T]:
    """Attach ``FlowMetadata`` to a flow factory function or class.

    Args:
        name: Unique flow identifier.
        description: Human-readable description of the business process.
        tags: Optional grouping tags.

    Returns:
        A decorator attaching ``FlowMetadata`` to the target.
    """

    def decorator(target: T) -> T:
        setattr(
            target,
            _FLOW_METADATA_ATTR,
            FlowMetadata(name=name, description=description, tags=tags),
        )
        return target

    return decorator


def get_waypoint_metadata(target: Any) -> WaypointMetadata | None:
    """Retrieve ``WaypointMetadata`` from a waypoint instance, class, or function.

    Args:
        target: Waypoint instance, class, or decorated callable.

    Returns:
        The attached ``WaypointMetadata`` if present, otherwise ``None``.
    """
    meta = getattr(target, _WAYPOINT_METADATA_ATTR, None)
    if isinstance(meta, WaypointMetadata):
        return meta
    cls_meta = getattr(type(target), _WAYPOINT_METADATA_ATTR, None)
    if isinstance(cls_meta, WaypointMetadata):
        return cls_meta
    return None


def get_flow_metadata(target: Any) -> FlowMetadata | None:
    """Retrieve ``FlowMetadata`` from a flow object, class, or factory callable.

    Args:
        target: Annotated flow or factory.

    Returns:
        The attached ``FlowMetadata`` if present, otherwise ``None``.
    """
    meta = getattr(target, _FLOW_METADATA_ATTR, None)
    if isinstance(meta, FlowMetadata):
        return meta
    cls_meta = getattr(type(target), _FLOW_METADATA_ATTR, None)
    if isinstance(cls_meta, FlowMetadata):
        return cls_meta
    return None


__all__ = [
    "FlowMetadata",
    "WaypointContractType",
    "WaypointMetadata",
    "business_flow",
    "datapoint_contract",
    "get_flow_metadata",
    "get_waypoint_metadata",
    "waypoint_contract",
]

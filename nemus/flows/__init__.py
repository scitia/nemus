"""Pure Python core for typed, reliable Business Process Forests.

``nemus.flows`` depends exclusively on ``pydantic`` and ``anyio``. It never
imports FastAPI, Starlette, OpenTelemetry, or Prometheus, making it safe to use
in web services, workers, CLI tools, or serverless functions.
"""

from nemus.flows.api import (
    CompensationHandler,
    EmissionPoint,
    FunctionEmissionPoint,
    FunctionWaypoint,
    SideEffect,
    Waypoint,
    WaypointFn,
    WaypointLike,
    as_waypoint,
    emission_point,
    waypoint,
)
from nemus.flows.builder import (
    EmptyStore,
    Flow,
    FlowBuilder,
    FlowPathBuilder,
    FlowRegistry,
    TypedFlowBuilder,
)
from nemus.flows.contracts import (
    FlowMetadata,
    WaypointContractType,
    WaypointMetadata,
    business_flow,
    datapoint_contract,
    get_flow_metadata,
    get_waypoint_metadata,
    waypoint_contract,
)
from nemus.flows.engine import FlowEngine
from nemus.flows.execution import (
    CompensationError,
    ExecutionContext,
    ExecutionOptions,
    ExecutionTrace,
    FlowDefinitionError,
    FlowExecutionError,
    FlowExecutionResult,
    FlowNotFoundError,
    FlowTimeoutError,
    FlowValidationError,
    NemusError,
    TraceCollectorHooks,
    TraceEvent,
)
from nemus.flows.hooks import BaseExecutionHooks, CompositeHooks, ExecutionHooks
from nemus.flows.policies import RetryPolicy
from nemus.flows.validation import validate_flow_definition, validate_ir_tree
from nemus.flows.visualizer import (
    FlowGraph,
    GraphEdge,
    GraphNode,
    ProcessForestGraph,
    flow_to_graph,
    flow_to_mermaid,
    forest_to_graph,
    forest_to_mermaid,
)
from nemus.flows.way import ConditionFn, Way

__all__ = [
    "BaseExecutionHooks",
    "CompensationError",
    "CompensationHandler",
    "CompositeHooks",
    "ConditionFn",
    "EmissionPoint",
    "EmptyStore",
    "ExecutionContext",
    "ExecutionHooks",
    "ExecutionOptions",
    "ExecutionTrace",
    "Flow",
    "FlowBuilder",
    "FlowDefinitionError",
    "FlowEngine",
    "FlowExecutionError",
    "FlowExecutionResult",
    "FlowGraph",
    "FlowMetadata",
    "FlowNotFoundError",
    "FlowPathBuilder",
    "FlowRegistry",
    "FlowTimeoutError",
    "FlowValidationError",
    "FunctionEmissionPoint",
    "FunctionWaypoint",
    "GraphEdge",
    "GraphNode",
    "NemusError",
    "ProcessForestGraph",
    "RetryPolicy",
    "SideEffect",
    "TraceCollectorHooks",
    "TraceEvent",
    "TypedFlowBuilder",
    "Way",
    "Waypoint",
    "WaypointContractType",
    "WaypointFn",
    "WaypointLike",
    "WaypointMetadata",
    "as_waypoint",
    "business_flow",
    "datapoint_contract",
    "emission_point",
    "flow_to_graph",
    "flow_to_mermaid",
    "forest_to_graph",
    "forest_to_mermaid",
    "get_flow_metadata",
    "get_waypoint_metadata",
    "validate_flow_definition",
    "validate_ir_tree",
    "waypoint",
    "waypoint_contract",
]

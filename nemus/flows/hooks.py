"""Execution lifecycle hook protocol for tracing, metrics, and logging.

``ExecutionHooks`` is the single extension seam through which ``FlowEngine``
notifies observers about flow execution, individual nodes, retries, Saga
compensations, and background side-effect errors. Built-in ``ExecutionTrace``,
OpenTelemetry, Prometheus, and structured logging all implement this protocol.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

if TYPE_CHECKING:
    from nemus.flows.contracts import WaypointContractType
    from nemus.flows.execution import ExecutionContext


@runtime_checkable
class ExecutionHooks(Protocol):
    """Observer protocol invoked at every lifecycle boundary of a flow run."""

    def on_flow_start(
        self,
        flow_name: str,
        execution_id: str,
        input_data: Any,
        context: ExecutionContext[Any],
    ) -> None:
        """Called immediately before the root node of a flow executes.

        Args:
            flow_name: Name of the executing flow.
            execution_id: Unique correlation identifier for this run.
            input_data: Validated flow input.
            context: Execution context bound to this run.
        """

    def on_flow_end(
        self,
        flow_name: str,
        execution_id: str,
        result: Any,
        duration_ms: float,
        context: ExecutionContext[Any],
    ) -> None:
        """Called after a flow finishes successfully.

        Args:
            flow_name: Name of the completed flow.
            execution_id: Unique correlation identifier for this run.
            result: Final flow output.
            duration_ms: Total elapsed wall-clock duration in milliseconds.
            context: Execution context bound to this run.
        """

    def on_flow_error(
        self,
        flow_name: str,
        execution_id: str,
        error: BaseException,
        duration_ms: float,
        context: ExecutionContext[Any],
    ) -> None:
        """Called when a flow terminates with an error (after any compensations).

        Args:
            flow_name: Name of the failed flow.
            execution_id: Unique correlation identifier for this run.
            error: Final exception propagated to the caller.
            duration_ms: Total elapsed wall-clock duration in milliseconds.
            context: Execution context bound to this run.
        """

    def on_node_start(
        self,
        node_id: str,
        node_name: str,
        node_kind: str,
        contract_type: WaypointContractType | None,
        context: ExecutionContext[Any],
    ) -> None:
        """Called immediately before an IR node begins execution.

        Args:
            node_id: Stable graph node identifier.
            node_name: Human-readable node name.
            node_kind: Structural IR kind (e.g. ``waypoint``, ``branch``, ``parallel``).
            contract_type: Waypoint contract type if applicable.
            context: Execution context bound to this run.
        """

    def on_node_end(
        self,
        node_id: str,
        node_name: str,
        node_kind: str,
        duration_ms: float,
        extra: dict[str, Any],
        context: ExecutionContext[Any],
    ) -> None:
        """Called when an IR node completes without raising an exception.

        Args:
            node_id: Stable graph node identifier.
            node_name: Human-readable node name.
            node_kind: Structural IR kind.
            duration_ms: Node duration in milliseconds.
            extra: Node-specific metadata (e.g., ``{"branch": "positive"}``).
            context: Execution context bound to this run.
        """

    def on_node_error(
        self,
        node_id: str,
        node_name: str,
        node_kind: str,
        error: BaseException,
        duration_ms: float,
        context: ExecutionContext[Any],
    ) -> None:
        """Called when an IR node raises an exception.

        Args:
            node_id: Stable graph node identifier.
            node_name: Human-readable node name.
            node_kind: Structural IR kind.
            error: Raised exception.
            duration_ms: Node duration in milliseconds until failure.
            context: Execution context bound to this run.
        """

    def on_node_retry(
        self,
        node_id: str,
        node_name: str,
        attempt: int,
        delay_seconds: float,
        error: BaseException,
        context: ExecutionContext[Any],
    ) -> None:
        """Called before sleeping for a retry attempt on a node.

        Args:
            node_id: Stable graph node identifier.
            node_name: Human-readable node name.
            attempt: 1-based failed attempt number.
            delay_seconds: Computed backoff delay before the next attempt.
            error: Exception that triggered the retry.
            context: Execution context bound to this run.
        """

    def on_compensation_start(
        self,
        node_id: str,
        node_name: str,
        context: ExecutionContext[Any],
    ) -> None:
        """Called immediately before executing a Saga compensation handler.

        Args:
            node_id: Identifier of the node being compensated.
            node_name: Name of the node being compensated.
            context: Execution context bound to this run.
        """

    def on_compensation_end(
        self,
        node_id: str,
        node_name: str,
        duration_ms: float,
        error: BaseException | None,
        context: ExecutionContext[Any],
    ) -> None:
        """Called after a Saga compensation handler finishes or fails.

        Args:
            node_id: Identifier of the compensated node.
            node_name: Name of the compensated node.
            duration_ms: Compensation duration in milliseconds.
            error: ``None`` on success, or the raised exception on failure.
            context: Execution context bound to this run.
        """

    def on_side_effect_error(
        self,
        node_id: str,
        node_name: str,
        error: BaseException,
        context: ExecutionContext[Any],
    ) -> None:
        """Called when an ``emit`` side effect raises an exception.

        Args:
            node_id: Identifier of the emission node.
            node_name: Name of the emission node.
            error: Exception raised by the side effect.
            context: Execution context bound to this run.
        """


class BaseExecutionHooks:
    """No-op base implementation of ``ExecutionHooks`` for convenient subclassing.

    Subclasses only need to override the specific lifecycle callbacks they care
    about.
    """

    def on_flow_start(
        self,
        flow_name: str,
        execution_id: str,
        input_data: Any,
        context: ExecutionContext[Any],
    ) -> None:
        """No-op flow start callback."""

    def on_flow_end(
        self,
        flow_name: str,
        execution_id: str,
        result: Any,
        duration_ms: float,
        context: ExecutionContext[Any],
    ) -> None:
        """No-op flow end callback."""

    def on_flow_error(
        self,
        flow_name: str,
        execution_id: str,
        error: BaseException,
        duration_ms: float,
        context: ExecutionContext[Any],
    ) -> None:
        """No-op flow error callback."""

    def on_node_start(
        self,
        node_id: str,
        node_name: str,
        node_kind: str,
        contract_type: WaypointContractType | None,
        context: ExecutionContext[Any],
    ) -> None:
        """No-op node start callback."""

    def on_node_end(
        self,
        node_id: str,
        node_name: str,
        node_kind: str,
        duration_ms: float,
        extra: dict[str, Any],
        context: ExecutionContext[Any],
    ) -> None:
        """No-op node end callback."""

    def on_node_error(
        self,
        node_id: str,
        node_name: str,
        node_kind: str,
        error: BaseException,
        duration_ms: float,
        context: ExecutionContext[Any],
    ) -> None:
        """No-op node error callback."""

    def on_node_retry(
        self,
        node_id: str,
        node_name: str,
        attempt: int,
        delay_seconds: float,
        error: BaseException,
        context: ExecutionContext[Any],
    ) -> None:
        """No-op node retry callback."""

    def on_compensation_start(
        self,
        node_id: str,
        node_name: str,
        context: ExecutionContext[Any],
    ) -> None:
        """No-op compensation start callback."""

    def on_compensation_end(
        self,
        node_id: str,
        node_name: str,
        duration_ms: float,
        error: BaseException | None,
        context: ExecutionContext[Any],
    ) -> None:
        """No-op compensation end callback."""

    def on_side_effect_error(
        self,
        node_id: str,
        node_name: str,
        error: BaseException,
        context: ExecutionContext[Any],
    ) -> None:
        """No-op side effect error callback."""


class CompositeHooks(BaseExecutionHooks):
    """Fan-out dispatcher that forwards every lifecycle event to multiple hooks.

    Start callbacks execute in registration order; end/error callbacks execute
    in reverse order so nested context managers (such as OpenTelemetry spans and
    logging contextvars) unwind symmetrically.
    """

    def __init__(self, hooks: Sequence[ExecutionHooks]) -> None:
        self._hooks: tuple[ExecutionHooks, ...] = tuple(hooks)

    @property
    def hooks(self) -> tuple[ExecutionHooks, ...]:
        """Return the registered hook instances."""
        return self._hooks

    def on_flow_start(
        self,
        flow_name: str,
        execution_id: str,
        input_data: Any,
        context: ExecutionContext[Any],
    ) -> None:
        """Dispatch ``on_flow_start`` in forward order."""
        for hook in self._hooks:
            hook.on_flow_start(flow_name, execution_id, input_data, context)

    def on_flow_end(
        self,
        flow_name: str,
        execution_id: str,
        result: Any,
        duration_ms: float,
        context: ExecutionContext[Any],
    ) -> None:
        """Dispatch ``on_flow_end`` in reverse order."""
        for hook in reversed(self._hooks):
            hook.on_flow_end(flow_name, execution_id, result, duration_ms, context)

    def on_flow_error(
        self,
        flow_name: str,
        execution_id: str,
        error: BaseException,
        duration_ms: float,
        context: ExecutionContext[Any],
    ) -> None:
        """Dispatch ``on_flow_error`` in reverse order."""
        for hook in reversed(self._hooks):
            hook.on_flow_error(flow_name, execution_id, error, duration_ms, context)

    def on_node_start(
        self,
        node_id: str,
        node_name: str,
        node_kind: str,
        contract_type: WaypointContractType | None,
        context: ExecutionContext[Any],
    ) -> None:
        """Dispatch ``on_node_start`` in forward order."""
        for hook in self._hooks:
            hook.on_node_start(node_id, node_name, node_kind, contract_type, context)

    def on_node_end(
        self,
        node_id: str,
        node_name: str,
        node_kind: str,
        duration_ms: float,
        extra: dict[str, Any],
        context: ExecutionContext[Any],
    ) -> None:
        """Dispatch ``on_node_end`` in reverse order."""
        for hook in reversed(self._hooks):
            hook.on_node_end(node_id, node_name, node_kind, duration_ms, extra, context)

    def on_node_error(
        self,
        node_id: str,
        node_name: str,
        node_kind: str,
        error: BaseException,
        duration_ms: float,
        context: ExecutionContext[Any],
    ) -> None:
        """Dispatch ``on_node_error`` in reverse order."""
        for hook in reversed(self._hooks):
            hook.on_node_error(
                node_id, node_name, node_kind, error, duration_ms, context
            )

    def on_node_retry(
        self,
        node_id: str,
        node_name: str,
        attempt: int,
        delay_seconds: float,
        error: BaseException,
        context: ExecutionContext[Any],
    ) -> None:
        """Dispatch ``on_node_retry`` in forward order."""
        for hook in self._hooks:
            hook.on_node_retry(
                node_id, node_name, attempt, delay_seconds, error, context
            )

    def on_compensation_start(
        self,
        node_id: str,
        node_name: str,
        context: ExecutionContext[Any],
    ) -> None:
        """Dispatch ``on_compensation_start`` in forward order."""
        for hook in self._hooks:
            hook.on_compensation_start(node_id, node_name, context)

    def on_compensation_end(
        self,
        node_id: str,
        node_name: str,
        duration_ms: float,
        error: BaseException | None,
        context: ExecutionContext[Any],
    ) -> None:
        """Dispatch ``on_compensation_end`` in reverse order."""
        for hook in reversed(self._hooks):
            hook.on_compensation_end(node_id, node_name, duration_ms, error, context)

    def on_side_effect_error(
        self,
        node_id: str,
        node_name: str,
        error: BaseException,
        context: ExecutionContext[Any],
    ) -> None:
        """Dispatch ``on_side_effect_error`` in forward order."""
        for hook in self._hooks:
            hook.on_side_effect_error(node_id, node_name, error, context)


__all__ = [
    "BaseExecutionHooks",
    "CompositeHooks",
    "ExecutionHooks",
]

"""Execution context, runtime options, tracing records, and exception hierarchy.

Every flow run receives a dedicated ``ExecutionContext[S]`` holding an isolated
``store`` instance, per-request ``resources``, runtime ``options``, a LIFO
Saga compensation stack, managed side-effect scheduling, and an
``ExecutionTrace`` populated via ``ExecutionHooks``.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, TypeVar

from nemus.flows.contracts import WaypointContractType
from nemus.flows.hooks import BaseExecutionHooks, ExecutionHooks

R = TypeVar("R")


class NemusError(Exception):
    """Base class for all exceptions raised by the Nemus framework."""


class FlowDefinitionError(NemusError):
    """Raised during fail-fast validation when a flow definition is invalid."""


class FlowNotFoundError(NemusError):
    """Raised when looking up an unregistered flow name in a ``FlowRegistry``."""


class FlowValidationError(NemusError):
    """Raised when input data fails Pydantic validation for a flow or waypoint.

    Attributes:
        errors: Structured list of validation error dictionaries when originating
            from Pydantic.
    """

    def __init__(
        self,
        message: str,
        *,
        errors: list[dict[str, Any]] | None = None,
        cause: BaseException | None = None,
    ) -> None:
        super().__init__(message)
        self.errors: list[dict[str, Any]] = errors or []
        self.cause = cause


class FlowExecutionError(NemusError):
    """Raised when a node inside a business process graph fails at runtime.

    Attributes:
        node_name: Name of the node where the failure originated, if known.
        cause: Underlying exception that caused the failure.
    """

    def __init__(
        self,
        message: str,
        *,
        node_name: str | None = None,
        cause: BaseException | None = None,
    ) -> None:
        super().__init__(message)
        self.node_name = node_name
        self.cause = cause


class FlowTimeoutError(FlowExecutionError):
    """Raised when a flow or individual node exceeds its configured timeout."""

    def __init__(
        self,
        message: str,
        *,
        timeout_seconds: float,
        node_name: str | None = None,
        cause: BaseException | None = None,
    ) -> None:
        super().__init__(message, node_name=node_name, cause=cause)
        self.timeout_seconds = timeout_seconds


class CompensationError(FlowExecutionError):
    """Raised when one or more Saga compensations fail during rollback.

    Preserves both the original root failure (``cause``) and every exception
    raised by compensation handlers (``compensation_errors``) so no diagnostic
    information is lost.

    Attributes:
        compensation_errors: Mapping of ``node_name -> exception`` for every
            compensation step that failed.
    """

    def __init__(
        self,
        message: str,
        *,
        cause: BaseException,
        compensation_errors: dict[str, BaseException],
        node_name: str | None = None,
    ) -> None:
        super().__init__(message, node_name=node_name, cause=cause)
        self.compensation_errors = compensation_errors


@dataclass(frozen=True, slots=True)
class ExecutionOptions:
    """Runtime behavioral flags controlling how ``FlowEngine`` executes a flow.

    Attributes:
        wait_for_side_effects: If ``True``, ``emit`` side effects are awaited
            before the flow returns. If ``False``, they are scheduled as tracked
            background tasks drained on ``FlowEngine.drain_side_effects()`` or
            ``FlowEngine.aclose()``.
        capture_trace: Whether to record ``TraceEvent`` items in
            ``ExecutionContext.trace``.
        timeout_seconds: Optional overall wall-clock timeout for the entire flow.
        run_compensations: Whether to execute registered Saga compensations in
            reverse (LIFO) order when a flow fails.
    """

    wait_for_side_effects: bool = False
    capture_trace: bool = True
    timeout_seconds: float | None = None
    run_compensations: bool = True

    def __post_init__(self) -> None:
        if self.timeout_seconds is not None and self.timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be > 0 when specified")

    @classmethod
    def defaults(cls) -> ExecutionOptions:
        """Create default options (non-blocking side effects, tracing enabled).

        Returns:
            ``ExecutionOptions`` with default production settings.
        """
        return cls()

    @classmethod
    def wait_for_all(cls) -> ExecutionOptions:
        """Create options that await all ``emit`` side effects before returning.

        Returns:
            ``ExecutionOptions(wait_for_side_effects=True)``.
        """
        return cls(wait_for_side_effects=True)


@dataclass(frozen=True, slots=True)
class TraceEvent:
    """Single immutable record captured during flow execution.

    Attributes:
        node_id: Graph node identifier.
        node_name: Human-readable node name.
        node_kind: Event/node category (e.g. ``waypoint``, ``branch``, ``retry``,
            ``compensation``, ``side_effect_error``).
        status: Outcome status (``ok``, ``error``, ``retry``, ``compensated``,
            ``compensation_failed``, ``side_effect_error``).
        duration_ms: Elapsed time in milliseconds.
        contract_type: Optional waypoint contract classification.
        error: String representation of the error if the event failed.
        extra: Additional structured attributes (e.g., chosen branch or attempt).
    """

    node_id: str
    node_name: str
    node_kind: str
    status: str
    duration_ms: float
    contract_type: WaypointContractType | None = None
    error: str | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize this trace event to a JSON-compatible dictionary.

        Returns:
            Dictionary representation suitable for logging or HTTP responses.
        """
        return {
            "node_id": self.node_id,
            "node_name": self.node_name,
            "node_kind": self.node_kind,
            "status": self.status,
            "duration_ms": round(self.duration_ms, 3),
            "contract_type": self.contract_type.value if self.contract_type else None,
            "error": self.error,
            "extra": dict(self.extra),
        }


@dataclass(slots=True)
class ExecutionTrace:
    """Ordered timeline of ``TraceEvent`` records collected for one flow run.

    Attributes:
        flow_name: Name of the executed flow.
        execution_id: Correlation identifier of the run.
        events: Chronological list of captured events.
    """

    flow_name: str
    execution_id: str
    events: list[TraceEvent] = field(default_factory=list)

    def add(self, event: TraceEvent) -> None:
        """Append a new trace event to the timeline.

        Args:
            event: Event to record.
        """
        self.events.append(event)

    def executed_nodes(self) -> list[str]:
        """Return names of nodes that completed with status ``ok``.

        Returns:
            List of node names in completion order.
        """
        return [
            e.node_name
            for e in self.events
            if e.status == "ok" and e.node_kind not in {"flow"}
        ]

    def compensated_nodes(self) -> list[str]:
        """Return names of nodes that were successfully compensated.

        Returns:
            List of compensated node names in rollback (LIFO) order.
        """
        return [e.node_name for e in self.events if e.status == "compensated"]

    def side_effect_errors(self) -> list[TraceEvent]:
        """Return trace events representing failed ``emit`` side effects.

        Returns:
            List of failed side-effect trace events.
        """
        return [e for e in self.events if e.status == "side_effect_error"]

    def to_list(self) -> list[dict[str, Any]]:
        """Serialize all captured events to JSON-compatible dictionaries.

        Returns:
            List of serialized event dictionaries.
        """
        return [e.to_dict() for e in self.events]


class TraceCollectorHooks(BaseExecutionHooks):
    """Built-in ``ExecutionHooks`` implementation populating ``context.trace``."""

    __slots__ = ("_node_contracts",)

    def __init__(self) -> None:
        self._node_contracts: dict[str, WaypointContractType | None] = {}

    def on_node_start(
        self,
        node_id: str,
        node_name: str,
        node_kind: str,
        contract_type: WaypointContractType | None,
        context: ExecutionContext[Any],
    ) -> None:
        """Remember the node's contract type until it finishes."""
        if context.options.capture_trace:
            self._node_contracts[node_id] = contract_type

    def on_node_end(
        self,
        node_id: str,
        node_name: str,
        node_kind: str,
        duration_ms: float,
        extra: dict[str, Any],
        context: ExecutionContext[Any],
    ) -> None:
        """Record a successful node completion in ``context.trace``."""
        if context.options.capture_trace:
            contract = self._node_contracts.pop(node_id, None)
            context.trace.add(
                TraceEvent(
                    node_id=node_id,
                    node_name=node_name,
                    node_kind=node_kind,
                    status="ok",
                    duration_ms=duration_ms,
                    contract_type=contract,
                    extra=dict(extra),
                )
            )

    def on_node_error(
        self,
        node_id: str,
        node_name: str,
        node_kind: str,
        error: BaseException,
        duration_ms: float,
        context: ExecutionContext[Any],
    ) -> None:
        """Record a failed node execution in ``context.trace``."""
        if context.options.capture_trace:
            contract = self._node_contracts.pop(node_id, None)
            context.trace.add(
                TraceEvent(
                    node_id=node_id,
                    node_name=node_name,
                    node_kind=node_kind,
                    status="error",
                    duration_ms=duration_ms,
                    contract_type=contract,
                    error=f"{type(error).__name__}: {error}",
                )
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
        """Record a node retry attempt in ``context.trace``."""
        if context.options.capture_trace:
            context.trace.add(
                TraceEvent(
                    node_id=node_id,
                    node_name=node_name,
                    node_kind="retry",
                    status="retry",
                    duration_ms=delay_seconds * 1000.0,
                    error=f"{type(error).__name__}: {error}",
                    extra={"attempt": attempt, "delay_seconds": delay_seconds},
                )
            )

    def on_compensation_end(
        self,
        node_id: str,
        node_name: str,
        duration_ms: float,
        error: BaseException | None,
        context: ExecutionContext[Any],
    ) -> None:
        """Record the outcome of a Saga compensation step."""
        if context.options.capture_trace:
            context.trace.add(
                TraceEvent(
                    node_id=node_id,
                    node_name=node_name,
                    node_kind="compensation",
                    status="compensation_failed" if error else "compensated",
                    duration_ms=duration_ms,
                    error=f"{type(error).__name__}: {error}" if error else None,
                )
            )

    def on_side_effect_error(
        self,
        node_id: str,
        node_name: str,
        error: BaseException,
        context: ExecutionContext[Any],
    ) -> None:
        """Record an error raised inside an ``emit`` side effect."""
        if context.options.capture_trace:
            context.trace.add(
                TraceEvent(
                    node_id=node_id,
                    node_name=node_name,
                    node_kind="emit",
                    status="side_effect_error",
                    duration_ms=0.0,
                    error=f"{type(error).__name__}: {error}",
                )
            )


class SideEffectManager:
    """Tracks background ``emit`` tasks so they never leak or lose exceptions.

    When ``ExecutionOptions.wait_for_side_effects`` is ``False``, side effects
    are spawned as managed ``asyncio.Task`` instances retained in a strong set
    until completion. Calling ``drain()`` awaits all outstanding background
    tasks cleanly during graceful shutdown.
    """

    def __init__(self) -> None:
        self._tasks: set[asyncio.Task[None]] = set()

    @property
    def pending_count(self) -> int:
        """Number of background side-effect tasks currently in flight."""
        return len(self._tasks)

    def spawn(self, coro: Awaitable[None]) -> asyncio.Task[None]:
        """Schedule a coroutine as a tracked background ``asyncio.Task``.

        Args:
            coro: Coroutine executing the guarded side effect.

        Returns:
            The created ``asyncio.Task``.
        """

        async def _runner() -> None:
            await coro

        task: asyncio.Task[None] = asyncio.create_task(_runner())
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def drain(self) -> None:
        """Await all currently scheduled background side-effect tasks."""
        while self._tasks:
            snapshot = list(self._tasks)
            await asyncio.gather(*snapshot, return_exceptions=True)


@dataclass(frozen=True, slots=True)
class _RegisteredCompensation:
    node_id: str
    node_name: str
    action: Callable[[], Awaitable[None]]


class ExecutionContext[S]:
    """Per-run execution environment shared across all nodes of a single flow.

    Each invocation of ``FlowEngine.run`` instantiates a fresh
    ``ExecutionContext[S]`` with an isolated ``store`` object, ensuring zero
    cross-request state contamination under concurrency.

    Attributes:
        flow_name: Name of the currently executing flow.
        execution_id: Unique UUID identifying this execution.
        store: Mutable domain state scoped strictly to this single run.
        options: Runtime ``ExecutionOptions`` governing this execution.
        resources: Read-only mapping of per-request dependencies (e.g., DB
            sessions or service clients injected from FastAPI ``Depends``).
        trace: ``ExecutionTrace`` capturing timeline events for this run.
        metadata: Free-form correlation metadata (e.g., ``request_id``).
        hooks: Active ``ExecutionHooks`` dispatcher for this execution.
    """

    __slots__ = (
        "_compensations",
        "_side_effect_manager",
        "execution_id",
        "flow_name",
        "hooks",
        "metadata",
        "options",
        "resources",
        "store",
        "trace",
    )

    def __init__(
        self,
        *,
        store: S,
        options: ExecutionOptions | None = None,
        flow_name: str = "anonymous",
        execution_id: str | None = None,
        resources: Mapping[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
        hooks: ExecutionHooks | None = None,
        side_effect_manager: SideEffectManager | None = None,
    ) -> None:
        self.flow_name = flow_name
        self.execution_id = execution_id or uuid.uuid4().hex
        self.store: S = store
        self.options = options or ExecutionOptions.defaults()
        self.resources: Mapping[str, Any] = dict(resources) if resources else {}
        self.metadata: dict[str, Any] = dict(metadata) if metadata else {}
        self.trace = ExecutionTrace(
            flow_name=self.flow_name,
            execution_id=self.execution_id,
        )
        self.hooks: ExecutionHooks = hooks or BaseExecutionHooks()
        self._side_effect_manager = side_effect_manager or SideEffectManager()
        self._compensations: list[_RegisteredCompensation] = []

    def get_resource(self, key: str, expected_type: type[R] | None = None) -> R:
        """Retrieve a per-request resource from ``context.resources``.

        Args:
            key: Lookup key in ``resources``.
            expected_type: Optional runtime type check to fail fast on wiring
                mistakes.

        Returns:
            The resource associated with ``key``.

        Raises:
            FlowExecutionError: If the resource is missing or does not match
                ``expected_type``.
        """
        if key not in self.resources:
            raise FlowExecutionError(
                f"Required resource '{key}' is missing from ExecutionContext.resources"
            )
        value = self.resources[key]
        if expected_type is not None and not isinstance(value, expected_type):
            raise FlowExecutionError(
                f"Resource '{key}' expected type {expected_type.__name__}, "
                f"got {type(value).__name__}"
            )
        return value  # type: ignore[no-any-return]

    def register_compensation(
        self,
        node_id: str,
        node_name: str,
        action: Callable[[], Awaitable[None]],
    ) -> None:
        """Push a Saga rollback action onto the LIFO compensation stack.

        Args:
            node_id: Identifier of the node that succeeded.
            node_name: Human-readable name of the node.
            action: Zero-argument async callable performing the rollback.
        """
        self._compensations.append(
            _RegisteredCompensation(
                node_id=node_id,
                node_name=node_name,
                action=action,
            )
        )

    async def run_compensations(self) -> dict[str, BaseException]:
        """Execute all registered Saga compensations in strict LIFO order.

        Every registered compensation is attempted even if an earlier rollback
        raises an exception, ensuring maximal cleanup of external side effects.

        Returns:
            Mapping of ``node_name -> exception`` for any compensation that
            failed (empty dict when all rollbacks succeeded).
        """
        failures: dict[str, BaseException] = {}
        while self._compensations:
            entry = self._compensations.pop()
            self.hooks.on_compensation_start(entry.node_id, entry.node_name, self)
            started = time.perf_counter()
            try:
                await entry.action()
            except Exception as exc:
                duration_ms = (time.perf_counter() - started) * 1000.0
                failures[entry.node_name] = exc
                self.hooks.on_compensation_end(
                    entry.node_id, entry.node_name, duration_ms, exc, self
                )
            else:
                duration_ms = (time.perf_counter() - started) * 1000.0
                self.hooks.on_compensation_end(
                    entry.node_id, entry.node_name, duration_ms, None, self
                )
        return failures

    async def schedule_side_effect(
        self,
        node_id: str,
        node_name: str,
        coro_factory: Callable[[], Awaitable[None]],
    ) -> None:
        """Run or schedule an ``emit`` side effect according to ``options``.

        When ``options.wait_for_side_effects`` is ``True``, the side effect is
        awaited inline. Otherwise it is launched as a tracked background task
        on ``SideEffectManager``. In both modes, exceptions are caught and
        forwarded to ``hooks.on_side_effect_error`` so the main flow output is
        preserved and errors are never silently dropped.

        Args:
            node_id: Graph node identifier of the emission step.
            node_name: Human-readable name of the emission step.
            coro_factory: Zero-argument callable returning the side-effect awaitable.
        """

        async def _guarded() -> None:
            try:
                await coro_factory()
            except Exception as exc:
                self.hooks.on_side_effect_error(node_id, node_name, exc, self)

        if self.options.wait_for_side_effects:
            await _guarded()
            return

        try:
            asyncio.get_running_loop()
        except RuntimeError:
            # Non-asyncio backend (e.g. trio): execute inline safely.
            await _guarded()
            return

        self._side_effect_manager.spawn(_guarded())

    async def __aenter__(self) -> ExecutionContext[S]:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: Any,
    ) -> None:
        return None


@dataclass(frozen=True, slots=True)
class FlowExecutionResult[O]:
    """Rich return value from ``FlowEngine.run_with_result``.

    Attributes:
        flow_name: Name of the executed flow.
        execution_id: Unique correlation identifier of the run.
        output: Final output produced by the flow.
        duration_ms: Total execution duration in milliseconds.
        trace: Captured ``ExecutionTrace`` for the run.
    """

    flow_name: str
    execution_id: str
    output: O
    duration_ms: float
    trace: ExecutionTrace


__all__ = [
    "CompensationError",
    "ExecutionContext",
    "ExecutionOptions",
    "ExecutionTrace",
    "FlowDefinitionError",
    "FlowExecutionError",
    "FlowExecutionResult",
    "FlowNotFoundError",
    "FlowTimeoutError",
    "FlowValidationError",
    "NemusError",
    "SideEffectManager",
    "TraceCollectorHooks",
    "TraceEvent",
]

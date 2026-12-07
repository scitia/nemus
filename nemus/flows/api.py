"""Core waypoint abstractions, decorators, and Pydantic input validation helpers.

Waypoints are the smallest reusable execution units inside a Nemus business
process graph. They can be written as lightweight functions via ``@waypoint`` /
``@emission_point`` (supporting both ``async def`` and synchronous ``def``) or
as subclasses of ``Waypoint`` / ``EmissionPoint`` for dependency injection or
custom Saga compensation logic.
"""

from __future__ import annotations

import inspect
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Coroutine
from functools import lru_cache
from typing import Any, Protocol, get_type_hints, overload

import anyio
from pydantic import BaseModel, ValidationError

from nemus.flows.contracts import (
    WaypointContractType,
    WaypointMetadata,
    get_waypoint_metadata,
)
from nemus.flows.execution import (
    ExecutionContext,
    FlowExecutionError,
    FlowValidationError,
)
from nemus.flows.policies import RetryPolicy

type SideEffect[TVal, TStore] = Callable[
    [TVal, ExecutionContext[TStore]], Awaitable[None] | None
]
type CompensationHandler[TIn, TOut, TStore] = Callable[
    [TIn, TOut, ExecutionContext[TStore]], Awaitable[None] | None
]
type WaypointFn[TIn, TOut, TStore] = Callable[
    [TIn, ExecutionContext[TStore]], TOut | Awaitable[TOut]
]


async def invoke_callable(fn: Callable[..., Any], *args: Any) -> Any:
    """Invoke a sync or async callable without blocking the event loop.

    Coroutine functions are awaited directly. Plain synchronous callables are
    executed in an AnyIO worker thread (inheriting ``contextvars`` automatically)
    so CPU- or I/O-blocking code does not stall concurrent tasks.

    Args:
        fn: Synchronous or asynchronous callable.
        *args: Positional arguments forwarded to ``fn``.

    Returns:
        Result produced by ``fn``.
    """
    if inspect.iscoroutinefunction(fn) or (
        callable(fn) and inspect.iscoroutinefunction(type(fn).__call__)
    ):
        return await fn(*args)
    result = await anyio.to_thread.run_sync(fn, *args)
    if inspect.isawaitable(result):
        return await result
    return result


@lru_cache(maxsize=1024)
def infer_callable_types(
    fn: Callable[..., Any],
) -> tuple[type[Any] | None, type[Any] | None]:
    """Best-effort extraction of ``(input_type, output_type)`` from type hints.

    Args:
        fn: Waypoint ``handle`` method or decorated function.

    Returns:
        Tuple of ``(input_type, output_type)`` where unknown/unresolvable entries
        are ``None``.
    """
    try:
        hints = get_type_hints(fn)
    except Exception:
        return (None, None)

    sig = inspect.signature(fn)
    params = [
        p
        for p in sig.parameters.values()
        if p.name != "self"
        and p.kind
        in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
        )
    ]
    input_type: type[Any] | None = None
    if params:
        raw_in = hints.get(params[0].name)
        if isinstance(raw_in, type):
            input_type = raw_in

    raw_out = hints.get("return")
    output_type: type[Any] | None = raw_out if isinstance(raw_out, type) else None
    return (input_type, output_type)


def validate_model_input(input_data: Any, expected_type: type[Any] | None) -> Any:
    """Validate and coerce ``input_data`` when ``expected_type`` is a Pydantic model.

    Args:
        input_data: Raw input value passed to a waypoint or flow.
        expected_type: Expected Python type, if known.

    Returns:
        Validated ``BaseModel`` instance when applicable, otherwise ``input_data``
        unchanged.

    Raises:
        FlowValidationError: If Pydantic validation fails.
    """
    if expected_type is None or not (
        isinstance(expected_type, type) and issubclass(expected_type, BaseModel)
    ):
        return input_data
    if isinstance(input_data, expected_type):
        return input_data
    try:
        return expected_type.model_validate(input_data)
    except ValidationError as exc:
        raise FlowValidationError(
            f"Input validation failed for {expected_type.__name__}: {exc}",
            errors=[dict(err) for err in exc.errors()],
            cause=exc,
        ) from exc


_UNSET: Any = object()


class Waypoint[I, O, S](ABC):
    """Abstract base class for reusable, class-based business process waypoints.

    Subclasses implement ``handle(input_data, context)`` (either ``async def``
    or ``def``) and may optionally override ``compensate(input_data, output_data,
    context)`` to participate in Saga rollbacks when a downstream step fails.

    Class attributes ``retry_policy`` and ``timeout_seconds`` may also be set
    to attach default resilience policies directly to the waypoint.
    """

    retry_policy: RetryPolicy | None = None
    timeout_seconds: float | None = None

    @abstractmethod
    def handle(self, input_data: I, context: ExecutionContext[S]) -> O | Awaitable[O]:
        """Execute the domain logic of this waypoint.

        Args:
            input_data: Input payload produced by the previous node or flow entry.
            context: Per-run execution context providing ``store`` and ``resources``.

        Returns:
            Output value passed to the next node in the graph.
        """

    @property
    def name(self) -> str:
        """Stable identifier of this waypoint (contract name or class name)."""
        meta = get_waypoint_metadata(self)
        if meta is not None:
            return meta.name
        return type(self).__name__

    @property
    def metadata(self) -> WaypointMetadata | None:
        """Return attached ``WaypointMetadata``, if any."""
        return get_waypoint_metadata(self)

    @property
    def has_compensation(self) -> bool:
        """Return ``True`` if this waypoint defines a custom ``compensate`` method."""
        return type(self).compensate is not Waypoint.compensate

    def compensate(
        self,
        input_data: I,
        output_data: O,
        context: ExecutionContext[S],
    ) -> Awaitable[None] | None:
        """Optional Saga rollback hook invoked when a downstream step fails.

        Override this method in subclasses that mutate external state (such as
        inventory reservations or payment holds) so ``FlowEngine`` can roll them
        back in LIFO order.

        Args:
            input_data: Original input received by ``handle``.
            output_data: Output returned by ``handle`` before the downstream failure.
            context: Per-run execution context.
        """
        return None

    def inferred_types(self) -> tuple[type[Any] | None, type[Any] | None]:
        """Infer ``(input_type, output_type)`` from ``handle`` type annotations.

        Returns:
            Pair of resolved Python types or ``None`` where unspecified.
        """
        return infer_callable_types(type(self).handle)

    async def _invoke_handle(self, validated: I, context: ExecutionContext[S]) -> O:
        result = await invoke_callable(self.handle, validated, context)
        return result  # type: ignore[no-any-return]

    async def execute_compensation(
        self,
        input_data: I,
        output_data: O,
        context: ExecutionContext[S],
    ) -> None:
        """Invoke this waypoint's Saga compensation without blocking the event loop."""
        await invoke_callable(self.compensate, input_data, output_data, context)

    async def execute(self, input_data: I, context: ExecutionContext[S]) -> O:
        """Validate input and execute ``handle``, wrapping unexpected errors.

        Args:
            input_data: Input payload for this waypoint.
            context: Per-run execution context.

        Returns:
            Result of ``handle``.

        Raises:
            FlowValidationError: If Pydantic input validation fails.
            FlowExecutionError: If ``handle`` raises an unexpected exception.
        """
        cached_in: type[Any] | None = getattr(self, "_cached_input_model", _UNSET)
        if cached_in is _UNSET:
            in_type, _ = self.inferred_types()
            cached_in = (
                in_type
                if isinstance(in_type, type) and issubclass(in_type, BaseModel)
                else None
            )
            self._cached_input_model = cached_in
        validated = (
            validate_model_input(input_data, cached_in)
            if cached_in is not None
            else input_data
        )
        try:
            return await self._invoke_handle(validated, context)
        except (FlowValidationError, FlowExecutionError):
            raise
        except Exception as exc:
            raise FlowExecutionError(
                f"Waypoint '{self.name}' failed: {exc}",
                node_name=self.name,
                cause=exc,
            ) from exc


class EmissionPoint[TIn, TStore](Waypoint[TIn, None, TStore], ABC):
    """Specialized waypoint dedicated to side effects returning ``None``.

    Use ``EmissionPoint`` for audit logging, domain event publishing, metrics
    webhooks, or notifications attached via ``Way.emit()``.
    """


class FunctionWaypoint[TIn, TOut, TStore](Waypoint[TIn, TOut, TStore]):
    """Adapter wrapping a plain sync or async function as a ``Waypoint``."""

    def __init__(
        self,
        fn: WaypointFn[TIn, TOut, TStore],
        *,
        name: str | None = None,
        contract_type: WaypointContractType | None = None,
        description: str = "",
        is_datapoint: bool = False,
        retry_policy: RetryPolicy | None = None,
        timeout_seconds: float | None = None,
        compensate_fn: CompensationHandler[TIn, TOut, TStore] | None = None,
    ) -> None:
        self._fn = fn
        self._compensate_fn = compensate_fn
        self.retry_policy = retry_policy
        self.timeout_seconds = timeout_seconds

        existing_meta = get_waypoint_metadata(fn)
        fallback_name = str(getattr(fn, "__name__", type(fn).__name__))
        resolved_name: str = (
            name or (existing_meta.name if existing_meta else None) or fallback_name
        )
        resolved_desc = description or (
            existing_meta.description if existing_meta else (inspect.getdoc(fn) or "")
        )
        resolved_contract = contract_type or (
            existing_meta.contract_type
            if existing_meta
            else WaypointContractType.TRANSFORM
        )
        self._name = resolved_name
        self._metadata = WaypointMetadata(
            name=resolved_name,
            contract_type=resolved_contract,
            description=resolved_desc,
            is_datapoint=is_datapoint
            or (existing_meta.is_datapoint if existing_meta else False),
        )

    @property
    def name(self) -> str:
        """Return the resolved waypoint name."""
        return self._name

    @property
    def metadata(self) -> WaypointMetadata | None:
        """Return the waypoint's metadata contract."""
        return self._metadata

    @property
    def has_compensation(self) -> bool:
        """Return ``True`` if a compensation callback was supplied."""
        return self._compensate_fn is not None

    async def _invoke_handle(
        self, validated: TIn, context: ExecutionContext[TStore]
    ) -> TOut:
        result = await invoke_callable(self._fn, validated, context)
        return result  # type: ignore[no-any-return]

    async def execute_compensation(
        self,
        input_data: TIn,
        output_data: TOut,
        context: ExecutionContext[TStore],
    ) -> None:
        """Invoke the wrapped compensation callback directly on the active loop."""
        if self._compensate_fn is None:
            return
        await invoke_callable(self._compensate_fn, input_data, output_data, context)

    def handle(
        self, input_data: TIn, context: ExecutionContext[TStore]
    ) -> TOut | Awaitable[TOut]:
        """Delegate execution to the wrapped callable."""
        return self._fn(input_data, context)

    def compensate(
        self,
        input_data: TIn,
        output_data: TOut,
        context: ExecutionContext[TStore],
    ) -> Awaitable[None] | None:
        """Delegate rollback to the wrapped compensation callback, if any."""
        if self._compensate_fn is None:
            return None
        return self._compensate_fn(input_data, output_data, context)

    def inferred_types(self) -> tuple[type[Any] | None, type[Any] | None]:
        """Infer ``(input_type, output_type)`` from the wrapped function."""
        return infer_callable_types(self._fn)


class FunctionEmissionPoint[TIn, TStore](
    FunctionWaypoint[TIn, None, TStore], EmissionPoint[TIn, TStore]
):
    """Adapter wrapping a side-effect callable as an ``EmissionPoint``."""


type WaypointLike[TIn, TOut, TStore] = (
    Waypoint[TIn, TOut, TStore] | WaypointFn[TIn, TOut, TStore]
)


class _WaypointDecorator(Protocol):
    """Typed decorator protocol preserving input, output, and store generics."""

    @overload
    def __call__[TIn, TOut, TStore](
        self,
        fn: Callable[[TIn, ExecutionContext[TStore]], Coroutine[Any, Any, TOut]],
    ) -> FunctionWaypoint[TIn, TOut, TStore]: ...

    @overload
    def __call__[TIn, TOut, TStore](
        self,
        fn: Callable[[TIn, ExecutionContext[TStore]], TOut],
    ) -> FunctionWaypoint[TIn, TOut, TStore]: ...


class _EmissionDecorator(Protocol):
    """Typed decorator protocol for side-effect emission points."""

    def __call__[TIn, TStore](
        self,
        fn: SideEffect[TIn, TStore],
    ) -> FunctionEmissionPoint[TIn, TStore]: ...


@overload
def waypoint[TIn, TOut, TStore](
    fn: Callable[[TIn, ExecutionContext[TStore]], Coroutine[Any, Any, TOut]],
    *,
    name: str | None = None,
    contract_type: WaypointContractType = WaypointContractType.TRANSFORM,
    description: str = "",
    is_datapoint: bool = False,
    retry: RetryPolicy | None = None,
    timeout_seconds: float | None = None,
    compensate: CompensationHandler[Any, Any, Any] | None = None,
) -> FunctionWaypoint[TIn, TOut, TStore]: ...


@overload
def waypoint[TIn, TOut, TStore](
    fn: Callable[[TIn, ExecutionContext[TStore]], TOut],
    *,
    name: str | None = None,
    contract_type: WaypointContractType = WaypointContractType.TRANSFORM,
    description: str = "",
    is_datapoint: bool = False,
    retry: RetryPolicy | None = None,
    timeout_seconds: float | None = None,
    compensate: CompensationHandler[Any, Any, Any] | None = None,
) -> FunctionWaypoint[TIn, TOut, TStore]: ...


@overload
def waypoint(
    fn: None = None,
    *,
    name: str | None = None,
    contract_type: WaypointContractType = WaypointContractType.TRANSFORM,
    description: str = "",
    is_datapoint: bool = False,
    retry: RetryPolicy | None = None,
    timeout_seconds: float | None = None,
    compensate: CompensationHandler[Any, Any, Any] | None = None,
) -> _WaypointDecorator: ...


def waypoint(
    fn: WaypointFn[Any, Any, Any] | None = None,
    *,
    name: str | None = None,
    contract_type: WaypointContractType = WaypointContractType.TRANSFORM,
    description: str = "",
    is_datapoint: bool = False,
    retry: RetryPolicy | None = None,
    timeout_seconds: float | None = None,
    compensate: CompensationHandler[Any, Any, Any] | None = None,
) -> Any:
    """Decorate a sync or async function as a typed Nemus ``Waypoint``.

    Can be used bare (``@waypoint``) or parameterized
    (``@waypoint(name="score_risk", contract_type=WaypointContractType.POLICY)``).

    Args:
        fn: Target callable when used without parentheses.
        name: Stable waypoint name (defaults to ``fn.__name__``).
        contract_type: Architectural contract category.
        description: Optional description (falls back to ``fn.__doc__``).
        is_datapoint: Marks the waypoint as interacting with external state.
        retry: Optional ``RetryPolicy`` applied when wrapped into ``Way``.
        timeout_seconds: Optional per-node timeout in seconds.
        compensate: Optional Saga rollback ``(input, output, ctx) -> None``.

    Returns:
        A ``FunctionWaypoint`` instance ready for composition in ``Way`` or
        ``FlowBuilder``.
    """

    def decorator(target: WaypointFn[Any, Any, Any]) -> FunctionWaypoint[Any, Any, Any]:
        return FunctionWaypoint(
            target,
            name=name,
            contract_type=contract_type,
            description=description,
            is_datapoint=is_datapoint,
            retry_policy=retry,
            timeout_seconds=timeout_seconds,
            compensate_fn=compensate,
        )

    if fn is not None:
        return decorator(fn)
    return decorator


@overload
def emission_point[TIn, TStore](
    fn: SideEffect[TIn, TStore],
    *,
    name: str | None = None,
    contract_type: WaypointContractType = WaypointContractType.CLOSED_OUTPUT,
    description: str = "",
) -> FunctionEmissionPoint[TIn, TStore]: ...


@overload
def emission_point(
    fn: None = None,
    *,
    name: str | None = None,
    contract_type: WaypointContractType = WaypointContractType.CLOSED_OUTPUT,
    description: str = "",
) -> _EmissionDecorator: ...


def emission_point(
    fn: SideEffect[Any, Any] | None = None,
    *,
    name: str | None = None,
    contract_type: WaypointContractType = WaypointContractType.CLOSED_OUTPUT,
    description: str = "",
) -> Any:
    """Decorate a sync or async side-effect function as an ``EmissionPoint``.

    Args:
        fn: Target side-effect callable when used without parentheses.
        name: Stable emission point name (defaults to ``fn.__name__``).
        contract_type: Contract type (typically ``CLOSED_OUTPUT`` or ``OPEN_OUTPUT``).
        description: Optional description.

    Returns:
        A ``FunctionEmissionPoint`` instance.
    """

    def decorator(target: SideEffect[Any, Any]) -> FunctionEmissionPoint[Any, Any]:
        return FunctionEmissionPoint(
            target,
            name=name,
            contract_type=contract_type,
            description=description,
        )

    if fn is not None:
        return decorator(fn)
    return decorator


def as_waypoint[I, O, S](
    target: WaypointLike[I, O, S],
    *,
    name: str | None = None,
) -> Waypoint[I, O, S]:
    """Normalize a ``Waypoint`` instance or plain callable into a ``Waypoint``.

    Args:
        target: ``Waypoint`` instance or ``(input, ctx) -> output`` callable.
        name: Optional override name when wrapping a plain callable.

    Returns:
        A ``Waypoint[I, O, S]`` instance.
    """
    if isinstance(target, Waypoint):
        if name is None or target.name == name:
            return target
        return FunctionWaypoint(
            target.handle,
            name=name,
            contract_type=(
                target.metadata.contract_type
                if target.metadata
                else WaypointContractType.TRANSFORM
            ),
            description=target.metadata.description if target.metadata else "",
            is_datapoint=target.metadata.is_datapoint if target.metadata else False,
            retry_policy=target.retry_policy,
            timeout_seconds=target.timeout_seconds,
            compensate_fn=target.compensate if target.has_compensation else None,
        )
    return FunctionWaypoint(target, name=name)


__all__ = [
    "CompensationHandler",
    "EmissionPoint",
    "FunctionEmissionPoint",
    "FunctionWaypoint",
    "SideEffect",
    "Waypoint",
    "WaypointFn",
    "WaypointLike",
    "as_waypoint",
    "emission_point",
    "infer_callable_types",
    "invoke_callable",
    "validate_model_input",
    "waypoint",
]

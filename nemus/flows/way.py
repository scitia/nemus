"""Composable, immutable process graph combinators (``Way[I, O, S]``).

``Way`` is the algebraic foundation beneath Nemus business flows. Every
combinator (``then``, ``when``, ``parallel``, ``emit``, ``with_retry``,
``with_timeout``, ``with_compensation``) constructs a new immutable ``Way``
backed by an inspectable IR tree while preserving full static generic typing.
"""

from __future__ import annotations

import asyncio
import inspect
import time
from collections.abc import Awaitable, Callable, Coroutine
from functools import lru_cache
from typing import TYPE_CHECKING, Any, TypeVar, overload

import anyio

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
    next_node_id,
    replace_named_node,
)
from nemus.flows.api import (
    CompensationHandler,
    EmissionPoint,
    SideEffect,
    Waypoint,
    WaypointLike,
    as_waypoint,
    invoke_callable,
)
from nemus.flows.execution import (
    ExecutionContext,
    FlowDefinitionError,
    FlowExecutionError,
    FlowTimeoutError,
)
from nemus.flows.policies import RetryPolicy

if TYPE_CHECKING:
    from nemus.flows.visualizer import FlowGraph

N = TypeVar("N")

type ConditionFn[TIn, TStore] = (
    Callable[[TIn], bool | Awaitable[bool]]
    | Callable[[TIn, ExecutionContext[TStore]], bool | Awaitable[bool]]
)


@lru_cache(maxsize=1024)
def _condition_accepts_context(condition: Callable[..., Any]) -> bool:
    """Detect if a branch predicate accepts ``(input, context)`` or ``(input,)``."""
    try:
        sig = inspect.signature(condition)
    except (TypeError, ValueError):
        return False
    positional = [
        p
        for p in sig.parameters.values()
        if p.kind
        in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
        )
    ]
    has_varargs = any(
        p.kind is inspect.Parameter.VAR_POSITIONAL for p in sig.parameters.values()
    )
    return len(positional) >= 2 or has_varargs


def _unwrap_exception_group(exc: BaseException) -> BaseException:
    """Extract the primary domain error from an AnyIO/Python ``ExceptionGroup``."""
    if isinstance(exc, BaseExceptionGroup):
        for sub in exc.exceptions:
            unwrapped = _unwrap_exception_group(sub)
            if isinstance(unwrapped, FlowExecutionError):
                return unwrapped
        if exc.exceptions:
            return _unwrap_exception_group(exc.exceptions[0])
    return exc


def _matches_retry_policy(
    policy: RetryPolicy, error: BaseException, attempt: int
) -> bool:
    """Check retry eligibility for both wrapper errors and their underlying cause."""
    if policy.should_retry(error, attempt):
        return True
    if isinstance(error, FlowExecutionError) and error.cause is not None:
        return policy.should_retry(error.cause, attempt)
    return False


_EMPTY_EXTRA: dict[str, Any] = {}


def _is_asyncio_loop_running() -> bool:
    """Return ``True`` when executing inside an active ``asyncio`` event loop."""
    try:
        asyncio.get_running_loop()
        return True
    except RuntimeError:
        return False


async def _execute_node(
    node: IRNode,
    input_data: Any,
    context: ExecutionContext[Any],
) -> Any:
    """Recursively interpret an IR node inside ``context``.

    Args:
        node: IR node to execute.
        input_data: Value entering this node.
        context: Per-run execution context.

    Returns:
        Output value produced by this node.
    """
    hooks = context.hooks

    if isinstance(node, IdentityNode):
        return input_data

    if isinstance(node, WaypointNode):
        wp = node.waypoint
        contract_type = wp.metadata.contract_type if wp.metadata else None
        hooks.on_node_start(node.node_id, node.name, "waypoint", contract_type, context)
        started = time.perf_counter()
        try:
            output = await wp.execute(input_data, context)
        except BaseException as exc:
            duration_ms = (time.perf_counter() - started) * 1000.0
            hooks.on_node_error(
                node.node_id, node.name, "waypoint", exc, duration_ms, context
            )
            raise
        duration_ms = (time.perf_counter() - started) * 1000.0
        if wp.has_compensation:
            captured_in = input_data
            captured_out = output

            async def _compensate_wp() -> None:
                await invoke_callable(wp.compensate, captured_in, captured_out, context)

            context.register_compensation(node.node_id, node.name, _compensate_wp)
        hooks.on_node_end(
            node.node_id, node.name, "waypoint", duration_ms, _EMPTY_EXTRA, context
        )
        return output

    if isinstance(node, SequenceNode):
        intermediate = await _execute_node(node.first, input_data, context)
        return await _execute_node(node.second, intermediate, context)

    if isinstance(node, BranchNode):
        hooks.on_node_start(node.node_id, node.name, "branch", None, context)
        started = time.perf_counter()
        try:
            raw_decision = (
                node.condition(input_data, context)
                if _condition_accepts_context(node.condition)
                else node.condition(input_data)
            )
            if inspect.isawaitable(raw_decision):
                decision = bool(await raw_decision)
            else:
                decision = bool(raw_decision)
        except Exception as exc:
            duration_ms = (time.perf_counter() - started) * 1000.0
            wrapped = FlowExecutionError(
                f"Branch predicate '{node.name}' failed: {exc}",
                node_name=node.name,
                cause=exc,
            )
            hooks.on_node_error(
                node.node_id, node.name, "branch", wrapped, duration_ms, context
            )
            raise wrapped from exc
        except BaseException as exc:
            duration_ms = (time.perf_counter() - started) * 1000.0
            hooks.on_node_error(
                node.node_id, node.name, "branch", exc, duration_ms, context
            )
            raise

        branch_label = "positive" if decision else "negative"
        try:
            chosen = node.positive if decision else node.negative
            result = await _execute_node(chosen, input_data, context)
        except BaseException as exc:
            duration_ms = (time.perf_counter() - started) * 1000.0
            hooks.on_node_error(
                node.node_id, node.name, "branch", exc, duration_ms, context
            )
            raise
        duration_ms = (time.perf_counter() - started) * 1000.0
        hooks.on_node_end(
            node.node_id,
            node.name,
            "branch",
            duration_ms,
            {"branch": branch_label},
            context,
        )
        return result

    if isinstance(node, ParallelNode):
        hooks.on_node_start(node.node_id, node.name, "parallel", None, context)
        started = time.perf_counter()
        branches = node.branches

        try:
            if _is_asyncio_loop_running():
                if len(branches) == 2:
                    async with asyncio.TaskGroup() as atg:
                        left_task = atg.create_task(
                            _execute_node(branches[0], input_data, context)
                        )
                        right_task = atg.create_task(
                            _execute_node(branches[1], input_data, context)
                        )
                    tuple_result: tuple[Any, ...] = (
                        left_task.result(),
                        right_task.result(),
                    )
                else:
                    async with asyncio.TaskGroup() as atg:
                        tasks = [
                            atg.create_task(_execute_node(branch, input_data, context))
                            for branch in branches
                        ]
                    tuple_result = tuple(task.result() for task in tasks)
            else:
                results: list[Any] = [None] * len(branches)

                async def _run_branch(index: int, branch: IRNode) -> None:
                    results[index] = await _execute_node(branch, input_data, context)

                async with anyio.create_task_group() as tg:
                    for idx, branch in enumerate(branches):
                        tg.start_soon(_run_branch, idx, branch)
                tuple_result = tuple(results)
        except BaseException as exc:
            duration_ms = (time.perf_counter() - started) * 1000.0
            unwrapped = _unwrap_exception_group(exc)
            hooks.on_node_error(
                node.node_id, node.name, "parallel", unwrapped, duration_ms, context
            )
            if unwrapped is not exc:
                raise unwrapped from exc
            raise

        duration_ms = (time.perf_counter() - started) * 1000.0
        hooks.on_node_end(
            node.node_id, node.name, "parallel", duration_ms, _EMPTY_EXTRA, context
        )
        return tuple_result

    if isinstance(node, EmitNode):
        value = await _execute_node(node.inner, input_data, context)
        effect = node.effect
        contract_type = (
            effect.metadata.contract_type
            if isinstance(effect, Waypoint) and effect.metadata
            else None
        )
        hooks.on_node_start(node.node_id, node.name, "emit", contract_type, context)
        started = time.perf_counter()

        async def _invoke_effect() -> None:
            if isinstance(effect, Waypoint):
                await effect.execute(value, context)
            else:
                await invoke_callable(effect, value, context)

        await context.schedule_side_effect(node.node_id, node.name, _invoke_effect)
        duration_ms = (time.perf_counter() - started) * 1000.0
        hooks.on_node_end(
            node.node_id,
            node.name,
            "emit",
            duration_ms,
            {"awaited": context.options.wait_for_side_effects},
            context,
        )
        return value

    if isinstance(node, RetryNode):
        attempt = 0
        while True:
            attempt += 1
            try:
                return await _execute_node(node.inner, input_data, context)
            except Exception as exc:
                if not _matches_retry_policy(node.policy, exc, attempt):
                    raise
                delay = node.policy.compute_delay(attempt)
                hooks.on_node_retry(
                    node.node_id, node.name, attempt, delay, exc, context
                )
                if delay > 0:
                    await anyio.sleep(delay)

    if isinstance(node, TimeoutNode):
        started = time.perf_counter()
        try:
            if _is_asyncio_loop_running():
                async with asyncio.timeout(node.timeout_seconds):
                    return await _execute_node(node.inner, input_data, context)
            with anyio.fail_after(node.timeout_seconds):
                return await _execute_node(node.inner, input_data, context)
        except TimeoutError as exc:
            duration_ms = (time.perf_counter() - started) * 1000.0
            timeout_err = FlowTimeoutError(
                f"Node '{node.name}' timed out after {node.timeout_seconds}s",
                timeout_seconds=node.timeout_seconds,
                node_name=node.name,
                cause=exc,
            )
            hooks.on_node_error(
                node.node_id, node.name, "timeout", timeout_err, duration_ms, context
            )
            raise timeout_err from exc

    # CompensationNode
    output = await _execute_node(node.inner, input_data, context)
    captured_in = input_data
    captured_out = output

    async def _compensate_wrapped() -> None:
        await invoke_callable(node.handler, captured_in, captured_out, context)

    context.register_compensation(node.node_id, node.name, _compensate_wrapped)
    return output


class Way[I, O, S]:
    """Immutable, strongly-typed process graph fragment transforming ``I`` to ``O``.

    All combinators return a brand-new ``Way`` instance leaving the original
    untouched, making partial sub-flows safe to reuse across multiple business
    processes in a Process Forest.

    Type Parameters:
        I: Input type entering this path.
        O: Output type produced by this path.
        S: Per-run mutable ``Store`` type carried by ``ExecutionContext[S]``.
    """

    def __init__(self, root: IRNode) -> None:
        self._root = root

    @property
    def root(self) -> IRNode:
        """Return the underlying root ``IRNode`` of this ``Way``."""
        return self._root

    @staticmethod
    def identity[TVal, TStore]() -> Way[TVal, TVal, TStore]:
        """Create a no-op ``Way`` returning its input unchanged.

        Returns:
            An identity ``Way[TVal, TVal, TStore]``.
        """
        return Way(IdentityNode(node_id=next_node_id("id")))

    @overload
    @staticmethod
    def from_waypoint[TIn, TOut, TStore](
        waypoint: Waypoint[TIn, TOut, TStore],
        *,
        name: str | None = None,
    ) -> Way[TIn, TOut, TStore]: ...

    @overload
    @staticmethod
    def from_waypoint[TIn, TOut, TStore](
        waypoint: Callable[[TIn, ExecutionContext[TStore]], Coroutine[Any, Any, TOut]],
        *,
        name: str | None = None,
    ) -> Way[TIn, TOut, TStore]: ...

    @overload
    @staticmethod
    def from_waypoint[TIn, TOut, TStore](
        waypoint: Callable[[TIn, ExecutionContext[TStore]], TOut],
        *,
        name: str | None = None,
    ) -> Way[TIn, TOut, TStore]: ...

    @overload
    @staticmethod
    def from_waypoint[TIn, TOut, TStore](
        waypoint: WaypointLike[TIn, TOut, TStore],
        *,
        name: str | None = None,
    ) -> Way[TIn, TOut, TStore]: ...

    @staticmethod
    def from_waypoint[TIn, TOut, TStore](
        waypoint: WaypointLike[TIn, TOut, TStore],
        *,
        name: str | None = None,
    ) -> Way[TIn, TOut, TStore]:
        """Lift a ``Waypoint`` or callable into a ``Way``.

        If the waypoint declares ``timeout_seconds`` or ``retry_policy`` on its
        definition, the corresponding resilience IR wrappers are applied
        automatically (timeout inside retry so each retry attempt gets a fresh
        timeout budget).

        Args:
            waypoint: ``Waypoint`` instance or ``(input, ctx) -> output`` callable.
            name: Optional override name for graph visualization and tracing.

        Returns:
            A ``Way[TIn, TOut, TStore]`` executing the waypoint.
        """
        wp = as_waypoint(waypoint, name=name)
        node: IRNode = WaypointNode(
            node_id=next_node_id("wp"),
            name=wp.name,
            waypoint=wp,
        )
        if wp.timeout_seconds is not None:
            node = TimeoutNode(
                node_id=next_node_id("to"),
                name=wp.name,
                inner=node,
                timeout_seconds=wp.timeout_seconds,
            )
        if wp.retry_policy is not None:
            node = RetryNode(
                node_id=next_node_id("retry"),
                name=wp.name,
                inner=node,
                policy=wp.retry_policy,
            )
        return Way(node)

    @staticmethod
    def _coerce[TIn, TOut, TStore](
        target: Way[TIn, TOut, TStore] | WaypointLike[TIn, TOut, TStore],
    ) -> Way[TIn, TOut, TStore]:
        if isinstance(target, Way):
            return target
        return Way.from_waypoint(target)

    def then(self, next_step: Way[O, N, S] | WaypointLike[O, N, S]) -> Way[I, N, S]:
        """Sequentially compose this ``Way`` with ``next_step``.

        Args:
            next_step: Downstream ``Way``, ``Waypoint``, or callable accepting ``O``.

        Returns:
            A new ``Way[I, N, S]`` executing ``self`` followed by ``next_step``.
        """
        next_way = Way._coerce(next_step)
        return Way(
            SequenceNode(
                node_id=next_node_id("seq"),
                first=self._root,
                second=next_way._root,
            )
        )

    def emit(
        self,
        effect: SideEffect[O, S] | EmissionPoint[O, S],
        *,
        name: str | None = None,
    ) -> Way[I, O, S]:
        """Attach a side-effect handler receiving the output ``O`` without altering it.

        Whether the side effect is awaited inline or executed in the background
        is governed by ``ExecutionOptions.wait_for_side_effects``.

        Args:
            effect: ``EmissionPoint`` or ``(output, ctx) -> None`` callable.
            name: Optional stable name for the emission node.

        Returns:
            A new ``Way[I, O, S]`` passing through ``O`` after scheduling ``effect``.
        """
        resolved_name: str = (
            name
            or (effect.name if isinstance(effect, Waypoint) else None)
            or str(getattr(effect, "__name__", "emit"))
        )
        return Way(
            EmitNode(
                node_id=next_node_id("emit"),
                name=resolved_name,
                inner=self._root,
                effect=effect,
            )
        )

    @overload
    @staticmethod
    def when[TIn, TOut, TStore](
        condition: ConditionFn[TIn, TStore],
        positive: Way[TIn, TOut, TStore] | WaypointLike[TIn, TOut, TStore],
        negative: Way[TIn, TOut, TStore] | WaypointLike[TIn, TOut, TStore],
        *,
        name: str | None = None,
    ) -> Way[TIn, TOut, TStore]: ...

    @overload
    @staticmethod
    def when[TIn, TStore](
        condition: ConditionFn[TIn, TStore],
        positive: Way[TIn, TIn, TStore] | WaypointLike[TIn, TIn, TStore],
        negative: None = None,
        *,
        name: str | None = None,
    ) -> Way[TIn, TIn, TStore]: ...

    @staticmethod
    def when[TIn, TOut, TStore](
        condition: ConditionFn[TIn, TStore],
        positive: Way[TIn, TOut, TStore] | WaypointLike[TIn, TOut, TStore],
        negative: Way[TIn, TOut, TStore]
        | WaypointLike[TIn, TOut, TStore]
        | None = None,
        *,
        name: str | None = None,
    ) -> Way[TIn, Any, TStore]:
        """Conditionally route execution to ``positive`` or ``negative``.

        When ``negative`` is omitted (``None``), a ``False`` predicate passes
        the input through unchanged (equivalent to ``Way.identity()``).

        Args:
            condition: Sync or async predicate taking ``(input,)`` or
                ``(input, context)`` and returning a boolean.
            positive: Path executed when ``condition`` evaluates to ``True``.
            negative: Optional path executed when ``condition`` evaluates to
                ``False``. Defaults to pass-through identity.
            name: Optional descriptive name for the decision diamond in diagrams.

        Returns:
            A new branching ``Way``.
        """
        pos_way = Way._coerce(positive)
        neg_way: Way[Any, Any, Any] = (
            Way.identity() if negative is None else Way._coerce(negative)
        )
        resolved_name: str = name or str(getattr(condition, "__name__", "when"))
        return Way(
            BranchNode(
                node_id=next_node_id("br"),
                name=resolved_name,
                condition=condition,
                positive=pos_way._root,
                negative=neg_way._root,
            )
        )

    @overload
    @staticmethod
    def parallel[TIn, T1, T2, TStore](
        first: Callable[[TIn, ExecutionContext[TStore]], Coroutine[Any, Any, T1]],
        second: Callable[[TIn, ExecutionContext[TStore]], Coroutine[Any, Any, T2]],
        /,
        *,
        name: str | None = None,
    ) -> Way[TIn, tuple[T1, T2], TStore]: ...

    @overload
    @staticmethod
    def parallel[TIn, T1, T2, TStore](
        first: Way[TIn, T1, TStore] | WaypointLike[TIn, T1, TStore],
        second: Way[TIn, T2, TStore] | WaypointLike[TIn, T2, TStore],
        /,
        *,
        name: str | None = None,
    ) -> Way[TIn, tuple[T1, T2], TStore]: ...

    @overload
    @staticmethod
    def parallel[TIn, T1, T2, T3, TStore](
        first: Callable[[TIn, ExecutionContext[TStore]], Coroutine[Any, Any, T1]],
        second: Callable[[TIn, ExecutionContext[TStore]], Coroutine[Any, Any, T2]],
        third: Callable[[TIn, ExecutionContext[TStore]], Coroutine[Any, Any, T3]],
        /,
        *,
        name: str | None = None,
    ) -> Way[TIn, tuple[T1, T2, T3], TStore]: ...

    @overload
    @staticmethod
    def parallel[TIn, T1, T2, T3, TStore](
        first: Way[TIn, T1, TStore] | WaypointLike[TIn, T1, TStore],
        second: Way[TIn, T2, TStore] | WaypointLike[TIn, T2, TStore],
        third: Way[TIn, T3, TStore] | WaypointLike[TIn, T3, TStore],
        /,
        *,
        name: str | None = None,
    ) -> Way[TIn, tuple[T1, T2, T3], TStore]: ...

    @overload
    @staticmethod
    def parallel[TIn, T1, T2, T3, T4, TStore](
        first: Way[TIn, T1, TStore] | WaypointLike[TIn, T1, TStore],
        second: Way[TIn, T2, TStore] | WaypointLike[TIn, T2, TStore],
        third: Way[TIn, T3, TStore] | WaypointLike[TIn, T3, TStore],
        fourth: Way[TIn, T4, TStore] | WaypointLike[TIn, T4, TStore],
        /,
        *,
        name: str | None = None,
    ) -> Way[TIn, tuple[T1, T2, T3, T4], TStore]: ...

    @overload
    @staticmethod
    def parallel[TIn, TStore](
        first: Way[TIn, Any, TStore] | WaypointLike[TIn, Any, TStore],
        second: Way[TIn, Any, TStore] | WaypointLike[TIn, Any, TStore],
        third: Way[TIn, Any, TStore] | WaypointLike[TIn, Any, TStore],
        fourth: Way[TIn, Any, TStore] | WaypointLike[TIn, Any, TStore],
        fifth: Way[TIn, Any, TStore] | WaypointLike[TIn, Any, TStore],
        /,
        *others: Way[TIn, Any, TStore] | WaypointLike[TIn, Any, TStore],
        name: str | None = None,
    ) -> Way[TIn, tuple[Any, ...], TStore]: ...

    @staticmethod
    def parallel(
        first: Way[Any, Any, Any] | WaypointLike[Any, Any, Any],
        second: Way[Any, Any, Any] | WaypointLike[Any, Any, Any],
        /,
        *others: Way[Any, Any, Any] | WaypointLike[Any, Any, Any],
        name: str | None = None,
    ) -> Way[Any, Any, Any]:
        """Execute two or more sub-paths concurrently using structured concurrency.

        All branches receive the same input ``TIn`` and run concurrently inside
        an ``asyncio.TaskGroup`` (with an ``anyio.create_task_group()`` fallback).
        If any branch raises an error or times out, all sibling branches are
        cancelled automatically.

        Args:
            first: First concurrent path.
            second: Second concurrent path.
            *others: Optional additional concurrent paths (3rd, 4th, ...).
            name: Optional name for the parallel fork/join group.

        Returns:
            A ``Way`` producing a tuple of branch results in declaration order.
        """
        coerced = tuple(Way._coerce(step)._root for step in (first, second, *others))
        return Way(
            ParallelNode(
                node_id=next_node_id("par"),
                name=name or "parallel",
                branches=coerced,
            )
        )

    def with_retry(
        self,
        policy: RetryPolicy,
        *,
        name: str | None = None,
    ) -> Way[I, O, S]:
        """Wrap this ``Way`` with a ``RetryPolicy`` (backoff + jitter).

        Args:
            policy: Retry configuration controlling attempts, backoff, and error filter.
            name: Optional label used in retry hooks and traces.

        Returns:
            A new ``Way[I, O, S]`` retrying failures according to ``policy``.
        """
        resolved_name: str = name or str(getattr(self._root, "name", "retry"))
        return Way(
            RetryNode(
                node_id=next_node_id("retry"),
                name=resolved_name,
                inner=self._root,
                policy=policy,
            )
        )

    def with_timeout(
        self,
        timeout_seconds: float,
        *,
        name: str | None = None,
    ) -> Way[I, O, S]:
        """Enforce a wall-clock timeout on this ``Way``.

        Args:
            timeout_seconds: Maximum allowed duration in seconds (must be ``> 0``).
            name: Optional label reported in ``FlowTimeoutError``.

        Returns:
            A new ``Way[I, O, S]`` raising ``FlowTimeoutError`` on expiry.

        Raises:
            FlowDefinitionError: If ``timeout_seconds <= 0``.
        """
        if timeout_seconds <= 0:
            raise FlowDefinitionError("timeout_seconds must be > 0")
        resolved_name: str = name or str(getattr(self._root, "name", "timeout"))
        return Way(
            TimeoutNode(
                node_id=next_node_id("to"),
                name=resolved_name,
                inner=self._root,
                timeout_seconds=timeout_seconds,
            )
        )

    def with_compensation(
        self,
        handler: CompensationHandler[I, O, S],
        *,
        name: str | None = None,
    ) -> Way[I, O, S]:
        """Attach a Saga rollback handler invoked in LIFO order on downstream failure.

        Args:
            handler: Sync or async rollback ``(input_data, output_data, ctx) -> None``.
            name: Optional compensation label recorded in traces and metrics.

        Returns:
            A new ``Way[I, O, S]`` participating in Saga rollback.
        """
        resolved_name: str = name or str(getattr(self._root, "name", "compensation"))
        return Way(
            CompensationNode(
                node_id=next_node_id("saga"),
                name=resolved_name,
                inner=self._root,
                handler=handler,
            )
        )

    def override(
        self,
        target_name: str,
        replacement: WaypointLike[Any, Any, Any],
    ) -> Way[I, O, S]:
        """Return a new ``Way`` with every node named ``target_name`` substituted.

        The original ``Way`` is never mutated. Useful for isolating a single
        branch or stubbing external calls in unit tests.

        Args:
            target_name: Exact name of the waypoint or emission node to replace.
            replacement: Replacement ``Waypoint`` or callable.

        Returns:
            A new ``Way[I, O, S]`` containing the substituted node(s).

        Raises:
            FlowDefinitionError: If no node named ``target_name`` exists in this graph.
        """
        wp = as_waypoint(replacement, name=target_name)
        new_root, replaced = replace_named_node(self._root, target_name, wp)
        if replaced == 0:
            raise FlowDefinitionError(
                f"Cannot override '{target_name}': no matching node found in Way"
            )
        return Way(new_root)

    async def execute(self, input_data: I, context: ExecutionContext[S]) -> O:
        """Execute this ``Way`` asynchronously within ``context``.

        Args:
            input_data: Value entering the root node.
            context: Per-run execution context.

        Returns:
            Final output value of type ``O``.
        """
        result = await _execute_node(self._root, input_data, context)
        return result  # type: ignore[no-any-return]

    def to_graph(self, *, flow_name: str = "anonymous") -> FlowGraph:
        """Export this ``Way`` to a structured ``FlowGraph`` representation.

        Args:
            flow_name: Label assigned to the exported graph.

        Returns:
            Serializable ``FlowGraph`` containing all nodes and edges.
        """
        from nemus.flows.visualizer import flow_to_graph

        return flow_to_graph(self._root, flow_name=flow_name)

    def to_mermaid(self, *, flow_name: str = "anonymous") -> str:
        """Render this ``Way`` as a Mermaid ``flowchart TD`` diagram.

        Args:
            flow_name: Title comment included in the diagram.

        Returns:
            Mermaid flowchart source string.
        """
        from nemus.flows.visualizer import flow_to_mermaid

        return flow_to_mermaid(self._root, flow_name=flow_name)


__all__ = ["ConditionFn", "Way"]

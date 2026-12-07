"""Flow execution engine with Saga rollback, timeouts, hooks, and shutdown.

``FlowEngine`` orchestrates the execution of any ``Flow`` or ``Way`` inside a
freshly instantiated ``ExecutionContext``, combining per-engine and per-call
``ExecutionHooks``, global timeouts, automatic LIFO Saga compensations on
failure, and graceful draining of background ``emit`` side effects.
"""

from __future__ import annotations

import time
from collections.abc import Mapping, Sequence
from typing import Any, TypeVar, overload

import anyio

from nemus.flows.api import validate_model_input
from nemus.flows.builder import EmptyStore, Flow
from nemus.flows.execution import (
    CompensationError,
    ExecutionContext,
    ExecutionOptions,
    FlowExecutionResult,
    FlowTimeoutError,
    SideEffectManager,
    TraceCollectorHooks,
)
from nemus.flows.hooks import BaseExecutionHooks, CompositeHooks, ExecutionHooks
from nemus.flows.way import Way

TIn = TypeVar("TIn")
TOut = TypeVar("TOut")
TStore = TypeVar("TStore")


class FlowEngine:
    """Async-first runtime executing Nemus business flows and raw ``Way`` graphs.

    A single ``FlowEngine`` instance is safe to share across an entire web
    application (e.g. FastAPI lifespan). Every call to ``run`` /
    ``run_with_result`` allocates a fresh ``ExecutionContext`` and store.

    Attributes:
        options: Default ``ExecutionOptions`` applied when not overridden per call.
    """

    def __init__(
        self,
        options: ExecutionOptions | None = None,
        *,
        hooks: Sequence[ExecutionHooks] = (),
    ) -> None:
        self.options = options or ExecutionOptions.defaults()
        self._hooks: tuple[ExecutionHooks, ...] = tuple(hooks)
        self._side_effect_manager = SideEffectManager()

    @property
    def hooks(self) -> tuple[ExecutionHooks, ...]:
        """Return engine-level ``ExecutionHooks`` registered on this engine."""
        return self._hooks

    @property
    def pending_side_effects(self) -> int:
        """Return the count of in-flight background ``emit`` tasks."""
        return self._side_effect_manager.pending_count

    def add_hook(self, hook: ExecutionHooks) -> None:
        """Append an ``ExecutionHooks`` observer to this engine.

        Args:
            hook: Observer implementing ``ExecutionHooks``.
        """
        self._hooks = (*self._hooks, hook)

    def _build_hooks(
        self,
        options: ExecutionOptions,
        extra_hooks: Sequence[ExecutionHooks],
    ) -> ExecutionHooks:
        all_hooks: list[ExecutionHooks] = []
        if options.capture_trace:
            all_hooks.append(TraceCollectorHooks())
        all_hooks.extend(self._hooks)
        all_hooks.extend(extra_hooks)
        if not all_hooks:
            return BaseExecutionHooks()
        if len(all_hooks) == 1:
            return all_hooks[0]
        return CompositeHooks(all_hooks)

    @overload
    async def run_with_result(
        self,
        target: Flow[TIn, TOut, TStore],
        input_data: Any,
        *,
        store: TStore | None = None,
        resources: Mapping[str, Any] | None = None,
        options: ExecutionOptions | None = None,
        hooks: Sequence[ExecutionHooks] = (),
        metadata: dict[str, Any] | None = None,
    ) -> FlowExecutionResult[TOut]: ...

    @overload
    async def run_with_result(
        self,
        target: Way[TIn, TOut, TStore],
        input_data: TIn,
        *,
        store: TStore | None = None,
        resources: Mapping[str, Any] | None = None,
        options: ExecutionOptions | None = None,
        hooks: Sequence[ExecutionHooks] = (),
        metadata: dict[str, Any] | None = None,
    ) -> FlowExecutionResult[TOut]: ...

    async def run_with_result(
        self,
        target: Flow[TIn, TOut, TStore] | Way[TIn, TOut, TStore],
        input_data: Any,
        *,
        store: TStore | None = None,
        resources: Mapping[str, Any] | None = None,
        options: ExecutionOptions | None = None,
        hooks: Sequence[ExecutionHooks] = (),
        metadata: dict[str, Any] | None = None,
    ) -> FlowExecutionResult[TOut]:
        """Execute a ``Flow`` or ``Way`` and return both output and trace metadata.

        Execution algorithm:
        1. Validate ``input_data`` against ``flow.input_model`` (if declared).
        2. Allocate a fresh ``store`` (via ``flow.store_factory()`` unless
           overridden) and build an isolated ``ExecutionContext``.
        3. Invoke ``hooks.on_flow_start`` and execute the IR tree (guarded by
           ``anyio.fail_after(options.timeout_seconds)`` when configured).
        4. On failure, run registered Saga compensations in strict LIFO order
           (if ``options.run_compensations`` is ``True``). If any compensation
           itself fails, raise ``CompensationError`` preserving both root cause
           and compensation failures.
        5. Emit ``on_flow_end`` or ``on_flow_error`` and return
           ``FlowExecutionResult``.

        Args:
            target: ``Flow`` or bare ``Way`` to execute.
            input_data: Input payload (Pydantic model or raw dict for ``Flow``).
            store: Optional pre-built store (required only for bare ``Way`` with
                custom store; defaults to ``flow.store_factory()`` or ``EmptyStore()``).
            resources: Optional per-request resource mapping (e.g. from FastAPI
                ``Depends``).
            options: Optional per-call ``ExecutionOptions`` overriding engine defaults.
            hooks: Optional per-call ``ExecutionHooks`` observers.
            metadata: Optional free-form correlation metadata.

        Returns:
            ``FlowExecutionResult`` containing output, timing, and ``ExecutionTrace``.

        Raises:
            FlowValidationError: If input fails Pydantic validation.
            FlowTimeoutError: If global or node timeout expires.
            CompensationError: If a failure triggers Saga rollback and one or
                more compensations raise exceptions.
            FlowExecutionError: If any node fails during execution.
        """
        effective_options = options or self.options
        active_hooks = self._build_hooks(effective_options, hooks)

        if isinstance(target, Flow):
            flow_name = target.name
            way: Way[Any, TOut, Any] = target.way
            validated_input = validate_model_input(input_data, target.input_model)
            run_store: Any = store if store is not None else target.store_factory()
        else:
            flow_name = "anonymous"
            way = target
            validated_input = input_data
            run_store = store if store is not None else EmptyStore()

        async with ExecutionContext(
            store=run_store,
            options=effective_options,
            flow_name=flow_name,
            resources=resources,
            metadata=metadata,
            hooks=active_hooks,
            side_effect_manager=self._side_effect_manager,
        ) as ctx:
            active_hooks.on_flow_start(
                flow_name, ctx.execution_id, validated_input, ctx
            )
            started = time.perf_counter()
            try:
                if effective_options.timeout_seconds is not None:
                    with anyio.fail_after(effective_options.timeout_seconds):
                        output = await way.execute(validated_input, ctx)
                else:
                    output = await way.execute(validated_input, ctx)
            except TimeoutError as exc:
                timeout_val = effective_options.timeout_seconds or 0.0
                final_err: BaseException = FlowTimeoutError(
                    f"Flow '{flow_name}' timed out after {timeout_val}s",
                    timeout_seconds=timeout_val,
                    node_name=flow_name,
                    cause=exc,
                )
                final_err = await self._finalize_failure(
                    flow_name, final_err, started, ctx, active_hooks
                )
                raise final_err from exc
            except BaseException as exc:
                final_err = await self._finalize_failure(
                    flow_name, exc, started, ctx, active_hooks
                )
                if final_err is not exc:
                    raise final_err from exc
                raise

            duration_ms = (time.perf_counter() - started) * 1000.0
            active_hooks.on_flow_end(
                flow_name, ctx.execution_id, output, duration_ms, ctx
            )
            return FlowExecutionResult(
                flow_name=flow_name,
                execution_id=ctx.execution_id,
                output=output,
                duration_ms=duration_ms,
                trace=ctx.trace,
            )

    async def _finalize_failure(
        self,
        flow_name: str,
        error: BaseException,
        started: float,
        ctx: ExecutionContext[Any],
        active_hooks: ExecutionHooks,
    ) -> BaseException:
        """Run Saga compensations (when enabled) and emit ``on_flow_error``."""
        final_error = error
        if ctx.options.run_compensations:
            with anyio.CancelScope(shield=True):
                comp_failures = await ctx.run_compensations()
            if comp_failures:
                final_error = CompensationError(
                    f"Flow '{flow_name}' failed and {len(comp_failures)} "
                    f"compensation(s) raised errors",
                    cause=error,
                    compensation_errors=comp_failures,
                    node_name=getattr(error, "node_name", flow_name),
                )
        duration_ms = (time.perf_counter() - started) * 1000.0
        active_hooks.on_flow_error(
            flow_name, ctx.execution_id, final_error, duration_ms, ctx
        )
        return final_error

    @overload
    async def run(
        self,
        target: Flow[TIn, TOut, TStore],
        input_data: Any,
        *,
        store: TStore | None = None,
        resources: Mapping[str, Any] | None = None,
        options: ExecutionOptions | None = None,
        hooks: Sequence[ExecutionHooks] = (),
        metadata: dict[str, Any] | None = None,
    ) -> TOut: ...

    @overload
    async def run(
        self,
        target: Way[TIn, TOut, TStore],
        input_data: TIn,
        *,
        store: TStore | None = None,
        resources: Mapping[str, Any] | None = None,
        options: ExecutionOptions | None = None,
        hooks: Sequence[ExecutionHooks] = (),
        metadata: dict[str, Any] | None = None,
    ) -> TOut: ...

    async def run(
        self,
        target: Flow[TIn, TOut, TStore] | Way[TIn, TOut, TStore],
        input_data: Any,
        *,
        store: TStore | None = None,
        resources: Mapping[str, Any] | None = None,
        options: ExecutionOptions | None = None,
        hooks: Sequence[ExecutionHooks] = (),
        metadata: dict[str, Any] | None = None,
    ) -> TOut:
        """Execute a ``Flow`` or ``Way`` asynchronously and return its output.

        Args:
            target: ``Flow`` or ``Way`` to execute.
            input_data: Input payload.
            store: Optional store override.
            resources: Optional per-request resources mapping.
            options: Optional per-call ``ExecutionOptions``.
            hooks: Optional per-call ``ExecutionHooks``.
            metadata: Optional correlation metadata.

        Returns:
            Final output value ``TOut``.
        """
        result = await self.run_with_result(
            target,
            input_data,
            store=store,
            resources=resources,
            options=options,
            hooks=hooks,
            metadata=metadata,
        )
        return result.output

    def run_sync(
        self,
        target: Flow[TIn, TOut, TStore] | Way[TIn, TOut, TStore],
        input_data: Any,
        *,
        store: TStore | None = None,
        resources: Mapping[str, Any] | None = None,
        options: ExecutionOptions | None = None,
        hooks: Sequence[ExecutionHooks] = (),
        metadata: dict[str, Any] | None = None,
    ) -> TOut:
        """Synchronously execute a ``Flow`` or ``Way`` via ``anyio.run``.

        Intended for CLI tools, scripts, and synchronous callers outside an
        active event loop. Drains any scheduled background side effects before
        closing the temporary event loop so no tasks are orphaned.

        Args:
            target: ``Flow`` or ``Way`` to execute.
            input_data: Input payload.
            store: Optional store override.
            resources: Optional per-request resources mapping.
            options: Optional per-call ``ExecutionOptions``.
            hooks: Optional per-call ``ExecutionHooks``.
            metadata: Optional correlation metadata.

        Returns:
            Final output value ``TOut``.
        """

        async def _runner() -> TOut:
            try:
                return await self.run(
                    target,
                    input_data,
                    store=store,
                    resources=resources,
                    options=options,
                    hooks=hooks,
                    metadata=metadata,
                )
            finally:
                await self.drain_side_effects()

        return anyio.run(_runner)

    async def drain_side_effects(self) -> None:
        """Await all background ``emit`` side effects currently in flight."""
        await self._side_effect_manager.drain()

    async def aclose(self) -> None:
        """Gracefully shut down the engine, draining all background side effects."""
        await self.drain_side_effects()

    async def __aenter__(self) -> FlowEngine:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: Any,
    ) -> None:
        await self.aclose()


__all__ = ["FlowEngine"]

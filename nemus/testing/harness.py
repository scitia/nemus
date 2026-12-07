"""Developer-experience testing harness for Nemus business flows.

``FlowTestHarness`` lets engineers test complex process graphs in isolation by
overriding individual nested waypoints (without mutating the original ``Flow``),
injecting fake per-request ``resources``, and asserting directly on execution
outcomes, branches taken, retries, Saga compensations, and side-effect errors.
"""

from __future__ import annotations

import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from nemus.flows.api import WaypointLike
from nemus.flows.builder import Flow
from nemus.flows.engine import FlowEngine
from nemus.flows.execution import (
    ExecutionContext,
    ExecutionOptions,
    ExecutionTrace,
    TraceEvent,
)
from nemus.flows.hooks import BaseExecutionHooks, ExecutionHooks


class _CaptureContextHook(BaseExecutionHooks):
    """Internal hook capturing the ``ExecutionTrace`` even when a flow raises."""

    def __init__(self) -> None:
        self.trace: ExecutionTrace | None = None

    def on_flow_start(
        self,
        flow_name: str,
        execution_id: str,
        input_data: Any,
        context: ExecutionContext[Any],
    ) -> None:
        self.trace = context.trace


@dataclass(frozen=True, slots=True)
class HarnessRun[O]:
    """Captured result and trace from a single ``FlowTestHarness.run()`` call.

    Attributes:
        flow_name: Name of the executed flow.
        output: Flow output on success, or ``None`` if an exception was raised.
        error: Exception raised by the flow, or ``None`` on success.
        trace: Complete ``ExecutionTrace`` captured during the run (available on
            both success and failure).
        duration_ms: Elapsed wall-clock duration in milliseconds.
    """

    flow_name: str
    output: O | None
    error: BaseException | None
    trace: ExecutionTrace
    duration_ms: float

    @property
    def succeeded(self) -> bool:
        """Return ``True`` if the run finished without raising an exception."""
        return self.error is None

    def assert_succeeded(self) -> O:
        """Assert the flow succeeded and return its typed output ``O``.

        Returns:
            Flow output ``O``.

        Raises:
            AssertionError: If the flow raised an exception.
        """
        if self.error is not None:
            raise AssertionError(
                f"Expected flow '{self.flow_name}' to succeed, "
                f"but it failed with {type(self.error).__name__}: {self.error}"
            )
        return self.output  # type: ignore[return-value]

    def assert_failed(
        self, expected_error: type[BaseException] = Exception
    ) -> BaseException:
        """Assert the flow failed with an instance of ``expected_error``.

        Args:
            expected_error: Expected exception class.

        Returns:
            The captured exception instance.

        Raises:
            AssertionError: If the flow succeeded or raised a different type.
        """
        if self.error is None:
            raise AssertionError(
                f"Expected flow '{self.flow_name}' to fail with "
                f"{expected_error.__name__}, but it succeeded with {self.output!r}"
            )
        if not isinstance(self.error, expected_error):
            raise AssertionError(
                f"Expected {expected_error.__name__}, "
                f"got {type(self.error).__name__}: {self.error}"
            )
        return self.error

    def assert_node_executed(self, node_name: str) -> None:
        """Assert that a node named ``node_name`` completed with status ``ok``.

        Args:
            node_name: Waypoint or node name.

        Raises:
            AssertionError: If ``node_name`` did not complete successfully.
        """
        executed = self.trace.executed_nodes()
        if node_name not in executed:
            raise AssertionError(
                f"Expected node '{node_name}' to execute; executed nodes: {executed}"
            )

    def assert_node_not_executed(self, node_name: str) -> None:
        """Assert that no node named ``node_name`` completed during this run.

        Args:
            node_name: Waypoint or node name expected to be skipped.

        Raises:
            AssertionError: If ``node_name`` executed.
        """
        executed = self.trace.executed_nodes()
        if node_name in executed:
            raise AssertionError(
                f"Expected node '{node_name}' NOT to execute, "
                f"but it was present in: {executed}"
            )

    def assert_branch_taken(self, branch_name: str, expected: str) -> None:
        """Assert which path (``"positive"`` or ``"negative"``) a branch chose.

        Args:
            branch_name: Name of the ``when`` decision node.
            expected: Expected branch label (``"positive"`` or ``"negative"``).

        Raises:
            AssertionError: If the branch was not evaluated or chose the other side.
        """
        matches = [
            e
            for e in self.trace.events
            if e.node_kind == "branch" and e.node_name == branch_name
        ]
        if not matches:
            raise AssertionError(
                f"Branch '{branch_name}' was not recorded in execution trace"
            )
        actual = matches[-1].extra.get("branch")
        if actual != expected:
            raise AssertionError(
                f"Branch '{branch_name}' took '{actual}', expected '{expected}'"
            )

    def assert_compensated(self, node_name: str) -> None:
        """Assert that ``node_name`` was successfully compensated by Saga rollback.

        Args:
            node_name: Name of the compensated node.

        Raises:
            AssertionError: If ``node_name`` was not compensated.
        """
        compensated = self.trace.compensated_nodes()
        if node_name not in compensated:
            raise AssertionError(
                f"Expected node '{node_name}' to be compensated; "
                f"compensated nodes: {compensated}"
            )

    def assert_retried(self, node_name: str, *, min_attempts: int = 1) -> None:
        """Assert that ``node_name`` triggered at least ``min_attempts`` retries.

        Args:
            node_name: Name of the retried node.
            min_attempts: Minimum number of retry events expected.

        Raises:
            AssertionError: If fewer retries occurred.
        """
        retries = [
            e
            for e in self.trace.events
            if e.status == "retry" and e.node_name == node_name
        ]
        if len(retries) < min_attempts:
            raise AssertionError(
                f"Expected at least {min_attempts} retries for '{node_name}', "
                f"observed {len(retries)}"
            )

    def assert_no_side_effect_errors(self) -> None:
        """Assert that all ``emit`` side effects completed without raising errors.

        Raises:
            AssertionError: If one or more side effects recorded errors.
        """
        errors: list[TraceEvent] = self.trace.side_effect_errors()
        if errors:
            serialized = [e.to_dict() for e in errors]
            raise AssertionError(
                f"Expected no side-effect errors, observed: {serialized}"
            )


class FlowTestHarness[I, O, S]:
    """Fluent test runner for executing and asserting on a ``Flow`` in isolation.

    Always enables ``capture_trace=True`` and awaits side effects by default
    (unless explicitly overridden via ``with_options``) so test assertions are
    deterministic and race-free.

    Example:
        ```python
        harness = (
            FlowTestHarness(checkout_flow)
            .override("assess_fraud_risk", fake_high_risk)
            .with_resources({"repo": in_memory_repo})
        )
        run = await harness.run(sample_request)
        run.assert_succeeded()
        run.assert_node_executed("flag_manual_review")
        ```
    """

    def __init__(
        self,
        flow: Flow[I, O, S],
        *,
        options: ExecutionOptions | None = None,
        resources: Mapping[str, Any] | None = None,
        hooks: Sequence[ExecutionHooks] = (),
    ) -> None:
        self._flow = flow
        self._options = options or ExecutionOptions(
            wait_for_side_effects=True,
            capture_trace=True,
        )
        self._resources: dict[str, Any] = dict(resources) if resources else {}
        self._hooks: list[ExecutionHooks] = list(hooks)

    @property
    def flow(self) -> Flow[I, O, S]:
        """Return the (possibly overridden) ``Flow`` managed by this harness."""
        return self._flow

    def override(
        self,
        target_name: str,
        replacement: WaypointLike[Any, Any, Any],
    ) -> FlowTestHarness[I, O, S]:
        """Return a new harness with ``target_name`` replaced by ``replacement``.

        Args:
            target_name: Name of the waypoint or emission node to substitute.
            replacement: Replacement ``Waypoint`` or callable.

        Returns:
            New ``FlowTestHarness`` wrapping the overridden flow copy.
        """
        return FlowTestHarness(
            self._flow.override(target_name, replacement),
            options=self._options,
            resources=self._resources,
            hooks=self._hooks,
        )

    def with_resources(self, resources: Mapping[str, Any]) -> FlowTestHarness[I, O, S]:
        """Return a new harness with additional per-request ``resources`` merged in.

        Args:
            resources: Mapping of resource keys to fake/test instances.

        Returns:
            New ``FlowTestHarness`` with merged resources.
        """
        merged = {**self._resources, **resources}
        return FlowTestHarness(
            self._flow,
            options=self._options,
            resources=merged,
            hooks=self._hooks,
        )

    def with_options(self, options: ExecutionOptions) -> FlowTestHarness[I, O, S]:
        """Return a new harness using custom ``ExecutionOptions``."""
        return FlowTestHarness(
            self._flow,
            options=options,
            resources=self._resources,
            hooks=self._hooks,
        )

    def with_timeout(self, timeout_seconds: float | None) -> FlowTestHarness[I, O, S]:
        """Return a new harness with a custom flow-level timeout.

        Preserves existing ``wait_for_side_effects`` and ``capture_trace`` flags.

        Args:
            timeout_seconds: Flow-level timeout in seconds, or ``None`` to disable.

        Returns:
            New ``FlowTestHarness`` configured with ``timeout_seconds``.
        """
        return self.with_options(
            ExecutionOptions(
                wait_for_side_effects=self._options.wait_for_side_effects,
                timeout_seconds=timeout_seconds,
                capture_trace=self._options.capture_trace,
            )
        )

    def with_hooks(self, *hooks: ExecutionHooks) -> FlowTestHarness[I, O, S]:
        """Return a new harness with additional ``ExecutionHooks`` attached."""
        return FlowTestHarness(
            self._flow,
            options=self._options,
            resources=self._resources,
            hooks=[*self._hooks, *hooks],
        )

    async def run(
        self,
        input_data: Any,
        *,
        store: S | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> HarnessRun[O]:
        """Execute the harnessed flow and return a ``HarnessRun[O]`` assertion object.

        Never raises the flow's runtime error directly; instead captures it on
        ``HarnessRun.error`` alongside the full ``ExecutionTrace`` so failure
        and Saga rollback paths can be asserted ergonomically.

        Args:
            input_data: Flow input payload.
            store: Optional explicit store instance.
            metadata: Optional correlation metadata.

        Returns:
            ``HarnessRun[O]`` containing output or error plus full trace.
        """
        capture = _CaptureContextHook()
        engine = FlowEngine(self._options, hooks=(*self._hooks, capture))
        started = time.perf_counter()
        try:
            res = await engine.run_with_result(
                self._flow,
                input_data,
                store=store,
                resources=self._resources,
                metadata=metadata,
            )
            await engine.aclose()
            return HarnessRun(
                flow_name=self._flow.name,
                output=res.output,
                error=None,
                trace=res.trace,
                duration_ms=res.duration_ms,
            )
        except BaseException as exc:
            await engine.aclose()
            duration_ms = (time.perf_counter() - started) * 1000.0
            trace = capture.trace or ExecutionTrace(
                flow_name=self._flow.name,
                execution_id="failed",
            )
            return HarnessRun(
                flow_name=self._flow.name,
                output=None,
                error=exc,
                trace=trace,
                duration_ms=duration_ms,
            )


__all__ = [
    "FlowTestHarness",
    "HarnessRun",
]

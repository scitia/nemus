"""Flow definitions, fluent ``FlowBuilder``, and ``FlowRegistry`` (Process Forest).

A ``Flow[I, O, S]`` binds an immutable ``Way[I, O, S]`` graph to a per-run
``store_factory`` and optional Pydantic input/output models. Multiple flows
registered in a ``FlowRegistry`` form a **Process Forest** capable of
introspecting shared waypoints across the entire application.
"""

from __future__ import annotations

from collections.abc import Callable, Coroutine
from typing import Any, TypeVar, overload

from pydantic import BaseModel

from nemus.flows.api import (
    CompensationHandler,
    EmissionPoint,
    SideEffect,
    WaypointLike,
)
from nemus.flows.execution import FlowDefinitionError, FlowNotFoundError
from nemus.flows.policies import RetryPolicy
from nemus.flows.validation import validate_flow_definition
from nemus.flows.visualizer import (
    FlowGraph,
    ProcessForestGraph,
    forest_to_graph,
    forest_to_mermaid,
)
from nemus.flows.way import ConditionFn, Way

N = TypeVar("N")
T1 = TypeVar("T1")
T2 = TypeVar("T2")
T3 = TypeVar("T3")
T4 = TypeVar("T4")
TModel = TypeVar("TModel", bound=BaseModel)


class EmptyStore:
    """Default empty store class for stateless flows that do not need a store."""


class Flow[I, O, S]:
    """Immutable, executable business flow definition.

    Unlike naive single-instance wrappers, ``Flow`` stores a ``store_factory``
    callable rather than a shared mutable store instance. ``FlowEngine`` calls
    ``store_factory()`` on every execution so concurrent runs are completely
    isolated.

    Attributes:
        name: Unique business flow identifier.
        description: Human-readable summary of what this process accomplishes.
        way: Underlying immutable ``Way[I, O, S]`` graph.
        store_factory: Zero-argument factory creating a fresh store per run.
        input_model: Optional Pydantic ``BaseModel`` class for input validation
            and JSON Schema generation.
        output_model: Optional Pydantic ``BaseModel`` class for response typing.
        tags: Grouping tags for documentation and OpenAPI.
    """

    def __init__(
        self,
        *,
        name: str,
        way: Way[I, O, S],
        store_factory: Callable[[], S],
        description: str = "",
        input_model: type[BaseModel] | None = None,
        output_model: type[BaseModel] | None = None,
        tags: tuple[str, ...] = (),
        validate: bool = True,
    ) -> None:
        if validate:
            validate_flow_definition(
                name=name,
                root=way.root,
                input_model=input_model,
                output_model=output_model,
            )
        self.name = name
        self.description = description
        self.way = way
        self.store_factory = store_factory
        self.input_model = input_model
        self.output_model = output_model
        self.tags = tuple(tags)

    @overload
    @classmethod
    def builder(
        cls,
        *,
        name: str,
        description: str = "",
        input_model: type[TModel],
        output_model: type[BaseModel] | None = None,
        tags: tuple[str, ...] = (),
    ) -> TypedFlowBuilder[TModel]: ...

    @overload
    @classmethod
    def builder(
        cls,
        *,
        name: str,
        description: str = "",
        input_model: None = None,
        output_model: type[BaseModel] | None = None,
        tags: tuple[str, ...] = (),
    ) -> FlowBuilder: ...

    @classmethod
    def builder(
        cls,
        *,
        name: str,
        description: str = "",
        input_model: type[BaseModel] | None = None,
        output_model: type[BaseModel] | None = None,
        tags: tuple[str, ...] = (),
    ) -> FlowBuilder | TypedFlowBuilder[Any]:
        """Create a fluent ``FlowBuilder`` for assembling a ``Flow``.

        When ``input_model`` is provided, the returned builder narrows the
        flow's static input type ``I`` to ``input_model`` even when the first
        waypoint accepts a broader union or base type across multiple flows.

        Args:
            name: Unique flow identifier.
            description: Human-readable flow description.
            input_model: Optional Pydantic model class validating flow inputs.
            output_model: Optional Pydantic model class typing flow outputs.
            tags: Optional grouping tags.

        Returns:
            A ``FlowBuilder`` (or ``TypedFlowBuilder``) ready for ``.start(...)``.
        """
        if input_model is not None:
            return TypedFlowBuilder(
                name=name,
                description=description,
                input_model=input_model,
                output_model=output_model,
                tags=tags,
            )
        return FlowBuilder(
            name=name,
            description=description,
            input_model=None,
            output_model=output_model,
            tags=tags,
        )

    def override(
        self,
        target_name: str,
        replacement: WaypointLike[Any, Any, Any],
    ) -> Flow[I, O, S]:
        """Return a new ``Flow`` with node ``target_name`` replaced by ``replacement``.

        The original ``Flow`` remains unmodified. Validation is skipped on the
        overridden copy so lightweight untyped test stubs can be injected freely.

        Args:
            target_name: Name of the waypoint or emission point to substitute.
            replacement: Replacement ``Waypoint`` or callable.

        Returns:
            A new ``Flow[I, O, S]`` containing the overridden graph.

        Raises:
            FlowDefinitionError: If ``target_name`` does not exist in this flow.
        """
        new_way = self.way.override(target_name, replacement)
        return Flow(
            name=self.name,
            way=new_way,
            store_factory=self.store_factory,
            description=self.description,
            input_model=self.input_model,
            output_model=self.output_model,
            tags=self.tags,
            validate=False,
        )

    def input_json_schema(self) -> dict[str, Any]:
        """Generate a JSON Schema dictionary for this flow's input model.

        Returns:
            Pydantic v2 JSON Schema if ``input_model`` is set, otherwise an open
            object schema.
        """
        if self.input_model is not None:
            return self.input_model.model_json_schema()
        return {"type": "object"}

    def to_graph(self) -> FlowGraph:
        """Export this flow's IR tree as a ``FlowGraph``."""
        return self.way.to_graph(flow_name=self.name)

    def to_mermaid(self) -> str:
        """Render this flow as a Mermaid ``flowchart TD`` diagram."""
        return self.way.to_mermaid(flow_name=self.name)


class _BaseFlowBuilder:
    """Shared state for fluent ``FlowBuilder`` and ``TypedFlowBuilder``."""

    def __init__(
        self,
        *,
        name: str,
        description: str = "",
        input_model: type[BaseModel] | None = None,
        output_model: type[BaseModel] | None = None,
        tags: tuple[str, ...] = (),
    ) -> None:
        self._name = name
        self._description = description
        self._input_model = input_model
        self._output_model = output_model
        self._tags = tags

    def _build_start(
        self,
        first_step: Any,
        store_factory: Callable[[], Any],
    ) -> FlowPathBuilder[Any, Any, Any]:
        way = (
            first_step if isinstance(first_step, Way) else Way.from_waypoint(first_step)
        )
        return FlowPathBuilder(
            name=self._name,
            description=self._description,
            input_model=self._input_model,
            output_model=self._output_model,
            tags=self._tags,
            current=way,
            store_factory=store_factory,
        )


class FlowBuilder(_BaseFlowBuilder):
    """Entry point of the fluent builder API for defining a ``Flow``."""

    @overload
    def start[TIn, TOut, TStore](
        self,
        first_step: Callable[[TIn, Any], Coroutine[Any, Any, TOut]],
        store_factory: Callable[[], TStore],
    ) -> FlowPathBuilder[TIn, TOut, TStore]: ...

    @overload
    def start[TIn, TOut, TStore](
        self,
        first_step: Way[TIn, TOut, Any] | WaypointLike[TIn, TOut, Any],
        store_factory: Callable[[], TStore],
    ) -> FlowPathBuilder[TIn, TOut, TStore]: ...

    def start[TIn, TOut, TStore](
        self,
        first_step: Any,
        store_factory: Callable[[], TStore],
    ) -> FlowPathBuilder[TIn, TOut, TStore]:
        """Begin constructing a flow from its entry waypoint or sub-way.

        The flow's store type ``TStore`` is always inferred from
        ``store_factory`` so shared entry waypoints accepting
        ``ExecutionContext[Any]`` preserve the concrete store type.

        Args:
            first_step: Initial ``Waypoint``, callable, or ``Way``.
            store_factory: Factory invoked per run to create an isolated store.

        Returns:
            A typed ``FlowPathBuilder[TIn, TOut, TStore]`` supporting fluent chaining.
        """
        return self._build_start(first_step, store_factory)


class TypedFlowBuilder[TInModel: BaseModel](_BaseFlowBuilder):
    """``FlowBuilder`` narrowed to a concrete Pydantic ``input_model`` type."""

    @overload
    def start[TOut, TStore](
        self,
        first_step: Callable[[Any, Any], Coroutine[Any, Any, TOut]],
        store_factory: Callable[[], TStore],
    ) -> FlowPathBuilder[TInModel, TOut, TStore]: ...

    @overload
    def start[TOut, TStore](
        self,
        first_step: Way[Any, TOut, Any] | WaypointLike[Any, TOut, Any],
        store_factory: Callable[[], TStore],
    ) -> FlowPathBuilder[TInModel, TOut, TStore]: ...

    def start[TOut, TStore](
        self,
        first_step: Any,
        store_factory: Callable[[], TStore],
    ) -> FlowPathBuilder[TInModel, TOut, TStore]:
        """Begin constructing a flow whose input type is locked to ``TInModel``."""
        return self._build_start(first_step, store_factory)


class FlowPathBuilder[I, O, S]:
    """Fluent typed path builder produced by ``FlowBuilder.start()``."""

    def __init__(
        self,
        *,
        name: str,
        description: str,
        input_model: type[BaseModel] | None,
        output_model: type[BaseModel] | None,
        tags: tuple[str, ...],
        current: Way[I, O, S],
        store_factory: Callable[[], S],
    ) -> None:
        self._name = name
        self._description = description
        self._input_model = input_model
        self._output_model = output_model
        self._tags = tags
        self._current = current
        self._store_factory = store_factory

    def _next(self, way: Way[I, N, S]) -> FlowPathBuilder[I, N, S]:
        return FlowPathBuilder(
            name=self._name,
            description=self._description,
            input_model=self._input_model,
            output_model=self._output_model,
            tags=self._tags,
            current=way,
            store_factory=self._store_factory,
        )

    def then(
        self, next_step: Way[O, N, S] | WaypointLike[O, N, S]
    ) -> FlowPathBuilder[I, N, S]:
        """Append a sequential step receiving ``O`` and returning ``N``."""
        return self._next(self._current.then(next_step))

    @overload
    def parallel(
        self,
        first: Way[O, T1, S] | WaypointLike[O, T1, S],
        second: Way[O, T2, S] | WaypointLike[O, T2, S],
        /,
        *,
        name: str | None = None,
    ) -> FlowPathBuilder[I, tuple[T1, T2], S]: ...

    @overload
    def parallel(
        self,
        first: Way[O, T1, S] | WaypointLike[O, T1, S],
        second: Way[O, T2, S] | WaypointLike[O, T2, S],
        third: Way[O, T3, S] | WaypointLike[O, T3, S],
        /,
        *,
        name: str | None = None,
    ) -> FlowPathBuilder[I, tuple[T1, T2, T3], S]: ...

    @overload
    def parallel(
        self,
        first: Way[O, T1, S] | WaypointLike[O, T1, S],
        second: Way[O, T2, S] | WaypointLike[O, T2, S],
        third: Way[O, T3, S] | WaypointLike[O, T3, S],
        fourth: Way[O, T4, S] | WaypointLike[O, T4, S],
        /,
        *,
        name: str | None = None,
    ) -> FlowPathBuilder[I, tuple[T1, T2, T3, T4], S]: ...

    @overload
    def parallel(
        self,
        first: Way[O, Any, S] | WaypointLike[O, Any, S],
        second: Way[O, Any, S] | WaypointLike[O, Any, S],
        third: Way[O, Any, S] | WaypointLike[O, Any, S],
        fourth: Way[O, Any, S] | WaypointLike[O, Any, S],
        fifth: Way[O, Any, S] | WaypointLike[O, Any, S],
        /,
        *others: Way[O, Any, S] | WaypointLike[O, Any, S],
        name: str | None = None,
    ) -> FlowPathBuilder[I, tuple[Any, ...], S]: ...

    def parallel(
        self,
        first: Way[O, Any, S] | WaypointLike[O, Any, S],
        second: Way[O, Any, S] | WaypointLike[O, Any, S],
        /,
        *others: Way[O, Any, S] | WaypointLike[O, Any, S],
        name: str | None = None,
    ) -> FlowPathBuilder[I, Any, S]:
        """Fan out ``O`` into two or more concurrent branches returning a tuple."""
        parallel_way: Way[O, Any, S] = Way.parallel(first, second, *others, name=name)
        return self._next(self._current.then(parallel_way))

    @overload
    def when(
        self,
        condition: ConditionFn[O, S],
        positive: Way[O, N, S] | WaypointLike[O, N, S],
        negative: Way[O, N, S] | WaypointLike[O, N, S],
        *,
        name: str | None = None,
    ) -> FlowPathBuilder[I, N, S]: ...

    @overload
    def when(
        self,
        condition: ConditionFn[O, S],
        positive: Way[O, O, S] | WaypointLike[O, O, S],
        negative: None = None,
        *,
        name: str | None = None,
    ) -> FlowPathBuilder[I, O, S]: ...

    def when(
        self,
        condition: ConditionFn[O, S],
        positive: Way[O, Any, S] | WaypointLike[O, Any, S],
        negative: Way[O, Any, S] | WaypointLike[O, Any, S] | None = None,
        *,
        name: str | None = None,
    ) -> FlowPathBuilder[I, Any, S]:
        """Branch on ``O`` into ``positive`` or optional ``negative`` (pass-through)."""
        branch_way: Way[O, Any, S] = (
            Way.when(condition, positive, name=name)
            if negative is None
            else Way.when(condition, positive, negative, name=name)
        )
        return self._next(self._current.then(branch_way))

    def emit(
        self,
        effect: SideEffect[O, S] | EmissionPoint[O, S],
        *,
        name: str | None = None,
    ) -> FlowPathBuilder[I, O, S]:
        """Attach a side-effect handler observing ``O``."""
        return self._next(self._current.emit(effect, name=name))

    def with_retry(
        self, policy: RetryPolicy, *, name: str | None = None
    ) -> FlowPathBuilder[I, O, S]:
        """Wrap the current path with a ``RetryPolicy``."""
        return self._next(self._current.with_retry(policy, name=name))

    def with_timeout(
        self, timeout_seconds: float, *, name: str | None = None
    ) -> FlowPathBuilder[I, O, S]:
        """Wrap the current path with a wall-clock timeout."""
        return self._next(self._current.with_timeout(timeout_seconds, name=name))

    def with_compensation(
        self, handler: CompensationHandler[I, O, S], *, name: str | None = None
    ) -> FlowPathBuilder[I, O, S]:
        """Attach a Saga rollback handler for the current path."""
        return self._next(self._current.with_compensation(handler, name=name))

    def build(self) -> Flow[I, O, S]:
        """Finalize and validate the assembled ``Flow``.

        Returns:
            Validated, immutable ``Flow[I, O, S]``.

        Raises:
            FlowDefinitionError: If fail-fast validation fails.
        """
        return Flow(
            name=self._name,
            way=self._current,
            store_factory=self._store_factory,
            description=self._description,
            input_model=self._input_model,
            output_model=self._output_model,
            tags=self._tags,
            validate=True,
        )


class FlowRegistry:
    """Central Process Forest holding all registered ``Flow`` definitions.

    Enforces unique flow names, supports lookup and listing, and provides
    forest-level introspection (detecting waypoints shared across flows and
    rendering a unified Mermaid forest diagram).
    """

    def __init__(self) -> None:
        self._flows: dict[str, Flow[Any, Any, Any]] = {}

    def register(self, flow: Flow[Any, Any, Any]) -> Flow[Any, Any, Any]:
        """Register a validated ``Flow`` in this Process Forest.

        Args:
            flow: Flow definition to register.

        Returns:
            The registered ``Flow`` instance.

        Raises:
            FlowDefinitionError: If a flow with the same name is already
                registered or fails validation.
        """
        if flow.name in self._flows:
            raise FlowDefinitionError(
                f"Flow '{flow.name}' is already registered in this FlowRegistry"
            )
        validate_flow_definition(
            name=flow.name,
            root=flow.way.root,
            input_model=flow.input_model,
            output_model=flow.output_model,
        )
        self._flows[flow.name] = flow
        return flow

    def get(self, name: str) -> Flow[Any, Any, Any]:
        """Retrieve a registered flow by name.

        Args:
            name: Flow identifier.

        Returns:
            Matching ``Flow`` instance.

        Raises:
            FlowNotFoundError: If no flow with ``name`` is registered.
        """
        try:
            return self._flows[name]
        except KeyError as exc:
            raise FlowNotFoundError(f"Flow '{name}' is not registered") from exc

    def list_flows(self) -> list[Flow[Any, Any, Any]]:
        """Return all registered flows in registration order."""
        return list(self._flows.values())

    def __contains__(self, name: str) -> bool:
        return name in self._flows

    def __len__(self) -> int:
        return len(self._flows)

    def shared_waypoints(self) -> dict[str, list[str]]:
        """Return waypoints and emission points reused across 2+ flows.

        Returns:
            Mapping of ``waypoint_name -> [flow_name, ...]``.
        """
        return forest_to_graph(self).shared_waypoints

    def to_forest_graph(self) -> ProcessForestGraph:
        """Build a ``ProcessForestGraph`` spanning all registered flows."""
        return forest_to_graph(self)

    def to_forest_mermaid(self) -> str:
        """Render the complete Process Forest as a Mermaid ``flowchart LR``."""
        return forest_to_mermaid(self)


__all__ = [
    "EmptyStore",
    "Flow",
    "FlowBuilder",
    "FlowPathBuilder",
    "FlowRegistry",
    "TypedFlowBuilder",
]

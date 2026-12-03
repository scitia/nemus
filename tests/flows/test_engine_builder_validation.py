"""Tests for FlowBuilder, FlowRegistry, Pydantic validation, resources, and run_sync."""

from __future__ import annotations

import pytest
from pydantic import BaseModel, Field

from nemus import (
    EmptyStore,
    ExecutionContext,
    ExecutionOptions,
    Flow,
    FlowDefinitionError,
    FlowEngine,
    FlowExecutionError,
    FlowNotFoundError,
    FlowRegistry,
    FlowValidationError,
    WaypointContractType,
    business_flow,
    datapoint_contract,
    get_flow_metadata,
    get_waypoint_metadata,
    waypoint,
)


class CalcInput(BaseModel):
    value: int = Field(gt=0)


class CalcOutput(BaseModel):
    doubled: int


def test_fail_fast_validation_catches_invalid_definitions() -> None:
    @waypoint(name="to_str")
    def to_str(x: int, ctx: ExecutionContext[EmptyStore]) -> str:
        return str(x)

    @waypoint(name="expects_int")
    def expects_int(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        return x + 1

    # Incompatible static types: str -> int
    with pytest.raises(FlowDefinitionError, match="Incompatible types"):
        (
            Flow.builder(name="bad_types")
            .start(to_str, EmptyStore)
            .then(expects_int)  # type: ignore[arg-type]
            .build()
        )

    # Empty flow name
    with pytest.raises(FlowDefinitionError, match="empty"):
        Flow.builder(name="   ").start(expects_int, EmptyStore).build()

    # Duplicate registration in FlowRegistry
    valid_flow = Flow.builder(name="dup_flow").start(expects_int, EmptyStore).build()
    registry = FlowRegistry()
    registry.register(valid_flow)
    with pytest.raises(FlowDefinitionError, match="already registered"):
        registry.register(valid_flow)

    with pytest.raises(FlowNotFoundError):
        registry.get("nonexistent")

    assert "dup_flow" in registry
    assert len(registry) == 1


@pytest.mark.asyncio
async def test_pydantic_input_coercion_and_validation_error() -> None:
    @waypoint(name="double_it")
    async def double_it(
        req: CalcInput, ctx: ExecutionContext[EmptyStore]
    ) -> CalcOutput:
        return CalcOutput(doubled=req.value * 2)

    flow = (
        Flow.builder(
            name="calc_flow",
            description="Double positive integers",
            input_model=CalcInput,
            output_model=CalcOutput,
        )
        .start(double_it, EmptyStore)
        .build()
    )
    assert "properties" in flow.input_json_schema()

    engine = FlowEngine()
    # Accepts raw dict and coerces to CalcInput
    out = await engine.run(flow, {"value": 21})
    assert out == CalcOutput(doubled=42)

    # Rejects invalid payload with FlowValidationError
    with pytest.raises(FlowValidationError) as exc_info:
        await engine.run(flow, {"value": -5})
    assert len(exc_info.value.errors) == 1


@pytest.mark.asyncio
async def test_execution_context_resources_and_type_checking() -> None:
    @waypoint(name="use_resource")
    async def use_resource(x: str, ctx: ExecutionContext[EmptyStore]) -> str:
        prefix = ctx.get_resource("prefix", str)
        return f"{prefix}:{x}"

    flow = Flow.builder(name="res_flow").start(use_resource, EmptyStore).build()
    engine = FlowEngine()

    assert await engine.run(flow, "ok", resources={"prefix": "APP"}) == "APP:ok"

    with pytest.raises(FlowExecutionError, match="missing"):
        await engine.run(flow, "ok")

    with pytest.raises(FlowExecutionError, match="expected type str"):
        await engine.run(flow, "ok", resources={"prefix": 123})


def test_run_sync_and_contracts_metadata() -> None:
    @datapoint_contract(
        name="dp_step",
        contract_type=WaypointContractType.POLICY,
        description="Checks policy",
    )
    def dp_step(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        return x + 10

    @business_flow(name="sync_flow", description="Sync test", tags=("sync",))
    def make_flow() -> Flow[int, int, EmptyStore]:
        return Flow.builder(name="sync_flow").start(dp_step, EmptyStore).build()

    wp_meta = get_waypoint_metadata(dp_step)
    assert wp_meta is not None
    assert wp_meta.is_datapoint is True
    assert wp_meta.contract_type is WaypointContractType.POLICY

    flow_meta = get_flow_metadata(make_flow)
    assert flow_meta is not None
    assert flow_meta.name == "sync_flow"

    engine = FlowEngine(ExecutionOptions.defaults())
    assert engine.run_sync(make_flow(), 5) == 15

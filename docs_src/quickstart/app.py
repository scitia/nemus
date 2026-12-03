"""Minimal runnable Nemus + FastAPI quickstart tested in CI."""

from __future__ import annotations

from pydantic import BaseModel

from nemus import ExecutionContext, Flow, WaypointContractType, waypoint
from nemus.fastapi import Nemus, RestRoute


class GreetingRequest(BaseModel):
    name: str


class GreetingResponse(BaseModel):
    message: str


class GreetingStore:
    normalized_name: str = ""


@waypoint(name="normalize_name", contract_type=WaypointContractType.TRANSFORM)
async def normalize_name(
    req: GreetingRequest, ctx: ExecutionContext[GreetingStore]
) -> str:
    ctx.store.normalized_name = req.name.strip().title()
    return ctx.store.normalized_name


@waypoint(name="build_greeting", contract_type=WaypointContractType.TRANSFORM)
def build_greeting(name: str, ctx: ExecutionContext[GreetingStore]) -> GreetingResponse:
    return GreetingResponse(message=f"Hello, {name}!")


greeting_flow = (
    Flow.builder(
        name="greeting_flow",
        description="Normalize a visitor name and produce a greeting.",
        input_model=GreetingRequest,
        output_model=GreetingResponse,
        tags=("Greetings",),
    )
    .start(normalize_name, GreetingStore)
    .then(build_greeting)
    .build()
)

app = Nemus(title="Nemus Quickstart")
app.register_flow(
    greeting_flow,
    rest_route=RestRoute(method="POST", path="/api/v1/greetings", status_code=200),
)

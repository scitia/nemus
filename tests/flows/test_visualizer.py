"""Tests for single-flow and Process Forest JSON & Mermaid visualization."""

from __future__ import annotations

from nemus import (
    EmptyStore,
    ExecutionContext,
    Flow,
    FlowRegistry,
    RetryPolicy,
    Way,
    WaypointContractType,
    emission_point,
    waypoint,
)


def test_single_flow_graph_and_mermaid_with_resilience_badges() -> None:
    @waypoint(
        name="step_a",
        contract_type=WaypointContractType.POLICY,
        retry=RetryPolicy(max_attempts=3),
        timeout_seconds=1.5,
        compensate=lambda _i, _o, _c: None,
    )
    def step_a(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        return x

    @waypoint(name="branch_hi", contract_type=WaypointContractType.DECISION)
    def branch_hi(x: int, ctx: ExecutionContext[EmptyStore]) -> str:
        return "hi"

    @waypoint(name="branch_lo", contract_type=WaypointContractType.DECISION)
    def branch_lo(x: int, ctx: ExecutionContext[EmptyStore]) -> str:
        return "lo"

    @emission_point(name="audit", contract_type=WaypointContractType.CLOSED_OUTPUT)
    def audit(x: tuple[str, str], ctx: ExecutionContext[EmptyStore]) -> None:
        return None

    flow = (
        Flow.builder(name="viz_flow")
        .start(step_a, EmptyStore)
        .when(lambda v: v > 0, branch_hi, branch_lo, name="positive_check")
        .parallel(
            Way.from_waypoint(lambda s, c: s.upper(), name="upper"),
            Way.identity(),
            name="dup_branch",
        )
        .emit(audit)
        .build()
    )

    graph = flow.to_graph()
    data = graph.to_dict()
    assert data["flow_name"] == "viz_flow"
    assert len(data["nodes"]) >= 6
    assert len(data["edges"]) >= 6

    step_a_node = next(n for n in graph.nodes if n.name == "step_a")
    assert "retry(3)" in step_a_node.badges
    assert "timeout(1.5s)" in step_a_node.badges
    assert "saga" in step_a_node.badges

    mermaid = flow.to_mermaid()
    assert "flowchart TD" in mermaid
    assert "step_a (POLICY) [retry(3), timeout(1.5s), saga]" in mermaid
    assert "when: positive_check" in mermaid
    assert "fork: dup_branch" in mermaid
    assert "emit: audit (CLOSED_OUTPUT)" in mermaid


def test_process_forest_detects_shared_waypoints_and_renders_mermaid() -> None:
    @waypoint(name="shared_loader", contract_type=WaypointContractType.TRANSFORM)
    def shared_loader(x: str, ctx: ExecutionContext[EmptyStore]) -> str:
        return x

    @emission_point(
        name="shared_audit", contract_type=WaypointContractType.CLOSED_OUTPUT
    )
    def shared_audit(x: str, ctx: ExecutionContext[EmptyStore]) -> None:
        return None

    flow1 = (
        Flow.builder(name="flow_one")
        .start(shared_loader, EmptyStore)
        .then(Way.from_waypoint(lambda s, c: s + "1", name="only_one"))
        .emit(shared_audit)
        .build()
    )
    flow2 = (
        Flow.builder(name="flow_two")
        .start(shared_loader, EmptyStore)
        .then(Way.from_waypoint(lambda s, c: s + "2", name="only_two"))
        .emit(shared_audit)
        .build()
    )

    registry = FlowRegistry()
    registry.register(flow1)
    registry.register(flow2)

    shared = registry.shared_waypoints()
    assert shared == {
        "shared_audit": ["flow_one", "flow_two"],
        "shared_loader": ["flow_one", "flow_two"],
    }

    forest_dict = registry.to_forest_graph().to_dict()
    assert forest_dict["flow_count"] == 2
    assert "shared_loader" in forest_dict["shared_waypoints"]

    mermaid = registry.to_forest_mermaid()
    assert "flowchart LR" in mermaid
    assert 'subgraph shared["Shared Waypoints"]' in mermaid
    assert "shared_loader (used in 2 flows)" in mermaid
    assert "-. uses .->" in mermaid


def test_visualizer_renders_three_way_parallel_and_skips_identity_node_in_when() -> (
    None
):
    @waypoint(name="s1")
    def s1(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        return x

    @waypoint(name="s2")
    def s2(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        return x + 1

    @waypoint(name="s3")
    def s3(x: int, ctx: ExecutionContext[EmptyStore]) -> int:
        return x + 2

    @waypoint(name="adjust")
    def adjust(
        triple: tuple[int, int, int], ctx: ExecutionContext[EmptyStore]
    ) -> tuple[int, int, int]:
        return triple

    flow = (
        Flow.builder(name="three_way_opt")
        .start(s1, EmptyStore)
        .parallel(s1, s2, s3, name="triple_fork")
        .when(lambda t: t[0] > 0, adjust, name="optional_adjust")
        .build()
    )

    mermaid = flow.to_mermaid()
    assert "fork: triple_fork" in mermaid
    assert "|branch 1|" in mermaid
    assert "|branch 2|" in mermaid
    assert "|branch 3|" in mermaid
    assert "|false (skip)|" in mermaid
    assert '["identity"]' not in mermaid

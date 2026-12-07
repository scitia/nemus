"""Graph introspection and visualization for individual flows and Process Forests.

Translates Nemus IR trees into JSON-serializable DAG structures (``FlowGraph``,
``ProcessForestGraph``) and valid Mermaid ``flowchart`` diagrams directly from
source code definitions, including annotations for contracts, ``[retry]``,
``[timeout]``, ``[saga]``, and waypoints shared across multiple flows.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from nemus.flows._ir import (
    BranchNode,
    CompensationNode,
    IdentityNode,
    IRNode,
    ParallelNode,
    RetryNode,
    SequenceNode,
    TimeoutNode,
    WaypointNode,
    collect_named_nodes,
)
from nemus.flows.api import Waypoint

if TYPE_CHECKING:
    from nemus.flows.builder import FlowRegistry


@dataclass(frozen=True, slots=True)
class GraphNode:
    """Visualizable node inside a ``FlowGraph``.

    Attributes:
        id: Deterministic diagram node identifier (e.g. ``n1``).
        label: Human-readable display label (including resilience badges).
        kind: Structural kind (``waypoint``, ``decision``, ``fork``, ``join``,
            ``emit``, ``identity``).
        name: Raw waypoint or node name without badges.
        contract_type: Contract type name if declared.
        badges: Resilience annotations (e.g. ``retry(3)``, ``timeout(2.0s)``, ``saga``).
    """

    id: str
    label: str
    kind: str
    name: str
    contract_type: str | None = None
    badges: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        """Serialize this graph node to a JSON-compatible dictionary."""
        return {
            "id": self.id,
            "label": self.label,
            "kind": self.kind,
            "name": self.name,
            "contract_type": self.contract_type,
            "badges": list(self.badges),
        }


@dataclass(frozen=True, slots=True)
class GraphEdge:
    """Directed edge between two ``GraphNode`` entries.

    Attributes:
        source: Source node identifier.
        target: Target node identifier.
        label: Optional edge label (e.g. ``true``, ``false``, ``emit``).
        dashed: Whether the edge represents an asynchronous/side-effect link.
    """

    source: str
    target: str
    label: str = ""
    dashed: bool = False

    def to_dict(self) -> dict[str, Any]:
        """Serialize this graph edge to a JSON-compatible dictionary."""
        return {
            "source": self.source,
            "target": self.target,
            "label": self.label,
            "dashed": self.dashed,
        }


@dataclass(frozen=True, slots=True)
class FlowGraph:
    """Complete visualizable graph model for a single business flow.

    Attributes:
        flow_name: Name of the represented flow.
        nodes: Ordered tuple of graph nodes.
        edges: Ordered tuple of directed edges.
    """

    flow_name: str
    nodes: tuple[GraphNode, ...]
    edges: tuple[GraphEdge, ...]

    def to_dict(self) -> dict[str, Any]:
        """Serialize the flow graph to a JSON-compatible dictionary."""
        return {
            "flow_name": self.flow_name,
            "nodes": [n.to_dict() for n in self.nodes],
            "edges": [e.to_dict() for e in self.edges],
        }


@dataclass(frozen=True, slots=True)
class ProcessForestGraph:
    """High-level map of all registered flows and their shared waypoints.

    Attributes:
        flows: Mapping of ``flow_name -> FlowGraph``.
        shared_waypoints: Mapping of ``waypoint_name -> list of flow_names``
            for every waypoint or emission point referenced by two or more flows.
    """

    flows: dict[str, FlowGraph] = field(default_factory=dict)
    shared_waypoints: dict[str, list[str]] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize the process forest map to a JSON-compatible dictionary."""
        return {
            "flow_count": len(self.flows),
            "shared_waypoints": {
                name: list(flow_names)
                for name, flow_names in self.shared_waypoints.items()
            },
            "flows": {name: g.to_dict() for name, g in self.flows.items()},
        }


def _escape_mermaid_label(text: str) -> str:
    """Escape quotes so Mermaid node labels stay syntactically valid."""
    return text.replace('"', "'")


def _format_mermaid_node(node: GraphNode) -> str:
    """Render a ``GraphNode`` using a shape matching its architectural kind."""
    safe = _escape_mermaid_label(node.label)
    if node.kind == "decision":
        return f'{node.id}{{"{safe}"}}'
    if node.kind in {"fork", "join"}:
        return f'{node.id}(["{safe}"])'
    if node.kind == "emit":
        return f'{node.id}[/"{safe}"/]'
    return f'{node.id}["{safe}"]'


def _format_mermaid_edge(edge: GraphEdge) -> str:
    """Render a directed ``GraphEdge`` in Mermaid syntax."""
    if edge.dashed:
        if edge.label:
            escaped = _escape_mermaid_label(edge.label)
            return f"    {edge.source} -. {escaped} .-> {edge.target}"
        return f"    {edge.source} -.-> {edge.target}"
    if edge.label:
        return (
            f"    {edge.source} -->|{_escape_mermaid_label(edge.label)}| {edge.target}"
        )
    return f"    {edge.source} --> {edge.target}"


def flow_to_graph(root: IRNode, *, flow_name: str = "anonymous") -> FlowGraph:
    """Convert an IR tree into a deterministic ``FlowGraph`` DAG.

    Resilience wrappers (``RetryNode``, ``TimeoutNode``, ``CompensationNode``)
    are folded into badges attached to the entry node they protect so diagrams
    remain compact while surfacing every operational policy.

    Args:
        root: Root IR node of the flow.
        flow_name: Name of the flow.

    Returns:
        A deterministic ``FlowGraph``.
    """
    nodes: list[GraphNode] = []
    edges: list[GraphEdge] = []
    counter = 0

    def _new_id() -> str:
        nonlocal counter
        counter += 1
        return f"n{counter}"

    def _build(current: IRNode, badges: tuple[str, ...] = ()) -> tuple[str, str]:
        if isinstance(current, RetryNode):
            next_badges = (*badges, f"retry({current.policy.max_attempts})")
            return _build(current.inner, next_badges)

        if isinstance(current, TimeoutNode):
            next_badges = (*badges, f"timeout({current.timeout_seconds}s)")
            return _build(current.inner, next_badges)

        if isinstance(current, CompensationNode):
            next_badges = (*badges, "saga")
            return _build(current.inner, next_badges)

        if isinstance(current, IdentityNode):
            nid = _new_id()
            nodes.append(
                GraphNode(
                    id=nid,
                    label="identity",
                    kind="identity",
                    name="identity",
                    badges=badges,
                )
            )
            return (nid, nid)

        if isinstance(current, WaypointNode):
            nid = _new_id()
            wp = current.waypoint
            all_badges = (
                (*badges, "saga")
                if wp.has_compensation and "saga" not in badges
                else badges
            )
            contract = wp.metadata.contract_type.value if wp.metadata else None
            parts = [current.name]
            if contract:
                parts.append(f"({contract})")
            if all_badges:
                parts.append("[" + ", ".join(all_badges) + "]")
            nodes.append(
                GraphNode(
                    id=nid,
                    label=" ".join(parts),
                    kind="waypoint",
                    name=current.name,
                    contract_type=contract,
                    badges=all_badges,
                )
            )
            return (nid, nid)

        if isinstance(current, SequenceNode):
            s1, e1 = _build(current.first, badges)
            s2, e2 = _build(current.second)
            edges.append(GraphEdge(source=e1, target=s2))
            return (s1, e2)

        if isinstance(current, BranchNode):
            dec_id = _new_id()
            label = f"when: {current.name}"
            if badges:
                label = f"{label} [{', '.join(badges)}]"
            nodes.append(
                GraphNode(
                    id=dec_id,
                    label=label,
                    kind="decision",
                    name=current.name,
                    badges=badges,
                )
            )
            join_id = _new_id()
            if isinstance(current.positive, IdentityNode):
                edges.append(
                    GraphEdge(source=dec_id, target=join_id, label="true (skip)")
                )
            else:
                p_start, p_end = _build(current.positive)
                edges.append(GraphEdge(source=dec_id, target=p_start, label="true"))
                edges.append(GraphEdge(source=p_end, target=join_id))

            if isinstance(current.negative, IdentityNode):
                edges.append(
                    GraphEdge(source=dec_id, target=join_id, label="false (skip)")
                )
            else:
                n_start, n_end = _build(current.negative)
                edges.append(GraphEdge(source=dec_id, target=n_start, label="false"))
                edges.append(GraphEdge(source=n_end, target=join_id))

            nodes.append(
                GraphNode(id=join_id, label="merge", kind="join", name="merge")
            )
            return (dec_id, join_id)

        if isinstance(current, ParallelNode):
            fork_id = _new_id()
            fork_label = f"fork: {current.name}"
            if badges:
                fork_label = f"{fork_label} [{', '.join(badges)}]"
            nodes.append(
                GraphNode(
                    id=fork_id,
                    label=fork_label,
                    kind="fork",
                    name=current.name,
                    badges=badges,
                )
            )
            branch_spans = [_build(branch) for branch in current.branches]
            join_id = _new_id()
            nodes.append(GraphNode(id=join_id, label="join", kind="join", name="join"))
            branch_labels: tuple[str, ...]
            if len(branch_spans) == 2:
                branch_labels = ("left", "right")
            else:
                branch_labels = tuple(
                    f"branch {idx}" for idx in range(1, len(branch_spans) + 1)
                )
            for (b_start, b_end), edge_label in zip(
                branch_spans, branch_labels, strict=True
            ):
                edges.append(
                    GraphEdge(source=fork_id, target=b_start, label=edge_label)
                )
                edges.append(GraphEdge(source=b_end, target=join_id))
            return (fork_id, join_id)

        # EmitNode
        s_in, e_in = _build(current.inner, badges)
        emit_id = _new_id()
        effect = current.effect
        contract = (
            effect.metadata.contract_type.value
            if isinstance(effect, Waypoint) and effect.metadata
            else None
        )
        label = f"emit: {current.name}" + (f" ({contract})" if contract else "")
        nodes.append(
            GraphNode(
                id=emit_id,
                label=label,
                kind="emit",
                name=current.name,
                contract_type=contract,
            )
        )
        edges.append(GraphEdge(source=e_in, target=emit_id, label="emit", dashed=True))
        return (s_in, e_in)

    _build(root)
    return FlowGraph(flow_name=flow_name, nodes=tuple(nodes), edges=tuple(edges))


def flow_to_mermaid(root: IRNode, *, flow_name: str = "anonymous") -> str:
    """Render an IR tree as a Mermaid ``flowchart TD`` diagram.

    Args:
        root: Root IR node of the flow.
        flow_name: Name included as a Mermaid header comment.

    Returns:
        Valid Mermaid ``flowchart TD`` source string.
    """
    graph = flow_to_graph(root, flow_name=flow_name)
    lines: list[str] = [f"%% Flow: {flow_name}", "flowchart TD"]
    for node in graph.nodes:
        lines.append(f"    {_format_mermaid_node(node)}")
    for edge in graph.edges:
        lines.append(_format_mermaid_edge(edge))
    return "\n".join(lines)


def forest_to_graph(registry: FlowRegistry) -> ProcessForestGraph:
    """Build a ``ProcessForestGraph`` spanning every flow in ``registry``.

    Detects waypoints and emission points referenced by two or more flows and
    reports them in ``shared_waypoints``.

    Args:
        registry: ``FlowRegistry`` representing the business process forest.

    Returns:
        ``ProcessForestGraph`` containing per-flow DAGs and shared waypoint index.
    """
    flows_map: dict[str, FlowGraph] = {}
    usage: dict[str, list[str]] = defaultdict(list)

    for flow in registry.list_flows():
        flows_map[flow.name] = flow.to_graph()
        seen_in_flow: set[str] = set()
        for wp_name, _kind in collect_named_nodes(flow.way.root):
            if wp_name not in seen_in_flow:
                seen_in_flow.add(wp_name)
                usage[wp_name].append(flow.name)

    shared = {
        wp_name: flow_names
        for wp_name, flow_names in sorted(usage.items())
        if len(flow_names) > 1
    }
    return ProcessForestGraph(flows=flows_map, shared_waypoints=shared)


def forest_to_mermaid(registry: FlowRegistry) -> str:
    """Render an entire ``FlowRegistry`` Process Forest as a Mermaid diagram.

    Each registered flow is rendered inside its own subgraph, while shared
    waypoints used by multiple flows are highlighted in a dedicated
    ``Shared Waypoints`` subgraph with dashed references.

    Args:
        registry: ``FlowRegistry`` to visualize.

    Returns:
        Valid Mermaid ``flowchart LR`` diagram of the complete Process Forest.
    """
    forest = forest_to_graph(registry)
    lines: list[str] = ["flowchart LR"]

    shared_ids: dict[str, str] = {}
    if forest.shared_waypoints:
        lines.append('    subgraph shared["Shared Waypoints"]')
        for idx, (wp_name, flow_names) in enumerate(
            forest.shared_waypoints.items(), start=1
        ):
            sid = f"shared_{idx}"
            shared_ids[wp_name] = sid
            safe_label = _escape_mermaid_label(
                f"{wp_name} (used in {len(flow_names)} flows)"
            )
            lines.append(f'        {sid}["{safe_label}"]')
        lines.append("    end")

    cross_edges: list[str] = []
    for f_idx, (flow_name, graph) in enumerate(forest.flows.items(), start=1):
        prefix = f"f{f_idx}_"
        safe_flow = _escape_mermaid_label(flow_name)
        lines.append(f'    subgraph flow_{f_idx}["{safe_flow}"]')
        for node in graph.nodes:
            scoped = GraphNode(
                id=f"{prefix}{node.id}",
                label=node.label,
                kind=node.kind,
                name=node.name,
                contract_type=node.contract_type,
                badges=node.badges,
            )
            lines.append(f"        {_format_mermaid_node(scoped)}")
            if node.name in shared_ids:
                cross_edges.append(
                    f"    {scoped.id} -. uses .-> {shared_ids[node.name]}"
                )
        for edge in graph.edges:
            scoped_edge = GraphEdge(
                source=f"{prefix}{edge.source}",
                target=f"{prefix}{edge.target}",
                label=edge.label,
                dashed=edge.dashed,
            )
            lines.append("    " + _format_mermaid_edge(scoped_edge))
        lines.append("    end")

    lines.extend(cross_edges)
    return "\n".join(lines)


__all__ = [
    "FlowGraph",
    "GraphEdge",
    "GraphNode",
    "ProcessForestGraph",
    "flow_to_graph",
    "flow_to_mermaid",
    "forest_to_graph",
    "forest_to_mermaid",
]

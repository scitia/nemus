"""Pillar 3: Agentic Analyzability Benchmark (Tokens-to-Understand + 20-Q Eval).

Measures how efficiently AI coding agents understand, inspect, and perform
impact analysis on a Nemus Process Forest versus Pure FastAPI, Django Ninja,
and LangGraph implementations:

1. Exact ``tiktoken`` (``o200k_base``) token count required to understand full
   system topology, resilience policies, and shared components.
2. Standardized 20-question architectural & impact-analysis benchmark with a
   deterministic ground-truth oracle and automated grader.
3. Programmatic verification showing what fraction of the 20 questions can be
   answered deterministically from Nemus's Process Forest IR with 0% hallucination.
4. Offline prompt-pack export + optional ``--live`` OpenAI-compatible LLM runner.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import tiktoken

from examples.ecommerce.flows import (
    build_order_checkout_flow,
    build_order_refund_flow,
    build_order_status_flow,
)
from nemus import FlowRegistry


@dataclass(frozen=True, slots=True)
class ArchitecturalQuestion:
    """Single deterministic evaluation question for AI agents and humans."""

    id: str
    category: str
    question: str
    answer_type: str  # "set" | "int" | "bool" | "str"
    expected: Any


AGENTIC_QUESTIONS: tuple[ArchitecturalQuestion, ...] = (
    # Category 1: Topology & Concurrency (5)
    ArchitecturalQuestion(
        id="Q01",
        category="topology",
        question=(
            "List all business process / workflow names implemented in this service "
            "(e.g. order_checkout, order_refund, order_status)."
        ),
        answer_type="set",
        expected=["order_checkout", "order_refund", "order_status"],
    ),
    ArchitecturalQuestion(
        id="Q02",
        category="topology",
        question=(
            "Which two operations execute concurrently in parallel during checkout?"
        ),
        answer_type="set",
        expected=["reserve_inventory", "assess_fraud_risk"],
    ),
    ArchitecturalQuestion(
        id="Q03",
        category="topology",
        question="What is the very first domain step executed when checkout starts?",
        answer_type="str",
        expected="validate_order",
    ),
    ArchitecturalQuestion(
        id="Q04",
        category="topology",
        question=(
            "List the 3 possible fulfillment/routing outcome steps inside checkout "
            "(manual review, express dispatch, standard dispatch)."
        ),
        answer_type="set",
        expected=[
            "flag_manual_review",
            "schedule_express_dispatch",
            "schedule_standard_dispatch",
        ],
    ),
    ArchitecturalQuestion(
        id="Q05",
        category="topology",
        question="How many distinct business processes / endpoints exist in total?",
        answer_type="int",
        expected=3,
    ),
    # Category 2: Reliability, Retry, Timeout & Saga (5)
    ArchitecturalQuestion(
        id="Q06",
        category="reliability",
        question="Which operation in checkout is wrapped with automatic retry logic?",
        answer_type="set",
        expected=["assess_fraud_risk"],
    ),
    ArchitecturalQuestion(
        id="Q07",
        category="reliability",
        question="What is the maximum number of retry attempts configured for fraud scoring?",
        answer_type="int",
        expected=3,
    ),
    ArchitecturalQuestion(
        id="Q08",
        category="reliability",
        question=(
            "Which operation in checkout has a rollback / compensation handler if "
            "a later step fails?"
        ),
        answer_type="set",
        expected=["reserve_inventory"],
    ),
    ArchitecturalQuestion(
        id="Q09",
        category="reliability",
        question="Which operation enforces a dedicated per-step timeout?",
        answer_type="set",
        expected=["assess_fraud_risk"],
    ),
    ArchitecturalQuestion(
        id="Q10",
        category="reliability",
        question="Does the refund process declare any Saga rollback / compensation handler?",
        answer_type="bool",
        expected=False,
    ),
    # Category 3: Cross-Process Impact Analysis (5)
    ArchitecturalQuestion(
        id="Q11",
        category="impact_analysis",
        question=(
            "List the reusable steps or side effects shared across 2 or more "
            "business processes (e.g. loading an order, audit logging, customer notifications)."
        ),
        answer_type="set",
        expected=["audit_emission", "load_order", "notification_emission"],
    ),
    ArchitecturalQuestion(
        id="Q12",
        category="impact_analysis",
        question="Which business processes are impacted if loading an order by ID changes?",
        answer_type="set",
        expected=["order_refund", "order_status"],
    ),
    ArchitecturalQuestion(
        id="Q13",
        category="impact_analysis",
        question="Which business processes emit audit log events?",
        answer_type="set",
        expected=["order_checkout", "order_refund"],
    ),
    ArchitecturalQuestion(
        id="Q14",
        category="impact_analysis",
        question="Which business processes emit outbound customer notifications?",
        answer_type="set",
        expected=["order_checkout", "order_refund"],
    ),
    ArchitecturalQuestion(
        id="Q15",
        category="impact_analysis",
        question="Is the order_status process affected by changes to audit logging?",
        answer_type="bool",
        expected=False,
    ),
    # Category 4: Framework-Neutral Architectural Gap & Topology Checks (5)
    ArchitecturalQuestion(
        id="Q16",
        category="gap_detection",
        question="Which business process does NOT emit any audit or notification side effects?",
        answer_type="set",
        expected=["order_status"],
    ),
    ArchitecturalQuestion(
        id="Q17",
        category="gap_detection",
        question="Which business processes contain conditional branching (if/when routing)?",
        answer_type="set",
        expected=["order_checkout", "order_refund"],
    ),
    ArchitecturalQuestion(
        id="Q18",
        category="gap_detection",
        question="Which business processes execute two or more steps concurrently in parallel?",
        answer_type="set",
        expected=["order_checkout"],
    ),
    ArchitecturalQuestion(
        id="Q19",
        category="gap_detection",
        question="How many distinct business processes emit outbound customer notifications?",
        answer_type="int",
        expected=2,
    ),
    ArchitecturalQuestion(
        id="Q20",
        category="gap_detection",
        question=(
            "Which business processes emit BOTH an audit log event and a "
            "customer notification?"
        ),
        answer_type="set",
        expected=["order_checkout", "order_refund"],
    ),
)

_CANONICAL_ALIASES: dict[str, str] = {
    # Flow / process names across all 4 stacks
    "checkout": "order_checkout",
    "checkout_endpoint": "order_checkout",
    "checkout_view": "order_checkout",
    "checkout_ep": "order_checkout",
    "run_checkout": "order_checkout",
    "refund": "order_refund",
    "refund_endpoint": "order_refund",
    "refund_view": "order_refund",
    "refund_ep": "order_refund",
    "run_refund": "order_refund",
    "status": "order_status",
    "get_status": "order_status",
    "status_endpoint": "order_status",
    "status_view": "order_status",
    "status_ep": "order_status",
    "run_status": "order_status",
    # Operation / step names across Nemus, FastAPI, Django, LangGraph
    "validateorderwaypoint": "validate_order",
    "validate": "validate_order",
    "reserveinventorywaypoint": "reserve_inventory",
    "reserve_stock": "reserve_inventory",
    "reserve": "reserve_inventory",
    "self._c.reserve_stock": "reserve_inventory",
    "self._inventory.reserve": "reserve_inventory",
    "_c.inventory.reserve": "reserve_inventory",
    "inventory.reserve": "reserve_inventory",
    "assessfraudriskwaypoint": "assess_fraud_risk",
    "assess_fraud": "assess_fraud_risk",
    "_score_fraud_with_retry": "assess_fraud_risk",
    "score_fraud_with_retry": "assess_fraud_risk",
    "_score_with_retry": "assess_fraud_risk",
    "self._score_fraud_with_retry": "assess_fraud_risk",
    "self._score_with_retry": "assess_fraud_risk",
    "score_fraud": "assess_fraud_risk",
    "fraud_scoring": "assess_fraud_risk",
    "flagmanualreviewwaypoint": "flag_manual_review",
    "manual_review": "flag_manual_review",
    "orderstatus.manual_review": "flag_manual_review",
    "scheduleexpressdispatchwaypoint": "schedule_express_dispatch",
    "schedule_express": "schedule_express_dispatch",
    "scheduled_express": "schedule_express_dispatch",
    "orderstatus.scheduled_express": "schedule_express_dispatch",
    "express": "schedule_express_dispatch",
    "schedulestandarddispatchwaypoint": "schedule_standard_dispatch",
    "schedule_standard": "schedule_standard_dispatch",
    "scheduled_standard": "schedule_standard_dispatch",
    "orderstatus.scheduled_standard": "schedule_standard_dispatch",
    "standard": "schedule_standard_dispatch",
    "loadorderwaypoint": "load_order",
    "load order": "load_order",
    "order_repo.get": "load_order",
    "self._repo.get": "load_order",
    "self._c.order_repo.get": "load_order",
    "emit: audit_emission": "audit_emission",
    "auditemissionpoint": "audit_emission",
    "audit_log.record": "audit_emission",
    "audit.record": "audit_emission",
    "audit_log": "audit_emission",
    "audit logging": "audit_emission",
    "audit_logging": "audit_emission",
    "audit": "audit_emission",
    "record_audit": "audit_emission",
    "emit: notification_emission": "notification_emission",
    "notificationemissionpoint": "notification_emission",
    "notifier.notify": "notification_emission",
    "notify": "notification_emission",
    "notification": "notification_emission",
    "notifications": "notification_emission",
    "customer notifications": "notification_emission",
    "customer_notifications": "notification_emission",
    "send_notification": "notification_emission",
}


def _canonicalize_token(raw: Any) -> str:
    text = str(raw).strip().lower()
    if text.startswith("emit: "):
        text = text[len("emit: ") :].strip()
    # Strip trailing call parentheses e.g. "self._c.reserve_stock(req.items)"
    if "(" in text:
        text = text.split("(", 1)[0].strip()
    return _CANONICAL_ALIASES.get(text, text)


def _normalize_answer(answer: Any, answer_type: str) -> Any:
    if answer_type == "set":
        if isinstance(answer, (list, set, tuple)):
            return sorted({_canonicalize_token(x) for x in answer})
        return [_canonicalize_token(answer)]
    if answer_type == "int":
        return int(answer)
    if answer_type == "bool":
        if isinstance(answer, bool):
            return answer
        return str(answer).strip().lower() in {"true", "yes", "1"}
    return _canonicalize_token(answer)


def grade_answers(predictions: dict[str, Any]) -> dict[str, Any]:
    """Deterministically grade a mapping of ``question_id -> predicted_answer``."""
    correct = 0
    per_category: dict[str, dict[str, int]] = {}
    details: list[dict[str, Any]] = []

    for q in AGENTIC_QUESTIONS:
        cat_bucket = per_category.setdefault(q.category, {"correct": 0, "total": 0})
        cat_bucket["total"] += 1
        pred = predictions.get(q.id)
        try:
            is_ok = _normalize_answer(pred, q.answer_type) == _normalize_answer(
                q.expected, q.answer_type
            )
        except Exception:
            is_ok = False
        if is_ok:
            correct += 1
            cat_bucket["correct"] += 1
        details.append(
            {
                "id": q.id,
                "category": q.category,
                "correct": is_ok,
                "expected": q.expected,
                "predicted": pred,
            }
        )

    total = len(AGENTIC_QUESTIONS)
    return {
        "correct": correct,
        "total": total,
        "accuracy_pct": round((correct / total) * 100.0, 2),
        "hallucination_or_error_rate_pct": round(((total - correct) / total) * 100.0, 2),
        "by_category": {
            cat: round((b["correct"] / b["total"]) * 100.0, 2)
            for cat, b in per_category.items()
        },
        "details": details,
    }


def solve_programmatically_from_nemus_ir(registry: FlowRegistry) -> dict[str, Any]:
    """Answer all 20 architectural questions deterministically from Nemus's Process Forest IR.

    Demonstrates that an AI agent inspecting Nemus's ``/_nemus/forest`` JSON
    endpoint can compute exact architectural facts with 0% hallucination and
    zero heuristic source-code parsing.
    """
    forest = registry.to_forest_graph()
    flows = forest.flows
    checkout = flows["order_checkout"]
    refund = flows["order_refund"]

    # Extract parallel children of the fork node in checkout
    fork_ids = {n.id for n in checkout.nodes if n.kind == "fork"}
    parallel_child_ids = {e.target for e in checkout.edges if e.source in fork_ids}
    parallel_names = [n.name for n in checkout.nodes if n.id in parallel_child_ids]

    # Entry node = node with in-degree 0
    targets = {e.target for e in checkout.edges}
    entry_node = next(n.name for n in checkout.nodes if n.id not in targets)

    # Routing outcomes inside checkout (nodes following decision edges)
    decision_ids = {n.id for n in checkout.nodes if n.kind == "decision"}
    decision_targets = {e.target for e in checkout.edges if e.source in decision_ids}
    checkout_routes = [
        n.name
        for n in checkout.nodes
        if n.id in decision_targets and n.kind == "waypoint"
    ]

    retry_nodes = [
        n for n in checkout.nodes if any(b.startswith("retry(") for b in n.badges)
    ]
    retry_attempts = 0
    for b in retry_nodes[0].badges:
        if b.startswith("retry(") and b.endswith(")"):
            retry_attempts = int(b[len("retry(") : -1])

    saga_nodes = [n.name for n in checkout.nodes if "saga" in n.badges]
    timeout_nodes = [
        n.name
        for n in checkout.nodes
        if any(b.startswith("timeout(") for b in n.badges)
    ]
    refund_has_saga = any("saga" in n.badges for n in refund.nodes)

    no_emit_flows = [
        fname
        for fname, g in flows.items()
        if not any(n.kind == "emit" for n in g.nodes)
    ]

    branching_flows = sorted(
        fname
        for fname, g in flows.items()
        if any(n.kind == "decision" for n in g.nodes)
    )
    parallel_flows = sorted(
        fname
        for fname, g in flows.items()
        if any(n.kind == "fork" for n in g.nodes)
    )
    notification_flows = sorted(
        fname
        for fname, g in flows.items()
        if any(n.kind == "emit" and n.name == "notification_emission" for n in g.nodes)
    )
    both_emit_flows = sorted(
        fname
        for fname, g in flows.items()
        if any(n.kind == "emit" and n.name == "audit_emission" for n in g.nodes)
        and any(n.kind == "emit" and n.name == "notification_emission" for n in g.nodes)
    )

    return {
        "Q01": sorted(flows.keys()),
        "Q02": parallel_names,
        "Q03": entry_node,
        "Q04": checkout_routes,
        "Q05": len(flows),
        "Q06": [n.name for n in retry_nodes],
        "Q07": retry_attempts,
        "Q08": saga_nodes,
        "Q09": timeout_nodes,
        "Q10": refund_has_saga,
        "Q11": sorted(forest.shared_waypoints.keys()),
        "Q12": forest.shared_waypoints.get("load_order", []),
        "Q13": forest.shared_waypoints.get("audit_emission", []),
        "Q14": forest.shared_waypoints.get("notification_emission", []),
        "Q15": "order_status" in forest.shared_waypoints.get("audit_emission", []),
        "Q16": no_emit_flows,
        "Q17": branching_flows,
        "Q18": parallel_flows,
        "Q19": len(notification_flows),
        "Q20": both_emit_flows,
    }


def _count_tokens(text: str) -> int:
    enc = tiktoken.get_encoding("o200k_base")
    return len(enc.encode(text))


def _build_ecommerce_registry() -> FlowRegistry:
    registry = FlowRegistry()
    registry.register(build_order_checkout_flow())
    registry.register(build_order_refund_flow())
    registry.register(build_order_status_flow())
    return registry


def _read_concat(paths: list[Path]) -> str:
    return "\n\n".join(
        f"# === {p.name} ===\n{p.read_text(encoding='utf-8')}" for p in paths
    )


def run_pillar_3(project_root: Path, results_dir: Path) -> dict[str, Any]:
    """Compute Tokens-to-Understand, verify IR 20/20 oracle, and export offline eval pack."""
    registry = _build_ecommerce_registry()
    forest_mermaid = registry.to_forest_mermaid()
    forest_json = json.dumps(registry.to_forest_graph().to_dict(), indent=2)

    nemus_src = _read_concat(
        [
            project_root / "examples/ecommerce/stores.py",
            project_root / "examples/ecommerce/waypoints.py",
            project_root / "examples/ecommerce/flows.py",
            project_root / "examples/ecommerce/app.py",
        ]
    )
    pure_fastapi_src = _read_concat(
        [project_root / "benchmarks/baselines/pure_fastapi/app.py"]
    )
    django_src = _read_concat(
        [project_root / "benchmarks/baselines/django_app/app.py"]
    )
    langgraph_src = _read_concat(
        [project_root / "benchmarks/baselines/langgraph_app/app.py"]
    )

    tokens = {
        "nemus_forest_mermaid": _count_tokens(forest_mermaid),
        "nemus_forest_json": _count_tokens(forest_json),
        "nemus_full_source": _count_tokens(nemus_src),
        "pure_fastapi_full_source": _count_tokens(pure_fastapi_src),
        "django_ninja_full_source": _count_tokens(django_src),
        "langgraph_full_source": _count_tokens(langgraph_src),
    }

    mermaid_toks = max(tokens["nemus_forest_mermaid"], 1)
    compression = {
        "mermaid_vs_pure_fastapi_x": round(
            tokens["pure_fastapi_full_source"] / mermaid_toks, 2
        ),
        "mermaid_vs_django_ninja_x": round(
            tokens["django_ninja_full_source"] / mermaid_toks, 2
        ),
        "mermaid_vs_langgraph_x": round(
            tokens["langgraph_full_source"] / mermaid_toks, 2
        ),
        "mermaid_token_reduction_vs_pure_fastapi_pct": round(
            (1.0 - mermaid_toks / tokens["pure_fastapi_full_source"]) * 100.0, 1
        ),
        "mermaid_token_reduction_vs_django_pct": round(
            (1.0 - mermaid_toks / tokens["django_ninja_full_source"]) * 100.0, 1
        ),
        "mermaid_token_reduction_vs_langgraph_pct": round(
            (1.0 - mermaid_toks / tokens["langgraph_full_source"]) * 100.0, 1
        ),
    }

    # Verify programmatic zero-hallucination IR solver on all 20 questions
    ir_answers = solve_programmatically_from_nemus_ir(registry)
    ir_grade = grade_answers(ir_answers)

    # Export offline prompt pack for blind multi-model LLM evaluation
    results_dir.mkdir(parents=True, exist_ok=True)
    eval_pack = {
        "instructions": (
            "Answer each question strictly as a JSON object mapping question ID "
            "(Q01..Q20) to the exact answer (list of strings for set questions, "
            "int, bool, or str). Base answers ONLY on the supplied context."
        ),
        "questions": [
            {
                "id": q.id,
                "category": q.category,
                "question": q.question,
                "answer_type": q.answer_type,
                "expected": q.expected,
            }
            for q in AGENTIC_QUESTIONS
        ],
        "contexts": {
            "nemus_forest_mermaid": forest_mermaid,
            "nemus_forest_json": forest_json,
            "nemus_full_source": nemus_src,
            "pure_fastapi_source": pure_fastapi_src,
            "django_ninja_source": django_src,
            "langgraph_source": langgraph_src,
        },
    }
    pack_path = results_dir / "agentic_eval_pack.json"
    pack_path.write_text(json.dumps(eval_pack, indent=2), encoding="utf-8")

    return {
        "encoding": "o200k_base",
        "tokens_to_understand": tokens,
        "compression_ratios": compression,
        "deterministic_ir_oracle_grade": {
            "correct": ir_grade["correct"],
            "total": ir_grade["total"],
            "accuracy_pct": ir_grade["accuracy_pct"],
            "hallucination_or_error_rate_pct": ir_grade[
                "hallucination_or_error_rate_pct"
            ],
            "by_category": ir_grade["by_category"],
            "llm_tokens_required": 0,
        },
        "offline_eval_pack_path": str(pack_path.name),
    }


async def run_live_llm_eval(pack_path: Path) -> dict[str, Any]:
    """Optional live LLM evaluation against any OpenAI-compatible chat endpoint.

    Configure via environment variables:
    - ``BENCHMARK_LLM_API_KEY``
    - ``BENCHMARK_LLM_BASE_URL`` (default ``https://api.openai.com/v1``)
    - ``BENCHMARK_LLM_MODEL`` (default ``gpt-4o-mini``)
    """
    api_key = os.environ.get("BENCHMARK_LLM_API_KEY")
    if not api_key:
        raise RuntimeError(
            "Set BENCHMARK_LLM_API_KEY (and optionally BENCHMARK_LLM_BASE_URL, "
            "BENCHMARK_LLM_MODEL) to run live LLM evaluation."
        )
    base_url = os.environ.get("BENCHMARK_LLM_BASE_URL", "https://api.openai.com/v1")
    model = os.environ.get("BENCHMARK_LLM_MODEL", "gpt-4o-mini")
    pack = json.loads(pack_path.read_text(encoding="utf-8"))

    questions_block = json.dumps(
        [
            {"id": q["id"], "question": q["question"], "type": q["answer_type"]}
            for q in pack["questions"]
        ],
        indent=2,
    )

    import time

    live_results: dict[str, Any] = {"model": model, "base_url": base_url, "stacks": {}}
    async with httpx.AsyncClient(timeout=180.0) as client:
        for stack_name, context_text in pack["contexts"].items():
            prompt = (
                f"{pack['instructions']}\n\n"
                f"=== CONTEXT ({stack_name}) ===\n{context_text}\n\n"
                f"=== QUESTIONS ===\n{questions_block}"
            )
            started = time.perf_counter()
            resp = await client.post(
                f"{base_url.rstrip('/')}/chat/completions",
                headers={"Authorization": f"Bearer {api_key}"},
                json={
                    "model": model,
                    "temperature": 0,
                    "response_format": {"type": "json_object"},
                    "messages": [{"role": "user", "content": prompt}],
                },
            )
            resp.raise_for_status()
            latency_s = round(time.perf_counter() - started, 2)
            data = resp.json()
            content = data["choices"][0]["message"]["content"]
            preds = json.loads(content)
            grade = grade_answers(preds)
            missed = [
                {
                    "id": detail["id"],
                    "expected": detail["expected"],
                    "predicted": detail["predicted"],
                }
                for detail in grade["details"]
                if not detail["correct"]
            ]
            live_results["stacks"][stack_name] = {
                "correct": grade["correct"],
                "total": grade["total"],
                "accuracy_pct": grade["accuracy_pct"],
                "hallucination_or_error_rate_pct": grade[
                    "hallucination_or_error_rate_pct"
                ],
                "latency_s": latency_s,
                "usage": data.get("usage", {}),
                "by_category": grade["by_category"],
                "missed_questions": missed,
            }
    return live_results


def _cli() -> None:
    parser = argparse.ArgumentParser(description="Nemus Pillar 3 Agentic Eval CLI")
    parser.add_argument("--live", action="store_true", help="Run live LLM evaluation")
    parser.add_argument("--grade", type=Path, help="Grade a JSON predictions file")
    args = parser.parse_args()

    root = Path(__file__).resolve().parents[2]
    results_dir = root / "benchmarks" / "results"
    if args.grade:
        preds = json.loads(args.grade.read_text(encoding="utf-8"))
        print(json.dumps(grade_answers(preds), indent=2))
        return
    if args.live:
        pack_path = results_dir / "agentic_eval_pack.json"
        run_pillar_3(root, results_dir)
        out = asyncio.run(run_live_llm_eval(pack_path))
        (results_dir / "agentic_live_results.json").write_text(
            json.dumps(out, indent=2), encoding="utf-8"
        )
        print(json.dumps(out, indent=2))
        return
    print(json.dumps(run_pillar_3(root, results_dir), indent=2))


if __name__ == "__main__":
    _cli()

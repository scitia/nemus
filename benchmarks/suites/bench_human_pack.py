"""Pillar 4: Human Comprehensibility metrics and ready-to-use blind developer quiz."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from benchmarks.suites.bench_agentic import AGENTIC_QUESTIONS


def run_pillar_4(
    complexity_metrics: dict[str, Any],
    results_dir: Path,
) -> dict[str, Any]:
    """Generate objective Human-DX metrics and export a 10-minute blind developer quiz."""
    results_dir.mkdir(parents=True, exist_ok=True)

    quiz_questions = list(AGENTIC_QUESTIONS[:10])
    quiz_lines = [
        "# Blind Developer Comprehension Study (10-Minute Quiz)",
        "",
        "## Protocol",
        "- Split Python developers randomly into Group A (**Nemus** + `/_nemus/forest/mermaid`) "
        "and Group B (**Pure FastAPI** or **Django Ninja**).",
        "- Start timer when participant opens the repository; stop when all 10 answers are written.",
        "- Record **Time-to-Answer (seconds)**, **Correctness (%)**, and **Confidence (1–5)**.",
        "",
        "## Questions",
        "",
    ]
    for q in quiz_questions:
        quiz_lines.append(f"- **{q.id}** ({q.category}): {q.question}")

    quiz_path = results_dir / "human_eval_quiz.md"
    quiz_path.write_text("\n".join(quiz_lines) + "\n", encoding="utf-8")

    answer_key = {q.id: q.expected for q in quiz_questions}
    key_path = results_dir / "human_eval_answer_key.json"
    key_path.write_text(json.dumps(answer_key, indent=2), encoding="utf-8")

    stacks = ("nemus_fastapi", "pure_fastapi", "django_ninja", "langgraph_fastapi")
    objective_dx: dict[str, Any] = {}
    for stack in stacks:
        m = complexity_metrics[stack]
        objective_dx[stack] = {
            "auto_generated_forest_diagram": stack == "nemus_fastapi",
            "auto_generated_single_flow_diagram": stack
            in {"nemus_fastapi", "langgraph_fastapi"},
            "built_in_execution_trace": stack == "nemus_fastapi",
            "built_in_saga_lifo_rollback": stack == "nemus_fastapi",
            "max_nesting_depth": m["max_nesting_depth"],
            "max_cognitive_complexity": m["cognitive_max"],
            "avg_cognitive_complexity": m["cognitive_avg"],
            "maintainability_index_avg": m["maintainability_index_avg"],
        }

    return {
        "objective_human_dx": objective_dx,
        "blind_study_quiz_path": str(quiz_path.name),
        "blind_study_answer_key_path": str(key_path.name),
        "quiz_question_count": len(quiz_questions),
    }

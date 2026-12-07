"""Pillar 2: Static code complexity, cognitive complexity, SLOC, and maintainability."""

from __future__ import annotations

import ast
import statistics
from pathlib import Path
from typing import Any

from radon.complexity import cc_visit
from radon.metrics import h_visit, mi_visit
from radon.raw import analyze as raw_analyze


class _CognitiveComplexityVisitor(ast.NodeVisitor):
    """AST visitor implementing the SonarSource Cognitive Complexity specification.

    Rules implemented (G. Ann Campbell, SonarSource whitepaper):
    - ``+1 + nesting`` for ``if``, ``for``, ``async for``, ``while``,
      ``except`` handlers, and ternary ``IfExp``.
    - ``+1`` (no nesting penalty) for ``elif``, ``else``, and each sequence of
      boolean operators (``and`` / ``or``) when the operator changes.
    - Nesting increases inside ``if``/``elif``/``else``, ``for``, ``async for``,
      ``while``, ``except``, and nested ``def``/``async def``/``lambda``.
    - Context managers (``with`` / ``async with``) and ``try`` bodies do NOT
      increase nesting level (matching the official SonarSource spec).
    """

    def __init__(self) -> None:
        self.score = 0
        self.nesting = 0
        self.max_nesting = 0

    def _enter(self) -> None:
        self.nesting += 1
        self.max_nesting = max(self.max_nesting, self.nesting)

    def _exit(self) -> None:
        self.nesting -= 1

    def visit_If(self, node: ast.If) -> None:
        self.score += 1 + self.nesting
        self.visit(node.test)
        self._enter()
        for stmt in node.body:
            self.visit(stmt)
        self._exit()

        orelse = node.orelse
        while len(orelse) == 1 and isinstance(orelse[0], ast.If):
            elif_node = orelse[0]
            self.score += 1  # elif gets +1 without nesting increment
            self.visit(elif_node.test)
            self._enter()
            for stmt in elif_node.body:
                self.visit(stmt)
            self._exit()
            orelse = elif_node.orelse

        if orelse:
            self.score += 1
            self._enter()
            for stmt in orelse:
                self.visit(stmt)
            self._exit()

    def visit_For(self, node: ast.For) -> None:
        self.score += 1 + self.nesting
        self._enter()
        self.generic_visit(node)
        self._exit()

    def visit_AsyncFor(self, node: ast.AsyncFor) -> None:
        self.score += 1 + self.nesting
        self._enter()
        self.generic_visit(node)
        self._exit()

    def visit_While(self, node: ast.While) -> None:
        self.score += 1 + self.nesting
        self._enter()
        self.generic_visit(node)
        self._exit()

    def visit_Try(self, node: ast.Try) -> None:
        for stmt in node.body:
            self.visit(stmt)
        for handler in node.handlers:
            self.score += 1 + self.nesting
            self._enter()
            for stmt in handler.body:
                self.visit(stmt)
            self._exit()
        for stmt in node.orelse:
            self.visit(stmt)
        for stmt in node.finalbody:
            self.visit(stmt)

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        self._enter()
        for stmt in node.body:
            self.visit(stmt)
        self._exit()

    def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
        self._enter()
        for stmt in node.body:
            self.visit(stmt)
        self._exit()

    def visit_Lambda(self, node: ast.Lambda) -> None:
        self._enter()
        self.visit(node.body)
        self._exit()

    def visit_IfExp(self, node: ast.IfExp) -> None:
        self.score += 1 + self.nesting
        self.generic_visit(node)

    def visit_BoolOp(self, node: ast.BoolOp) -> None:
        self.score += 1
        for value in node.values:
            if isinstance(value, ast.BoolOp) and type(value.op) is type(node.op):
                for inner in value.values:
                    self.visit(inner)
            else:
                self.visit(value)


def _iter_measured_functions(
    tree: ast.Module,
) -> list[tuple[str, ast.FunctionDef | ast.AsyncFunctionDef]]:
    """Return top-level functions and class methods without double-counting closures."""
    result: list[tuple[str, ast.FunctionDef | ast.AsyncFunctionDef]] = []
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            result.append((node.name, node))
        elif isinstance(node, ast.ClassDef):
            for item in node.body:
                if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    result.append((f"{node.name}.{item.name}", item))
    return result


def compute_cognitive_complexity(source: str) -> dict[str, Any]:
    """Compute per-function Cognitive Complexity and max nesting depth for ``source``."""
    tree = ast.parse(source)
    fn_scores: list[tuple[str, int, int]] = []

    for qualname, node in _iter_measured_functions(tree):
        visitor = _CognitiveComplexityVisitor()
        for stmt in node.body:
            visitor.visit(stmt)
        fn_scores.append((qualname, visitor.score, visitor.max_nesting))

    if not fn_scores:
        return {
            "function_count": 0,
            "total_cognitive": 0,
            "avg_cognitive": 0.0,
            "max_cognitive": 0,
            "max_cognitive_function": None,
            "max_nesting_depth": 0,
        }

    top = max(fn_scores, key=lambda t: t[1])
    return {
        "function_count": len(fn_scores),
        "total_cognitive": sum(t[1] for t in fn_scores),
        "avg_cognitive": round(statistics.fmean(t[1] for t in fn_scores), 2),
        "max_cognitive": top[1],
        "max_cognitive_function": top[0],
        "max_nesting_depth": max(t[2] for t in fn_scores),
    }


def measure_saga_test_sloc(test_file: Path) -> dict[str, int]:
    """Measure actual SLOC of each runnable Saga rollback test function via ``radon``."""
    source = test_file.read_text(encoding="utf-8")
    lines = source.splitlines()
    tree = ast.parse(source)
    fn_map = {
        "test_nemus_saga_rollback": "nemus_fastapi",
        "test_pure_fastapi_saga_rollback": "pure_fastapi",
        "test_django_saga_rollback": "django_ninja",
        "test_langgraph_saga_rollback": "langgraph_fastapi",
    }
    measured: dict[str, int] = {}
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in fn_map:
            start = node.lineno - 1
            end = node.end_lineno or node.lineno
            fn_src = "\n".join(lines[start:end])
            measured[fn_map[node.name]] = int(raw_analyze(fn_src).sloc)
    return measured


def analyze_stack_files(paths: list[Path]) -> dict[str, Any]:
    """Aggregate radon + Cognitive Complexity metrics over a stack's orchestration files."""
    combined_sloc = 0
    combined_lloc = 0
    combined_loc = 0
    cc_values: list[int] = []
    max_cc_block: tuple[str, int] = ("", 0)
    mi_scores: list[float] = []
    halstead_volume = 0.0
    halstead_effort = 0.0
    halstead_bugs = 0.0

    all_fn_cog: list[tuple[str, int, int]] = []

    for p in paths:
        src = p.read_text(encoding="utf-8")
        raw = raw_analyze(src)
        combined_loc += raw.loc
        combined_lloc += raw.lloc
        combined_sloc += raw.sloc

        for block in cc_visit(src):
            cc_values.append(block.complexity)
            if block.complexity > max_cc_block[1]:
                max_cc_block = (f"{p.name}:{block.name}", block.complexity)

        mi_scores.append(float(mi_visit(src, multi=True)))

        hal = h_visit(src).total
        halstead_volume += float(hal.volume)
        halstead_effort += float(hal.effort)
        halstead_bugs += float(hal.bugs)

        tree = ast.parse(src)
        for qualname, node in _iter_measured_functions(tree):
            visitor = _CognitiveComplexityVisitor()
            for stmt in node.body:
                visitor.visit(stmt)
            all_fn_cog.append((f"{p.name}:{qualname}", visitor.score, visitor.max_nesting))

    top_cog = max(all_fn_cog, key=lambda t: t[1]) if all_fn_cog else ("", 0, 0)
    return {
        "files_analyzed": [str(p.name) for p in paths],
        "file_count": len(paths),
        "loc": combined_loc,
        "sloc": combined_sloc,
        "lloc": combined_lloc,
        "cyclomatic_avg": round(statistics.fmean(cc_values), 2) if cc_values else 0.0,
        "cyclomatic_max": max_cc_block[1],
        "cyclomatic_max_symbol": max_cc_block[0],
        "cognitive_total": sum(t[1] for t in all_fn_cog),
        "cognitive_avg": (
            round(statistics.fmean(t[1] for t in all_fn_cog), 2)
            if all_fn_cog
            else 0.0
        ),
        "cognitive_max": top_cog[1],
        "cognitive_max_symbol": top_cog[0],
        "max_nesting_depth": max((t[2] for t in all_fn_cog), default=0),
        "maintainability_index_avg": (
            round(statistics.fmean(mi_scores), 2) if mi_scores else 0.0
        ),
        "halstead_volume": round(halstead_volume, 1),
        "halstead_effort": round(halstead_effort, 1),
        "halstead_est_bugs": round(halstead_bugs, 3),
    }


def run_pillar_2(project_root: Path) -> dict[str, Any]:
    """Run Pillar 2 static complexity analysis across all 4 stacks."""
    stacks: dict[str, list[Path]] = {
        "nemus_fastapi": [
            project_root / "examples/ecommerce/stores.py",
            project_root / "examples/ecommerce/waypoints.py",
            project_root / "examples/ecommerce/flows.py",
            project_root / "examples/ecommerce/app.py",
        ],
        "pure_fastapi": [
            project_root / "benchmarks/baselines/pure_fastapi/app.py",
        ],
        "django_ninja": [
            project_root / "benchmarks/baselines/django_app/app.py",
        ],
        "langgraph_fastapi": [
            project_root / "benchmarks/baselines/langgraph_app/app.py",
        ],
    }

    metrics = {name: analyze_stack_files(files) for name, files in stacks.items()}

    saga_test_sloc = measure_saga_test_sloc(
        project_root / "benchmarks/baselines/saga_tests.py"
    )

    # Quantitative architectural DX comparison (measured dynamically from runnable code)
    metrics["comparative_highlights"] = {
        "max_cognitive_complexity": {
            name: m["cognitive_max"] for name, m in metrics.items() if isinstance(m, dict)
        },
        "max_cyclomatic_complexity": {
            name: m["cyclomatic_max"] for name, m in metrics.items() if isinstance(m, dict)
        },
        "max_nesting_depth": {
            name: m["max_nesting_depth"] for name, m in metrics.items() if isinstance(m, dict)
        },
        "saga_unit_test_override_loc": saga_test_sloc,
    }
    return metrics

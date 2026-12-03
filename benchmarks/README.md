# Nemus Empirical Benchmarks & Evaluation Suite

Reproducible comparison of **Nemus v0.1** against three state-of-the-art Python baselines implementing the exact same 3-process E-Commerce specification (`order_checkout`, `order_refund`, `order_status` with parallel I/O, conditional routing, retry + timeout, Saga rollback, SQLite persistence, OpenTelemetry, and Prometheus):

1. **Pure FastAPI** (`benchmarks/baselines/pure_fastapi/app.py`) — idiomatic senior service layer (`asyncio.gather`, `tenacity`, manual Saga rollback & instrumentation).
2. **Django + Django Ninja** (`benchmarks/baselines/django_app/app.py`) — classic enterprise Python stack.
3. **LangGraph `StateGraph`** (`benchmarks/baselines/langgraph_app/app.py`) — graph workflow engine baseline.

## Reproduce All Local Pillars (1 command)

```bash
uv sync --all-extras --dev --group benchmarks
uv run python -m benchmarks.run_all
```

Outputs are saved to `benchmarks/results/`:
- `benchmark_summary.json` — machine-readable KPIs for website charts
- `report.md` — publication-ready Markdown report
- `agentic_eval_pack.json` — offline 20-question prompt pack + deterministic oracle
- `human_eval_quiz.md` & `human_eval_answer_key.json` — 10-minute blind developer study pack

## Optional Live LLM Evaluation (Pillar 3B)

```bash
BENCHMARK_LLM_API_KEY=... \
BENCHMARK_LLM_MODEL=gpt-4o-mini \
uv run python -m benchmarks.suites.bench_agentic --live
```

# Nemus Empirical Benchmarks & Evaluation Suite

Reproducible comparison of **Nemus** against three Python baselines implementing the exact same 3-process E-Commerce specification (`order_checkout`, `order_refund`, `order_status` with parallel I/O, conditional routing, retry + timeout, Saga rollback, SQLite persistence, OpenTelemetry, and Prometheus):

1. **Pure FastAPI** (`benchmarks/baselines/pure_fastapi/app.py`) — idiomatic senior service layer (`asyncio.gather`, `tenacity`, manual Saga rollback & instrumentation).
2. **Django + Django Ninja** (`benchmarks/baselines/django_app/app.py`) — classic enterprise Python stack.
3. **LangGraph `StateGraph`** (`benchmarks/baselines/langgraph_app/app.py`) — graph workflow engine baseline.

## Reproduce All Local Pillars (1 command)

```bash
uv sync --all-extras --dev --group benchmarks --group examples-ai
uv run python -m benchmarks.run_all
```

Outputs are saved to `benchmarks/results/`:
- `benchmark_summary.json` — machine-readable benchmark metrics
- `report.md` — full Markdown benchmark report (multi-round medians + min/max spreads)
- `agentic_eval_pack.json` — offline 20-question prompt pack + deterministic oracle
- `human_eval_quiz.md` & `human_eval_answer_key.json` — 10-minute blind developer study pack

Runnable Saga rollback unit tests for all 4 stacks live in `benchmarks/baselines/saga_tests.py` (`uv run pytest benchmarks/baselines/saga_tests.py`).

## Optional Live LLM Evaluation (Pillar 3B)

```bash
BENCHMARK_LLM_API_KEY=ollama \
BENCHMARK_LLM_BASE_URL=http://localhost:11434/v1 \
BENCHMARK_LLM_MODEL=qwen2.5:7b \
uv run python -m benchmarks.suites.bench_agentic --live
```

## Optional Real Docker Qdrant Load & Concurrent Saga Chaos Test

```bash
docker compose -f examples/knowledge_hub/docker-compose.yml up -d
uv run python -m benchmarks.suites.bench_knowledge_hub_docker
```

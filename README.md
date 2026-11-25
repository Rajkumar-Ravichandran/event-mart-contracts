# event-mart-contracts

Ingest **support events** with a **Pydantic contract**, load **DuckDB**, build **mart_daily**, and fail on quality breaks.

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
make check
```

**Decision:** Block mart publish when schema or duplicate ids fail.

**Failure mode:** Bad rows in raw JSONL stop ingest — no silent drop.

See [PLAN.md](PLAN.md) and [CASE_STUDY.md](CASE_STUDY.md).

MIT License.
# event-mart-contracts

Ingest **support events** with a **Pydantic contract**, load **DuckDB**, build **mart_daily**, and fail on quality breaks.

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
make check
```

**Decision:** Block mart publish when schema or duplicate ids fail.

**Failure mode:** Bad rows in raw JSONL stop ingest — no silent drop.

Run an offline complete-batch replacement check with a fixed seed. It checks
row-order invariance, full-batch replay, replacement of a partial batch, a
corrected full batch, and duplicate IDs within one batch. It compares each
accepted batch with an independent aggregate reference and uses an isolated
DuckDB database:

```bash
python -m eventmart.cli simulate --seed 37 --events 100
```

See [PLAN.md](PLAN.md) and [CASE_STUDY.md](CASE_STUDY.md).

MIT License.

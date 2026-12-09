"""Load validated events and build mart in DuckDB."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pandas as pd

from eventmart.contract import validate_batch

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data"
RAW = DATA / "raw" / "events.jsonl"
DB = DATA / "warehouse.duckdb"


def load_raw_rows(path: Path | None = None) -> list[dict]:
    p = path or RAW
    rows: list[dict] = []
    for line_number, line in enumerate(p.read_text(encoding="utf-8").splitlines(), start=1):
        if not line.strip():
            continue
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError as exc:
            raise ValueError(f"invalid JSON in {p} on line {line_number}: {exc.msg}") from exc
    return rows


def ingest(path: Path | None = None, db_path: Path | None = None) -> dict:
    raw = load_raw_rows(path)
    if not raw:
        raise ValueError("contract failed (empty event batch)")
    events, errors = validate_batch(raw)
    if errors:
        raise ValueError(f"contract failed ({len(errors)} rows): {errors[0]}")
    db = db_path or DB
    db.parent.mkdir(parents=True, exist_ok=True)
    payload = pd.DataFrame([e.model_dump(mode="json") for e in events])
    con = duckdb.connect(str(db))
    transaction_started = False
    try:
        con.register("events_df", payload)
        con.execute("BEGIN TRANSACTION")
        transaction_started = True
        con.execute("CREATE OR REPLACE TABLE raw_events AS SELECT * FROM events_df")
        con.execute(
            """
            CREATE OR REPLACE TABLE mart_daily AS
            SELECT
                event_date::DATE AS event_date,
                channel,
                COUNT(*) FILTER (WHERE NOT is_test) AS contact_count,
                AVG(duration_sec) FILTER (WHERE NOT is_test)::DOUBLE AS avg_duration_sec,
                SUM(CASE WHEN is_test THEN 1 ELSE 0 END) AS test_rows
            FROM raw_events
            GROUP BY 1, 2
            ORDER BY 1, 2
            """
        )
        mart_rows = con.execute("SELECT COUNT(*) FROM mart_daily").fetchone()[0]
        con.execute("COMMIT")
        transaction_started = False
    except Exception as exc:
        if transaction_started:
            try:
                con.execute("ROLLBACK")
            except duckdb.Error as rollback_error:
                exc.add_note(f"Rollback also failed: {rollback_error}")
        raise
    finally:
        con.close()
    return {"raw_rows": len(events), "mart_rows": mart_rows, "db": str(db)}


def refresh_demo_data(seed: int = 0, n: int = 2000) -> None:
    from eventmart.generate import generate_events, write_jsonl

    rows = generate_events(n=n, seed=seed, plant_bad_rows=False)
    write_jsonl(RAW, rows)

"""Deterministic batch replacement checks for the event mart."""

from __future__ import annotations

import random
import tempfile
from pathlib import Path

import duckdb

from eventmart.generate import generate_events, write_jsonl
from eventmart.pipeline import ingest
from eventmart.quality import run_quality_checks

MAX_EVENT_COUNT = 10_000


def _mart_snapshot(db_path: Path) -> list[tuple]:
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        return con.execute(
            """
            SELECT event_date::VARCHAR, channel, contact_count, avg_duration_sec, test_rows
            FROM mart_daily
            ORDER BY event_date, channel
            """
        ).fetchall()
    finally:
        con.close()


def _reference_mart(rows: list[dict]) -> list[tuple]:
    groups: dict[tuple[str, str], dict[str, int]] = {}
    for row in rows:
        key = (row["event_date"], row["channel"])
        group = groups.setdefault(
            key, {"contacts": 0, "duration_total": 0, "duration_count": 0, "tests": 0}
        )
        if row["is_test"]:
            group["tests"] += 1
        else:
            group["contacts"] += 1
            group["duration_total"] += row["duration_sec"]
            group["duration_count"] += 1

    result = []
    for (event_date, channel), group in sorted(groups.items()):
        average = (
            round(group["duration_total"] / group["duration_count"], 12)
            if group["duration_count"]
            else None
        )
        result.append((event_date, channel, group["contacts"], average, group["tests"]))
    return result


def _ingest_rows(rows: list[dict], raw_path: Path, db_path: Path) -> list[tuple]:
    write_jsonl(raw_path, rows)
    ingest(raw_path, db_path)
    errors = run_quality_checks(db_path)
    if errors:
        raise RuntimeError(f"quality checks failed after accepted delivery: {errors[0]}")
    snapshot = _mart_snapshot(db_path)
    if snapshot != _reference_mart(rows):
        raise RuntimeError("mart aggregate does not match the independent reference model")
    return snapshot


def simulate_batch_replacements(seed: int = 0, event_count: int = 100) -> dict:
    """Check complete-batch replay invariants in an isolated DuckDB file."""
    if not 2 <= event_count <= MAX_EVENT_COUNT:
        raise ValueError(f"event_count must be between 2 and {MAX_EVENT_COUNT}")

    events = generate_events(event_count, seed=seed)
    outcomes: list[dict[str, str]] = []
    with tempfile.TemporaryDirectory(prefix="eventmart-delivery-") as directory:
        root = Path(directory)
        raw_path = root / "events.jsonl"
        db_path = root / "warehouse.duckdb"

        expected = _ingest_rows(events, raw_path, db_path)
        outcomes.append({"scenario": "initial_batch", "result": "accepted"})

        replay = _ingest_rows(events, raw_path, db_path)
        if replay != expected:
            raise RuntimeError("exact replay changed the mart aggregate")
        outcomes.append({"scenario": "full_batch_replay", "result": "same_aggregate"})

        shuffled = events.copy()
        random.Random(seed + 1).shuffle(shuffled)
        reordered = _ingest_rows(shuffled, raw_path, db_path)
        if reordered != expected:
            raise RuntimeError("row-order permutation changed the mart aggregate")
        outcomes.append({"scenario": "row_order_permutation", "result": "same_aggregate"})

        partial = _ingest_rows(events[:-1], raw_path, db_path)
        if partial == expected:
            raise RuntimeError("partial-batch setup did not change the aggregate")
        restored = _ingest_rows(events, raw_path, db_path)
        if restored != expected:
            raise RuntimeError("replacing the partial batch did not restore the full aggregate")
        outcomes.append(
            {"scenario": "partial_then_full_batch", "result": "full_aggregate_restored"}
        )

        corrected = [row.copy() for row in events]
        corrected[0]["is_test"] = not corrected[0]["is_test"]
        corrected_snapshot = _ingest_rows(corrected, raw_path, db_path)
        if corrected_snapshot == expected:
            raise RuntimeError("corrected full batch did not change the aggregate")
        outcomes.append({"scenario": "corrected_full_batch", "result": "accepted_as_replacement"})

        for scenario, delivery in (("duplicate_id_in_batch", corrected + [corrected[0]]),):
            before = _mart_snapshot(db_path)
            write_jsonl(raw_path, delivery)
            try:
                ingest(raw_path, db_path)
            except ValueError as exc:
                if "duplicate event_id" not in str(exc):
                    raise
            else:
                raise RuntimeError(f"{scenario} was accepted by the event contract")
            if _mart_snapshot(db_path) != before:
                raise RuntimeError(f"{scenario} changed the previously accepted mart")
            outcomes.append({"scenario": scenario, "result": "rejected_without_state_change"})

    return {"seed": seed, "event_count": event_count, "scenarios": outcomes}

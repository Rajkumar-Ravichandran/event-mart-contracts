import tempfile
from pathlib import Path

import pytest

from eventmart.generate import generate_events, write_jsonl
from eventmart.pipeline import ingest
from eventmart.quality import run_quality_checks


def test_ingest_builds_mart() -> None:
    with tempfile.TemporaryDirectory() as td:
        raw = Path(td) / "events.jsonl"
        db = Path(td) / "wh.duckdb"
        write_jsonl(raw, generate_events(500, seed=1))
        out = ingest(raw, db)
        assert out["raw_rows"] == 500
        assert out["mart_rows"] > 0
        assert not run_quality_checks(db)


def test_contract_rejects_bad_rows() -> None:
    with tempfile.TemporaryDirectory() as td:
        raw = Path(td) / "bad.jsonl"
        write_jsonl(raw, generate_events(50, plant_bad_rows=True))
        with pytest.raises(ValueError, match="contract failed"):
            ingest(raw, Path(td) / "wh.duckdb")


def test_contract_rejects_empty_batch() -> None:
    with tempfile.TemporaryDirectory() as td:
        raw = Path(td) / "empty.jsonl"
        raw.write_text("\n", encoding="utf-8")

        with pytest.raises(ValueError, match="empty event batch"):
            ingest(raw, Path(td) / "wh.duckdb")


def test_contract_rejects_duplicate_ids_before_creating_warehouse() -> None:
    with tempfile.TemporaryDirectory() as td:
        raw = Path(td) / "duplicates.jsonl"
        db = Path(td) / "wh.duckdb"
        rows = generate_events(2, seed=3)
        rows[1]["event_id"] = rows[0]["event_id"]
        write_jsonl(raw, rows)

        with pytest.raises(ValueError, match="duplicate event_id"):
            ingest(raw, db)
        assert not db.exists()

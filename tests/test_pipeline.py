import tempfile
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest

from eventmart.contract import validate_batch, validate_event_dict
from eventmart.delivery import MAX_EVENT_COUNT, simulate_batch_replacements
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


def test_batch_simulation_is_deterministic_and_checks_failure_cases() -> None:
    first = simulate_batch_replacements(seed=37, event_count=30)
    second = simulate_batch_replacements(seed=37, event_count=30)

    assert first == second
    assert [scenario["scenario"] for scenario in first["scenarios"]] == [
        "initial_batch",
        "full_batch_replay",
        "row_order_permutation",
        "partial_then_full_batch",
        "corrected_full_batch",
        "duplicate_id_in_batch",
    ]
    assert [scenario["result"] for scenario in first["scenarios"]] == [
        "accepted",
        "same_aggregate",
        "same_aggregate",
        "full_aggregate_restored",
        "accepted_as_replacement",
        "rejected_without_state_change",
    ]


def test_batch_simulation_requires_a_bounded_event_count() -> None:
    with pytest.raises(ValueError, match="between 2"):
        simulate_batch_replacements(event_count=1)
    with pytest.raises(ValueError, match=str(MAX_EVENT_COUNT)):
        simulate_batch_replacements(event_count=MAX_EVENT_COUNT + 1)


def test_mart_counts_test_rows_without_including_them_as_contacts(tmp_path: Path) -> None:
    rows = generate_events(2, seed=23)
    rows[0]["event_date"] = rows[1]["event_date"]
    rows[0]["channel"] = rows[1]["channel"]
    rows[0]["is_test"] = False
    rows[1]["is_test"] = True
    raw = tmp_path / "events.jsonl"
    db = tmp_path / "warehouse.duckdb"
    write_jsonl(raw, rows)

    ingest(raw, db)

    con = duckdb.connect(str(db), read_only=True)
    try:
        contact_count, avg_duration, test_rows = con.execute(
            "SELECT contact_count, avg_duration_sec, test_rows FROM mart_daily"
        ).fetchone()
    finally:
        con.close()
    assert contact_count == 1
    assert avg_duration == rows[0]["duration_sec"]
    assert test_rows == 1
    assert not run_quality_checks(db)


def test_contract_rejects_bad_rows() -> None:
    with tempfile.TemporaryDirectory() as td:
        raw = Path(td) / "bad.jsonl"
        write_jsonl(raw, generate_events(50, plant_bad_rows=True))
        with pytest.raises(ValueError, match="contract failed"):
            ingest(raw, Path(td) / "wh.duckdb")


@pytest.mark.parametrize(
    ("field", "value"),
    [("duration_sec", True), ("duration_sec", "300"), ("event_id", 12345678)],
)
def test_contract_rejects_coercible_wrong_types(field: str, value: object) -> None:
    row = generate_events(1, seed=9)[0]
    row[field] = value

    with pytest.raises(ValueError):
        validate_event_dict(row)


def test_contract_rejects_whitespace_only_event_id() -> None:
    row = generate_events(1, seed=10)[0]
    row["event_id"] = " " * 8

    with pytest.raises(ValueError, match="event_id must not be blank"):
        validate_event_dict(row)


def test_contract_rejects_uncontracted_event_fields() -> None:
    row = generate_events(1, seed=11)[0]
    row["customer_email"] = "private@example.com"

    with pytest.raises(ValueError, match="Extra inputs are not permitted"):
        validate_event_dict(row)


def test_batch_contract_reports_unsupported_date_as_row_error() -> None:
    row = generate_events(1, seed=12)[0]
    row["event_date"] = 20250407

    events, errors = validate_batch([row])

    assert events == []
    assert len(errors) == 1 and errors[0].startswith("row 0:")


@pytest.mark.parametrize(
    "timestamp",
    [datetime(2025, 4, 7), datetime(2025, 4, 7, tzinfo=UTC)],
)
def test_contract_rejects_timestamps_for_daily_event_date(timestamp: datetime) -> None:
    row = generate_events(1, seed=13)[0]
    row["event_date"] = timestamp

    with pytest.raises(ValueError, match="calendar date, not a timestamp"):
        validate_event_dict(row)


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


def test_failed_mart_refresh_rolls_back_raw_table(monkeypatch) -> None:
    with tempfile.TemporaryDirectory() as td:
        raw = Path(td) / "events.jsonl"
        db = Path(td) / "wh.duckdb"
        write_jsonl(raw, generate_events(5, seed=1))
        ingest(raw, db)
        original_connect = duckdb.connect
        baseline = original_connect(str(db), read_only=True)
        try:
            previous_mart_count = baseline.execute(
                "SELECT SUM(contact_count) FROM mart_daily"
            ).fetchone()[0]
        finally:
            baseline.close()

        class FailingMartConnection:
            def __init__(self, connection):
                self.connection = connection

            def register(self, *args, **kwargs):
                return self.connection.register(*args, **kwargs)

            def execute(self, query, *args, **kwargs):
                if "CREATE OR REPLACE TABLE mart_daily" in query:
                    raise RuntimeError("simulated mart refresh failure")
                return self.connection.execute(query, *args, **kwargs)

            def close(self):
                self.connection.close()

        monkeypatch.setattr(
            duckdb,
            "connect",
            lambda path: FailingMartConnection(original_connect(path)),
        )
        write_jsonl(raw, generate_events(9, seed=2))

        with pytest.raises(RuntimeError, match="simulated mart refresh failure"):
            ingest(raw, db)

        con = original_connect(str(db), read_only=True)
        try:
            assert con.execute("SELECT COUNT(*) FROM raw_events").fetchone()[0] == 5
            assert (
                con.execute("SELECT SUM(contact_count) FROM mart_daily").fetchone()[0]
                == previous_mart_count
            )
        finally:
            con.close()


def test_register_failure_preserves_original_error(monkeypatch, tmp_path: Path) -> None:
    class FailingRegisterConnection:
        closed = False

        def register(self, *args, **kwargs):
            raise RuntimeError("simulated dataframe registration failure")

        def execute(self, query, *args, **kwargs):
            raise AssertionError("no transaction should be attempted")

        def close(self):
            self.closed = True

    connection = FailingRegisterConnection()
    monkeypatch.setattr(duckdb, "connect", lambda path: connection)
    raw = tmp_path / "events.jsonl"
    write_jsonl(raw, generate_events(2, seed=17))

    with pytest.raises(RuntimeError, match="simulated dataframe registration failure"):
        ingest(raw, tmp_path / "warehouse.duckdb")

    assert connection.closed


def test_quality_check_closes_connection_when_query_fails(monkeypatch) -> None:
    class FailingConnection:
        closed = False

        def execute(self, query):
            raise RuntimeError("simulated quality query failure")

        def close(self):
            self.closed = True

    connection = FailingConnection()
    monkeypatch.setattr(duckdb, "connect", lambda path: connection)

    with pytest.raises(RuntimeError, match="simulated quality query failure"):
        run_quality_checks(Path("unused.duckdb"))

    assert connection.closed


def test_quality_check_detects_missing_aggregate_contacts() -> None:
    with tempfile.TemporaryDirectory() as td:
        raw = Path(td) / "events.jsonl"
        db = Path(td) / "wh.duckdb"
        write_jsonl(raw, generate_events(50, seed=4))
        ingest(raw, db)

        con = duckdb.connect(str(db))
        try:
            con.execute("DELETE FROM mart_daily WHERE channel = 'phone'")
        finally:
            con.close()

        errors = run_quality_checks(db)

        assert any("contact total" in error for error in errors)


def test_quality_check_detects_null_duration_after_warehouse_tampering() -> None:
    with tempfile.TemporaryDirectory() as td:
        raw = Path(td) / "events.jsonl"
        db = Path(td) / "wh.duckdb"
        write_jsonl(raw, generate_events(20, seed=14))
        ingest(raw, db)

        con = duckdb.connect(str(db))
        try:
            con.execute(
                "UPDATE raw_events SET duration_sec = NULL WHERE event_id = (SELECT event_id FROM raw_events LIMIT 1)"
            )
        finally:
            con.close()

        errors = run_quality_checks(db)

        assert any("duration value(s) outside contract range" in error for error in errors)


def test_quality_check_detects_unsupported_channel_even_when_mart_matches(
    tmp_path: Path,
) -> None:
    rows = generate_events(1, seed=41)
    raw = tmp_path / "events.jsonl"
    db = tmp_path / "warehouse.duckdb"
    write_jsonl(raw, rows)
    ingest(raw, db)

    con = duckdb.connect(str(db))
    try:
        event_date = rows[0]["event_date"]
        valid_channel = rows[0]["channel"]
        con.execute(
            "UPDATE raw_events SET channel = 'sms' WHERE event_date = ? AND channel = ?",
            [event_date, valid_channel],
        )
        con.execute(
            "UPDATE mart_daily SET channel = 'sms' WHERE event_date = ? AND channel = ?",
            [event_date, valid_channel],
        )
    finally:
        con.close()

    errors = run_quality_checks(db)

    assert any("unsupported channel" in error for error in errors)
    assert not any("aggregate rows do not match" in error for error in errors)


@pytest.mark.parametrize("duration", [-1, 7201])
def test_quality_check_detects_duration_outside_contract_range(
    tmp_path: Path, duration: int
) -> None:
    rows = generate_events(1, seed=32)
    rows[0]["is_test"] = False
    raw = tmp_path / "events.jsonl"
    db = tmp_path / "warehouse.duckdb"
    write_jsonl(raw, rows)
    ingest(raw, db)

    con = duckdb.connect(str(db))
    try:
        con.execute("UPDATE raw_events SET duration_sec = ?", [duration])
        con.execute("UPDATE mart_daily SET avg_duration_sec = ?", [duration])
    finally:
        con.close()

    errors = run_quality_checks(db)

    assert any("duration value(s) outside contract range [0, 7200]" in error for error in errors)
    assert not any("aggregate rows do not match" in error for error in errors)


def test_quality_check_detects_group_errors_that_preserve_contact_total() -> None:
    with tempfile.TemporaryDirectory() as td:
        raw = Path(td) / "events.jsonl"
        db = Path(td) / "wh.duckdb"
        write_jsonl(raw, generate_events(100, seed=24))
        ingest(raw, db)

        con = duckdb.connect(str(db))
        try:
            groups = con.execute(
                """SELECT event_date, channel, contact_count FROM mart_daily
                   WHERE contact_count > 0 ORDER BY event_date, channel LIMIT 2"""
            ).fetchall()
            assert len(groups) == 2
            for event_date, channel, delta in (
                (*groups[0][0:2], 1),
                (*groups[1][0:2], -1),
            ):
                con.execute(
                    "UPDATE mart_daily SET contact_count = contact_count + ? "
                    "WHERE event_date = ? AND channel = ?",
                    [delta, event_date, channel],
                )
        finally:
            con.close()

        errors = run_quality_checks(db)

        assert not any("contact total" in error for error in errors)
        assert any("aggregate rows do not match raw_events" in error for error in errors)


def test_ingest_reports_malformed_jsonl_line(tmp_path: Path) -> None:
    raw = tmp_path / "events.jsonl"
    raw.write_text('{"event_id":"valid001"}\nnot-json\n', encoding="utf-8")

    with pytest.raises(ValueError, match=r"events.jsonl on line 2: Expecting value"):
        ingest(raw, tmp_path / "warehouse.duckdb")

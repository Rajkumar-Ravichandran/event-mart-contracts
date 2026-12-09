"""Mart data quality checks."""

from __future__ import annotations

from pathlib import Path

import duckdb

from eventmart.pipeline import DB


def run_quality_checks(db_path: Path | None = None) -> list[str]:
    db = db_path or DB
    con = duckdb.connect(str(db))
    errors: list[str] = []
    try:
        dupes = con.execute(
            """
            SELECT COUNT(*) FROM (
                SELECT event_id FROM raw_events GROUP BY 1 HAVING COUNT(*) > 1
            )
            """
        ).fetchone()[0]
        if dupes:
            errors.append(f"duplicate event_id groups: {dupes}")

        null_channel = con.execute(
            "SELECT COUNT(*) FROM mart_daily WHERE channel IS NULL"
        ).fetchone()[0]
        if null_channel:
            errors.append("mart_daily has null channel")

        raw_contacts = con.execute("SELECT COUNT(*) FROM raw_events WHERE NOT is_test").fetchone()[
            0
        ]
        mart_contacts = con.execute(
            "SELECT COALESCE(SUM(contact_count), 0) FROM mart_daily"
        ).fetchone()[0]
        if raw_contacts != mart_contacts:
            errors.append(
                f"mart_daily contact total ({mart_contacts}) does not match "
                f"non-test raw_events ({raw_contacts})"
            )

        negative = con.execute("SELECT COUNT(*) FROM raw_events WHERE duration_sec < 0").fetchone()[
            0
        ]
        if negative:
            errors.append("raw_events has negative duration")
    finally:
        con.close()
    return errors

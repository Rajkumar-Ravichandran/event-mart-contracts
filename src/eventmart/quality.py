"""Mart data quality checks."""

from __future__ import annotations

from pathlib import Path

import duckdb

from eventmart.contract import Channel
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

        allowed_channels = [channel.value for channel in Channel]
        placeholders = ", ".join("?" for _ in allowed_channels)
        unsupported_channels = con.execute(
            f"SELECT COUNT(*) FROM raw_events WHERE channel NOT IN ({placeholders})",
            allowed_channels,
        ).fetchone()[0]
        if unsupported_channels:
            errors.append(
                f"raw_events has {unsupported_channels} unsupported channel value(s); "
                f"allowed channels are {', '.join(allowed_channels)}"
            )

        duplicate_grains = con.execute(
            """
            SELECT COUNT(*) FROM (
                SELECT event_date, channel FROM mart_daily
                GROUP BY event_date, channel HAVING COUNT(*) > 1
            )
            """
        ).fetchone()[0]
        if duplicate_grains:
            errors.append(f"mart_daily has duplicate event_date/channel groups: {duplicate_grains}")

        mismatched_groups = con.execute(
            """
            WITH expected AS (
                SELECT
                    event_date::DATE AS event_date,
                    channel,
                    COUNT(*) FILTER (WHERE NOT is_test) AS contact_count,
                    AVG(duration_sec) FILTER (WHERE NOT is_test)::DOUBLE AS avg_duration_sec,
                    SUM(CASE WHEN is_test THEN 1 ELSE 0 END) AS test_rows
                FROM raw_events
                GROUP BY 1, 2
            )
            SELECT COUNT(*)
            FROM expected e
            FULL OUTER JOIN mart_daily m USING (event_date, channel)
            WHERE e.event_date IS NULL OR m.event_date IS NULL
                OR e.contact_count IS DISTINCT FROM m.contact_count
                OR e.avg_duration_sec IS DISTINCT FROM m.avg_duration_sec
                OR e.test_rows IS DISTINCT FROM m.test_rows
            """
        ).fetchone()[0]
        if mismatched_groups:
            errors.append(
                "mart_daily aggregate rows do not match raw_events by event_date/channel: "
                f"{mismatched_groups} mismatched groups"
            )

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

        invalid_duration = con.execute(
            "SELECT COUNT(*) FROM raw_events "
            "WHERE duration_sec IS NULL OR duration_sec < 0 OR duration_sec > 7200"
        ).fetchone()[0]
        if invalid_duration:
            errors.append(
                f"raw_events has {invalid_duration} duration value(s) outside contract range [0, 7200]"
            )
    finally:
        con.close()
    return errors

# Event Mart Contracts — Implementation Plan

**Goal:** Ingest messy support events, enforce a schema contract, build a daily mart, and fail CI on drift.

**Architecture:** Pydantic event model → DuckDB raw table → SQL mart `mart_daily_volume`. Tests cover null spikes, duplicate ids, and schema violations.

**Tech Stack:** Python 3.11+, duckdb, pydantic, pytest, ruff.

## Tasks (wave 2)

- [x] Generator with planted defects flag
- [x] Contract validation gate
- [x] Mart build + golden row counts
- [x] `make check` runs generate → validate → mart → tests
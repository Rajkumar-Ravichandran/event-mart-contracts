"""Synthetic event generator."""

from __future__ import annotations

import json
import random
from datetime import date, timedelta
from pathlib import Path

from eventmart.contract import Channel


def generate_events(
    n: int = 2000,
    *,
    seed: int = 0,
    plant_bad_rows: bool = False,
) -> list[dict]:
    rng = random.Random(seed)
    start = date(2025, 10, 1)
    rows: list[dict] = []
    for i in range(n):
        d = start + timedelta(days=rng.randint(0, 30))
        rows.append(
            {
                "event_id": f"evt_{seed}_{i:05d}",
                "event_date": d.isoformat(),
                "channel": rng.choice(list(Channel)).value,
                "is_test": rng.random() < 0.05,
                "duration_sec": int(rng.expovariate(1 / 300)),
            }
        )
    if plant_bad_rows:
        rows[10]["duration_sec"] = -1
        rows[20]["channel"] = "sms"
    return rows


def write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row) + "\n")

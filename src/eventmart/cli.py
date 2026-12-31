"""CLI."""

from __future__ import annotations

import argparse
import json

from eventmart.delivery import simulate_batch_replacements
from eventmart.generate import generate_events, write_jsonl
from eventmart.pipeline import RAW, ingest, refresh_demo_data
from eventmart.quality import run_quality_checks


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Event mart with contracts")
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("refresh", help="Regenerate demo raw events")

    ing = sub.add_parser("ingest", help="Validate and build mart")
    ing.add_argument("--raw", type=str, default=None)

    bad = sub.add_parser("plant-bad", help="Write contract-breaking sample")
    bad.add_argument("-o", default=str(RAW))

    sub.add_parser("quality", help="Run mart quality checks")

    simulation = sub.add_parser(
        "simulate", help="Run deterministic complete-batch replacement checks"
    )
    simulation.add_argument("--seed", type=int, default=0)
    simulation.add_argument("--events", type=int, default=100)

    args = parser.parse_args(argv)
    if args.cmd == "refresh":
        refresh_demo_data()
        print(f"wrote {RAW}")
        return
    if args.cmd == "plant-bad":
        write_jsonl(__import__("pathlib").Path(args.o), generate_events(100, plant_bad_rows=True))
        print(f"wrote bad rows to {args.o}")
        return
    if args.cmd == "ingest":
        from pathlib import Path

        path = Path(args.raw) if args.raw else None
        print(json.dumps(ingest(path), indent=2))
        return
    if args.cmd == "simulate":
        print(
            json.dumps(
                simulate_batch_replacements(seed=args.seed, event_count=args.events), indent=2
            )
        )
        return
    errs = run_quality_checks()
    if errs:
        raise SystemExit("\n".join(errs))
    print("quality ok")


if __name__ == "__main__":
    main()

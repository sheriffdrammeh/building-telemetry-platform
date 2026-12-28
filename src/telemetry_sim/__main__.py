"""Command line: uv run python -m telemetry_sim --help"""

import argparse
import os
import sys
from collections.abc import Sequence
from datetime import datetime

from telemetry_sim.faults import ConfigError, parse_faults
from telemetry_sim.output import write_jsonl
from telemetry_sim.scenarios import parse_scenarios, write_answer_key
from telemetry_sim.sensor import format_timestamp
from telemetry_sim.simulator import DEFAULT_INTERVAL, DEFAULT_START, run


def _timestamp(text: str) -> datetime:
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"invalid timestamp {text!r}; expected a value such as 2026-12-22T08:00:00Z"
        ) from None


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="telemetry_sim",
        description="Generate a deterministic stream of sensor messages as JSONL.",
        epilog="injected_fault and sent_at are test metadata. The platform must "
        "never read injected_fault.",
        allow_abbrev=False,
    )
    parser.add_argument("--sensors", type=int, required=True, help="1 to 1000")
    parser.add_argument("--seed", type=int, required=True, help="0 or higher")
    parser.add_argument("--duration", type=int, required=True, help="simulated seconds")
    parser.add_argument(
        "--interval",
        type=int,
        default=DEFAULT_INTERVAL,
        help="seconds between messages from one sensor (default: %(default)s)",
    )
    parser.add_argument(
        "--start",
        type=_timestamp,
        default=DEFAULT_START,
        help=f"with timezone (default: {format_timestamp(DEFAULT_START)})",
    )
    parser.add_argument("--output", metavar="FILE", help="default: stdout")
    parser.add_argument(
        "--fault",
        action="append",
        default=[],
        metavar="TYPE=AMOUNT",
        help="repeatable; a decimal is a rate (duplicate=0.01), "
        "a number with x is an exact count (duplicate=5x)",
    )
    parser.add_argument(
        "--scenario",
        action="append",
        default=[],
        metavar="TYPE=COUNT",
        help="repeatable; offline=2x lets 2 sensors be silent for 45 to 60 minutes, "
        "co2_high=2x gives 2 rooms high CO2 for 20 to 40 minutes",
    )
    parser.add_argument(
        "--answer-key",
        metavar="FILE",
        help="write the episodes of the scenarios here; for tests only",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        result = run(
            sensors=args.sensors,
            seed=args.seed,
            duration=args.duration,
            interval=args.interval,
            start=args.start,
            faults=parse_faults(args.fault),
            scenarios=parse_scenarios(args.scenario),
        )
    except ConfigError as exc:
        parser.error(str(exc))

    if args.answer_key is not None:
        try:
            with open(args.answer_key, "w", encoding="utf-8", newline="\n") as file:
                write_answer_key(result.episodes, file)
        except OSError as exc:
            parser.error(f"cannot write {args.answer_key}: {exc.strerror}")
    if args.output is None:
        write_jsonl(result.lines, sys.stdout)
        sys.stdout.flush()
        return
    try:
        with open(args.output, "w", encoding="utf-8", newline="\n") as file:
            write_jsonl(result.lines, file)
    except OSError as exc:
        parser.error(f"cannot write {args.output}: {exc.strerror}")


if __name__ == "__main__":
    try:
        main()
    except BrokenPipeError:
        # The reader stopped early, for example `| head`. Point stdout at devnull
        # so that Python's flush at exit does not fail as well.
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        sys.exit(1)

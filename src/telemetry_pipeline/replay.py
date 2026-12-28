"""Validate dead letters again, for example after a validation bug was fixed.

    uv run python -m telemetry_pipeline.replay --mode emulator --dry-run

A message is judged exactly as when it arrived: with the identity that the broker
authenticated, and against its original enqueued time. The dead letter never changes;
every attempt is recorded in replay_attempts, together with the measurement in one
transaction. Running the same replay twice is therefore safe.
"""

import argparse
import json
import os
import sys
import uuid
from collections import Counter
from collections.abc import Sequence
from typing import Any

import psycopg

from telemetry_core.validation import ReasonCode, Rejection, validate
from telemetry_pipeline.consumer import IDENTITY_ERROR
from telemetry_pipeline.database import Connection, connect
from telemetry_pipeline.identity import IdentityMode
from telemetry_pipeline.migrate import MigrationError, require_current_schema
from telemetry_pipeline.settings import DatabaseRole, SettingsError, database_settings
from telemetry_pipeline.storage import (
    MESSAGE_KEY_CONFLICT,
    Refusal,
    store_measurements,
)

REPLAYABLE = frozenset(
    {
        ReasonCode.INVALID_JSON.value,
        ReasonCode.UNSUPPORTED_SCHEMA_VERSION.value,
        ReasonCode.SCHEMA_VIOLATION.value,
        ReasonCode.OUT_OF_RANGE.value,
        ReasonCode.FUTURE_TIMESTAMP.value,
    }
)
# Possibly a spoofing attempt, so someone must decide to include it. It is still
# compared with the authenticated identity, like every other message.
ONLY_WITH_FLAG = ReasonCode.IDENTITY_MISMATCH.value
NEVER = {
    ReasonCode.PAYLOAD_TOO_LARGE.value: "the payload was not stored",
    IDENTITY_ERROR: "there is no authenticated identity to validate against",
    MESSAGE_KEY_CONFLICT: "the message was valid, and the stored row still wins",
}
ALL_REASONS = sorted({*REPLAYABLE, ONLY_WITH_FLAG, *NEVER})

_BATCH = 300
_LOCK_ID = 7_305_002

_UNFINISHED = """
    FROM dead_letters AS d
    WHERE (%(id)s::bigint IS NULL OR d.id = %(id)s)
      AND NOT EXISTS (
          SELECT FROM replay_attempts AS a
          WHERE a.dead_letter_id = d.id AND a.result <> 'rejected'
      )
"""


class ReplayError(Exception):
    """The replay cannot run."""


def replay(
    connection: Connection,
    reasons: Sequence[str],
    *,
    dead_letter_id: int | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Replay the unfinished dead letters with these reason codes."""
    require_current_schema(connection)
    run_id = uuid.uuid4()
    results: Counter[str] = Counter()
    filters: dict[str, Any] = {"id": dead_letter_id, "reasons": list(reasons)}
    if not dry_run:
        locked = connection.execute("SELECT pg_try_advisory_lock(%s)", [_LOCK_ID])
        if locked.fetchone() != (True,):
            raise ReplayError("another replay is running")

    rows = connection.execute(
        f"SELECT d.reason, count(*) {_UNFINISHED} "
        "AND d.reason <> ALL(%(reasons)s) GROUP BY d.reason ORDER BY d.reason",
        filters,
    )
    skipped = dict(rows.fetchall())

    last_id = 0
    while True:
        with connection.transaction():
            if dry_run:
                # PostgreSQL itself now refuses every write.
                connection.execute("SET TRANSACTION READ ONLY")
            letters = connection.execute(
                "SELECT d.id, d.payload, d.authenticated_device_id, d.enqueued_at "
                f"{_UNFINISHED} AND d.reason = ANY(%(reasons)s) AND d.id > %(last)s "
                "ORDER BY d.id LIMIT %(limit)s",
                filters | {"last": last_id, "limit": _BATCH},
            ).fetchall()
            if not letters:
                break
            last_id = letters[-1][0]
            results.update(_replay_batch(connection, letters, run_id, dry_run))
    return {
        "run_id": str(run_id),
        "dry_run": dry_run,
        "results": dict(sorted(results.items())),
        "skipped": skipped,
    }


def _replay_batch(
    connection: Connection,
    letters: Sequence[tuple[Any, ...]],
    run_id: uuid.UUID,
    dry_run: bool,
) -> list[str]:
    attempts: dict[int, tuple[str, str | None, str | None]] = {}
    valid = []
    for letter_id, payload, identity, enqueued_at in letters:
        verdict = validate(payload, identity, now=enqueued_at)
        if isinstance(verdict, Rejection):
            attempts[letter_id] = ("rejected", verdict.reason.value, verdict.detail)
        else:
            valid.append((letter_id, verdict, enqueued_at))

    outcomes = store_measurements(
        connection,
        [(message, enqueued_at) for _, message, enqueued_at in valid],
        dry_run=dry_run,
    )
    for (letter_id, _, _), outcome in zip(valid, outcomes, strict=True):
        if isinstance(outcome, Refusal):
            attempts[letter_id] = ("conflict", outcome.reason, outcome.detail)
        else:
            attempts[letter_id] = (outcome, None, None)

    if not dry_run:
        with connection.cursor() as cursor:
            cursor.executemany(
                "INSERT INTO replay_attempts "
                "(dead_letter_id, run_id, result, reason, detail) "
                "VALUES (%s, %s, %s, %s, %s)",
                [(letter_id, run_id, *attempt) for letter_id, attempt in attempts.items()],
            )
    return [result for result, _, _ in attempts.values()]


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="telemetry_pipeline.replay",
        description="Validate dead letters again and store those that are now valid.",
        allow_abbrev=False,
    )
    parser.add_argument(
        "--mode", type=IdentityMode, choices=list(IdentityMode), required=True
    )
    parser.add_argument(
        "--reason",
        action="append",
        choices=ALL_REASONS,
        help="repeatable (default: every code that can be replayed without a flag)",
    )
    parser.add_argument("--id", type=int, metavar="N", help="only this dead letter")
    parser.add_argument(
        "--dry-run", action="store_true", help="show the results and write nothing"
    )
    parser.add_argument(
        "--include-identity-mismatch",
        action="store_true",
        help=f"also replay {ONLY_WITH_FLAG}, which may be a spoofing attempt; the "
        "identity is still checked",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    parser = _build_parser()
    args = parser.parse_args(argv)
    for reason in args.reason or ():
        if reason in NEVER:
            parser.error(f"{reason} cannot be replayed: {NEVER[reason]}")
        if reason == ONLY_WITH_FLAG and not args.include_identity_mismatch:
            parser.error(f"{reason} requires --include-identity-mismatch")
    reasons = set(args.reason or REPLAYABLE)
    if args.include_identity_mismatch:
        reasons.add(ONLY_WITH_FLAG)

    try:
        settings = database_settings(args.mode, DatabaseRole.REPLAY, os.environ)
        with connect(settings) as connection:
            summary = replay(
                connection,
                sorted(reasons),
                dead_letter_id=args.id,
                dry_run=args.dry_run,
            )
    except (SettingsError, MigrationError, ReplayError, psycopg.Error) as exc:
        # Finished batches stay stored, and the next run continues after them.
        sys.exit(f"replay: {exc}")
    print(json.dumps(summary))


if __name__ == "__main__":
    main()

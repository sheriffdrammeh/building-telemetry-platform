"""Replay against the local PostgreSQL. Requires `make up`.

Each test replays only its own dead letter, by id.
"""

import json
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from database_access import connect_as

from telemetry_pipeline.database import Connection
from telemetry_pipeline.replay import (
    ONLY_WITH_FLAG,
    REPLAYABLE,
    ReplayError,
    main,
    replay,
)
from telemetry_pipeline.settings import DatabaseRole
from telemetry_pipeline.storage import Received, Refusal, Source, store_batch

pytestmark = pytest.mark.integration

# Long ago, so that "now" would give another answer than the enqueued time.
ENQUEUED = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
DEVICE_ID = "sensor-test"


@pytest.fixture
def owner() -> Iterator[Connection]:
    with connect_as(DatabaseRole.MIGRATOR) as connection:
        yield connection


@pytest.fixture
def replayer() -> Iterator[Connection]:
    with connect_as(DatabaseRole.REPLAY) as connection:
        yield connection


def dead_letter(
    owner: Connection,
    boot_id: str,
    reason: str = "schema_violation",
    *,
    device_id: str = DEVICE_ID,
    measured_at: datetime = ENQUEUED,
    temperature: float = 21,
) -> int:
    """Store a message as if an old version had rejected it, and return its id.

    By default the current version accepts it, like after a fixed validation bug.
    """
    payload = json.dumps(
        {
            "schema_version": 1,
            "device_id": device_id,
            "boot_id": boot_id,
            "sequence_number": 1,
            "measured_at": measured_at.isoformat(),
            "measurements": {"temperature": temperature, "humidity": 45, "co2": 600},
        }
    ).encode()
    event_hub = f"test-{uuid.uuid4()}"
    source = Source("localhost", event_hub, "0", "1", 1, ENQUEUED)
    with connect_as(DatabaseRole.CONSUMER) as consumer:
        store_batch(
            consumer, [Received(source, payload, DEVICE_ID, Refusal(reason, "old"))]
        )
    [(letter_id,)] = owner.execute(
        "SELECT id FROM dead_letters WHERE event_hub = %s", [event_hub]
    )
    return letter_id


@pytest.fixture
def boot_id() -> str:
    return str(uuid.uuid4())


def run(connection: Connection, letter_id: int, **options: Any) -> dict[str, int]:
    options = {"reasons": sorted(REPLAYABLE)} | options
    return replay(connection, dead_letter_id=letter_id, **options)["results"]


def attempts(owner: Connection, letter_id: int) -> list[tuple[str, str | None]]:
    return owner.execute(
        "SELECT result, reason FROM replay_attempts WHERE dead_letter_id = %s "
        "ORDER BY id",
        [letter_id],
    ).fetchall()


def measurement(owner: Connection, boot_id: str) -> tuple[Any, ...] | None:
    return owner.execute(
        "SELECT device_id, temperature, enqueued_at FROM measurements "
        "WHERE boot_id = %s",
        [boot_id],
    ).fetchone()


def test_replay_is_idempotent(owner, replayer, boot_id):
    letter_id = dead_letter(owner, boot_id)
    select = "SELECT * FROM dead_letters WHERE id = %s"
    original = owner.execute(select, [letter_id]).fetchone()

    assert run(replayer, letter_id) == {"stored": 1}
    assert measurement(owner, boot_id) == (DEVICE_ID, 21, ENQUEUED)
    assert run(replayer, letter_id) == {}
    assert attempts(owner, letter_id) == [("stored", None)]
    # The dead letter itself never changes.
    assert owner.execute(select, [letter_id]).fetchone() == original


def test_dry_run_writes_nothing(owner, replayer, boot_id):
    def counts() -> list[int]:
        tables = ("measurements", "dead_letters", "replay_attempts")
        return [owner.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in tables]

    letter_id = dead_letter(owner, boot_id)
    before = counts()
    assert run(replayer, letter_id, dry_run=True) == {"stored": 1}
    assert counts() == before
    # The prediction was right.
    assert run(replayer, letter_id) == {"stored": 1}


def test_still_rejected_message_can_be_replayed_again(owner, replayer, boot_id):
    letter_id = dead_letter(owner, boot_id, "out_of_range", temperature=500)
    for _ in range(2):
        assert run(replayer, letter_id) == {"rejected": 1}
    assert attempts(owner, letter_id) == [("rejected", "out_of_range")] * 2
    assert measurement(owner, boot_id) is None


def test_clock_ahead_stays_rejected_later(owner, replayer, boot_id):
    ahead = ENQUEUED + timedelta(hours=1)
    assert ahead < datetime.now(UTC)  # By now, that time has passed.
    letter_id = dead_letter(owner, boot_id, "future_timestamp", measured_at=ahead)
    assert run(replayer, letter_id) == {"rejected": 1}
    assert attempts(owner, letter_id) == [("rejected", "future_timestamp")]
    assert measurement(owner, boot_id) is None


def test_identity_mismatch_needs_the_flag(owner, replayer, boot_id):
    letter_id = dead_letter(owner, boot_id, ONLY_WITH_FLAG, device_id="sensor-other")
    summary = replay(replayer, sorted(REPLAYABLE), dead_letter_id=letter_id)
    assert summary["results"] == {}
    assert summary["skipped"] == {"identity_mismatch": 1}
    assert attempts(owner, letter_id) == []

    # The flag only selects the row. The stored identity still decides.
    assert run(replayer, letter_id, reasons=[ONLY_WITH_FLAG]) == {"rejected": 1}
    assert attempts(owner, letter_id) == [("rejected", "identity_mismatch")]
    assert measurement(owner, boot_id) is None


def test_replayed_message_that_was_stored_meanwhile(owner, replayer, boot_id):
    first = dead_letter(owner, boot_id)
    same = dead_letter(owner, boot_id)
    different = dead_letter(owner, boot_id, temperature=22)
    assert run(replayer, first) == {"stored": 1}
    for dry_run in (True, False):
        assert run(replayer, same, dry_run=dry_run) == {"duplicate": 1}
        assert run(replayer, different, dry_run=dry_run) == {"conflict": 1}
    assert attempts(owner, different) == [("conflict", "message_key_conflict")]
    assert measurement(owner, boot_id) == (DEVICE_ID, 21, ENQUEUED)


def test_only_one_replay_at_a_time(owner, replayer, boot_id):
    letter_id = dead_letter(owner, boot_id)
    run(replayer, letter_id)  # Its session keeps the lock until it is closed.
    with connect_as(DatabaseRole.REPLAY) as second:
        with pytest.raises(ReplayError, match="another replay is running"):
            run(second, letter_id)


def test_command_line(owner, boot_id, capsys):
    letter_id = dead_letter(owner, boot_id)
    main(["--mode", "emulator", "--id", str(letter_id)])
    summary = json.loads(capsys.readouterr().out)
    assert summary["results"] == {"stored": 1}
    [(run_id,)] = owner.execute(
        "SELECT run_id::text FROM replay_attempts WHERE dead_letter_id = %s",
        [letter_id],
    )
    assert summary["run_id"] == run_id

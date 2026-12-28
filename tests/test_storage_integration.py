"""Storage, roles and migrations against the local PostgreSQL. Requires `make up`."""

import json
import threading
import time
import uuid
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest
from database_access import connect_as

from telemetry_core.validation import Rejection, validate
from telemetry_pipeline.database import Connection
from telemetry_pipeline.migrate import (
    MigrationError,
    load_migrations,
    migrate,
    require_current_schema,
)
from telemetry_pipeline.settings import DatabaseRole
from telemetry_pipeline.storage import (
    DUPLICATE,
    MESSAGE_KEY_CONFLICT,
    STORED,
    Received,
    Refusal,
    Source,
    store_batch,
)

pytestmark = pytest.mark.integration

NOW = datetime(2026, 12, 28, 10, 0, tzinfo=UTC)
DEVICE_ID = "sensor-test"


class Sender:
    """Builds events with keys and a source that no other test uses."""

    def __init__(self) -> None:
        self.boot_id = str(uuid.uuid4())
        self.event_hub = f"test-{self.boot_id}"
        self.sent = 0

    def event(
        self,
        sequence_number: int = 1,
        *,
        payload: bytes | None = None,
        measured_at: str = "2026-12-28T09:00:00Z",
        **measurements: float,
    ) -> Received:
        values = {"temperature": 21.5, "humidity": 45.0, "co2": 600} | measurements
        if payload is None:
            payload = json.dumps(
                {
                    "schema_version": 1,
                    "device_id": DEVICE_ID,
                    "boot_id": self.boot_id,
                    "sequence_number": sequence_number,
                    "measured_at": measured_at,
                    "measurements": values,
                }
            ).encode()
        verdict: Any = validate(payload, DEVICE_ID, NOW)
        if isinstance(verdict, Rejection):
            verdict = Refusal(verdict.reason.value, verdict.detail)
        self.sent += 1
        source = Source(
            "localhost", self.event_hub, "0", str(self.sent), self.sent, NOW
        )
        return Received(source, payload, DEVICE_ID, verdict)


@pytest.fixture
def sender() -> Sender:
    return Sender()


@pytest.fixture
def owner() -> Iterator[Connection]:
    with connect_as(DatabaseRole.MIGRATOR) as connection:
        yield connection


@pytest.fixture
def consumer() -> Iterator[Connection]:
    with connect_as(DatabaseRole.CONSUMER) as connection:
        yield connection


@pytest.fixture
def other_consumer() -> Iterator[Connection]:
    with connect_as(DatabaseRole.CONSUMER) as connection:
        yield connection


def measurements(owner: Connection, sender: Sender) -> list[tuple[Any, ...]]:
    return owner.execute(
        "SELECT sequence_number, measured_at, temperature, humidity, co2, enqueued_at "
        "FROM measurements WHERE boot_id = %s ORDER BY sequence_number",
        [sender.boot_id],
    ).fetchall()


def dead_letters(owner: Connection, sender: Sender) -> list[tuple[str, str]]:
    return owner.execute(
        "SELECT reason, detail FROM dead_letters WHERE event_hub = %s ORDER BY id",
        [sender.event_hub],
    ).fetchall()


# Effectively once


def test_same_batch_twice_gives_the_same_rows(consumer, owner, sender):
    batch = [sender.event(n) for n in range(1, 301)]
    batch[5] = sender.event(6, temperature=500)
    assert store_batch(consumer, batch).count(STORED) == 299
    before = measurements(owner, sender), dead_letters(owner, sender)

    outcomes = store_batch(consumer, batch)
    assert outcomes.count(DUPLICATE) == 299
    assert outcomes[5] == "out_of_range"
    assert (measurements(owner, sender), dead_letters(owner, sender)) == before
    assert (len(before[0]), len(before[1])) == (299, 1)


def test_values_come_back_exactly(consumer, owner, sender):
    exact = {"temperature": 0.1 + 0.2, "humidity": 1 / 3, "co2": 1e-300}
    event = sender.event(2**63 - 1, measured_at="0001-01-01T00:00:00.000001Z", **exact)
    assert store_batch(consumer, [event]) == [STORED]
    measured_at = datetime(1, 1, 1, 0, 0, 0, 1, tzinfo=UTC)
    assert measurements(owner, sender) == [
        (2**63 - 1, measured_at, *exact.values(), NOW)
    ]
    assert store_batch(consumer, [event]) == [DUPLICATE]


def test_reformatted_resend_is_a_duplicate(consumer, owner, sender):
    original = sender.event(measured_at="2026-12-28T09:00:00Z", co2=600)
    resend = sender.event(measured_at="2026-12-28T11:00:00.000+02:00", co2=600.0)
    assert original.payload != resend.payload
    assert store_batch(consumer, [original]) == [STORED]
    assert store_batch(consumer, [resend]) == [DUPLICATE]
    assert dead_letters(owner, sender) == []


# Conflicts


@pytest.mark.parametrize("same_batch", [True, False])
def test_same_key_with_other_content_is_dead_lettered(
    consumer, owner, sender, same_batch
):
    first = sender.event(temperature=21)
    second = sender.event(temperature=22, measured_at="2026-12-28T09:00:01Z")
    if same_batch:
        outcomes = store_batch(consumer, [first, second])
    else:
        outcomes = store_batch(consumer, [first]) + store_batch(consumer, [second])
    assert outcomes == [STORED, MESSAGE_KEY_CONFLICT]

    # A redelivery changes nothing.
    assert store_batch(consumer, [first, second]) == [DUPLICATE, MESSAGE_KEY_CONFLICT]
    assert [row[2] for row in measurements(owner, sender)] == [21]
    assert dead_letters(owner, sender) == [
        (
            MESSAGE_KEY_CONFLICT,
            "differs from the stored row in: measured_at, temperature",
        )
    ]


class Write(threading.Thread):
    """Stores a batch on another connection, and waits there for a lock."""

    def __init__(self, connection: Connection, batch: list[Received]) -> None:
        super().__init__(daemon=True)
        self.connection, self.batch = connection, batch
        self.outcomes: list[str] | None = None

    def run(self) -> None:
        self.outcomes = store_batch(self.connection, self.batch)

    def wait_until_blocked(self, owner: Connection) -> None:
        deadline = time.monotonic() + 5
        pid = self.connection.info.backend_pid
        while True:
            [(blockers,)] = owner.execute("SELECT pg_blocking_pids(%s)", [pid])
            if blockers:
                return
            assert time.monotonic() < deadline, "the second writer did not wait"
            time.sleep(0.01)

    def result(self) -> list[str] | None:
        self.join(8)
        assert not self.is_alive()
        return self.outcomes


def write_concurrently(
    consumer: Connection,
    other_consumer: Connection,
    owner: Connection,
    first: Received,
    second: Received,
    end: str,
) -> tuple[list[str], list[str] | None]:
    consumer.execute("BEGIN")
    outcome = store_batch(consumer, [first])  # Not committed: BEGIN is still open.
    write = Write(other_consumer, [second])
    write.start()
    write.wait_until_blocked(owner)
    consumer.execute(end)
    return outcome, write.result()


def test_concurrent_identical_writes(consumer, other_consumer, owner, sender):
    outcomes = write_concurrently(
        consumer, other_consumer, owner, sender.event(), sender.event(), "COMMIT"
    )
    assert outcomes == ([STORED], [DUPLICATE])
    assert len(measurements(owner, sender)) == 1
    assert dead_letters(owner, sender) == []


@pytest.mark.parametrize(("winner", "loser"), [(21, 22), (22, 21)])
def test_concurrent_different_writes(
    consumer, other_consumer, owner, sender, winner, loser
):
    first, second = sender.event(temperature=winner), sender.event(temperature=loser)
    outcomes = write_concurrently(
        consumer, other_consumer, owner, first, second, "COMMIT"
    )
    assert outcomes == ([STORED], [MESSAGE_KEY_CONFLICT])
    assert [row[2] for row in measurements(owner, sender)] == [winner]
    assert [reason for reason, _ in dead_letters(owner, sender)] == [
        MESSAGE_KEY_CONFLICT
    ]


def test_concurrent_write_after_a_rollback(consumer, other_consumer, owner, sender):
    first, second = sender.event(temperature=21), sender.event(temperature=22)
    outcomes = write_concurrently(
        consumer, other_consumer, owner, first, second, "ROLLBACK"
    )
    assert outcomes[1] == [STORED]
    assert [row[2] for row in measurements(owner, sender)] == [22]
    assert dead_letters(owner, sender) == []


def test_the_same_event_on_two_consumers_gives_one_dead_letter(
    consumer, other_consumer, owner, sender
):
    # A partition handover: both have the same redelivered event.
    event = sender.event(payload=b"not json")
    outcomes = write_concurrently(
        consumer, other_consumer, owner, event, event, "COMMIT"
    )
    assert outcomes == (["invalid_json"], ["invalid_json"])
    assert len(dead_letters(owner, sender)) == 1


# Dead letters


def test_redelivered_rejection_gives_one_row(consumer, owner, sender):
    event = sender.event(payload=b"not json")
    for _ in range(2):
        assert store_batch(consumer, [event]) == ["invalid_json"]
    assert len(dead_letters(owner, sender)) == 1


def test_rejections_do_not_collide_after_an_emulator_restart(consumer, owner, sender):
    # After a restart the sequence numbers and offsets begin again, but time does not.
    before = sender.event(payload=b"before")
    later = replace(before.source, enqueued_at=NOW + timedelta(minutes=1))
    after = replace(before, source=later, payload=b"after")
    for event in (before, after, before, after):
        store_batch(consumer, [event])
    rows = owner.execute(
        "SELECT payload FROM dead_letters WHERE event_hub = %s ORDER BY id",
        [sender.event_hub],
    )
    assert rows.fetchall() == [(b"before",), (b"after",)]


def test_dead_letter_stores_the_whole_context(consumer, owner, sender):
    event = sender.event(payload=b"\x00\xff not json")
    store_batch(consumer, [event])
    row = owner.execute(
        "SELECT reason, payload, payload_size, payload_prefix, authenticated_device_id, "
        "namespace, partition_id, event_offset, event_sequence_number, enqueued_at "
        "FROM dead_letters WHERE event_hub = %s",
        [sender.event_hub],
    ).fetchone()
    assert row == (
        *("invalid_json", b"\x00\xff not json", 11, None, DEVICE_ID),
        *("localhost", "0", "1", 1, NOW),
    )


@pytest.mark.parametrize("identity", [DEVICE_ID, None])
def test_too_large_payload_is_not_stored(consumer, owner, sender, identity):
    event = sender.event(payload=b"x" * 5000)
    if identity is None:
        # The identity is checked first, so this reason can come with any size.
        refusal = Refusal("identity_error", "missing")
        event = replace(event, authenticated_device_id=None, verdict=refusal)
    store_batch(consumer, [event])
    row = owner.execute(
        "SELECT payload, payload_size, payload_prefix, length(payload_sha256) "
        "FROM dead_letters WHERE event_hub = %s",
        [sender.event_hub],
    ).fetchone()
    assert row == (None, 5000, b"x" * 256, 32)


# Roles


def assert_denied(connection: Connection, statements: list[str]) -> None:
    for statement in statements:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            connection.execute(statement)


CHANGES = [
    "UPDATE measurements SET co2 = 0",
    "DELETE FROM measurements",
    "TRUNCATE measurements",
    "DROP TABLE measurements",
    "ALTER TABLE measurements ADD COLUMN extra text",
    "UPDATE dead_letters SET reason = 'x'",
    "DELETE FROM dead_letters",
    "DELETE FROM replay_attempts",
    "UPDATE replay_attempts SET result = 'stored'",
    "DELETE FROM schema_migrations",
    "CREATE TABLE extra (id int)",
    "CREATE TABLE public.extra (id int)",
    "CREATE TEMPORARY TABLE extra (id int)",
    "CREATE SCHEMA extra",
]


def test_consumer_role_limits(consumer):
    assert_denied(
        consumer,
        [
            *CHANGES,
            "SELECT payload FROM dead_letters",
            "SELECT * FROM replay_attempts",
        ],
    )


def test_replay_role_limits():
    with connect_as(DatabaseRole.REPLAY) as connection:
        assert_denied(
            connection,
            [
                *CHANGES,
                "INSERT INTO dead_letters (reason) VALUES ('x')",
            ],
        )


# Migrations


def test_migrations_run_twice(owner):
    assert migrate(owner, load_migrations()) == []


def test_edited_migration_is_refused(owner):
    first, *rest = load_migrations()
    edited = replace(first, sql=first.sql + b"\n-- edited")
    with pytest.raises(MigrationError, match="was changed after it was applied"):
        migrate(owner, [edited, *rest])


def test_failed_migration_leaves_nothing_behind(owner):
    migrations = load_migrations()
    broken = replace(
        migrations[-1],
        version=len(migrations) + 1,
        sql=b"CREATE TABLE half_done (id int); SELECT broken",
    )
    with pytest.raises(psycopg.errors.UndefinedColumn):
        migrate(owner, [*migrations, broken])
    assert owner.execute("SELECT to_regclass('half_done')").fetchone() == (None,)


def test_consumer_refuses_an_old_schema(consumer, monkeypatch):
    require_current_schema(consumer)
    newer = [*load_migrations(), None]
    monkeypatch.setattr("telemetry_pipeline.migrate.load_migrations", lambda: newer)
    with pytest.raises(MigrationError, match="is required"):
        require_current_schema(consumer)

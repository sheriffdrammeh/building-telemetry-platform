"""Store each message once, however often it is delivered.

The statements are correct under READ COMMITTED, PostgreSQL's default isolation
level, also when two consumers write the same key at the same time:

- INSERT ... ON CONFLICT DO NOTHING waits for another transaction that has inserted
  the same key. If that one rolls back, the row is inserted here. If it commits,
  nothing is inserted and the key is not returned.
- The SELECT that follows is a new statement with a new snapshot, so it sees the row
  that the other transaction committed. Both in one statement would use a snapshot
  from before that commit, and miss the row.
"""

import hashlib
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

import psycopg

from telemetry_core.models import ValidMessage
from telemetry_core.validation import MAX_PAYLOAD_BYTES, message_key
from telemetry_pipeline.database import Connection
from telemetry_pipeline.migrate import require_current_schema

STORED = "stored"
DUPLICATE = "duplicate"
# Recorded next to the reason codes from telemetry_core, which cannot detect it.
MESSAGE_KEY_CONFLICT = "message_key_conflict"

PAYLOAD_PREFIX_BYTES = 256

type MessageKey = tuple[str, UUID, int]


@dataclass(frozen=True, slots=True)
class Source:
    """Where an event came from. Identifies a dead letter when it is redelivered.

    Sequence numbers start again when the emulator restarts, so enqueued_at is part
    of the identity. The offset is only informative.
    """

    namespace: str
    event_hub: str
    partition_id: str
    offset: str | None
    sequence_number: int
    enqueued_at: datetime


@dataclass(frozen=True, slots=True)
class Refusal:
    """Why a message goes to the dead-letter table."""

    reason: str
    detail: str


@dataclass(frozen=True, slots=True)
class Received:
    """An event after validation, ready to be stored."""

    source: Source
    payload: bytes
    authenticated_device_id: str | None
    verdict: ValidMessage | Refusal


class RowDisappeared(psycopg.OperationalError):
    """A stored row was deleted between two statements. Trying again resolves it."""


def _values(message: ValidMessage) -> tuple[datetime, float, float, float]:
    """What must be equal for a resend to be harmless. The order matches _VALUES."""
    measurements = message.measurements
    return (
        message.measured_at,
        measurements.temperature,
        measurements.humidity,
        measurements.co2,
    )


_VALUES = ("measured_at", "temperature", "humidity", "co2")

# Sorted by key, so that two batches with the same keys lock them in the same order
# and cannot deadlock.
_INSERT_MEASUREMENTS = """
    INSERT INTO measurements (
        device_id, boot_id, sequence_number, measured_at, enqueued_at,
        temperature, humidity, co2
    )
    SELECT * FROM unnest(
        %s::text[], %s::uuid[], %s::bigint[], %s::timestamptz[], %s::timestamptz[],
        %s::float8[], %s::float8[], %s::float8[]
    ) AS new (
        device_id, boot_id, sequence_number, measured_at, enqueued_at,
        temperature, humidity, co2
    )
    ORDER BY device_id, boot_id, sequence_number
    ON CONFLICT (device_id, boot_id, sequence_number) DO NOTHING
    RETURNING device_id, boot_id, sequence_number
"""

_SELECT_MEASUREMENTS = """
    SELECT device_id, boot_id, sequence_number,
           measured_at, temperature, humidity, co2
    FROM measurements
    JOIN unnest(%s::text[], %s::uuid[], %s::bigint[])
        AS wanted (device_id, boot_id, sequence_number)
        USING (device_id, boot_id, sequence_number)
"""

_INSERT_DEAD_LETTERS = """
    INSERT INTO dead_letters (
        reason, detail, payload, payload_size, payload_sha256, payload_prefix,
        authenticated_device_id, namespace, event_hub, partition_id,
        event_offset, event_sequence_number, enqueued_at
    )
    SELECT * FROM unnest(
        %s::text[], %s::text[], %s::bytea[], %s::integer[], %s::bytea[], %s::bytea[],
        %s::text[], %s::text[], %s::text[], %s::text[],
        %s::text[], %s::bigint[], %s::timestamptz[]
    ) AS new (
        reason, detail, payload, payload_size, payload_sha256, payload_prefix,
        authenticated_device_id, namespace, event_hub, partition_id,
        event_offset, event_sequence_number, enqueued_at
    )
    ORDER BY namespace, event_hub, partition_id, event_sequence_number, enqueued_at
    ON CONFLICT (
        namespace, event_hub, partition_id, event_sequence_number, enqueued_at
    ) DO NOTHING
"""


def _columns(rows: Sequence[Sequence[Any]]) -> list[list[Any]]:
    return [list(column) for column in zip(*rows, strict=True)]


def store_measurements(
    connection: Connection,
    messages: Sequence[tuple[ValidMessage, datetime]],
    *,
    dry_run: bool = False,
) -> list[str | Refusal]:
    """Store messages with their enqueued time, inside the caller's transaction.

    Returns STORED, DUPLICATE or a conflict for each message. If a key occurs more
    than once, its first message counts. A dry run only reads, and reports what
    would have happened.
    """
    if not messages:
        return []

    first: dict[MessageKey, int] = {}
    for index, (message, _) in enumerate(messages):
        first.setdefault(message_key(message), index)

    new: set[MessageKey] = set()
    if not dry_run:
        rows = [
            (*key, messages[index][0].measured_at, messages[index][1])
            + _values(messages[index][0])[1:]
            for key, index in first.items()
        ]
        new = set(connection.execute(_INSERT_MEASUREMENTS, _columns(rows)).fetchall())

    # Everything except the first message of a new key must be compared.
    compare = {
        message_key(message)
        for index, (message, _) in enumerate(messages)
        if message_key(message) not in new or first[message_key(message)] != index
    }
    stored: dict[MessageKey, tuple[Any, ...]] = {}
    if compare:
        found = connection.execute(_SELECT_MEASUREMENTS, _columns(list(compare)))
        stored = {row[:3]: row[3:] for row in found}
    if dry_run:
        new = first.keys() - stored.keys()
        stored |= {key: _values(messages[first[key]][0]) for key in new}

    outcomes: list[str | Refusal] = []
    for index, (message, _) in enumerate(messages):
        key = message_key(message)
        if key in new and first[key] == index:
            outcomes.append(STORED)
            continue
        if key not in stored:
            raise RowDisappeared("a stored measurement was deleted; trying again")
        different = [
            name
            for name, old, sent in zip(
                _VALUES, stored[key], _values(message), strict=True
            )
            if old != sent
        ]
        if different:
            detail = f"differs from the stored row in: {', '.join(different)}"
            outcomes.append(Refusal(MESSAGE_KEY_CONFLICT, detail))
        else:
            outcomes.append(DUPLICATE)
    return outcomes


def _dead_letter_row(received: Received, refusal: Refusal) -> tuple[Any, ...]:
    payload, source = received.payload, received.source
    too_large = len(payload) > MAX_PAYLOAD_BYTES
    return (
        refusal.reason,
        refusal.detail,
        None if too_large else payload,
        len(payload),
        hashlib.sha256(payload).digest(),
        payload[:PAYLOAD_PREFIX_BYTES] if too_large else None,
        received.authenticated_device_id,
        source.namespace,
        source.event_hub,
        source.partition_id,
        source.offset,
        source.sequence_number,
        source.enqueued_at,
    )


def store_batch(connection: Connection, batch: Sequence[Received]) -> list[str]:
    """Store a batch in one transaction and return the outcome of each event.

    An outcome is STORED, DUPLICATE or the reason code of a dead letter.
    """
    outcomes: list[str | Refusal] = [
        item.verdict if isinstance(item.verdict, Refusal) else "" for item in batch
    ]
    valid = [
        (index, item.verdict, item.source.enqueued_at)
        for index, item in enumerate(batch)
        if isinstance(item.verdict, ValidMessage)
    ]
    with connection.transaction():
        results = store_measurements(
            connection, [(message, enqueued_at) for _, message, enqueued_at in valid]
        )
        for (index, _, _), result in zip(valid, results, strict=True):
            outcomes[index] = result
        dead = [
            _dead_letter_row(item, outcome)
            for item, outcome in zip(batch, outcomes, strict=True)
            if isinstance(outcome, Refusal)
        ]
        if dead:
            connection.execute(_INSERT_DEAD_LETTERS, _columns(dead))
    return [
        outcome.reason if isinstance(outcome, Refusal) else outcome
        for outcome in outcomes
    ]


class Store:
    """Makes one attempt per call, on a connection that is reused while it works."""

    def __init__(self, connect: Callable[[], Connection]) -> None:
        self._connect = connect
        self._connection: Connection | None = None

    def open(self) -> Connection:
        if self._connection is None:
            connection = self._connect()
            try:
                require_current_schema(connection)
            except BaseException:
                connection.close()
                raise
            self._connection = connection
        return self._connection

    def write(self, batch: Sequence[Received]) -> list[str]:
        return self._attempt(store_batch, batch)

    def _attempt[T](
        self, action: Callable[..., T], *args: object, **options: object
    ) -> T:
        try:
            return action(self.open(), *args, **options)
        except Exception:
            # After a failure its state is unknown, so the next attempt starts afresh.
            self.close()
            raise

    def close(self) -> None:
        if self._connection is not None:
            self._connection.close()
            self._connection = None

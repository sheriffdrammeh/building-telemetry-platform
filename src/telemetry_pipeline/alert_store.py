"""Apply events to the alert state, exactly once each, and record the transitions.

Every transaction first locks the row of its partition. Two consumers can hold the same
partition for a short while during a handover, and the lock makes them take turns. This
is correct under READ COMMITTED: a SELECT ... FOR UPDATE that had to wait returns the
row as the other transaction left it, and every later statement gets a new snapshot. So
nothing is ever decided from the state before the other transaction.

The device rows are locked too, sorted by id. That also protects a device that appears
in two partitions, which IoT Hub never causes, and it cannot deadlock.
"""

from collections.abc import Collection, Sequence
from dataclasses import astuple, dataclass, fields
from datetime import datetime
from typing import Any

from psycopg.types.json import Jsonb

from telemetry_pipeline import alert_rules
from telemetry_pipeline.alert_rules import DeviceState, Transition
from telemetry_pipeline.database import Connection
from telemetry_pipeline.storage import Received, Store

APPLIED = "applied"
ALREADY_APPLIED = "already_applied"

_DEVICE_TYPES = {
    "device_id": "text",
    "event_hub": "text",
    "partition_id": "text",
    "last_seen_at": "timestamptz",
    "boot_id": "uuid",
    "sequence_number": "bigint",
    "measured_at": "timestamptz",
    "monitored": "boolean",
    "superseded_boots": "jsonb",
    "co2_run_since": "timestamptz",
    "co2_open": "boolean",
    "co2_episode": "bigint",
    "offline_open": "boolean",
    "offline_episode": "bigint",
}
_TRANSITION_TYPES = {
    "device_id": "text",
    "alert_type": "text",
    "episode": "bigint",
    "transition": "text",
    "close_reason": "text",
    "triggered_at": "timestamptz",
    "condition_since": "timestamptz",
    "boot_id": "uuid",
    "sequence_number": "bigint",
    "measured_at": "timestamptz",
    "co2": "float8",
}
# The rows are built from the fields in order.
assert list(_DEVICE_TYPES) == [field.name for field in fields(DeviceState)]
assert list(_TRANSITION_TYPES) == [field.name for field in fields(Transition)]


def _insert(table: str, types: dict[str, str]) -> str:
    """One statement for any number of rows, so that one time limit covers them all."""
    names = ", ".join(types)
    arrays = ", ".join(f"%s::{type_}[]" for type_ in types.values())
    return f"INSERT INTO {table} ({names}) SELECT * FROM unnest({arrays})"


_INSERT_TRANSITIONS = _insert("alert_transitions", _TRANSITION_TYPES)
_SAVE_DEVICES = (
    _insert("alert_devices", _DEVICE_TYPES)
    + " ON CONFLICT (device_id) DO UPDATE SET "
    + ", ".join(f"{name} = excluded.{name}" for name in _DEVICE_TYPES)
)
_SELECT_DEVICES = f"SELECT {', '.join(_DEVICE_TYPES)} FROM alert_devices"


@dataclass(frozen=True, slots=True)
class _Partition:
    applied_sequence_number: int | None
    applied_enqueued_at: datetime | None
    watched_from: datetime | None
    watched_until: datetime | None


def _lock_partition(
    connection: Connection, event_hub: str, partition_id: str
) -> _Partition:
    select = (
        "SELECT applied_sequence_number, applied_enqueued_at, watched_from, watched_until "
        "FROM alert_partitions WHERE (event_hub, partition_id) = (%s, %s) FOR UPDATE"
    )
    row = connection.execute(select, [event_hub, partition_id]).fetchone()
    if row is None:
        connection.execute(
            "INSERT INTO alert_partitions (event_hub, partition_id) VALUES (%s, %s) "
            "ON CONFLICT DO NOTHING",
            [event_hub, partition_id],
        )
        row = connection.execute(select, [event_hub, partition_id]).fetchone()
        assert row is not None  # No role that runs meanwhile may delete rows.
    return _Partition(*row)


def lock_devices(
    connection: Connection, condition: str, parameters: Sequence[Any]
) -> dict[str, DeviceState]:
    rows = connection.execute(
        f"{_SELECT_DEVICES} WHERE {condition} ORDER BY device_id FOR UPDATE", parameters
    )
    return {row[0]: DeviceState(*row) for row in rows}


def save(
    connection: Connection,
    states: Collection[DeviceState],
    transitions: Sequence[Transition],
) -> None:
    if states:
        rows = [
            [Jsonb(value) if isinstance(value, dict) else value for value in astuple(s)]
            for s in sorted(states, key=lambda state: state.device_id)
        ]
        connection.execute(_SAVE_DEVICES, _columns(rows))
    if transitions:
        connection.execute(
            _INSERT_TRANSITIONS, _columns([astuple(item) for item in transitions])
        )


def _columns(rows: Sequence[Sequence[Any]]) -> list[list[Any]]:
    return [list(column) for column in zip(*rows, strict=True)]


def apply_batch(connection: Connection, batch: Sequence[Received]) -> list[str]:
    """Apply consecutive events of one partition in one transaction."""
    first, last = batch[0].source, batch[-1].source
    with connection.transaction():
        partition = _lock_partition(connection, first.event_hub, first.partition_id)
        # Both must be older. After an emulator restart the sequence numbers begin
        # again, but time does not.
        new = [
            partition.applied_sequence_number is None
            or partition.applied_enqueued_at is None
            or item.source.sequence_number > partition.applied_sequence_number
            or item.source.enqueued_at > partition.applied_enqueued_at
            for item in batch
        ]
        events = [
            (item.authenticated_device_id, item)
            for item, is_new in zip(batch, new, strict=True)
            if is_new and item.authenticated_device_id is not None
        ]
        if events:
            ids = sorted({device_id for device_id, _ in events})
            states = lock_devices(connection, "device_id = ANY(%s)", [ids])
            transitions: list[Transition] = []
            for device_id, item in events:
                state, changes = alert_rules.apply_event(states.get(device_id), item)
                if state is not None:
                    states[device_id] = state
                transitions += changes
            save(connection, states.values(), transitions)
        if any(new):
            connection.execute(
                "UPDATE alert_partitions "
                "SET applied_sequence_number = %s, applied_enqueued_at = %s "
                "WHERE (event_hub, partition_id) = (%s, %s)",
                [
                    last.sequence_number,
                    last.enqueued_at,
                    last.event_hub,
                    last.partition_id,
                ],
            )
    return [APPLIED if is_new else ALREADY_APPLIED for is_new in new]


def evaluate_offline(
    connection: Connection,
    event_hub: str,
    partition_id: str,
    *,
    end: int | None,
    now: datetime,
) -> datetime | None:
    """Open an alert for each device of the partition that has been silent too long.

    `end` is the last sequence number in the partition at broker time `now`, or None if
    there was nothing to read. Until everything up to it has been applied, silence proves
    nothing: the result is then None, and nothing changes. Otherwise the result is the
    time until which the partition has now been watched.
    """
    with connection.transaction():
        partition = _lock_partition(connection, event_hub, partition_id)
        applied = partition.applied_sequence_number
        if end is not None and (applied is None or applied < end):
            return None

        watched_from, watched_until = partition.watched_from, partition.watched_until
        if watched_from is None or watched_until is None:
            watched_from = now
        elif now <= watched_until:
            return watched_until  # Watched already, by this consumer or another one.
        elif now - watched_until > alert_rules.MAX_INTERRUPTION:
            # Nobody was watching, or Event Hubs or the database was unavailable.
            watched_from = now

        silent = lock_devices(
            connection,
            "(event_hub, partition_id) = (%s, %s) AND monitored AND NOT offline_open "
            "AND greatest(last_seen_at, %s) < %s",
            [event_hub, partition_id, watched_from, now - alert_rules.OFFLINE_AFTER],
        ).values()
        save(
            connection,
            silent,
            [alert_rules.open_offline(state, watched_from) for state in silent],
        )
        connection.execute(
            "UPDATE alert_partitions SET watched_from = %s, watched_until = %s "
            "WHERE (event_hub, partition_id) = (%s, %s)",
            [watched_from, now, event_hub, partition_id],
        )
    return now


class AlertStore(Store):
    """Like Store, but it keeps alerts instead of messages."""

    def write(self, batch: Sequence[Received]) -> list[str]:
        return self._attempt(apply_batch, batch)

    def evaluate_offline(
        self, event_hub: str, partition_id: str, end: int | None, now: datetime
    ) -> datetime | None:
        return self._attempt(
            evaluate_offline, event_hub, partition_id, end=end, now=now
        )

"""Alert state, locking and the alerting role in PostgreSQL. Requires `make up`."""

import threading
import time
from collections.abc import Callable, Iterator
from typing import Any

import psycopg
import pytest
from alert_events import Partition, at
from database_access import connect_as

from telemetry_pipeline.alert_rules import Transition
from telemetry_pipeline.alert_store import (
    ALREADY_APPLIED,
    APPLIED,
    apply_batch,
    evaluate_offline,
    save,
)
from telemetry_pipeline.database import Connection
from telemetry_pipeline.decommission import DecommissionError, decommission
from telemetry_pipeline.settings import DatabaseRole

pytestmark = pytest.mark.integration

type History = list[tuple[str, int, str]]


@pytest.fixture
def partition() -> Partition:
    return Partition()


@pytest.fixture
def owner() -> Iterator[Connection]:
    with connect_as(DatabaseRole.MIGRATOR) as connection:
        yield connection


@pytest.fixture
def alerting() -> Iterator[Connection]:
    with connect_as(DatabaseRole.ALERTING) as connection:
        yield connection


@pytest.fixture
def other() -> Iterator[Connection]:
    with connect_as(DatabaseRole.ALERTING) as connection:
        yield connection


def history(connection: Connection, partition: Partition) -> History:
    return connection.execute(
        "SELECT alert_type, episode, transition FROM alert_transitions "
        "WHERE device_id = %s ORDER BY id",
        [partition.device_id],
    ).fetchall()


def watch(connection: Connection, partition: Partition, *times: int) -> None:
    """Evaluate at each time, with everything applied."""
    for seconds in times:
        evaluate_offline(
            connection, partition.event_hub, "0", end=partition.sent, now=at(seconds)
        )


def state(connection: Connection, partition: Partition) -> tuple[Any, ...]:
    device = connection.execute(
        "SELECT * FROM alert_devices WHERE device_id = %s", [partition.device_id]
    ).fetchone()
    row = connection.execute(
        "SELECT * FROM alert_partitions WHERE event_hub = %s", [partition.event_hub]
    ).fetchone()
    return device, row


# Each event is applied once


def test_redelivery_changes_nothing(alerting, partition):
    batch = [*partition.series(0, 600, 1500), partition.event(610, rejected=True)]
    assert apply_batch(alerting, batch) == [APPLIED] * 62
    before = state(alerting, partition)
    assert apply_batch(alerting, batch) == [ALREADY_APPLIED] * 62
    # Part of it is new.
    new = partition.event(620, 1500)
    assert apply_batch(alerting, [batch[-1], new]) == [ALREADY_APPLIED, APPLIED]
    assert before != state(alerting, partition)
    assert history(alerting, partition) == [("co2_high", 1, "opened")]


def test_state_survives_between_batches_of_any_size(alerting, partition):
    events = [*partition.series(0, 700, 1500), *partition.series(710, 1400, 500)]
    for event in events:
        apply_batch(alerting, [event])
    assert history(alerting, partition) == [
        ("co2_high", 1, "opened"),
        ("co2_high", 1, "closed"),
    ]


def test_sequence_numbers_that_begin_again_are_new(alerting, partition):
    apply_batch(alerting, partition.series(0, 100, 600))
    partition.sent = 0  # The emulator was restarted.
    assert apply_batch(alerting, [partition.event(110)]) == [APPLIED]


# Two consumers during a handover


class Background(threading.Thread):
    def __init__(self, action: Callable[[], Any]) -> None:
        super().__init__(daemon=True)
        self.action = action
        self.result: Any = None

    def run(self) -> None:
        self.result = self.action()


def while_the_other_waits(
    first: Connection,
    first_action: Callable[[], Any],
    second: Connection,
    second_action: Callable[[], Any],
    owner: Connection,
    end: str = "COMMIT",
) -> tuple[Any, Any]:
    """Run both, with the second one waiting for the first one's transaction."""
    first.execute("BEGIN")
    result = first_action()
    background = Background(second_action)
    background.start()
    deadline = time.monotonic() + 5
    pid = second.info.backend_pid
    while owner.execute("SELECT pg_blocking_pids(%s)", [pid]).fetchone() == ([],):
        assert time.monotonic() < deadline, "the second consumer did not wait"
        time.sleep(0.01)
    first.execute(end)
    background.join(8)
    assert not background.is_alive()
    return result, background.result


@pytest.mark.parametrize("end", ["COMMIT", "ROLLBACK"])
def test_two_consumers_same_transition(alerting, other, owner, partition, end):
    apply_batch(alerting, partition.series(0, 590, 1500))
    last = [partition.event(600, 1500)]
    results = while_the_other_waits(
        *(alerting, lambda: apply_batch(alerting, last)),
        *(other, lambda: apply_batch(other, last)),
        *(owner, end),
    )
    second = ALREADY_APPLIED if end == "COMMIT" else APPLIED
    assert results == ([APPLIED], [second])
    assert history(owner, partition) == [("co2_high", 1, "opened")]


def test_two_consumers_same_offline_alert(alerting, other, owner, partition):
    apply_batch(alerting, [partition.event(0)])
    watch(alerting, partition, *range(0, 1201, 100))

    def evaluate(connection: Connection) -> Any:
        return evaluate_offline(connection, partition.event_hub, "0", end=1, now=at(1210))

    while_the_other_waits(
        *(alerting, lambda: evaluate(alerting)), *(other, lambda: evaluate(other)), owner
    )
    assert history(owner, partition) == [("offline", 1, "opened")]


@pytest.mark.parametrize("event_first", [True, False])
def test_two_consumers_conflicting_transitions(
    alerting, other, owner, partition, event_first
):
    """One consumer sees the device return, while the other one finds it silent."""
    apply_batch(alerting, [partition.event(0)])
    watch(alerting, partition, *range(0, 1201, 100))
    event = [partition.event(1215)]

    def evaluate(connection: Connection) -> Any:
        # Asked before that event existed.
        return evaluate_offline(connection, partition.event_hub, "0", end=1, now=at(1210))

    if event_first:
        while_the_other_waits(
            *(alerting, lambda: apply_batch(alerting, event)),
            *(other, lambda: evaluate(other)),
            owner,
        )
        assert history(owner, partition) == []
    else:
        while_the_other_waits(
            *(alerting, lambda: evaluate(alerting)),
            *(other, lambda: apply_batch(other, event)),
            owner,
        )
        assert history(owner, partition) == [
            ("offline", 1, "opened"),
            ("offline", 1, "closed"),
        ]


def test_device_in_two_partitions_is_still_serialized(alerting, other, owner, partition):
    # IoT Hub never does this. The row of the device protects it anyway.
    apply_batch(alerting, partition.series(0, 590, 1500))
    elsewhere = Partition()
    elsewhere.boot_id = partition.boot_id
    one = [partition.event(600, 1500)]
    two = [elsewhere.event(600, 1500, device_id=partition.device_id)]
    while_the_other_waits(
        *(alerting, lambda: apply_batch(alerting, one)),
        *(other, lambda: apply_batch(other, two)),
        owner,
    )
    assert history(owner, partition) == [("co2_high", 1, "opened")]


def test_a_repeated_transition_is_an_error_and_changes_nothing(alerting, partition):
    # Only possible if the locking were broken. It must not be hidden.
    row = Transition(partition.device_id, "offline", 1, "opened", None, at(0))
    save(alerting, [], [row])
    with pytest.raises(psycopg.errors.UniqueViolation):
        save(alerting, [], [row])
    assert not issubclass(psycopg.errors.UniqueViolation, psycopg.OperationalError)


# Offline


def test_offline_opens_once_and_closes_with_the_next_event(alerting, partition):
    apply_batch(alerting, [partition.event(0)])
    watch(alerting, partition, *range(0, 1201, 150))
    assert history(alerting, partition) == []
    watch(alerting, partition, 1210, 1300, 1400)
    assert history(alerting, partition) == [("offline", 1, "opened")]
    apply_batch(alerting, [partition.event(1500)])
    watch(alerting, partition, *range(1500, 2801, 100))
    assert history(alerting, partition) == [
        ("offline", 1, "opened"),
        ("offline", 1, "closed"),
        ("offline", 2, "opened"),
    ]


def test_delayed_batch_raises_no_offline(alerting, partition):
    # The longest allowed: the last message, then 15 minutes of delay for the next one.
    apply_batch(alerting, [partition.event(0)])
    watch(alerting, partition, *range(0, 911, 70))
    apply_batch(
        alerting, [partition.event(s, enqueued=910) for s in range(10, 911, 10)]
    )
    watch(alerting, partition, *range(980, 2100, 70))
    assert history(alerting, partition) == []


def test_no_evaluation_before_everything_is_applied(alerting, partition):
    apply_batch(alerting, [partition.event(0)])
    watch(alerting, partition, 0)
    hub = partition.event_hub
    assert evaluate_offline(alerting, hub, "0", end=2, now=at(100)) is None
    assert evaluate_offline(alerting, hub, "0", end=1, now=at(100)) == at(100)
    # An older question by another consumer cannot move it back.
    assert evaluate_offline(alerting, hub, "0", end=1, now=at(50)) == at(100)


@pytest.mark.parametrize(("pause", "opens_at"), [(180, 1210), (181, 1891)])
def test_silence_does_not_count_while_nobody_watched(
    alerting, partition, pause, opens_at
):
    apply_batch(alerting, [partition.event(0)])
    watch(alerting, partition, *range(0, 501, 100))
    watch(alerting, partition, *range(500 + pause, opens_at, 10))
    assert history(alerting, partition) == []
    watch(alerting, partition, opens_at)
    assert history(alerting, partition) == [("offline", 1, "opened")]


def test_only_the_devices_of_the_partition_are_evaluated(alerting, partition):
    elsewhere = Partition()
    apply_batch(alerting, [partition.event(0)])
    apply_batch(alerting, [elsewhere.event(0)])
    watch(alerting, partition, *range(0, 1301, 100))
    assert history(alerting, partition) == [("offline", 1, "opened")]
    assert history(alerting, elsewhere) == []


# Decommissioning


def test_decommission_records_transitions_and_deletes_nothing(alerting, partition):
    apply_batch(alerting, partition.series(0, 600, 1500))
    watch(alerting, partition, *range(600, 1501, 100))
    with pytest.raises(DecommissionError, match="has not been silent"):
        decommission(alerting, partition.device_id)
    watch(alerting, partition, *range(1600, 2001, 100))

    assert sorted(decommission(alerting, partition.device_id)) == ["co2_high", "offline"]
    reasons = alerting.execute(
        "SELECT alert_type, transition, close_reason, triggered_at "
        "FROM alert_transitions WHERE device_id = %s AND transition = 'closed'",
        [partition.device_id],
    ).fetchall()
    assert sorted(reasons) == [
        ("co2_high", "closed", "decommissioned", at(2000)),
        ("offline", "closed", "decommissioned", at(2000)),
    ]
    watch(alerting, partition, *range(2100, 5000, 100))
    assert len(history(alerting, partition)) == 4
    with pytest.raises(DecommissionError, match="is not monitored"):
        decommission(alerting, partition.device_id)

    apply_batch(alerting, [partition.event(5000)])  # It is back.
    watch(alerting, partition, *range(5000, 6301, 100))
    assert history(alerting, partition)[-1] == ("offline", 2, "opened")


# The role


def test_alerting_role_limits(alerting):
    for statement in [
        "UPDATE alert_transitions SET episode = 1",
        *(
            f"{verb} {table}"
            for verb in ("DELETE FROM", "TRUNCATE", "DROP TABLE")
            for table in ("alert_transitions", "alert_devices", "alert_partitions")
        ),
        "ALTER TABLE alert_devices ADD COLUMN extra text",
        "SELECT * FROM measurements",
        "INSERT INTO measurements (device_id) VALUES ('x')",
        "SELECT reason FROM dead_letters",
        "SELECT * FROM replay_attempts",
        "DELETE FROM schema_migrations",
        "UPDATE schema_migrations SET name = 'x'",
        "CREATE TABLE extra (id int)",
        "CREATE TABLE public.extra (id int)",
        "CREATE TEMPORARY TABLE extra (id int)",
        "CREATE SCHEMA extra",
    ]:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            alerting.execute(statement)


def test_update_is_granted_on_the_two_state_tables_only(owner):
    rows = owner.execute(
        "SELECT table_name, privilege_type FROM information_schema.role_table_grants "
        "WHERE grantee = 'telemetry_alerting' ORDER BY 1, 2"
    ).fetchall()
    assert rows == [
        *(("alert_devices", name) for name in ("INSERT", "SELECT", "UPDATE")),
        *(("alert_partitions", name) for name in ("INSERT", "SELECT", "UPDATE")),
        *(("alert_transitions", name) for name in ("INSERT", "SELECT")),
        ("schema_migrations", "SELECT"),
    ]


@pytest.mark.parametrize("role", [DatabaseRole.CONSUMER, DatabaseRole.REPLAY])
@pytest.mark.parametrize("table", ["alert_transitions", "alert_devices", "alert_partitions"])
def test_other_roles_cannot_read_alerts(role, table):
    with (
        connect_as(role) as connection,
        pytest.raises(psycopg.errors.InsufficientPrivilege),
    ):
        connection.execute(f"SELECT * FROM {table}")

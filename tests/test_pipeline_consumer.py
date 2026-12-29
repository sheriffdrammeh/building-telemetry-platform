import dataclasses
import json
import threading
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import psycopg
import pytest
from amqp_events import received_event
from azure.core.exceptions import ResourceNotFoundError, ServiceRequestError
from azure.eventhub import CloseReason, EventData

from telemetry_core.models import ValidMessage
from telemetry_core.validation import message_key
from telemetry_pipeline import alerting, consumer
from telemetry_pipeline.consumer import (
    ConsumerError,
    EventProcessor,
    backoff_seconds,
    caught_up,
    require_checkpoint_container,
    run,
)
from telemetry_pipeline.identity import IdentityMode
from telemetry_pipeline.migrate import MigrationError
from telemetry_pipeline.settings import consumer_settings
from telemetry_pipeline.storage import STORED, Received, Refusal, Source

NOW = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)
DEVICE_ID = "sensor-0001"
BOOT_ID = "6f1c2b1e-8a57-4f0e-9d55-0c1f5b7f3a10"


class FakeStore:
    """Records committed batches in a log shared with the partitions.

    The errors are raised by the first attempts, one each.
    """

    def __init__(
        self, log: list[Any] | None = None, errors: Sequence[Exception] = ()
    ) -> None:
        self.log = log if log is not None else []
        self.errors = list(errors)
        self.received: list[Received] = []

    def __call__(self, batch: Sequence[Received]) -> list[str]:
        if self.errors:
            raise self.errors.pop(0)
        self.received += batch
        self.log.append(("commit", [item.source.offset for item in batch]))
        return [
            item.verdict.reason if isinstance(item.verdict, Refusal) else STORED
            for item in batch
        ]


class Partition:
    """The part of PartitionContext that the consumer uses."""

    fully_qualified_namespace = "localhost"
    eventhub_name = "telemetry"

    def __init__(self, partition_id: str = "0", log: list[Any] | None = None) -> None:
        self.partition_id = partition_id
        self.log = log if log is not None else []
        self.error: Exception | None = None

    def update_checkpoint(self, event: EventData) -> None:
        if self.error:
            raise self.error
        self.log.append(("checkpoint", event.offset))

    @property
    def checkpoints(self) -> list[str]:
        return [entry[1] for entry in self.log if entry[0] == "checkpoint"]


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def event(
    offset: int = 0,
    *,
    measured_at: datetime = NOW,
    enqueued_time: datetime = NOW,
    identity: str | None = DEVICE_ID,
    **overrides: Any,
) -> EventData:
    payload = {
        "schema_version": 1,
        "device_id": DEVICE_ID,
        "boot_id": BOOT_ID,
        "sequence_number": offset + 1,
        "measured_at": measured_at.isoformat(),
        "measurements": {"temperature": 21.0, "humidity": 45.0, "co2": 600},
    }
    return received_event(
        json.dumps(payload | overrides).encode(),
        application_id=identity,
        enqueued_time=enqueued_time,
        offset=offset,
    )


def processor(store: FakeStore | None = None, **options: Any) -> EventProcessor:
    return EventProcessor(IdentityMode.EMULATOR, store or FakeStore(), **options)


def process_one(received: EventData) -> Received:
    store = FakeStore()
    processor(store).on_events(Partition(), [received])
    [result] = store.received
    return result


def reason(received: Received) -> str | None:
    return received.verdict.reason if isinstance(received.verdict, Refusal) else None


# What is handed to the database


def test_valid_event():
    result = process_one(event(offset=6))
    assert isinstance(result.verdict, ValidMessage)
    assert message_key(result.verdict) == (DEVICE_ID, UUID(BOOT_ID), 7)


def test_rejected_event_keeps_everything_a_dead_letter_needs():
    received = event(offset=3, schema_version=2)
    result = process_one(received)
    assert result.verdict == Refusal(
        "unsupported_schema_version", "schema_version must be 1"
    )
    assert result.payload == b"".join(received.body)
    assert result.authenticated_device_id == DEVICE_ID
    assert result.source == Source("localhost", "telemetry", "0", "3", 3, NOW)


def test_missing_identity_is_recorded_and_processing_continues():
    store = FakeStore()
    subject = processor(store)
    subject.on_events(Partition(), [event(0, identity=None), event(1)])

    first, second = store.received
    assert reason(first) == "identity_error"
    assert first.authenticated_device_id is None
    assert "is missing" in first.verdict.detail
    assert reason(second) is None
    assert subject.counts == {"identity_error": 1, "stored": 1}
    assert not subject.stop.is_set()


def test_cloud_mode_does_not_accept_the_application_property():
    store = FakeStore()
    EventProcessor(IdentityMode.CLOUD, store).on_events(Partition(), [event()])
    assert reason(store.received[0]) == "identity_error"


def test_body_that_is_not_binary_data_is_rejected_without_a_crash():
    received = event()
    # An AMQP value section containing the string "x" instead of a data section.
    value_event = EventData.from_bytes(b"\x00\x53\x77\xa1\x01x")
    value_event.raw_amqp_message.annotations = received.raw_amqp_message.annotations
    value_event.properties = received.properties
    assert reason(process_one(value_event)) == "invalid_json"


# Time semantics


def test_clock_ahead_is_measured_against_the_enqueued_time():
    ahead = NOW + timedelta(minutes=6)
    assert reason(process_one(event(measured_at=ahead))) == "future_timestamp"
    # The same message is fine if the broker received it later.
    assert reason(process_one(event(measured_at=ahead, enqueued_time=ahead))) is None


def test_delayed_message_is_valid():
    delayed = event(measured_at=NOW - timedelta(minutes=15))
    assert reason(process_one(delayed)) is None


# Checkpoint ordering


def test_batch_is_committed_before_the_checkpoint():
    log: list[Any] = []
    subject = processor(FakeStore(log), checkpoint_every=1)
    subject.on_events(Partition(log=log), [event(0), event(1)])
    assert log == [("commit", ["0", "1"]), ("checkpoint", "1")]


def test_default_is_to_checkpoint_after_100_events():
    partition = Partition()
    subject = processor(clock=Clock())
    subject.on_events(partition, [event(offset) for offset in range(99)])
    assert partition.checkpoints == []
    subject.on_events(partition, [event(99)])
    assert partition.checkpoints == ["99"]


# Database failures

OUTAGE = psycopg.OperationalError("connection refused")


def test_no_checkpoint_while_the_database_fails():
    log: list[Any] = []
    partition = Partition(log=log)
    store = FakeStore(log, [OUTAGE] * 3)
    during: list[list[str]] = []
    subject = processor(
        store,
        checkpoint_every=1,
        wait=lambda seconds: during.append(partition.checkpoints),
    )
    subject.on_events(partition, [event(0), event(1)])

    assert during == [[], [], []]
    # The same batch, once, and only then its checkpoint.
    assert log == [("commit", ["0", "1"]), ("checkpoint", "1")]
    assert subject.counts == {"stored": 2}


def test_shutdown_during_an_outage_leaves_the_batch_for_the_next_run():
    partition = Partition()
    store = FakeStore()
    subject = processor(store, wait=lambda seconds: subject.stop.set())
    subject.on_events(partition, [event(0)])
    store.errors = [OUTAGE]
    subject.on_events(partition, [event(1)])
    subject.on_partition_close(partition, CloseReason.SHUTDOWN)

    assert partition.checkpoints == ["0"]  # Only what was committed.
    assert subject.positions == {"0": 0}
    assert subject.failure is None


@pytest.mark.parametrize(
    "error",
    [
        psycopg.errors.QueryCanceled("statement timeout"),
        psycopg.errors.DeadlockDetected("deadlock"),
        psycopg.errors.AdminShutdown("shutting down"),
        psycopg.errors.ReadOnlySqlTransaction("failover"),
        psycopg.errors.IdleInTransactionSessionTimeout("stalled"),
    ],
)
def test_temporary_errors_are_retried(error):
    store = FakeStore(errors=[error])
    subject = processor(store, wait=lambda seconds: None)
    subject.on_events(Partition(), [event(0)])
    assert subject.counts == {"stored": 1}


@pytest.mark.parametrize(
    "error",
    [
        psycopg.errors.InsufficientPrivilege("permission denied"),
        psycopg.errors.UndefinedTable("no such table"),
        psycopg.errors.CheckViolation("check"),
        psycopg.DataError("NUL"),
        MigrationError("schema version 0"),
    ],
)
def test_permanent_errors_stop_the_consumer(error):
    partition = Partition()
    subject = processor(FakeStore(errors=[error]), checkpoint_every=1)
    subject.on_events(partition, [event(0)])
    subject.on_events(partition, [event(1)])
    subject.on_partition_close(partition, CloseReason.SHUTDOWN)

    assert partition.checkpoints == []
    assert subject.stop.is_set()
    assert subject.failure is error


def test_backoff_grows_to_the_cap(monkeypatch):
    monkeypatch.setattr(consumer.random, "uniform", lambda low, high: high)
    assert [backoff_seconds(n) for n in range(1, 8)] == [1, 2, 4, 8, 16, 30, 30]
    assert backoff_seconds(100_000) == 30
    monkeypatch.setattr(consumer.random, "uniform", lambda low, high: low)
    assert backoff_seconds(1) == 0.5


def test_shutdown_ends_the_backoff_at_once():
    subject = processor(FakeStore(errors=[OUTAGE] * 100))
    receiver = threading.Thread(target=subject.on_events, args=(Partition(), [event(0)]))
    receiver.start()
    subject.stop.set()
    receiver.join(5)
    assert not receiver.is_alive()


def test_checkpoint_count_is_per_partition():
    first, second = Partition("0"), Partition("1")
    subject = processor(checkpoint_every=2)
    subject.on_events(first, [event(0)])
    subject.on_events(second, [event(0)])
    assert first.checkpoints == second.checkpoints == []
    subject.on_events(first, [event(1)])
    assert first.checkpoints == ["1"]
    assert second.checkpoints == []


def test_checkpoint_after_enough_time_even_without_new_events():
    clock = Clock()
    partition = Partition()
    subject = processor(checkpoint_seconds=10, clock=clock)
    clock.now = 1000  # A long quiet period must not make the next event due.
    subject.on_events(partition, [event(0)])
    clock.now = 1009
    subject.on_events(partition, [])
    assert partition.checkpoints == []
    clock.now = 1010
    subject.on_events(partition, [])
    assert partition.checkpoints == ["0"]
    clock.now = 2000
    subject.on_events(partition, [])
    assert partition.checkpoints == ["0"]


def test_pending_checkpoints_are_written_on_controlled_shutdown():
    first, second, quiet = Partition("0"), Partition("1"), Partition("2")
    subject = processor()
    subject.on_events(first, [event(0)])
    subject.on_events(first, [event(1)])
    subject.on_events(second, [event(5)])
    for partition in (first, second, quiet):
        subject.on_partition_close(partition, CloseReason.SHUTDOWN)

    assert first.checkpoints == ["1"]
    assert second.checkpoints == ["5"]
    assert quiet.checkpoints == []


def test_lost_partition_is_not_checkpointed():
    # Its new owner may be further ahead already.
    partition = Partition()
    subject = processor()
    subject.on_events(partition, [event(0)])
    subject.on_partition_close(partition, CloseReason.OWNERSHIP_LOST)
    subject.on_partition_close(partition, CloseReason.SHUTDOWN)
    assert partition.checkpoints == []


def test_checkpoint_failure_stops_the_consumer():
    partition = Partition()
    partition.error = ServiceRequestError("storage is gone")
    subject = processor(checkpoint_every=1)
    subject.on_events(partition, [event(0)])
    assert subject.stop.is_set()
    assert subject.failure is partition.error


# Stopping


def test_events_after_the_stop_are_left_for_the_next_run():
    store = FakeStore()
    partition = Partition()
    subject = processor(store, stop_after_events=2)
    subject.on_events(partition, [event(offset) for offset in range(4)])
    subject.on_events(partition, [event(4)])
    subject.on_partition_close(partition, CloseReason.SHUTDOWN)

    assert [item.source.offset for item in store.received] == ["0", "1"]
    assert partition.checkpoints == ["1"]


def test_idle_time_counts_from_the_last_event():
    clock = Clock()
    subject = processor(clock=clock)
    clock.now = 5
    assert subject.idle_seconds() == 5
    subject.on_events(Partition(), [event(0)])
    clock.now = 7
    subject.on_events(Partition(), [])
    assert subject.idle_seconds() == 2


class Broker:
    """Two partitions. An end of None means that the partition is empty."""

    def __init__(self, ends: dict[str, int | None], checkpoints: dict[str, int]):
        self.ends = ends
        self.checkpoints = checkpoints

    def get_partition_ids(self) -> list[str]:
        return list(self.ends)

    def get_partition_properties(self, partition_id: str) -> dict[str, Any]:
        end = self.ends[partition_id]
        return {"is_empty": end is None, "last_enqueued_sequence_number": end}

    def list_checkpoints(self, *args: str) -> list[dict[str, Any]]:
        return [
            {"partition_id": partition_id, "sequence_number": number}
            for partition_id, number in self.checkpoints.items()
        ]


@pytest.mark.parametrize(
    ("ends", "checkpoints", "start_position", "expected"),
    [
        # Partition 0 was processed up to 5 in this run.
        ({"0": 5, "1": None}, {}, "earliest", True),
        ({"0": 6, "1": None}, {}, "earliest", False),
        # An old checkpoint does not hide what this run has processed.
        ({"0": 5, "1": None}, {"0": 2}, "earliest", True),
        # Partition 1 has not delivered anything, but it has events.
        ({"0": 5, "1": 3}, {}, "earliest", False),
        ({"0": 5, "1": 3}, {"1": 2}, "earliest", False),
        ({"0": 5, "1": 3}, {"1": 3}, "earliest", True),
        ({"0": 5, "1": 3}, {}, "latest", True),
        ({"0": 5, "1": 3}, {"1": 2}, "latest", False),
    ],
)
def test_caught_up(ends, checkpoints, start_position, expected):
    broker = Broker(ends, checkpoints)
    subject = processor()
    subject.on_events(Partition("0"), [event(5)])
    settings = consumer_settings(IdentityMode.EMULATOR, {})
    result = caught_up(broker, broker, settings, subject, start_position)
    assert result is expected


class FakeClient:
    """Receives like the SDK: blocks until close(), then closes the partitions."""

    def __init__(self, partition: Partition, events: list[EventData]) -> None:
        self.partition = partition
        self.events = events
        self.closed = consumer.threading.Event()
        self.starting_position: str | None = None

    def receive_batch(
        self, *, on_event_batch, on_partition_close, **options: Any
    ) -> None:
        self.starting_position = options["starting_position"]
        on_event_batch(self.partition, self.events)
        assert self.closed.wait(5)
        on_partition_close(self.partition, CloseReason.SHUTDOWN)

    def close(self) -> None:
        self.closed.set()


def test_run_writes_pending_checkpoints_before_returning():
    partition = Partition()
    client = FakeClient(partition, [event(0), event(1)])
    run(client, processor(), is_caught_up=lambda: True, stop_after_idle=0.1)
    assert partition.checkpoints == ["1"]


def test_run_does_not_stop_while_events_are_waiting():
    answers = iter([False, True])
    client = FakeClient(Partition(), [event(0)])
    run(client, processor(), is_caught_up=lambda: next(answers), stop_after_idle=0.1)
    assert next(answers, None) is None  # It asked again after the first answer.


def test_run_still_checkpoints_if_the_broker_cannot_answer():
    def unavailable() -> bool:
        raise ServiceRequestError("broker is gone")

    partition = Partition()
    client = FakeClient(partition, [event(0)])
    with pytest.raises(ConsumerError, match="broker is gone"):
        run(client, processor(), is_caught_up=unavailable, stop_after_idle=0.1)
    assert partition.checkpoints == ["0"]


def test_run_reports_a_failure():
    partition = Partition()
    partition.error = ServiceRequestError("storage is gone")
    with pytest.raises(ConsumerError, match="storage is gone"):
        run(
            FakeClient(partition, [event(0)]),
            processor(checkpoint_every=1),
            is_caught_up=lambda: False,
        )


@pytest.mark.parametrize(
    ("options", "expected"),
    [({}, "-1"), ({"start_position": "latest"}, "@latest")],
)
def test_start_position(options, expected):
    client = FakeClient(Partition(), [])
    run(
        client,
        processor(),
        is_caught_up=lambda: True,
        stop_after_idle=0.1,
        **options,
    )
    assert client.starting_position == expected


# Startup


class BrokenStore:
    def __init__(self, error: Exception) -> None:
        self.error = error

    def list_checkpoints(self, *args: str) -> list[Any]:
        raise self.error


@pytest.mark.parametrize(
    ("error", "message"),
    [
        (ResourceNotFoundError("404"), "'checkpoints-processing' does not exist"),
        (ServiceRequestError("refused"), "cannot read .*'checkpoints-processing'"),
    ],
)
def test_missing_or_unreachable_container_is_a_clear_startup_error(error, message):
    settings = consumer_settings(IdentityMode.EMULATOR, {})
    with pytest.raises(ConsumerError, match=message):
        require_checkpoint_container(BrokenStore(error), settings)


@pytest.mark.parametrize("program", [consumer.STORAGE, alerting.PROGRAM])
def test_both_programs_limit_the_wait_for_a_busy_partition(monkeypatch, program):
    """The production values, as the SDK gets them. ADR 002 has the reasons."""
    used: dict[str, Any] = {}

    class Resource:
        """Stands in for everything that main() opens and closes."""

        evaluate_offline = None

        def __enter__(self) -> "Resource":
            return self

        def __exit__(self, *error: object) -> None:
            pass

        def open(self) -> None:
            pass

        def close(self) -> None:
            pass

        def write(self, batch: Sequence[Received]) -> list[str]:
            return []

    class Client(Resource):
        def get_partition_ids(self) -> list[str]:
            return ["0"]

        def receive_batch(self, **options: Any) -> None:
            used.update(options)

    def connect(*args: object, **options: Any) -> Client:
        used.update(options)
        return Client()

    monkeypatch.setattr(consumer, "database_settings", lambda *args: None)
    monkeypatch.setattr(consumer, "require_checkpoint_container", lambda *args: None)
    monkeypatch.setattr(
        consumer._CheckpointStore, "from_connection_string", lambda *args: Resource()
    )
    monkeypatch.setattr(
        consumer.EventHubConsumerClient, "from_connection_string", connect
    )
    program = dataclasses.replace(program, store=lambda connect: Resource())
    consumer.main(["--mode", "emulator"], program)

    assert used["socket_timeout"] == 0.05
    assert used["prefetch"] == 300
    # Together with the longest checkpoint, 173 seconds, far below the limit of 240.
    assert used["socket_timeout"] * used["prefetch"] == 15


def test_mode_has_no_default(capsys):
    with pytest.raises(SystemExit):
        consumer.main([])
    assert "--mode" in capsys.readouterr().err


def test_cloud_mode_is_not_supported_yet(monkeypatch):
    # Even with complete settings, it must stop before it connects to anything.
    monkeypatch.setattr(consumer, "consumer_settings", None)
    with pytest.raises(SystemExit, match="cloud mode is not supported yet"):
        consumer.main(["--mode", "cloud"])

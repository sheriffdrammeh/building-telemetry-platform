import io
import json
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from amqp_events import received_event
from azure.core.exceptions import ResourceNotFoundError, ServiceRequestError
from azure.eventhub import CloseReason, EventData

from telemetry_pipeline import consumer
from telemetry_pipeline.consumer import (
    ConsumerError,
    EventProcessor,
    caught_up,
    require_checkpoint_container,
    run,
)
from telemetry_pipeline.identity import IdentityMode
from telemetry_pipeline.settings import consumer_settings

NOW = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)
DEVICE_ID = "sensor-0001"
BOOT_ID = "6f1c2b1e-8a57-4f0e-9d55-0c1f5b7f3a10"


class Output(io.StringIO):
    """Records writes and flushes in a log shared with the partitions."""

    def __init__(self, log: list[Any]) -> None:
        super().__init__()
        self.log = log

    def write(self, text: str) -> int:
        self.log.append(("write", json.loads(text)["offset"]))
        return super().write(text)

    def flush(self) -> None:
        self.log.append("flush")

    def results(self) -> list[dict[str, Any]]:
        return [json.loads(line) for line in self.getvalue().splitlines()]


class Partition:
    """The part of PartitionContext that the consumer uses."""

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


def processor(output: io.StringIO | None = None, **options: Any) -> EventProcessor:
    return EventProcessor(IdentityMode.EMULATOR, output or Output([]), **options)


def process_one(received: EventData) -> dict[str, Any]:
    output = Output([])
    processor(output).on_events(Partition(), [received])
    [result] = output.results()
    return result


# Results


def test_valid_event():
    assert process_one(event(offset=6)) == {
        "message_key": [DEVICE_ID, BOOT_ID, 7],
        "partition": "0",
        "offset": "6",
    }


def test_rejected_event():
    assert process_one(event(schema_version=2)) == {
        "reason": "unsupported_schema_version",
        "partition": "0",
        "offset": "0",
    }


def test_missing_identity_is_recorded_and_processing_continues():
    output = Output([])
    subject = processor(output)
    subject.on_events(Partition(), [event(0, identity=None)])
    subject.on_events(Partition(), [event(1)])

    first, second = output.results()
    assert first == {"reason": "identity_error", "partition": "0", "offset": "0"}
    assert "message_key" in second
    assert subject.counts == {"identity_error": 1, "valid": 1}
    assert not subject.stop.is_set()


def test_cloud_mode_does_not_accept_the_application_property():
    output = Output([])
    EventProcessor(IdentityMode.CLOUD, output).on_events(Partition(), [event()])
    assert output.results()[0]["reason"] == "identity_error"


def test_body_that_is_not_binary_data_is_rejected_without_a_crash():
    received = event()
    # An AMQP value section containing the string "x" instead of a data section.
    value_event = EventData.from_bytes(b"\x00\x53\x77\xa1\x01x")
    value_event.raw_amqp_message.annotations = received.raw_amqp_message.annotations
    value_event.properties = received.properties
    assert process_one(value_event)["reason"] == "invalid_json"


# Time semantics


def test_clock_ahead_is_measured_against_the_enqueued_time():
    ahead = NOW + timedelta(minutes=6)
    assert process_one(event(measured_at=ahead))["reason"] == "future_timestamp"
    # The same message is fine if the broker received it later.
    assert "message_key" in process_one(event(measured_at=ahead, enqueued_time=ahead))


def test_delayed_message_is_valid():
    delayed = event(measured_at=NOW - timedelta(minutes=15))
    assert "message_key" in process_one(delayed)


# Checkpoint ordering


def test_result_is_written_and_flushed_before_the_checkpoint():
    log: list[Any] = []
    subject = processor(Output(log), checkpoint_every=1)
    subject.on_events(Partition(log=log), [event(0)])
    assert log == [("write", "0"), "flush", ("checkpoint", "0")]


def test_no_checkpoint_if_the_result_cannot_be_flushed():
    class FullDisk(Output):
        def flush(self) -> None:
            raise OSError("disk full")

    partition = Partition()
    subject = processor(FullDisk([]), checkpoint_every=1)
    subject.on_events(partition, [event(0)])
    subject.on_events(partition, [event(1)])
    subject.on_partition_close(partition, CloseReason.SHUTDOWN)

    assert partition.checkpoints == []
    assert subject.stop.is_set()
    assert str(subject.failure) == "disk full"


def test_default_is_not_to_checkpoint_after_every_event():
    partition = Partition()
    subject = processor(clock=Clock())
    for offset in range(99):
        subject.on_events(partition, [event(offset)])
    assert partition.checkpoints == []
    subject.on_events(partition, [event(99)])
    assert partition.checkpoints == ["99"]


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
    output = Output([])
    partition = Partition()
    subject = processor(output, stop_after_events=2)
    subject.on_events(partition, [event(offset) for offset in range(4)])
    subject.on_events(partition, [event(4)])
    subject.on_partition_close(partition, CloseReason.SHUTDOWN)

    assert [result["offset"] for result in output.results()] == ["0", "1"]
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


def test_mode_has_no_default(capsys):
    with pytest.raises(SystemExit):
        consumer.main(["--output", "results.jsonl"])
    assert "--mode" in capsys.readouterr().err

import json
from typing import Any

import pytest

from telemetry_pipeline import sender
from telemetry_pipeline.sender import SenderError, read_messages, send, to_event
from telemetry_sim.faults import Count, Fault
from telemetry_sim.output import to_json
from telemetry_sim.simulator import run


class FakeBatch:
    def __init__(self, partition_key: str, capacity: int) -> None:
        self.partition_key = partition_key
        self.capacity = capacity
        self.events: list[Any] = []

    def add(self, event: Any) -> None:
        if len(self.events) >= self.capacity:
            raise ValueError("full")
        self.events.append(event)


class FakeProducer:
    def __init__(self, capacity: int = 1000) -> None:
        self.capacity = capacity
        self.sent: list[FakeBatch] = []

    def create_batch(self, *, partition_key: str) -> FakeBatch:
        return FakeBatch(partition_key, self.capacity)

    def send_batch(self, batch: FakeBatch) -> None:
        self.sent.append(batch)

    def bodies(self, key: str) -> list[str]:
        return [
            event.body_as_str()
            for batch in self.sent
            if batch.partition_key == key
            for event in batch.events
        ]


class FakeTime:
    def __init__(self) -> None:
        self.now = 100.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


@pytest.fixture(scope="module")
def lines() -> list[str]:
    faults = {Fault.SPOOFED_IDENTITY: Count(5), Fault.OUT_OF_RANGE: Count(5)}
    result = run(sensors=3, seed=1, duration=300, faults=faults)
    return [to_json(envelope) for envelope in result.lines]


def no_sleep(seconds: float) -> None:
    pytest.fail(f"slept for {seconds} seconds")


def test_simulator_metadata_is_never_sent(lines):
    producer = FakeProducer()
    send(read_messages(lines), producer, speed=0)

    events = [event for batch in producer.sent for event in batch.events]
    assert len(events) == len(lines)
    for event in events:
        assert list(event.properties) == ["iothub-connection-device-id"]
        content = event.body_as_str() + str(event.properties)
        assert "injected_fault" not in content
        assert "sent_at" not in content
    # The payload is passed on unchanged.
    sent = sorted(event.body_as_str() for event in events)
    assert sent == sorted(json.loads(line)["payload"] for line in lines)


def test_injected_fault_is_not_even_needed(lines):
    envelope = json.loads(lines[0])
    del envelope["injected_fault"]
    [message] = read_messages([json.dumps(envelope)])
    assert to_event(message).body_as_str() == envelope["payload"]


def test_partition_key_is_the_authenticated_device_id(lines):
    producer = FakeProducer()
    send(read_messages(lines), producer, speed=0)

    assert {batch.partition_key for batch in producer.sent} == {
        "sensor-0001",
        "sensor-0002",
        "sensor-0003",
    }
    for batch in producer.sent:
        for event in batch.events:
            identity = event.properties["iothub-connection-device-id"]
            assert identity == batch.partition_key


def test_order_per_device_survives_full_batches_and_flushes(lines, monkeypatch):
    monkeypatch.setattr(sender, "MAX_BUFFERED_EVENTS", 10)
    producer = FakeProducer(capacity=3)
    assert send(read_messages(lines), producer, speed=0) == len(lines)

    for key in ("sensor-0001", "sensor-0002", "sensor-0003"):
        envelopes = [json.loads(line) for line in lines]
        expected = [
            envelope["payload"]
            for envelope in envelopes
            if envelope["authenticated_device_id"] == key
        ]
        assert producer.bodies(key) == expected


def test_speed_0_does_not_sleep(lines):
    send(read_messages(lines), FakeProducer(), speed=0, sleep=no_sleep)


@pytest.mark.parametrize(("speed", "seconds"), [(1, 290), (60, 290 / 60)])
def test_pacing_follows_sent_at(lines, speed, seconds):
    time = FakeTime()
    send(
        read_messages(lines), FakeProducer(), speed, clock=time.clock, sleep=time.sleep
    )
    # 300 seconds at one message every 10 seconds: the last is sent at 290.
    assert sum(time.sleeps) == pytest.approx(seconds)


def test_due_messages_are_sent_before_sleeping(lines):
    producer = FakeProducer()
    time = FakeTime()
    sent_before_sleep = []

    def sleep(seconds: float) -> None:
        sent_before_sleep.append(sum(len(batch.events) for batch in producer.sent))
        time.sleep(seconds)

    send(read_messages(lines), producer, 1, clock=time.clock, sleep=sleep)
    assert sent_before_sleep[:2] == [3, 6]  # Three sensors per interval.


def test_message_that_does_not_fit_in_an_empty_batch_is_an_error(lines):
    with pytest.raises(SenderError, match="too large"):
        send(read_messages(lines), FakeProducer(capacity=0), speed=0)


@pytest.mark.parametrize("line", ["", "not json", "[]", "{}"])
def test_invalid_input_names_the_line(lines, line):
    with pytest.raises(SenderError, match="line 2"):
        list(read_messages([lines[0], line]))

"""The heartbeat must tell a consumer without work from one that hangs."""

import os
import threading
from typing import Any

import psycopg
import pytest
from amqp_events import received_event
from azure.core.exceptions import ServiceRequestError
from azure.eventhub import CloseReason
from azure.eventhub.extensions.checkpointstoreblob import BlobCheckpointStore

from telemetry_pipeline.consumer import EventProcessor, _CheckpointStore
from telemetry_pipeline.heartbeat import Heartbeat
from telemetry_pipeline.identity import IdentityMode


class Clock:
    now = 0.0

    def __call__(self) -> float:
        return self.now


class Partition:
    fully_qualified_namespace = "localhost"
    eventhub_name = "telemetry"

    def __init__(self, partition_id: str = "0") -> None:
        self.partition_id = partition_id


class Beats:
    count = 0

    def __call__(self) -> None:
        self.count += 1


@pytest.fixture
def beats() -> Beats:
    return Beats()


@pytest.fixture
def subject(beats: Beats) -> EventProcessor:
    return EventProcessor(IdentityMode.EMULATOR, lambda batch: [], beat=beats)


# The file


def test_start_replaces_the_old_heartbeat_of_a_hung_container(tmp_path):
    path = tmp_path / "heartbeat"
    path.touch()
    os.utime(path, (0, 0))
    Heartbeat(str(path))
    assert path.stat().st_mtime > 0


def test_writes_at_most_once_per_second(tmp_path):
    path, clock = tmp_path / "heartbeat", Clock()
    heartbeat = Heartbeat(str(path), clock=clock)
    os.utime(path, (0, 0))
    clock.now = 0.9
    heartbeat.beat()
    assert path.stat().st_mtime == 0
    clock.now = 1.0
    heartbeat.beat()
    assert path.stat().st_mtime > 0


# State 1: the consumer owns partitions


def test_a_quiet_partition_beats(subject, beats):
    subject.on_events(Partition(), [])
    assert beats.count == 1


def test_a_failed_receive_beats(subject, beats):
    subject.on_error(Partition(), ConnectionError("Event Hubs is down"))
    assert beats.count == 1


# State 2: the consumer owns no partitions


def test_load_balancing_beats_without_partitions(subject, beats):
    subject.on_load_balancing()
    assert beats.count == 1


def test_failed_load_balancing_beats_without_partitions(subject, beats):
    subject.on_error(None, ServiceRequestError("storage is down"))
    assert beats.count == 1


@pytest.mark.parametrize("reason", list(CloseReason))
def test_load_balancing_beats_again_after_the_last_partition_is_lost(
    subject, beats, reason
):
    subject.on_partition_initialize(Partition("0"))
    subject.on_partition_initialize(Partition("1"))
    subject.on_partition_close(Partition("0"), reason)
    subject.on_load_balancing()
    assert beats.count == 0
    subject.on_partition_close(Partition("1"), reason)
    subject.on_load_balancing()
    assert beats.count == 1


# State 3: the receiver hangs while it owns a partition


def test_load_balancing_does_not_hide_a_hung_receiver(subject, beats):
    subject.on_partition_initialize(Partition())
    subject.on_load_balancing()
    subject.on_error(None, ServiceRequestError("storage is down"))
    assert beats.count == 0


def test_load_balancing_does_not_wait_for_a_hung_receiver(subject):
    with subject._lock:  # The receiver hangs while it stores a batch.
        subject.on_load_balancing()  # Would deadlock if it needed the lock.


def test_receiving_corrects_a_close_that_arrives_after_a_new_claim(subject, beats):
    # The SDK drops a partition before it reports the close, so the load balancer
    # can claim it again in between.
    subject.on_partition_initialize(Partition())
    subject.on_partition_close(Partition(), CloseReason.OWNERSHIP_LOST)
    subject.on_events(Partition(), [])
    subject.on_load_balancing()
    assert beats.count == 1


# The database


def test_every_failed_database_attempt_beats(beats):
    errors = [psycopg.OperationalError("connection refused")] * 3
    seen: list[int] = []

    def store(batch: Any) -> list[str]:
        if errors:
            raise errors.pop()
        return ["stored"] * len(batch)

    subject = EventProcessor(
        IdentityMode.EMULATOR,
        store,
        beat=beats,
        wait=lambda seconds: seen.append(beats.count),
    )
    subject.on_events(Partition(), [received_event()])
    assert seen == [2, 3, 4]  # One beat on arrival, then one per failed attempt.


def test_a_hung_database_call_does_not_beat(beats):
    called, release = threading.Event(), threading.Event()

    def store(batch: Any) -> list[str]:
        called.set()
        assert release.wait(5)
        return ["stored"] * len(batch)

    subject = EventProcessor(IdentityMode.EMULATOR, store, beat=beats)
    subject.on_partition_initialize(Partition())
    receiver = threading.Thread(
        target=subject.on_events, args=(Partition(), [received_event()])
    )
    receiver.start()
    assert called.wait(5)
    before = beats.count
    subject.on_load_balancing()  # Continues on its own thread, and must not hide it.
    assert beats.count == before
    release.set()
    receiver.join(5)
    assert beats.count > before


# The link to the SDK


def test_a_hung_offline_evaluation_does_not_beat(beats):
    entered, release = threading.Event(), threading.Event()

    class HungWatch:
        def visit(self, context, events, arrived):
            entered.set()
            release.wait(10)

        def forget(self, partition_id):
            pass

    subject = EventProcessor(
        IdentityMode.EMULATOR, lambda batch: [], beat=beats, watch=HungWatch()
    )
    receiver = threading.Thread(
        target=subject.on_events, args=(Partition("0"), []), daemon=True
    )
    receiver.start()
    assert entered.wait(5)
    before = beats.count
    # Load balancing goes on, on another thread, and must not hide it.
    for _ in range(3):
        subject.on_load_balancing()
    assert beats.count == before
    release.set()
    receiver.join(5)
    subject.on_events(Partition("0"), [])
    assert beats.count > before


def test_the_store_reports_only_completed_ownership_listings(monkeypatch):
    answers: list[Any] = [[], ServiceRequestError("storage is down")]

    def list_ownership(*args: Any, **kwargs: Any) -> Any:
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(BlobCheckpointStore, "list_ownership", list_ownership)
    store = object.__new__(_CheckpointStore)
    rounds = Beats()
    store.on_load_balancing = rounds
    assert store.list_ownership("namespace", "hub", "group") == []
    assert rounds.count == 1
    with pytest.raises(ServiceRequestError):
        store.list_ownership("namespace", "hub", "group")
    assert rounds.count == 1  # on_error(None) reports this one.

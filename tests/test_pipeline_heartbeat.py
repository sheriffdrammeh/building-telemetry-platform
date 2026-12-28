"""The heartbeat must tell a consumer without work from one that hangs."""

import io
import os
from typing import Any

import pytest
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
    return EventProcessor(IdentityMode.EMULATOR, io.StringIO(), beat=beats)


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
    with subject._lock:  # The receiver hangs while it writes a result.
        subject.on_load_balancing()  # Would deadlock if it needed the lock.


def test_receiving_corrects_a_close_that_arrives_after_a_new_claim(subject, beats):
    # The SDK drops a partition before it reports the close, so the load balancer
    # can claim it again in between.
    subject.on_partition_initialize(Partition())
    subject.on_partition_close(Partition(), CloseReason.OWNERSHIP_LOST)
    subject.on_events(Partition(), [])
    subject.on_load_balancing()
    assert beats.count == 1


# The link to the SDK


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

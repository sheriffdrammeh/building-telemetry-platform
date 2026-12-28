import logging
import threading
import time
from datetime import datetime, timedelta
from typing import Any

import psycopg
import pytest
from alert_events import at
from azure.eventhub.exceptions import EventHubError

from telemetry_pipeline import offline
from telemetry_pipeline.offline import Broker, OfflineWatch, QuestionFailed


class Context:
    eventhub_name = "telemetry"

    def __init__(self, partition_id: str = "0") -> None:
        self.partition_id = partition_id


class Event:
    def __init__(self, number: int, enqueued: float) -> None:
        self.sequence_number = number
        self.enqueued_time = at(enqueued)


class World:
    """A partition, a database and a local clock, all controlled by the test."""

    def __init__(self) -> None:
        self.local = 5000.0  # Has nothing to do with the broker's time.
        self.end: dict[str, Any] = {
            "last_enqueued_sequence_number": 7,
            "last_enqueued_time_utc": at(0),
            "is_empty": False,
        }
        self.error: Exception | None = None
        self.applied = -1
        self.watched_until: datetime | None = None
        self.questions = 0
        self.evaluated: list[tuple[int | None, datetime]] = []
        self.beats = 0
        self.watch = OfflineWatch(
            self.ask, self.evaluate, beat=self.beat, clock=lambda: self.local
        )

    def beat(self) -> None:
        self.beats += 1

    def ask(self, partition_id: str) -> dict[str, Any]:
        self.questions += 1
        if self.error:
            raise self.error
        return self.end

    def evaluate(
        self, event_hub: str, partition_id: str, end: int | None, now: datetime
    ) -> datetime | None:
        if end is not None and self.applied < end:
            return None
        self.evaluated.append((end, now))
        self.watched_until = max(self.watched_until or now, now)
        return self.watched_until

    def visit(self, *events: Event) -> None:
        if events:
            self.applied = events[-1].sequence_number
        self.watch.visit(Context(), list(events), self.local)  # type: ignore[arg-type]


@pytest.fixture
def world() -> World:
    return World()


def test_empty_callback_is_not_proof_of_catching_up(world):
    # The SDK also calls back without events while its connection is being opened.
    for _ in range(5):
        world.visit()
        world.local += 1
    assert world.questions == 1
    assert world.evaluated == []
    world.visit(Event(6, 0))
    assert world.evaluated == []
    world.visit(Event(7, 0))
    # Only until the time of the question, which was before these events arrived.
    assert world.evaluated == [(7, at(0))]


def test_the_clock_advances_without_events(world):
    world.visit(Event(7, 100))
    world.local += 30
    world.visit()
    assert world.evaluated == [(7, at(100)), (7, at(130))]


@pytest.mark.parametrize("local", [0.0, 1e9])
def test_the_local_time_of_day_does_not_matter(world, local):
    world.local = local
    world.visit(Event(7, 100))
    world.local += 30
    world.visit()
    assert [now for _, now in world.evaluated] == [at(100), at(130)]


def test_slow_storage_does_not_put_the_clock_ahead(world):
    # The events arrived 60 seconds ago, and only now they are committed.
    arrived, world.local, world.applied = world.local, world.local + 60, 7
    world.watch.visit(Context(), [Event(7, 100)], arrived)  # type: ignore
    assert world.evaluated == [(7, at(160))]


def test_restart_in_a_quiet_partition_continues_from_the_saved_time(world):
    world.applied, world.watched_until = 7, at(900)
    world.visit()
    assert world.evaluated == [(7, at(0))]
    world.local += 30
    world.visit()
    assert world.evaluated[1] == (7, at(930))


def test_partition_where_everything_expired_counts_as_read(world):
    world.end["is_empty"] = True
    world.visit()
    assert world.evaluated == [(None, at(0))]


def test_unused_partition_is_not_evaluated(world):
    world.end |= {"last_enqueued_sequence_number": -1, "is_empty": True}
    world.visit()
    assert world.evaluated == []


@pytest.mark.parametrize("error", [QuestionFailed("down"), psycopg.OperationalError("down")])
def test_failure_pauses_the_questions_and_beats(world, error):
    world.error = error
    world.visit(Event(7, 0))
    beats = world.beats
    assert beats > 0
    world.local += 29
    world.visit()
    assert world.questions == 1
    world.local, world.error = world.local + 1, None
    world.visit()
    assert len(world.evaluated) == 1


def test_lost_partition_is_forgotten(world):
    world.visit(Event(6, 100))
    world.watch.forget("0")
    world.visit()
    assert world.questions == 2


def test_a_consumer_that_never_catches_up_warns_once(world, caplog):
    with caplog.at_level(logging.WARNING):
        for _ in range(5):
            world.visit(Event(1, 0))
            world.local += 200
    assert caplog.text.count("not caught up") == 1


# The question


class Client:
    def __init__(self, *, error: Exception | None = None, hangs: bool = False) -> None:
        self.error = error
        self.release = threading.Event()
        if not hangs:
            self.release.set()

    def get_partition_properties(self, partition_id: str) -> dict[str, Any]:
        self.release.wait(10)
        if self.error:
            raise self.error
        return {"id": partition_id}


def test_question_returns_the_answer():
    assert Broker(Client()).ask("3") == {"id": "3"}


def test_question_has_a_hard_time_limit(monkeypatch):
    monkeypatch.setattr(offline, "QUESTION_TIMEOUT_SECONDS", 0.05)
    client, now = Client(hangs=True), [0.0]
    broker = Broker(client, clock=lambda: now[0])
    started = time.monotonic()
    with pytest.raises(QuestionFailed, match="no answer"):
        broker.ask("0")
    # While the call still hangs, no second one is started.
    with pytest.raises(QuestionFailed, match="still hangs"):
        broker.ask("0")
    assert time.monotonic() - started < 1

    # A call that never ends stops the consumer, which replaces the stuck thread.
    now[0] = 601
    with pytest.raises(RuntimeError, match="hung for too long"):
        broker.ask("0")

    client.release.set()
    assert broker._thread is not None
    broker._thread.join(5)
    assert broker.ask("0") == {"id": "0"}


def test_only_expected_errors_count_as_a_failed_question():
    for error in (EventHubError("down"), OSError("down")):
        with pytest.raises(QuestionFailed):
            Broker(Client(error=error)).ask("0")
    with pytest.raises(KeyError):
        Broker(Client(error=KeyError("bug"))).ask("0")


def test_elapsed_time_is_added_to_the_brokers_time(world):
    world.visit(Event(7, 0))
    world.local += 1234.5
    world.visit()
    assert world.evaluated[-1][1] - at(0) == timedelta(seconds=1234.5)

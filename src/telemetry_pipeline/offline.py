"""Decide when silence is proven, so that a silent sensor can be reported.

Silence proves nothing while this consumer lags, is disconnected or cannot write. So it
regularly asks the broker for the last sequence number of each partition, and evaluates
the partition only after everything up to that number has been applied.

Time comes from the broker: the enqueued time of the last event, plus the time that has
passed here since that event was received. Delivery takes time, so this clock can be
behind the broker's, but not ahead of it. The wall clock of this machine is never used.

Everything here runs on the receiver's thread. If it hangs, the heartbeat stops and the
liveness probe restarts the consumer.
"""

import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Protocol

from azure.eventhub import EventData, PartitionContext
from azure.eventhub.exceptions import EventHubError

from telemetry_pipeline.database import RETRYABLE_ERRORS

# Per partition. Together with the time to apply the last events, this is how long an
# offline alert can come after its time.
QUESTION_SECONDS = 30.0
# The SDK's own call has no time limit. An answer normally takes about half a second.
QUESTION_TIMEOUT_SECONDS = 5.0
# A question that still hangs after this long will not end by itself.
_MAX_ABANDONED_SECONDS = 600.0
_WARN_SECONDS = 300.0

_log = logging.getLogger(__name__)


class QuestionFailed(Exception):
    """The broker did not answer. Asking again later may work."""


class PartitionClient(Protocol):
    def get_partition_properties(self, partition_id: str) -> dict[str, Any]: ...


class Broker:
    """Asks for the end of a partition, with a hard time limit.

    The call runs on a helper thread that is abandoned when the time is up. At most one
    exists, so that a broker that never answers cannot collect them.
    """

    def __init__(
        self, client: PartitionClient, *, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self._client = client
        self._clock = clock
        self._thread: threading.Thread | None = None
        self._started = 0.0

    def ask(self, partition_id: str) -> dict[str, Any]:
        if self._thread is not None and self._thread.is_alive():
            if self._clock() - self._started > _MAX_ABANDONED_SECONDS:
                raise RuntimeError("a question to Event Hubs has hung for too long")
            raise QuestionFailed("an earlier question still hangs")

        answers: list[dict[str, Any]] = []
        errors: list[Exception] = []

        def call() -> None:
            try:
                answers.append(self._client.get_partition_properties(partition_id))
            except Exception as exc:
                errors.append(exc)

        self._started = self._clock()
        self._thread = threading.Thread(target=call, name="question", daemon=True)
        self._thread.start()
        self._thread.join(QUESTION_TIMEOUT_SECONDS)
        if answers:
            return answers[0]
        if not errors:
            raise QuestionFailed(f"no answer within {QUESTION_TIMEOUT_SECONDS:.0f} s")
        if isinstance(errors[0], (EventHubError, OSError)):
            raise QuestionFailed(str(errors[0])) from errors[0]
        raise errors[0]


@dataclass(slots=True)
class _Partition:
    asked_at: float
    # A time on the broker's clock, and when it was that time at the latest.
    broker_time: datetime | None = None
    local_time: float = 0.0
    applied: int | None = None
    # The unfinished question: the last sequence number, None if there was nothing to
    # read, and the broker's time when it was asked.
    waiting: bool = False
    end: int | None = None
    now: datetime | None = None
    warned: bool = False


class OfflineWatch:
    """Called by EventProcessor for every visit to a partition, also without events."""

    def __init__(
        self,
        ask: Callable[[str], dict[str, Any]],
        evaluate: Callable[[str, str, int | None, datetime], datetime | None],
        *,
        beat: Callable[[], None] = lambda: None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._ask = ask
        self._evaluate = evaluate
        self._beat = beat
        self._clock = clock
        self._partitions: dict[str, _Partition] = {}
        self._pause_until = -float("inf")

    def forget(self, partition_id: str) -> None:
        """Ownership changed. The database knows how far the partition was watched."""
        self._partitions.pop(partition_id, None)

    def visit(
        self, context: PartitionContext, events: list[EventData], arrived: float
    ) -> None:
        """`events` have been committed. They arrived at `arrived` on the local clock."""
        partition = self._partitions.get(context.partition_id)
        if partition is None:
            partition = _Partition(asked_at=-float("inf"))
            self._partitions[context.partition_id] = partition
        if events:
            partition.applied = events[-1].sequence_number
            partition.broker_time = events[-1].enqueued_time
            partition.local_time = arrived

        now = self._clock()
        if now < self._pause_until:
            return
        try:
            if not partition.waiting and now - partition.asked_at >= QUESTION_SECONDS:
                self._ask_for_the_end(context.partition_id, partition)
            if partition.waiting:
                self._evaluate_if_applied(context, partition)
        except (QuestionFailed, *RETRYABLE_ERRORS) as exc:
            # Not repeated at once: that would hold up the messages. Until it works, the
            # partition does not count as watched.
            self._beat()
            self._pause_until = self._clock() + QUESTION_SECONDS
            _log.warning(
                "partition %s: cannot look for silent devices: %s",
                context.partition_id,
                str(exc).strip(),
            )

    def _ask_for_the_end(self, partition_id: str, partition: _Partition) -> None:
        asked_at = self._clock()
        answer = self._ask(partition_id)
        self._beat()
        partition.asked_at = asked_at
        if partition.broker_time is None:
            if answer["last_enqueued_sequence_number"] < 0:
                return  # Never used, so there is no device to look for.
            partition.broker_time = answer["last_enqueued_time_utc"]
            partition.local_time = asked_at
        elapsed = timedelta(seconds=asked_at - partition.local_time)
        # The time before the question, so that the answer covers everything until then.
        partition.now = partition.broker_time + elapsed
        # All events can have expired, for example after a long outage.
        empty = answer["is_empty"]
        partition.end = None if empty else answer["last_enqueued_sequence_number"]
        partition.waiting, partition.warned = True, False

    def _evaluate_if_applied(
        self, context: PartitionContext, partition: _Partition
    ) -> None:
        assert partition.now is not None
        applied, end = partition.applied, partition.end
        if applied is None or end is None or applied >= end:
            watched_until = self._evaluate(
                context.eventhub_name, context.partition_id, end, partition.now
            )
            self._beat()
            if watched_until is not None:
                partition.waiting = False
                if watched_until > partition.now:
                    # This consumer started in a quiet partition. Continue from the time
                    # that was reached before: the broker's clock is past that as well.
                    partition.broker_time = watched_until
                    partition.local_time = partition.asked_at
                return
            # The position in the database is behind. Wait for the next events.
            partition.applied = -1 if applied is None else applied
        if self._clock() - partition.asked_at > _WARN_SECONDS and not partition.warned:
            partition.warned = True
            _log.warning(
                "partition %s: not caught up for %.0f s, so silent devices are not "
                "reported",
                context.partition_id,
                self._clock() - partition.asked_at,
            )

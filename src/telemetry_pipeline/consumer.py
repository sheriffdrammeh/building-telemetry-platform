"""Validate events from Event Hubs and store them in PostgreSQL.

    uv run python -m telemetry_pipeline.consumer --mode emulator

Delivery is at-least-once: a batch is committed before the checkpoint can move past
it, so a restart repeats the events since the last checkpoint instead of losing them.
Storage removes those repeats by message_key, so every message is stored once.
Rejected messages go to the dead-letter table.

While the database is unavailable, the consumer keeps retrying the same batch and
writes no checkpoint for it.
"""

import argparse
import json
import logging
import math
import os
import random
import signal
import sys
import threading
import time
from collections import Counter
from collections.abc import Callable, Sequence
from contextlib import AbstractContextManager, closing, nullcontext
from dataclasses import dataclass
from typing import Any, Protocol

import psycopg

from azure.core.exceptions import AzureError, ResourceNotFoundError
from azure.eventhub import (
    CloseReason,
    EventData,
    EventHubConsumerClient,
    PartitionContext,
)
from azure.eventhub.amqp import AmqpMessageBodyType
from azure.eventhub.exceptions import EventHubError
from azure.eventhub.extensions.checkpointstoreblob import BlobCheckpointStore

from telemetry_core.validation import Rejection, validate
from telemetry_pipeline.database import RETRYABLE_ERRORS, Connection, connect
from telemetry_pipeline.heartbeat import Heartbeat
from telemetry_pipeline.identity import (
    IdentityError,
    IdentityMode,
    authenticated_device_id,
)
from telemetry_pipeline.migrate import MigrationError
from telemetry_pipeline.settings import (
    CONSUMER_GROUP,
    ConsumerSettings,
    DatabaseRole,
    SettingsError,
    checkpoint_container,
    consumer_settings,
    database_settings,
)
from telemetry_pipeline.storage import Received, Refusal, Source, Store

# Recorded next to the reason codes from telemetry_core. The event itself lacks a
# trusted identity, so it could not be validated at all.
IDENTITY_ERROR = "identity_error"

# Only used for partitions without a checkpoint; a saved checkpoint always takes
# priority. Which one a new consumer group in Azure should use is decided in the
# Azure pass.
START_POSITIONS = {"earliest": "-1", "latest": "@latest"}

DEFAULT_CHECKPOINT_EVERY = 100
DEFAULT_CHECKPOINT_SECONDS = 10.0

# The SDK visits all partitions in turn from one thread, and waits up to 0.2
# seconds at each quiet one. With 16 partitions a round can take about 3 seconds,
# so every visit must handle all buffered events instead of just one.
_MAX_EVENTS_PER_VISIT = 300
# The SDK's default. A visit reads up to this many events, and waits up to 0.2 seconds for
# each. While one partition gets more than 5 events per second, the others can therefore
# wait for up to 60 seconds. That is harmless for storage, but not for every consumer.
DEFAULT_PREFETCH = 300
# After this long, a visit without events calls on_events with an empty list. That
# is what lets a checkpoint become due by time alone.
_MAX_WAIT_SECONDS = 0.5
# A crashed consumer keeps its partitions for six times this long.
LOAD_BALANCING_SECONDS = 10.0
_SHUTDOWN_SECONDS = 60.0
_MAX_BACKOFF_SECONDS = 30.0

_log = logging.getLogger(__name__)


class ConsumerError(Exception):
    """The consumer cannot start or had to stop."""


class Watch(Protocol):
    """Extra work for each visit to a partition, on the receiver's thread."""

    def visit(
        self, context: PartitionContext, events: list[EventData], arrived: float
    ) -> None: ...

    def forget(self, partition_id: str) -> None: ...


@dataclass
class _Pending:
    """Events in one partition that are committed but not checkpointed."""

    last_event: EventData
    count: int
    since: float


def backoff_seconds(failures: int) -> float:
    """1, 2, 4 ... up to 30 seconds, shortened at random by up to half.

    The randomness keeps 16 consumers from returning at the same moment to a database
    that has just recovered.
    """
    longest = min(_MAX_BACKOFF_SECONDS, 2.0 ** min(failures - 1, 10))
    return longest * random.uniform(0.5, 1)


class EventProcessor:
    """Stores batches of events, and decides when to checkpoint.

    The SDK currently calls every partition from one thread. The lock means that
    this class does not depend on that.
    """

    def __init__(
        self,
        mode: IdentityMode,
        store: Callable[[Sequence[Received]], list[str]],
        *,
        checkpoint_every: int = DEFAULT_CHECKPOINT_EVERY,
        checkpoint_seconds: float = DEFAULT_CHECKPOINT_SECONDS,
        stop_after_events: int | None = None,
        clock: Callable[[], float] = time.monotonic,
        beat: Callable[[], None] = lambda: None,
        wait: Callable[[float], object] | None = None,
        watch: Watch | None = None,
    ) -> None:
        self.counts: Counter[str] = Counter()
        self.stop = threading.Event()
        self.failure: Exception | None = None
        # The last processed event of each partition, for caught_up().
        self.positions: dict[str, int] = {}
        self._mode = mode
        self._store = store
        self._checkpoint_every = checkpoint_every
        self._checkpoint_seconds = checkpoint_seconds
        self._stop_after_events = stop_after_events
        self._clock = clock
        self._lock = threading.Lock()
        self._pending: dict[str, _Pending] = {}
        self._last_event_at = clock()
        self._beat = beat
        # Ends early when the consumer has to stop.
        self._wait = wait or self.stop.wait
        self._owned: set[str] = set()
        self._watch = watch

    def idle_seconds(self) -> float:
        with self._lock:
            return self._clock() - self._last_event_at

    def fail(self, exc: Exception) -> None:
        """Remember the first failure and stop."""
        self.failure = self.failure or exc
        self.stop.set()

    def on_events(self, context: PartitionContext, events: list[EventData]) -> None:
        """Store events as one batch. The list is empty for a quiet partition."""
        self._owned.add(context.partition_id)
        with self._lock:
            try:
                arrived = self._clock()
                self._beat()
                if self.stop.is_set():
                    # These events are neither stored nor checkpointed, so the next
                    # run gets them.
                    return
                if self._stop_after_events is not None:
                    events = events[: self._stop_after_events - self.counts.total()]
                if events and not self._process(context, events):
                    return
                if self._watch is not None:
                    self._watch.visit(context, events, arrived)
                self._checkpoint_if_due(context)
            except Exception as exc:
                # The SDK would log this and carry on. After an error that a retry
                # cannot fix, the only safe choice is to stop.
                self.fail(exc)

    def on_partition_initialize(self, context: PartitionContext) -> None:
        self._owned.add(context.partition_id)

    def on_load_balancing(self) -> None:
        """Beat for a completed load-balancing round, if there is nothing to receive.

        Without partitions the SDK never calls on_events. With partitions, only the
        receiver may beat: this runs on another thread, and would otherwise hide a
        receiver that hangs. It takes no lock, because a hung receiver may hold it.
        """
        if not self._owned:
            self._beat()

    def on_partition_close(
        self, context: PartitionContext, reason: CloseReason
    ) -> None:
        """Write the pending checkpoint, if this consumer still owns the partition."""
        self._owned.discard(context.partition_id)
        with self._lock:
            if self._watch is not None:
                self._watch.forget(context.partition_id)
            if reason is not CloseReason.SHUTDOWN:
                # A new owner may already be further ahead. Writing our checkpoint
                # could move it backwards, so accept some duplicates instead.
                self._pending.pop(context.partition_id, None)
                return
            try:
                self._checkpoint(context)
            except Exception as exc:
                self.fail(exc)

    def on_error(self, context: PartitionContext | None, error: Exception) -> None:
        """Log errors from receiving and load balancing, which the SDK retries.

        An attempt that failed is still progress. Restarting the consumer would not
        repair an Event Hubs or storage outage.
        """
        if context:
            self._beat()
        else:
            self.on_load_balancing()
        if not self.stop.is_set():
            where = f"partition {context.partition_id}" if context else "load balancing"
            _log.warning("%s: %s", where, error)

    def _process(self, context: PartitionContext, events: list[EventData]) -> bool:
        """Store the events. False means that the consumer has to stop first."""
        outcomes = self._store_with_retries(
            [self._evaluate(context, event) for event in events]
        )
        if outcomes is None:
            return False

        # The batch is committed. Only now may a checkpoint include these events.
        now = self._clock()
        pending = self._pending.get(context.partition_id)
        if pending is None:
            self._pending[context.partition_id] = _Pending(events[-1], len(events), now)
        else:
            pending.last_event = events[-1]
            pending.count += len(events)

        self._last_event_at = now
        self.positions[context.partition_id] = events[-1].sequence_number
        self.counts.update(outcomes)
        if (
            self._stop_after_events is not None
            and self.counts.total() >= self._stop_after_events
        ):
            self.stop.set()
        return True

    def _store_with_retries(self, batch: list[Received]) -> list[str] | None:
        """Try until the batch is committed. None means that the consumer has to stop.

        If the connection is lost during a commit, the outcome is unknown. Trying the
        same batch again is safe, because everything in it is stored at most once.
        """
        failures = 0
        while not self.stop.is_set():
            try:
                outcomes = self._store(batch)
            except RETRYABLE_ERRORS as exc:
                # A completed attempt is a sign of life, also when it failed:
                # restarting the consumer would not repair the database. A call that
                # hangs never gets here.
                self._beat()
                failures += 1
                delay = backoff_seconds(failures)
                _log.warning(
                    "database attempt %d failed, next in %.0f s: %s",
                    failures,
                    delay,
                    str(exc).strip(),
                )
                self._wait(delay)
            else:
                self._beat()
                if failures:
                    _log.warning("the database works again")
                return outcomes
        return None

    def _evaluate(self, context: PartitionContext, event: EventData) -> Received:
        payload = _body(event)
        identity: str | None = None
        try:
            identity = authenticated_device_id(event, self._mode)
        except IdentityError as exc:
            verdict: Any = Refusal(IDENTITY_ERROR, str(exc))
        else:
            # The broker's clock decides what counts as the future.
            verdict = validate(payload, identity, now=event.enqueued_time)
            if isinstance(verdict, Rejection):
                verdict = Refusal(verdict.reason.value, verdict.detail)
        source = Source(
            namespace=context.fully_qualified_namespace,
            event_hub=context.eventhub_name,
            partition_id=context.partition_id,
            offset=event.offset,
            sequence_number=event.sequence_number,
            enqueued_at=event.enqueued_time,
        )
        return Received(source, payload, identity, verdict)

    def _checkpoint_if_due(self, context: PartitionContext) -> None:
        pending = self._pending.get(context.partition_id)
        if pending is not None and (
            pending.count >= self._checkpoint_every
            or self._clock() - pending.since >= self._checkpoint_seconds
        ):
            self._checkpoint(context)

    def _checkpoint(self, context: PartitionContext) -> None:
        pending = self._pending.get(context.partition_id)
        if pending is not None:
            context.update_checkpoint(pending.last_event)
            del self._pending[context.partition_id]


def _body(event: EventData) -> bytes:
    if event.body_type is not AmqpMessageBodyType.DATA:
        # Not something a device sends through IoT Hub. An empty body is rejected
        # as invalid_json, so such an event cannot crash the consumer.
        return b""
    return b"".join(event.body)


class _CheckpointStore(BlobCheckpointStore):
    """Reports each load-balancing round, for which the SDK has no callback.

    Every round starts by listing the ownership records, and nothing else does.
    """

    on_load_balancing: Callable[[], None] | None = None

    def list_ownership(self, *args: Any, **kwargs: Any) -> Any:
        ownership = super().list_ownership(*args, **kwargs)
        if self.on_load_balancing is not None:
            self.on_load_balancing()
        return ownership


def require_checkpoint_container(
    store: BlobCheckpointStore, settings: ConsumerSettings
) -> None:
    """Fail at startup if checkpoints cannot be read.

    The consumer never creates the container. In Azure its managed identity may
    not, and otherwise the SDK would retry forever with only a log message.
    """
    name = checkpoint_container(settings.consumer_group)
    try:
        store.list_checkpoints(
            settings.namespace, settings.event_hub, settings.consumer_group
        )
    except ResourceNotFoundError as exc:
        raise ConsumerError(
            f"checkpoint container {name!r} does not exist. "
            "Locally, `make up` creates it. In Azure, Terraform does."
        ) from exc
    except AzureError as exc:
        raise ConsumerError(
            f"cannot read checkpoint container {name!r}: {exc}"
        ) from exc


def caught_up(
    client: EventHubConsumerClient,
    store: BlobCheckpointStore,
    settings: ConsumerSettings,
    processor: EventProcessor,
    start_position: str,
) -> bool:
    """Ask the broker whether the consumer group has processed every event.

    Silence proves nothing. Events can be waiting while a connection is opened, or
    while a crashed consumer still owns the partition, which takes a minute to
    expire. This therefore covers all partitions, not only the claimed ones.
    """
    positions = {
        checkpoint["partition_id"]: checkpoint["sequence_number"]
        for checkpoint in store.list_checkpoints(
            settings.namespace, settings.event_hub, settings.consumer_group
        )
    }
    for partition_id, position in processor.positions.copy().items():
        positions[partition_id] = max(position, positions.get(partition_id, position))

    for partition_id in client.get_partition_ids():
        end = client.get_partition_properties(partition_id)
        if end["is_empty"]:
            continue
        if partition_id not in positions:
            if start_position == "latest":
                continue  # The existing events were skipped on purpose.
            return False
        if positions[partition_id] < end["last_enqueued_sequence_number"]:
            return False
    return True


def run(
    client: EventHubConsumerClient,
    processor: EventProcessor,
    *,
    is_caught_up: Callable[[], bool],
    start_position: str = "earliest",
    stop_after_idle: float | None = None,
    prefetch: int = DEFAULT_PREFETCH,
) -> None:
    """Receive until a stop condition, SIGINT or SIGTERM, then shut down cleanly."""
    interrupted = False

    def interrupt(signum: int, frame: object) -> None:
        # Only sets a flag: taking a lock in a signal handler can deadlock.
        nonlocal interrupted
        interrupted = True

    def receive() -> None:
        try:
            client.receive_batch(
                on_event_batch=processor.on_events,
                on_error=processor.on_error,
                on_partition_initialize=processor.on_partition_initialize,
                on_partition_close=processor.on_partition_close,
                max_batch_size=_MAX_EVENTS_PER_VISIT,
                max_wait_time=_MAX_WAIT_SECONDS,
                prefetch=prefetch,
                starting_position=START_POSITIONS[start_position],
            )
        except Exception as exc:
            processor.failure = processor.failure or exc

    signals = (signal.SIGINT, signal.SIGTERM)
    previous = [signal.signal(number, interrupt) for number in signals]
    try:
        # receive_batch() blocks until close() is called, so it needs its own thread.
        receiver = threading.Thread(target=receive, name="receiver", daemon=True)
        receiver.start()
        while receiver.is_alive() and not processor.stop.wait(0.2):
            if interrupted:
                processor.stop.set()
            elif (
                stop_after_idle is not None
                and processor.idle_seconds() >= stop_after_idle
            ):
                try:
                    if is_caught_up():
                        processor.stop.set()
                    else:
                        processor.stop.wait(1)  # Do not flood the broker.
                except Exception as exc:
                    processor.fail(exc)

        # The receiver finishes its current attempt, and then on_partition_close
        # writes the pending checkpoint of every partition.
        client.close()
        receiver.join(_SHUTDOWN_SECONDS)
        if receiver.is_alive():
            raise ConsumerError("shutdown timed out; some checkpoints may be missing")
    finally:
        for number, handler in zip(signals, previous, strict=True):
            signal.signal(number, handler)

    if processor.failure is not None:
        raise ConsumerError(f"stopped: {processor.failure}") from processor.failure


def _positive_int(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("must be 1 or higher")
    return value


def _positive_seconds(text: str) -> float:
    value = float(text)
    if not math.isfinite(value) or value <= 0:
        raise argparse.ArgumentTypeError("must be more than 0")
    return value


type _WatchFactory = Callable[
    [ConsumerSettings, Any, Callable[[], None]], AbstractContextManager[Watch | None]
]


@dataclass(frozen=True)
class Program:
    """What differs between the consumers of the event hub."""

    name: str
    description: str
    consumer_group: str
    role: DatabaseRole
    store: Callable[[Callable[[], Connection]], Store]
    watch: _WatchFactory = lambda settings, store, beat: nullcontext()
    prefetch: int = DEFAULT_PREFETCH


STORAGE = Program(
    name="consumer",
    description="Validate events from Event Hubs and store them in PostgreSQL. "
    "Runs until a stop condition, Ctrl+C or SIGTERM.",
    consumer_group=CONSUMER_GROUP,
    role=DatabaseRole.CONSUMER,
    store=Store,
)


def _build_parser(program: Program) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog=f"telemetry_pipeline.{program.name}",
        description=program.description,
        allow_abbrev=False,
    )
    parser.add_argument(
        "--mode",
        type=IdentityMode,
        choices=list(IdentityMode),
        required=True,
        help="where to connect, and which metadata holds the trusted identity",
    )
    parser.add_argument(
        "--start-position",
        choices=list(START_POSITIONS),
        default="earliest",
        help="only for partitions without a checkpoint; a saved checkpoint always "
        "takes priority (default: %(default)s)",
    )
    parser.add_argument(
        "--checkpoint-every",
        type=_positive_int,
        default=DEFAULT_CHECKPOINT_EVERY,
        metavar="N",
        help="checkpoint a partition after N events (default: %(default)s)",
    )
    parser.add_argument(
        "--checkpoint-seconds",
        type=_positive_seconds,
        default=DEFAULT_CHECKPOINT_SECONDS,
        metavar="T",
        help="or when its oldest event without a checkpoint is T seconds old "
        "(default: %(default)s)",
    )
    parser.add_argument(
        "--stop-after-idle",
        type=_positive_seconds,
        metavar="SECONDS",
        help="stop when no events have arrived for this long and the consumer group "
        "has processed everything in the event hub",
    )
    parser.add_argument(
        "--stop-after-events",
        type=_positive_int,
        metavar="N",
        help="start a controlled shutdown once N events have been processed",
    )
    parser.add_argument(
        "--heartbeat-file",
        metavar="FILE",
        help="touched while the consumer makes progress, for a liveness probe that "
        "checks its age",
    )
    return parser


def main(argv: Sequence[str] | None = None, program: Program = STORAGE) -> None:
    args = _build_parser(program).parse_args(argv)
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(message)s")
    # Its errors reach on_error, which logs them once and without internals.
    logging.getLogger("azure.eventhub").setLevel(logging.ERROR)

    try:
        database = database_settings(args.mode, program.role, os.environ)
        settings = consumer_settings(args.mode, os.environ, program.consumer_group)
        beat: Callable[[], None] = lambda: None
        if args.heartbeat_file:
            beat = Heartbeat(args.heartbeat_file).beat
        with _CheckpointStore.from_connection_string(
            settings.storage_connection, checkpoint_container(settings.consumer_group)
        ) as store:
            require_checkpoint_container(store, settings)
            client = EventHubConsumerClient.from_connection_string(
                settings.event_hub_connection,
                consumer_group=settings.consumer_group,
                eventhub_name=settings.event_hub,
                checkpoint_store=store,
                load_balancing_interval=LOAD_BALANCING_SECONDS,
            )
            with (
                client,
                closing(program.store(lambda: connect(database))) as storage,
                program.watch(settings, storage, beat) as watch,
            ):
                client.get_partition_ids()  # Fail now if Event Hubs is unreachable.
                try:
                    storage.open()  # Fail now if the schema is too old.
                except RETRYABLE_ERRORS as exc:
                    # Not a reason to stop: the first batch is retried until it works.
                    _log.warning("the database is unavailable: %s", str(exc).strip())
                processor = EventProcessor(
                    args.mode,
                    storage.write,
                    checkpoint_every=args.checkpoint_every,
                    checkpoint_seconds=args.checkpoint_seconds,
                    stop_after_events=args.stop_after_events,
                    beat=beat,
                    watch=watch,
                )
                store.on_load_balancing = processor.on_load_balancing
                try:
                    run(
                        client,
                        processor,
                        is_caught_up=lambda: caught_up(
                            client, store, settings, processor, args.start_position
                        ),
                        start_position=args.start_position,
                        stop_after_idle=args.stop_after_idle,
                        prefetch=program.prefetch,
                    )
                finally:
                    counts = dict(sorted(processor.counts.items()))
                    print(json.dumps({"processed": processor.counts.total(), **counts}))
    except (
        SettingsError,
        ConsumerError,
        MigrationError,
        EventHubError,
        psycopg.Error,
        OSError,
    ) as exc:
        sys.exit(f"{program.name}: {exc}")


if __name__ == "__main__":
    main()

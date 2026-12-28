"""Raise and close alerts for high CO2 and for sensors that stop reporting.

    uv run python -m telemetry_pipeline.alerting --mode emulator

A second consumer of the same events, with its own consumer group, checkpoints and
database role. It has the options and the guarantees of telemetry_pipeline.consumer: a
batch is committed before the checkpoint, and events that are delivered again change
nothing. The storage consumer can be down without any effect here.
"""

from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager

from azure.eventhub import EventHubConsumerClient

from telemetry_pipeline import consumer
from telemetry_pipeline.alert_store import AlertStore
from telemetry_pipeline.offline import Broker, OfflineWatch
from telemetry_pipeline.settings import (
    ALERTING_CONSUMER_GROUP,
    ConsumerSettings,
    DatabaseRole,
)


@contextmanager
def _watch(
    settings: ConsumerSettings, store: AlertStore, beat: Callable[[], None]
) -> Iterator[OfflineWatch]:
    # A client of its own, without retries: a question gets one attempt. The SDK opens a
    # connection for each one, and offers no working way to share it.
    with EventHubConsumerClient.from_connection_string(
        settings.event_hub_connection,
        consumer_group=settings.consumer_group,
        eventhub_name=settings.event_hub,
        retry_total=0,
    ) as client:
        yield OfflineWatch(Broker(client).ask, store.evaluate_offline, beat=beat)


PROGRAM = consumer.Program(
    name="alerting",
    description="Raise and close alerts for high CO2 and for silent sensors. "
    "Runs until a stop condition, Ctrl+C or SIGTERM.",
    consumer_group=ALERTING_CONSUMER_GROUP,
    role=DatabaseRole.ALERTING,
    store=AlertStore,
    watch=_watch,
    # Limits how long one busy partition can hold up the others: 50 x 0.2 = 10 seconds,
    # instead of 60. A lower value would read too little from a partition with a backlog.
    prefetch=50,
)


def main(argv: Sequence[str] | None = None) -> None:
    consumer.main(argv, PROGRAM)


if __name__ == "__main__":
    main()
